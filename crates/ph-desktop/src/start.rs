//! How each desktop program starts and what it does when it cannot start.
//!
//! An installed app has no terminal. [`run`] writes a log file in the profile
//! and shows a start error in a dialog of the system. [`Instance`] keeps one
//! window for each profile.
use crate::Config;
use anyhow::Result;
use std::{
    fmt,
    io::IsTerminal,
    path::PathBuf,
    process::ExitCode,
    sync::{Mutex, Once, PoisonError},
};

mod instance;
mod log;
pub(crate) mod open;
pub(crate) use instance::Arrival;
pub use instance::Instance;
#[cfg(feature = "webview")]
pub(crate) use instance::Offer;
#[cfg(feature = "webview")]
pub(crate) use instance::Shown as Raised;
pub use open::EXTENSIONS;

/// How the person sees that the program did not start. The error also goes to
/// stderr each time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Report {
    /// A dialog of the system, unless the program runs in a terminal.
    Dialog,
    /// No dialog, because another program or a test started this one.
    Print,
    /// Print the text of the dialog as JSON to stdout. A test never opens one.
    Probe,
}

/// The person already saw this error in a window, so it needs no dialog.
#[derive(Debug)]
pub struct Shown(pub String);
impl fmt::Display for Shown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Shown {}

/// What the program knows about itself at the moment of an error.
#[derive(Default)]
struct Program {
    title: Option<String>,
    profile: Option<Config>,
}
static PROGRAM: Mutex<Program> = Mutex::new(Program {
    title: None,
    profile: None,
});
/// Name the program and its profile for an error from now on.
pub(crate) fn describe(title: &str, profile: &Config) {
    let mut program = PROGRAM.lock().unwrap_or_else(PoisonError::into_inner);
    program.title = Some(title.into());
    program.profile = Some(profile.clone());
}

/// Print to the terminal that started this program. A release build for
/// Windows has no console of its own. Call this before the program reads its
/// arguments, so that `--help` has a place to go.
pub fn console() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        #[cfg(windows)]
        attach();
    });
}
#[cfg(windows)]
fn attach() {
    use windows_sys::Win32::{
        Foundation::INVALID_HANDLE_VALUE,
        System::Console::{
            ATTACH_PARENT_PROCESS, AttachConsole, GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE,
            STD_OUTPUT_HANDLE, SetStdHandle,
        },
    };
    let streams = [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE];
    // SAFETY: these calls only read and replace the handles of this process,
    // before it has a second thread.
    unsafe {
        let given = streams.map(|stream| GetStdHandle(stream));
        if AttachConsole(ATTACH_PARENT_PROCESS) == 0 {
            return;
        }
        // Keep each file or pipe that the caller selected.
        for (stream, handle) in streams.into_iter().zip(given) {
            if !handle.is_null() && handle != INVALID_HANDLE_VALUE {
                SetStdHandle(stream, handle);
            }
        }
    }
}

/// Run the program and report an error. `title` names it until its installed
/// name is known.
pub fn run(title: &str, report: Report, program: impl FnOnce() -> Result<()>) -> ExitCode {
    console();
    log::install();
    let Err(error) = program() else {
        return ExitCode::SUCCESS;
    };
    eprintln!("Error: {error:?}");
    let shown = error.is::<Shown>();
    let known = std::mem::take(&mut *PROGRAM.lock().unwrap_or_else(PoisonError::into_inner));
    let mut log = log::error(&format!("{error:#}"));
    if log.is_none()
        && report == Report::Dialog
        && !shown
        && let Some(profile) = known.profile.filter(|p| !p.memory && p.directory().is_ok())
    {
        log = log::append(&profile.data_dir);
    }
    if shown {
        return ExitCode::FAILURE;
    }
    let title = known.title.unwrap_or_else(|| title.into());
    let text = message(&error, log);
    match report {
        Report::Print => {}
        Report::Probe => println!("{}", serde_json::json!({"dialog":text})),
        Report::Dialog if terminal() => {}
        Report::Dialog => {
            rfd::MessageDialog::new()
                .set_level(rfd::MessageLevel::Error)
                .set_title(format!("{title} stopped"))
                .set_description(text)
                .show();
        }
    }
    ExitCode::FAILURE
}
/// A program with one redirected stream still runs in a terminal.
fn terminal() -> bool {
    std::io::stdin().is_terminal()
        || std::io::stdout().is_terminal()
        || std::io::stderr().is_terminal()
}
fn message(error: &anyhow::Error, log: Option<PathBuf>) -> String {
    let log = log.map(|path| format!("\n\nThe log is in {}", path.display()));
    format!("{error:#}{}", log.unwrap_or_default())
}
