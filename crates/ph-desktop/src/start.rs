//! How each desktop program starts and what it does when it cannot start.
//!
//! An installed app has no terminal. [`run`] writes a log file in the profile
//! and shows a start error in a dialog of the system. [`Instance`] keeps one
//! window for each profile.
use crate::{Config, workspace::Preferences};
use anyhow::{Context, Result};
use std::{
    ffi::OsString,
    fmt,
    io::IsTerminal,
    path::PathBuf,
    process::{Command, ExitCode},
    sync::{
        Mutex, Once, PoisonError,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
};

#[cfg(target_os = "macos")]
mod heap;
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

/// What a person keeps when they delete the local data, until the window is
/// closed.
static CLEAR: Mutex<Option<Clear>> = Mutex::new(None);
struct Clear {
    kept: serde_json::Value,
    /// Whose documents these are, for `Commands::is_now`.
    shown: Option<u64>,
}
/// Delete the local data when the window is closed, and start again.
pub(crate) fn clear_after_close(prefs: &Preferences, shown: Option<u64>) {
    let kept = prefs.without_data();
    let mut clear = CLEAR.lock().unwrap_or_else(PoisonError::into_inner);
    *clear = Some(Clear {
        kept: serde_json::json!(kept),
        shown,
    });
    reload_after_close();
}
/// Do what `clear_after_close` promised. No other program has this profile.
/// `is_now` tells if the profile still has the account of that time. Another
/// account keeps its documents.
pub(crate) async fn clear(
    profile: &Config,
    is_now: impl FnOnce(Option<u64>) -> bool,
) -> Result<()> {
    let clear = CLEAR.lock().unwrap_or_else(PoisonError::into_inner).take();
    let Some(Clear { kept, shown }) = clear else {
        return Ok(());
    };
    if !is_now(shown) {
        tracing::warn!("the account changed, so the app did not clear the storage");
        return Ok(());
    }
    let record = (crate::workspace::UI, "active", kept);
    let cleared = profile.clear_storage(vec![record]).await;
    cleared.context("The local data is still there")
}

/// Whether the program starts again after its end.
pub(crate) static RELOAD: AtomicBool = AtomicBool::new(false);
/// Start this program again when its window is closed and its profile is free.
pub(crate) fn reload_after_close() {
    RELOAD.store(true, SeqCst);
}
/// Do what `reload_after_close` promised. `opened` are the documents of the
/// first start, which the workspace has now. True if there is a new start.
pub(crate) fn reload(opened: &[PathBuf]) -> Result<bool> {
    let wanted = RELOAD.swap(false, SeqCst);
    if wanted {
        let arguments = arguments(std::env::args_os().skip(1), opened);
        Command::new(std::env::current_exe()?)
            .args(arguments)
            .spawn()
            .context("the app did not start again")?;
    }
    Ok(wanted)
}
fn arguments(given: impl Iterator<Item = OsString>, opened: &[PathBuf]) -> Vec<OsString> {
    let file = |argument: &OsString| opened.iter().any(|path| path.as_os_str() == argument);
    given.filter(|argument| !file(argument)).collect()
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
/// name is known. Call this before the program starts a thread: on macOS it
/// starts again once, as the same process.
pub fn run(title: &str, report: Report, program: impl FnOnce() -> Result<()>) -> ExitCode {
    #[cfg(target_os = "macos")]
    heap::use_less_memory();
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
            // Connect has the same button for documents that it cannot open.
            let (again, close) = ("Reload", "Close");
            let answer = rfd::MessageDialog::new()
                .set_level(rfd::MessageLevel::Error)
                .set_title(format!("{title} stopped"))
                .set_description(text)
                .set_buttons(rfd::MessageButtons::OkCancelCustom(
                    again.into(),
                    close.into(),
                ))
                .show();
            // Windows has its own words for the buttons.
            let custom = rfd::MessageDialogResult::Custom(again.into());
            if answer == rfd::MessageDialogResult::Ok || answer == custom {
                reload_after_close();
                if let Err(error) = reload(&[]) {
                    eprintln!("Error: {error:?}");
                }
            }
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

/// The tests of a new start share its flags.
#[cfg(test)]
pub(crate) static ALONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_start_does_not_import_the_same_documents_again() {
        let given = ["--data-dir", "data", "Plan.phd", "--demo"].map(OsString::from);
        let left = arguments(given.into_iter(), &["Plan.phd".into()]);
        assert_eq!(left, ["--data-dir", "data", "--demo"]);
    }

    #[tokio::test]
    async fn a_cleared_profile_keeps_only_what_the_person_chose() -> Result<()> {
        let _alone = ALONE.lock().await;
        use crate::{Workspace, runtime::Runtime, theme::Look, workspace::Command};
        let dir = tempfile::tempdir()?;
        let config = Config::at(dir.path());
        let mut ws = Workspace::open(Runtime::open(config.clone()).await?).await?;
        let sprint = Command::New {
            model: ph_examples::SPRINT.into(),
            name: "Plan".into(),
        };
        ws.apply(sprint).await?;
        ws.apply(Command::Look(Look::Dark)).await?;
        let mut prefs = ws.prefs.clone();
        prefs.editors.insert("lab/sprint".into(), "board".into());
        let peer = ph_runtime::Peer::new("team", "https://example.com/graphql/r", "drive");
        prefs.peers.push(peer);
        ws.close().await?;
        // Nobody asked for it yet.
        clear(&config, |_| true).await?;
        let ws = Workspace::open(Runtime::open(config.clone()).await?).await?;
        assert_eq!(ws.snapshot().await?.documents.len(), 1);
        ws.close().await?;

        // Another account came meanwhile.
        clear_after_close(&prefs, Some(0));
        clear(&config, |shown| shown != Some(0)).await?;
        assert!(config.data_dir.join("reactor.sqlite3").exists());
        clear_after_close(&prefs, Some(1));
        clear(&config, |shown| shown == Some(1)).await?;
        assert!(RELOAD.swap(false, SeqCst), "the app does not start again");
        let ws = Workspace::open(Runtime::open(config).await?).await?;
        assert!(ws.snapshot().await?.documents.is_empty());
        assert_eq!(ws.prefs.look, Look::Dark);
        assert_eq!(ws.prefs.editors, prefs.editors);
        assert!(ws.prefs.peers.is_empty() && ws.prefs.selected.is_none());
        ws.close().await
    }
}
