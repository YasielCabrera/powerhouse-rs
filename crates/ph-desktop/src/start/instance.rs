//! One window for each profile.
//!
//! The first start locks the profile. A second start leaves a request in a
//! folder of the profile, and the first one removes it and shows its window.
use crate::egui::{self, UserAttentionType, ViewportCommand, ViewportId};
use anyhow::{Context, Result, bail};
use std::{
    fs::{self, File, TryLockError},
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
    thread::JoinHandle,
    time::{Duration, Instant},
};
use tempfile::TempPath;

/// A window that closes writes its documents first.
const PATIENCE: Duration = Duration::from_secs(20);
const POLL: Duration = Duration::from_millis(250);
/// How long a window tries to come to the front.
const RAISE: Duration = Duration::from_secs(3);
/// An older request belongs to a start that stopped without an answer.
const STALE: Duration = Duration::from_secs(60);

/// What the system made of a request to show the window. It can refuse the
/// focus.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Shown {
    pub focused: bool,
    pub minimized: bool,
}
type Raised = Box<dyn Fn(Shown) + Send>;

/// The right to use a profile. Another start waits until this value and its
/// lock are gone.
pub struct Instance {
    shared: Arc<Shared>,
    listener: Option<JoinHandle<()>>,
    _lock: File,
}
#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    changed: Condvar,
}
#[derive(Default)]
struct State {
    closed: bool,
    /// A second start asked for a window that does not exist yet.
    wanted: bool,
    window: Option<(egui::Context, Raised)>,
}
impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Wait, and return false when the window is closed.
    fn pause(&self, time: Duration) -> bool {
        let state = self.state();
        let (state, _) = self
            .changed
            .wait_timeout_while(state, time, |state| !state.closed)
            .unwrap_or_else(PoisonError::into_inner);
        !state.closed
    }
}

impl Instance {
    /// Take the profile and open its log file. `None` means that its window is
    /// already open and now in front, so this program can end.
    pub fn claim(profile: &Path) -> Result<Option<Self>> {
        Self::claim_within(profile, PATIENCE)
    }
    fn claim_within(profile: &Path, patience: Duration) -> Result<Option<Self>> {
        let lock = File::options()
            .read(true)
            .write(true)
            .truncate(false)
            .create(true)
            .open(profile.join("window.lock"))?;
        let requests = profile.join("starts");
        let started = Instant::now();
        let mut request: Option<TempPath> = None;
        loop {
            match lock.try_lock() {
                Ok(()) => break,
                Err(TryLockError::Error(error)) => {
                    return Err(error).context("cannot lock this application profile");
                }
                Err(TryLockError::WouldBlock) => {}
            }
            match &request {
                None => request = Some(ask(&requests)?),
                Some(path) if !path.exists() => return Ok(None),
                Some(_) if started.elapsed() > patience => {
                    bail!(
                        "this application profile is already open, and its window does not answer"
                    )
                }
                Some(_) => {}
            }
            std::thread::sleep(POLL / 2);
        }
        drop(request);
        super::log::open(profile);
        let shared = Arc::new(Shared::default());
        let listener = shared.clone();
        Ok(Some(Self {
            shared,
            listener: Some(std::thread::spawn(move || listen(&listener, &requests))),
            _lock: lock,
        }))
    }
    /// Bring this window to the front for each later start, and also for one
    /// that came before the window. `raised` gets the result.
    pub(crate) fn show(&self, window: egui::Context, raised: impl Fn(Shown) + Send + 'static) {
        self.shared.state().window = Some((window, Box::new(raised)));
        self.shared.changed.notify_all();
    }
    /// The window is closed. A later start waits for the lock.
    pub fn close(&mut self) {
        self.shared.state().closed = true;
        self.shared.changed.notify_all();
        if let Some(listener) = self.listener.take() {
            let _ = listener.join();
        }
    }
}
impl Drop for Instance {
    fn drop(&mut self) {
        self.close();
    }
}

/// Leave a request. A reader never sees an unfinished one.
fn ask(folder: &Path) -> Result<TempPath> {
    fs::create_dir_all(folder)?;
    let mut file = tempfile::Builder::new()
        .suffix(".tmp")
        .tempfile_in(folder)?;
    file.write_all(b"{}")?;
    let path: PathBuf = folder.join(format!("{}.json", uuid::Uuid::new_v4()));
    file.persist(&path)?;
    Ok(TempPath::try_from_path(path)?)
}
/// Accept each request, and say whether one is new.
fn accept(folder: &Path) -> bool {
    let Ok(entries) = fs::read_dir(folder) else {
        return false;
    };
    let mut new = false;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().is_none_or(|kind| kind != "json") {
            continue;
        }
        let age = entry.metadata().and_then(|about| about.modified());
        let stale = age.is_ok_and(|at| at.elapsed().is_ok_and(|age| age > STALE));
        // A start that gave up removed its request.
        new |= fs::remove_file(path).is_ok() && !stale;
    }
    new
}
fn listen(shared: &Shared, requests: &Path) {
    while shared.pause(POLL) {
        let mut state = shared.state();
        state.wanted |= accept(requests);
        if !state.wanted || state.window.is_none() {
            continue;
        }
        state.wanted = false;
        let Some((window, raised)) = state.window.take() else {
            continue;
        };
        drop(state);
        tracing::info!("a second start asks for this window");
        raised(raise(shared, &window));
        shared.state().window.get_or_insert((window, raised));
    }
}
/// The commands also reach a window that shows no frames, because it is
/// minimized or behind another one.
fn raise(shared: &Shared, window: &egui::Context) -> Shown {
    let started = Instant::now();
    let send = |command| window.send_viewport_cmd_to(ViewportId::ROOT, command);
    loop {
        let (minimized, focused) = window.input(|input| {
            let root = input.raw.viewports.get(&ViewportId::ROOT);
            root.map_or((None, None), |view| (view.minimized, view.focused))
        });
        let shown = Shown {
            focused: focused == Some(true),
            minimized: minimized == Some(true),
        };
        if shown.minimized {
            // A minimized window cannot take the focus in the same frame.
            send(ViewportCommand::Minimized(false));
        } else if shown.focused {
            return shown;
        } else {
            send(ViewportCommand::Focus);
        }
        window.request_repaint_of(ViewportId::ROOT);
        if started.elapsed() > RAISE || !shared.pause(Duration::from_millis(100)) {
            // For example, Wayland lets no program take the focus.
            send(ViewportCommand::RequestUserAttention(
                UserAttentionType::Informational,
            ));
            return shown;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const SOON: Duration = Duration::from_secs(20);

    #[test]
    fn a_second_start_hands_over_and_a_later_one_opens_the_profile() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut first = Instance::claim(path).unwrap().unwrap();
        // The window does not exist yet, and the second start still ends.
        assert!(Instance::claim_within(path, SOON).unwrap().is_none());
        assert_eq!(fs::read_dir(path.join("starts")).unwrap().count(), 0);
        assert!(first.shared.state().wanted);

        // A start during the shutdown waits for the end of the first one.
        first.close();
        let later = std::thread::spawn({
            let path = path.to_owned();
            move || Instance::claim_within(&path, SOON).unwrap().is_some()
        });
        let asked = Instant::now();
        while fs::read_dir(path.join("starts")).unwrap().count() == 0 {
            assert!(asked.elapsed() < SOON);
            std::thread::sleep(Duration::from_millis(20));
        }
        drop(first);
        assert!(later.join().unwrap());
        assert_eq!(fs::read_dir(path.join("starts")).unwrap().count(), 0);
    }

    #[test]
    fn a_window_that_does_not_answer_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut first = Instance::claim(dir.path()).unwrap().unwrap();
        first.close();
        let error = Instance::claim_within(dir.path(), Duration::ZERO)
            .err()
            .unwrap();
        assert!(error.to_string().contains("already open"), "{error}");
        assert_eq!(fs::read_dir(dir.path().join("starts")).unwrap().count(), 0);
    }
}
