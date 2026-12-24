//! One window for each profile.
//!
//! The first start locks the profile. A second start leaves a request in a
//! folder of the profile. The window removes it when it takes the documents of
//! the request. A window that closes leaves it, so that the second start opens
//! the profile itself.
use super::open;
use crate::egui::{self, UserAttentionType, ViewportCommand, ViewportId};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    fs::{self, File, TryLockError},
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
    thread::JoinHandle,
    time::{Duration, Instant},
};
use tempfile::TempPath;

/// An app that starts prepares its documents first, and one that closes writes
/// them.
const PATIENCE: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(250);
/// How long a window tries to come to the front.
const RAISE: Duration = Duration::from_secs(3);
/// An older request belongs to a start that stopped without an answer.
const STALE: Duration = Duration::from_secs(120);

/// What the system made of a request to show the window. It can refuse the
/// focus.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Shown {
    pub focused: bool,
    pub minimized: bool,
}
/// What happens to a window from outside.
pub(crate) enum Arrival {
    Files(Offer),
    /// Another start asked for the window.
    #[cfg_attr(not(feature = "webview"), expect(dead_code))]
    Raised(Shown),
}
type Receiver = Box<dyn Fn(Arrival) + Send>;

/// Documents that the system or another start opens with this app.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Offer {
    files: Vec<PathBuf>,
    /// The other start waits until this file is gone.
    request: Option<PathBuf>,
    /// The person expects to see the window.
    raise: bool,
}
impl Offer {
    /// Take the documents, and let the other start end. It gets nothing if the
    /// other start opened them itself.
    pub(crate) fn take(self) -> Vec<PathBuf> {
        match self.request {
            Some(request) if fs::remove_file(&request).is_err() => vec![],
            _ => self.files,
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Request {
    files: Vec<PathBuf>,
}

/// The right to use a profile. Another start waits until this value and its
/// lock are gone.
pub struct Instance {
    shared: Arc<Shared>,
    listener: Option<JoinHandle<()>>,
    _lock: Option<File>,
}
#[derive(Default)]
struct Shared {
    state: Mutex<State>,
    changed: Condvar,
}
#[derive(Default)]
struct State {
    closed: bool,
    window: Option<(egui::Context, Receiver)>,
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
    /// already open and took `files`, the documents to open, so this program can
    /// end.
    pub fn claim(profile: &Path, files: Vec<PathBuf>) -> Result<Option<Self>> {
        Self::claim_within(profile, files, PATIENCE)
    }
    fn claim_within(
        profile: &Path,
        files: Vec<PathBuf>,
        patience: Duration,
    ) -> Result<Option<Self>> {
        // The other program can have another working directory.
        let files = files
            .iter()
            .map(std::path::absolute)
            .collect::<std::io::Result<Vec<_>>>()?;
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
            // The window can take the request and close at once.
            if request.as_ref().is_some_and(|path| !path.exists()) {
                return Ok(None);
            }
            match lock.try_lock() {
                Ok(()) => break,
                Err(TryLockError::Error(error)) => {
                    return Err(error).context("cannot lock this application profile");
                }
                Err(TryLockError::WouldBlock) => {}
            }
            match &request {
                None => request = Some(ask(&requests, &files)?),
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
        Ok(Some(Self::start(files, Some((lock, requests)))))
    }
    /// A window without a profile. No other start can reach it.
    pub(crate) fn alone(files: Vec<PathBuf>) -> Self {
        Self::start(files, None)
    }
    fn start(files: Vec<PathBuf>, profile: Option<(File, PathBuf)>) -> Self {
        let shared = Arc::new(Shared::default());
        let (lock, requests) = profile.unzip();
        let listener = shared.clone();
        Self {
            shared,
            listener: Some(std::thread::spawn(move || {
                listen(&listener, requests.as_deref(), files)
            })),
            _lock: lock,
        }
    }
    /// Bring this window to the front for each later start, and also for one
    /// that came before the window. `receive` gets the result and each
    /// document to open.
    pub(crate) fn show(&self, window: egui::Context, receive: impl Fn(Arrival) + Send + 'static) {
        self.shared.state().window = Some((window, Box::new(receive)));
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
fn ask(folder: &Path, files: &[PathBuf]) -> Result<TempPath> {
    let request = serde_json::to_vec(&Request {
        files: files.to_vec(),
    })
    .context("cannot open a file whose path is not text")?;
    ph_identity::private::create_folder(folder)?;
    let mut file = tempfile::Builder::new()
        .suffix(".tmp")
        .tempfile_in(folder)?;
    file.write_all(&request)?;
    let path: PathBuf = folder.join(format!("{}.json", uuid::Uuid::new_v4()));
    file.persist(&path)?;
    Ok(TempPath::try_from_path(path)?)
}
/// Read each request that this window does not know yet.
fn unread(folder: &Path, known: &mut HashSet<PathBuf>) -> Vec<Offer> {
    known.retain(|path| path.exists());
    let Ok(entries) = fs::read_dir(folder) else {
        return vec![];
    };
    let mut new = vec![];
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().is_none_or(|kind| kind != "json") || known.contains(&path) {
            continue;
        }
        let age = entry.metadata().and_then(|about| about.modified());
        if age.is_ok_and(|at| at.elapsed().is_ok_and(|age| age > STALE)) {
            let _ = fs::remove_file(path);
            continue;
        }
        let Ok(request) = fs::read(&path) else {
            continue;
        };
        let request: Request = serde_json::from_slice(&request).unwrap_or_default();
        known.insert(path.clone());
        new.push(Offer {
            files: request.files,
            request: Some(path),
            raise: true,
        });
    }
    new
}
fn listen(shared: &Shared, requests: Option<&Path>, files: Vec<PathBuf>) {
    let mut known = HashSet::new();
    let mut offers = vec![];
    if !files.is_empty() {
        offers.push(Offer {
            files,
            ..Default::default()
        });
    }
    while shared.pause(POLL) {
        let files = open::taken();
        if !files.is_empty() {
            offers.push(Offer {
                files,
                request: None,
                raise: true,
            });
        }
        if let Some(folder) = requests {
            offers.extend(unread(folder, &mut known));
        }
        if offers.is_empty() {
            continue;
        }
        let Some((window, receive)) = shared.state().window.take() else {
            continue;
        };
        // The person can still cancel this.
        if !window.input(|input| input.viewport().close_requested()) {
            let raised = offers.iter().any(|offer| offer.raise);
            for offer in offers.drain(..) {
                tracing::info!(files = offer.files.len(), "opening documents");
                receive(Arrival::Files(offer));
            }
            if raised {
                let shown = raise(shared, &window);
                let Shown { focused, minimized } = shown;
                tracing::info!(focused, minimized, "another start asked for this window");
                receive(Arrival::Raised(shown));
            }
        }
        shared.state().window = Some((window, receive));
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

    fn second(path: &Path, files: &[&str]) -> JoinHandle<Option<Instance>> {
        let path = path.to_owned();
        let files = files.iter().map(PathBuf::from).collect();
        std::thread::spawn(move || Instance::claim_within(&path, files, SOON).unwrap())
    }
    fn offers(instance: &Instance) -> impl Fn() -> Offer + use<> {
        let (sender, arrivals) = std::sync::mpsc::channel();
        instance.show(egui::Context::default(), move |arrival| {
            let _ = sender.send(arrival);
        });
        move || loop {
            if let Arrival::Files(offer) = arrivals.recv_timeout(SOON).unwrap() {
                return offer;
            }
        }
    }
    fn requests(path: &Path) -> usize {
        fs::read_dir(path.join("starts")).map_or(0, Iterator::count)
    }

    #[test]
    fn a_second_start_ends_when_the_window_takes_its_documents() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let first = Instance::claim(path, vec!["/a.phd".into()])
            .unwrap()
            .unwrap();
        let other = second(path, &["b.phd", "/c.phdm"]);
        // Both wait for the window.
        let next = offers(&first);
        let absolute = |path: &&str| std::path::absolute(path).unwrap();
        assert_eq!(next().take(), [absolute(&"/a.phd")]);
        let offer = next();
        assert!(!other.is_finished());
        assert_eq!(offer.take(), ["b.phd", "/c.phdm"].map(|p| absolute(&p)));
        assert!(other.join().unwrap().is_none());
        assert_eq!(requests(path), 0);
        // A start without a document only shows the window.
        let other = second(path, &[]);
        assert!(next().take().is_empty());
        assert!(other.join().unwrap().is_none());
    }

    #[test]
    fn a_window_that_closes_leaves_the_documents_to_the_second_start() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let mut first = Instance::claim(path, vec![]).unwrap().unwrap();
        let next = offers(&first);
        let other = second(path, &["/late.phd"]);
        // The window knows about it, and closes before it takes the document.
        let offer = next();
        first.close();
        drop(first);
        let other = other.join().unwrap().unwrap();
        assert_eq!(requests(path), 0);
        assert!(offer.take().is_empty(), "opened two times");
        let late = std::path::absolute("/late.phd").unwrap();
        assert_eq!(offers(&other)().take(), [late]);
    }

    #[test]
    fn a_window_that_does_not_answer_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut first = Instance::claim(dir.path(), vec![]).unwrap().unwrap();
        first.close();
        let error = Instance::claim_within(dir.path(), vec![], Duration::ZERO)
            .err()
            .unwrap();
        assert!(error.to_string().contains("already open"), "{error}");
        assert_eq!(fs::read_dir(dir.path().join("starts")).unwrap().count(), 0);
    }
}
