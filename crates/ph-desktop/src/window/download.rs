//! Save a download at the place that the user selects.
//!
//! The browser engine writes to a private temporary file first. A cancelled
//! dialog or a failed download then leaves nothing, the engine never waits for
//! the user, and all systems behave the same.
use super::{Event, Events};
use anyhow::{Result, bail};
use futures::FutureExt;
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    process::{Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};
use tempfile::TempDir;

/// The answer of a save dialog. Nothing when the user cancels it.
pub(super) type Answer = Pin<Box<dyn Future<Output = Result<Option<PathBuf>>> + Send>>;

struct Download {
    name: String,
    file: PathBuf,
}
/// Downloads of one address that run at the same time. The engine names only
/// the address when one of them ends.
#[derive(Default)]
struct Group {
    files: Vec<Download>,
    ended: usize,
    failed: bool,
}
enum Stage {
    Chosen,
    Done(Event),
}
struct Saving {
    stages: mpsc::Receiver<Stage>,
    chosen: bool,
}
impl Saving {
    fn update(&mut self, stage: Stage) -> Option<Event> {
        match stage {
            Stage::Chosen => {
                self.chosen = true;
                None
            }
            Stage::Done(event) => Some(event),
        }
    }
}

pub(super) struct Downloads {
    folder: TempDir,
    running: BTreeMap<String, Group>,
    ready: VecDeque<Download>,
    saving: Option<Saving>,
    events: Events,
}
impl Downloads {
    pub fn new(events: Events) -> Result<Self> {
        Ok(Self {
            folder: tempfile::tempdir()?,
            running: BTreeMap::new(),
            ready: VecDeque::new(),
            saving: None,
            events,
        })
    }
    /// Select the temporary file for a download.
    pub fn start(&mut self, address: String, path: &mut PathBuf) {
        let name = suggested(path);
        // A system can clean up the folder of a window that runs for days.
        if !self.folder.path().is_dir()
            && let Ok(folder) = tempfile::tempdir()
        {
            self.folder = folder;
        }
        *path = self.folder.path().join(uuid::Uuid::new_v4().to_string());
        self.running
            .entry(address)
            .or_default()
            .files
            .push(Download {
                name,
                file: path.clone(),
            });
    }
    pub fn end(&mut self, address: &str, success: bool) {
        let Some(group) = self.running.get_mut(address) else {
            return;
        };
        group.ended += 1;
        group.failed |= !success;
        if group.ended < group.files.len() {
            return;
        }
        let failed = group.failed;
        for download in self.running.remove(address).unwrap_or_default().files {
            // Do not offer a file that can be incomplete.
            if !failed && download.file.is_file() {
                self.ready.push_back(download);
            } else {
                let _ = std::fs::remove_file(&download.file);
                self.events.send(Event::Failed(format!(
                    "The download of {} failed",
                    download.name
                )));
            }
        }
        self.events.wake();
    }
    /// Show one dialog at a time. `ask` opens it on the main thread.
    pub fn step(&mut self, ask: impl FnOnce(&str) -> Answer) {
        // Only the last stage wakes the window, so take all that are there.
        while let Some(saving) = &mut self.saving {
            match saving.stages.try_recv() {
                Ok(stage) => match saving.update(stage) {
                    Some(event) => self.events.send(event),
                    None => continue,
                },
                Err(mpsc::TryRecvError::Empty) => return,
                Err(mpsc::TryRecvError::Disconnected) => {}
            }
            self.saving = None;
        }
        let Some(download) = self.ready.pop_front() else {
            return;
        };
        let answer = ask(&download.name);
        let (tx, stages) = mpsc::channel();
        let events = self.events.clone();
        std::thread::spawn(move || {
            let save = || {
                let Some(path) = futures::executor::block_on(answer)? else {
                    return Ok(Event::Cancelled(download.name.clone()));
                };
                let _ = tx.send(Stage::Chosen);
                crate::save::copy(&download.file, &path)?;
                Ok(Event::Saved(path))
            };
            let event = save().unwrap_or_else(|error: anyhow::Error| {
                Event::Failed(format!("Could not save {}: {error:#}", download.name))
            });
            let _ = std::fs::remove_file(&download.file);
            let _ = tx.send(Stage::Done(event));
            events.wake();
        });
        self.saving = Some(Saving {
            stages,
            chosen: false,
        });
    }
    /// Complete a file that the user already placed, before the program ends.
    /// An open dialog does not count.
    pub fn close(&mut self) {
        let Some(mut saving) = self.saving.take() else {
            return;
        };
        loop {
            let stage = if saving.chosen {
                saving.stages.recv().ok()
            } else {
                saving.stages.try_recv().ok()
            };
            let Some(stage) = stage else { return };
            if let Some(event) = saving.update(stage) {
                self.events.send(event);
                return;
            }
        }
    }
}

pub(super) fn dialog(name: &str, frame: &eframe::Frame) -> Answer {
    let asked = Instant::now();
    rfd::AsyncFileDialog::new()
        .set_parent(frame)
        .set_file_name(name)
        .save_file()
        .map(move |file| {
            if file.is_none() && cfg!(target_os = "linux") && no_dialog(asked.elapsed()) {
                bail!("this system shows no file dialog. Install a desktop portal or zenity");
            }
            Ok(file.map(|f| f.path().to_owned()))
        })
        .boxed()
}
/// A Linux system without a portal and without `zenity` gives the same answer
/// as a user who cancels, but at once.
fn no_dialog(waited: Duration) -> bool {
    waited < Duration::from_millis(500)
        && Command::new("zenity")
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_err()
}

/// The name that the page asked for. The engine puts a number after it when
/// the downloads folder has a file with that name. The save dialog asks before
/// it replaces a file, so it starts with the plain name.
fn suggested(path: &Path) -> String {
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "download".into());
    let plain = || {
        let (before, rest) = name.rsplit_once(" (")?;
        let (number, after) = rest.split_once(')')?;
        let number: u32 = number.parse().ok()?;
        if number == 0 || !(after.is_empty() || after.starts_with('.')) {
            return None;
        }
        let candidate = |n| match n {
            0 => format!("{before}{after}"),
            n => format!("{before} ({n}){after}"),
        };
        (0..number)
            .all(|n| path.with_file_name(candidate(n)).exists())
            .then(|| candidate(0))
    };
    plain().unwrap_or(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;

    fn answer(path: Option<PathBuf>) -> Answer {
        std::future::ready(Ok(path)).boxed()
    }
    fn names(folder: &Path) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(folder)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }
    struct Case {
        downloads: Downloads,
        events: mpsc::Receiver<Event>,
        user: TempDir,
    }
    impl Case {
        fn new() -> Self {
            let (events, received) = Events::new(Default::default());
            Self {
                downloads: Downloads::new(events).unwrap(),
                events: received,
                user: tempfile::tempdir().unwrap(),
            }
        }
        fn start(&mut self, address: &str, name: &str) -> PathBuf {
            let mut path = self.user.path().join(name);
            self.downloads.start(address.into(), &mut path);
            assert!(!path.exists() && !path.starts_with(self.user.path()));
            path
        }
        /// Answer each dialog and return what the window reports.
        fn event(&mut self, answer_with: impl Fn(&str) -> Option<PathBuf>) -> Event {
            for _ in 0..1000 {
                self.downloads.step(|name| answer(answer_with(name)));
                if let Ok(event) = self.events.recv_timeout(Duration::from_millis(10)) {
                    return event;
                }
            }
            panic!("no result");
        }
    }

    #[test]
    fn a_file_appears_only_after_the_user_selects_a_place() {
        let mut case = Case::new();
        let folder = case.user.path().to_owned();
        let place = |name: &str| Some(folder.join(name));
        let name = "Notes.sprint.phd";

        let file = case.start("blob:1", name);
        std::fs::write(&file, "first").unwrap();
        assert!(names(&folder).is_empty());
        case.downloads.end("blob:1", true);
        assert_eq!(case.event(|_| None), Event::Cancelled(name.into()));
        assert!(names(&folder).is_empty());
        assert!(!file.exists());

        let file = case.start("blob:2", name);
        std::fs::write(&file, "second").unwrap();
        case.downloads.end("blob:2", true);
        assert_eq!(case.event(place), Event::Saved(folder.join(name)));
        assert_eq!(names(&folder), [name]);

        // An unfinished download and a refused place leave the earlier file.
        let file = case.start("blob:3", name);
        std::fs::write(&file, "part").unwrap();
        case.downloads.end("blob:3", false);
        assert!(matches!(case.event(place), Event::Failed(m) if m.contains(name)));
        let file = case.start("blob:4", name);
        std::fs::write(&file, "third").unwrap();
        case.downloads.end("blob:4", true);
        let missing = |name: &str| Some(folder.join("missing").join(name));
        assert!(matches!(case.event(missing), Event::Failed(m) if m.contains(name)));
        assert_eq!(names(&folder), [name]);
        assert_eq!(
            std::fs::read_to_string(folder.join(name)).unwrap(),
            "second"
        );
        let refused = |_: &str| -> Answer { std::future::ready(Err(anyhow!("no dialog"))).boxed() };
        let file = case.start("blob:5", name);
        std::fs::write(&file, "fourth").unwrap();
        case.downloads.end("blob:5", true);
        case.downloads.step(refused);
        assert!(matches!(case.event(place), Event::Failed(m) if m.ends_with("no dialog")));
        assert!(names(case.downloads.folder.path()).is_empty());

        // The system removed the temporary folder.
        std::fs::remove_dir(case.downloads.folder.path()).unwrap();
        let file = case.start("blob:6", name);
        std::fs::write(&file, "fifth").unwrap();
        case.downloads.end("blob:6", true);
        assert_eq!(case.event(place), Event::Saved(folder.join(name)));
    }

    #[test]
    fn equal_addresses_wait_for_each_other() {
        let mut case = Case::new();
        let folder = case.user.path().to_owned();
        for text in ["one", "two"] {
            let file = case.start("https://example.org/a", &format!("{text}.txt"));
            std::fs::write(file, text).unwrap();
        }
        case.downloads.end("https://example.org/a", true);
        assert!(case.downloads.ready.is_empty());
        case.downloads.end("https://example.org/a", true);
        for text in ["one", "two"] {
            let name = format!("{text}.txt");
            assert_eq!(
                case.event(|name| Some(folder.join(name))),
                Event::Saved(folder.join(&name))
            );
            assert_eq!(std::fs::read_to_string(folder.join(name)).unwrap(), text);
        }
    }

    /// The window draws one frame for both stages of a small file.
    #[test]
    fn one_look_takes_all_stages_of_a_file() {
        let mut case = Case::new();
        let (tx, stages) = mpsc::channel();
        case.downloads.saving = Some(Saving {
            stages,
            chosen: false,
        });
        let saved = Event::Saved("Notes.sprint.phd".into());
        tx.send(Stage::Chosen).unwrap();
        tx.send(Stage::Done(saved.clone())).unwrap();
        case.downloads.step(|_| unreachable!());
        assert_eq!(case.events.try_recv(), Ok(saved));
    }

    #[test]
    fn a_closing_window_completes_the_selected_file() {
        let mut case = Case::new();
        let target = case.user.path().join("large.bin");
        let file = case.start("blob:1", "large.bin");
        std::fs::write(&file, vec![1; 4 << 20]).unwrap();
        case.downloads.end("blob:1", true);
        case.downloads.step(|_| answer(Some(target.clone())));
        while !case.downloads.saving.as_ref().is_some_and(|s| s.chosen) {
            let saving = case.downloads.saving.as_mut().unwrap();
            let stage = saving.stages.recv().unwrap();
            assert!(saving.update(stage).is_none());
        }
        case.downloads.close();
        assert_eq!(std::fs::metadata(&target).unwrap().len(), 4 << 20);

        // An open dialog does not keep the program alive.
        let file = case.start("blob:2", "other.bin");
        std::fs::write(&file, "other").unwrap();
        case.downloads.end("blob:2", true);
        case.downloads.step(|_| std::future::pending().boxed());
        case.downloads.close();
    }

    #[test]
    fn a_number_from_the_engine_is_not_part_of_the_name() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| suggested(&dir.path().join(name));
        assert_eq!(at("Notes (1).sprint.phd"), "Notes (1).sprint.phd");
        std::fs::write(dir.path().join("Notes.sprint.phd"), "").unwrap();
        assert_eq!(at("Notes (1).sprint.phd"), "Notes.sprint.phd");
        assert_eq!(at("Notes.sprint (1).phd"), "Notes.sprint.phd");
        assert_eq!(at("Notes (2).sprint.phd"), "Notes (2).sprint.phd");
        std::fs::write(dir.path().join("Notes (1).sprint.phd"), "").unwrap();
        assert_eq!(at("Notes (2).sprint.phd"), "Notes.sprint.phd");
        assert_eq!(at("Notes (a) (b).txt"), "Notes (a) (b).txt");
    }
}
