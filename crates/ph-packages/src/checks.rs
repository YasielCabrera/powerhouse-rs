//! The checks of the files of a package before its code runs. Several parts of
//! a package can start at once, and one check is enough for all of them.
use crate::{Artifact, NodeTree, verify};
use ph_model::Result;
use std::{
    path::PathBuf,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use web_time::Instant;

/// A start can wait for another server for hours. A check is not for so long.
const START: Duration = Duration::from_secs(120);

/// The approved digests, without the contents of the files.
#[derive(Debug)]
pub(crate) struct Checks {
    pub root: PathBuf,
    pub node_tree: Option<NodeTree>,
    pub artifacts: Vec<Artifact>,
    /// The files are not in a folder, so nobody can change them there.
    pub in_memory: bool,
    count: AtomicU64,
    /// Held during a check, so the others wait for its result.
    running: Mutex<()>,
    /// Never held during a check.
    last: Mutex<Last>,
}
#[derive(Debug, Default)]
struct Last {
    /// The start and the end of the last check without an error.
    good: Option<(Instant, Instant)>,
    /// The parts that [`Starting`] holds together, since this moment.
    starts: usize,
    since: Option<Instant>,
}
impl Last {
    /// Whether the last check counts for a caller of this moment.
    fn covers(&self, asked: Instant) -> bool {
        self.good.is_some_and(|(begin, end)| {
            let start = self.since.is_some_and(|since| begin >= since);
            end >= asked || (start && begin.elapsed() < START)
        })
    }
}

/// While this exists, the parts of a package that start share one check of its
/// files. Drop it when the package runs, so that a later start checks again.
#[derive(Debug)]
pub struct Starting(Arc<Checks>);
impl Drop for Starting {
    fn drop(&mut self) {
        let mut last = self.0.last();
        last.starts -= 1;
        if last.starts == 0 {
            last.since = None;
        }
    }
}

impl Checks {
    pub fn new(
        root: PathBuf,
        node_tree: Option<NodeTree>,
        artifacts: Vec<Artifact>,
        in_memory: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            root,
            node_tree,
            artifacts,
            in_memory,
            count: AtomicU64::new(0),
            running: Default::default(),
            last: Default::default(),
        })
    }
    fn last(&self) -> MutexGuard<'_, Last> {
        self.last.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// `verify` has read all files since this moment.
    pub fn verified(&self, begin: Instant) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.last().good = Some((begin, Instant::now()));
    }
    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
    /// `checked` is the start of a check that counts for this start already.
    pub fn starting(self: &Arc<Self>, checked: Option<Instant>) -> Starting {
        let mut last = self.last();
        let since = checked.unwrap_or_else(Instant::now);
        last.starts += 1;
        last.since.get_or_insert(since);
        drop(last);
        Starting(self.clone())
    }
    /// Read all files, unless another check does it at this moment or did it
    /// for this start.
    pub fn check(&self) -> Result<()> {
        if self.in_memory {
            return Ok(());
        }
        let asked = Instant::now();
        let _turn = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        if self.last().covers(asked) {
            return Ok(());
        }
        let begin = Instant::now();
        self.last().good = None;
        let result = verify::unchanged(self);
        self.count.fetch_add(1, Ordering::Relaxed);
        result?;
        self.last().good = Some((begin, Instant::now()));
        Ok(())
    }
}
