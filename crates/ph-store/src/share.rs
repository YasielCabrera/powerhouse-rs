//! For whom a task reads. A store with few connections divides them by this, so
//! that the searches of one caller leave room for the others, and an edit does
//! not wait behind them.
//!
//! The share belongs to the task, and [`crate::sql`] looks at it. A task that
//! another one spawns has none, so [`Share::now`] and [`Share::hold`] hand it
//! over. Work without a share, such as that of processors and of sync, counts
//! as the reads of one more caller.
use std::sync::Arc;

/// In the order in which they get a free connection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) enum Kind {
    /// The renewal of a lease, and the commits.
    First,
    /// What an edit reads: the document, its rights and its relationships.
    Edit,
    #[default]
    Read,
    /// The same for work that keeps its connection while somebody else works,
    /// such as an export.
    #[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
    Long,
}

/// The part of the connections that some work can have.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Share {
    pub(crate) kind: Kind,
    pub(crate) caller: Option<Arc<str>>,
}
impl Share {
    /// Work that waits for nobody else.
    pub fn first() -> Self {
        Self {
            kind: Kind::First,
            caller: None,
        }
    }
    #[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
    pub(crate) fn long() -> Self {
        Self {
            kind: Kind::Long,
            caller: None,
        }
    }
    /// What the edits of this caller read.
    pub fn edits(caller: &str) -> Self {
        Self {
            kind: Kind::Edit,
            caller: Some(caller.into()),
        }
    }
    /// The same for work that an edit can wait for, whoever began it: a job
    /// that the server accepted already, or a read behind a lock.
    pub fn needed() -> Self {
        Self {
            kind: Kind::Edit,
            caller: None,
        }
    }
    /// The other reads of this caller.
    pub fn reads(caller: &str) -> Self {
        Self {
            kind: Kind::Read,
            caller: Some(caller.into()),
        }
    }
    /// None is the server itself.
    pub fn caller(&self) -> Option<Arc<str>> {
        self.caller.clone()
    }
    /// Whether this work comes before the reads. It should not wait for one of
    /// them that somebody else began.
    pub fn is_before_reads(&self) -> bool {
        matches!(self.kind, Kind::First | Kind::Edit)
    }
}

#[cfg(all(feature = "sql", not(target_arch = "wasm32")))]
mod task {
    use super::Share;
    tokio::task_local! {
        static SHARE: Share;
    }
    impl Share {
        /// That of this task.
        pub fn now() -> Self {
            SHARE.try_with(Clone::clone).unwrap_or_default()
        }
        /// Do this work with the share.
        pub fn hold<F: Future>(self, work: F) -> impl Future<Output = F::Output> {
            SHARE.scope(self, work)
        }
        /// The same for one step, such as the next item of a stream.
        pub fn during<T>(&self, step: impl FnOnce() -> T) -> T {
            SHARE.sync_scope(self.clone(), step)
        }
    }
}
/// The other stores have no connections to divide.
#[cfg(not(all(feature = "sql", not(target_arch = "wasm32"))))]
impl Share {
    /// That of this task.
    pub fn now() -> Self {
        Self::default()
    }
    /// Do this work with the share.
    pub fn hold<F: Future>(self, work: F) -> impl Future<Output = F::Output> {
        work
    }
    /// The same for one step, such as the next item of a stream.
    pub fn during<T>(&self, step: impl FnOnce() -> T) -> T {
        step()
    }
}
