//! The most that one job, one queue and one wait may use.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{ops::RangeInclusive, time::Duration};

/// An absent value has the default of the Reactor.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Limits {
    /// Actions in one job.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_actions: Option<usize>,
    /// The actions of one job as JSON.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_job_bytes: Option<usize>,
    /// The unpacked size of a document file that the host imports. The other
    /// limits of a job do not count for it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_import_bytes: Option<usize>,
    /// The `global` and `local` state of one document: the bytes of its JSON,
    /// with 32 more for each value and 320 for each object. The state and an
    /// edit of it can have half as much again together. No limit if absent,
    /// except on a Worker. The nodes of a `powerhouse/document-drive` do not
    /// count.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_state_bytes: Option<usize>,
    /// Jobs that can wait for one document.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_queued_jobs: Option<usize>,
    /// Runs of a job after a failure that can go away, such as a model process
    /// that ended.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_retries: Option<usize>,
    /// The wait for a job, or for a write that a read asks for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_seconds: Option<usize>,
}

impl Limits {
    pub(crate) fn validate(&self, place: &str) -> Result<()> {
        let check = |name: &str, value: Option<usize>, range: RangeInclusive<usize>| {
            let (low, high) = (range.start(), range.end());
            let value = value.unwrap_or(*low);
            ensure!(
                range.contains(&value),
                "{place}limits.{name} is {value}, but it must be between {low} and {high}"
            );
            Ok(())
        };
        check("maxActions", self.max_actions, 10..=100_000)?;
        check("maxJobBytes", self.max_job_bytes, 1 << 20..=512 << 20)?;
        check("maxImportBytes", self.max_import_bytes, 1 << 20..=2 << 30)?;
        check("maxStateBytes", self.max_state_bytes, 1 << 20..=512 << 20)?;
        check("maxQueuedJobs", self.max_queued_jobs, 1..=100_000)?;
        check("maxRetries", self.max_retries, 0..=10)?;
        check("readSeconds", self.read_seconds, 1..=3600)
    }
    pub(crate) fn apply(&self, config: &mut ph_reactor::Config) {
        for (field, value) in [
            (&mut config.max_actions, self.max_actions),
            (&mut config.max_job_bytes, self.max_job_bytes),
            (&mut config.max_import_bytes, self.max_import_bytes),
            (&mut config.queue_capacity, self.max_queued_jobs),
            (&mut config.max_retries, self.max_retries),
        ] {
            *field = value.unwrap_or(*field);
        }
        config.max_state_bytes = self.max_state_bytes.or(config.max_state_bytes);
        if let Some(seconds) = self.read_seconds {
            config.read_timeout = Duration::from_secs(seconds as u64);
        }
    }
}
