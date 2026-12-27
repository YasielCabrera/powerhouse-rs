//! The accepted writes of a process that ended while others go on with the
//! same store.
use crate::{CREATED, JOB, Job, PROJECT, QUEUE, Reactor, jobs::Queue, refusal::is_passing};
use anyhow::Result;
use ph_rt::time::Instant;
use std::{collections::BTreeMap, time::Duration};

/// What waited at the last looks.
#[derive(Default)]
pub struct TakeOver {
    /// The first job of each queue and each result that nobody can read yet,
    /// since when.
    waiting: BTreeMap<(&'static str, String), (String, Instant)>,
    /// The last look. Without one, or after a long pause, another process
    /// looked after the writes, and it ended.
    last: Option<Instant>,
}
impl TakeOver {
    /// A write that did not move for this time belongs to nobody. If its
    /// process only works for longer, both do it, and one of them can store it.
    const PATIENCE: Duration = Duration::from_secs(3);
    const PAUSE: Duration = Duration::from_secs(5);
}

impl Reactor {
    /// Go on with the writes that no process works on any more. The result
    /// tells whether something still waits, so that the next look is soon.
    pub async fn take_over(&self, seen: &mut TakeOver) -> Result<bool> {
        let first = seen
            .last
            .is_none_or(|last| last.elapsed() > TakeOver::PAUSE);
        self.settle_held().await?;
        let mut waiting = BTreeMap::new();
        let mut left = vec![];
        let queues = self.entries(QUEUE).await?.into_iter().filter_map(|entry| {
            let queue: Queue = serde_json::from_value(entry.value).ok()?;
            Some((QUEUE, entry.key, queue.jobs.front()?.clone()))
        });
        let mut found: Vec<_> = queues.collect();
        if self.projections_enabled() {
            let results = self.entries(PROJECT).await?.into_iter();
            found.extend(results.map(|entry| (PROJECT, entry.key.clone(), entry.key)));
        }
        let created = self.entries(CREATED).await?.into_iter();
        found.extend(created.map(|entry| (CREATED, entry.key.clone(), entry.key)));
        for (kind, name, job) in found {
            let place = (kind, name);
            let mut since = Instant::now();
            let before = seen.waiting.get(&place).filter(|(id, _)| *id == job);
            if let Some((_, first)) = before {
                since = *first;
            }
            if first || since.elapsed() >= TakeOver::PATIENCE {
                since = Instant::now();
                left.push((kind, job.clone()));
            }
            waiting.insert(place, (job, since));
        }
        let waits = !waiting.is_empty();
        seen.waiting = waiting;
        seen.last = Some(Instant::now());
        for (kind, id) in left {
            if kind == QUEUE {
                if let Some(job) = self.record::<Job>(JOB, &id).await?.1 {
                    self.start(job.key());
                }
                continue;
            }
            if kind == CREATED {
                let guardians = self.guardians().clone();
                for guardian in guardians {
                    match guardian.adopt(&id).await {
                        Err(error) if is_passing(&error) => return Err(error),
                        Err(error) => tracing::error!(
                            document = id,
                            "the document stays hidden, because its owner could not be recorded: {error:#}"
                        ),
                        Ok(()) => {}
                    }
                }
                continue;
            }
            match self.project(&id).await {
                Err(error) if is_passing(&error) => return Err(error),
                Err(error) => tracing::error!(
                    job = id,
                    "a stored write cannot be published: {}",
                    ph_wire::reason(&error)
                ),
                Ok(()) => {}
            }
        }
        self.refresh_later().await;
        Ok(waits)
    }
}
