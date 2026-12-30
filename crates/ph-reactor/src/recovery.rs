//! The accepted writes that wait in the store: after a start, after an outage
//! and before the end of a host. They can be many, so the work goes in pages.
use crate::{
    DocumentKey, JOB, Job, PROJECT, QUEUE, Reactor,
    jobs::{Queue, Waits},
    refusal, wait,
};
use anyhow::Result;
use ph_store::Entry;
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeSet;

/// How far a run of the waiting jobs came.
#[derive(Default)]
pub(crate) struct Recovery {
    stage: Stage,
    /// The last queue or job of the last page.
    after: Option<String>,
    /// The queues of this round, with their revisions.
    round: Vec<(String, u64)>,
    /// The jobs that ended in this round, and before it.
    progress: usize,
    count: usize,
    /// The rounds in a row that ended no job.
    idle: usize,
    /// The documents whose next job waits for another attempt.
    waiting: Vec<DocumentKey>,
    /// The queues with a job that cannot run.
    blocked: BTreeSet<String>,
    /// The host ends, so nobody runs later what waits for a job of this process.
    ends: bool,
}
#[derive(Default, PartialEq)]
enum Stage {
    #[default]
    Jobs,
    /// Publications that a crash separated from their commits.
    Views,
    Done,
}

/// The run of the waiting jobs that a start or an outage asked for.
#[derive(Default)]
pub(crate) enum Waiting {
    /// Nobody looked yet.
    #[default]
    Unknown,
    Some(Box<Recovery>),
    None,
}

/// More queues than this wait for a pass after the start.
pub(crate) const AT_START: u32 = 32;
const PAGE: u32 = 256;
const IDLE_ROUNDS: usize = 8;

impl Reactor {
    /// Run all unfinished jobs in dependency order, including pending
    /// projections from a crash between commit and publication. Jobs that wait
    /// for another attempt go on in the background, and so do the documents
    /// that wait for a changed group, for a job that runs already, or for a
    /// place among the large jobs.
    ///
    /// With a shared store, the work can belong to another process that runs
    /// now. Then [`Reactor::take_over`] does this for a process that ended.
    pub async fn recover(&self) -> Result<usize> {
        if self.shares() {
            self.verify_profile().await?;
            return Ok(0);
        }
        let mut recovery = Recovery::default();
        while !self.recover_page(&mut recovery, PAGE, &|| false).await? {}
        Ok(self.recovered(recovery).await)
    }
    async fn recovered(&self, recovery: Recovery) -> usize {
        self.refresh_later().await;
        for key in recovery.waiting {
            self.start(key);
        }
        for key in self.0.scheduler.unsure_documents() {
            self.start(key);
        }
        recovery.count
    }
    /// Like [`Reactor::recover`] for the start of a host, which must not wait
    /// for the jobs of many documents. It leaves them to
    /// [`Reactor::recover_rest`]. A second call does nothing.
    pub async fn recover_at_start(&self) -> Result<()> {
        let mut waiting = self.0.recovery.lock().await;
        if !matches!(*waiting, Waiting::Unknown) {
            return Ok(());
        }
        self.begin_carefully().await?;
        self.verify_profile().await?;
        let queues = self.store().scan(QUEUE, "", None, AT_START).await?;
        let few = queues.len() < AT_START as usize && !*self.0.unheld.lock().await;
        *waiting = if self.shares() {
            Waiting::None
        } else if few {
            self.recover().await?;
            Waiting::None
        } else {
            tracing::info!("the start leaves the accepted writes of many documents for later");
            Waiting::Some(Box::default())
        };
        Ok(())
    }
    /// Run the waiting jobs of about this many documents, if a start or an
    /// outage left any. It also ends between two documents when `stopped` says
    /// so. False if there can be more.
    pub async fn recover_rest(
        &self,
        documents: u32,
        stopped: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<bool> {
        self.settle_held().await?;
        let mut waiting = self.0.recovery.lock().await;
        let Waiting::Some(recovery) = &mut *waiting else {
            return Ok(true);
        };
        if !self.recover_page(recovery, documents, stopped).await? {
            return Ok(false);
        }
        if let Waiting::Some(recovery) = std::mem::replace(&mut *waiting, Waiting::None) {
            self.recovered(*recovery).await;
        }
        Ok(true)
    }
    /// After an outage of the store, [`Reactor::recover_rest`] looks at all
    /// queues again.
    pub async fn recover_later(&self) {
        if !self.shares() {
            *self.0.recovery.lock().await = Waiting::Some(Box::default());
        }
    }
    /// Run what can run now, and then no more. Jobs that wait for another
    /// attempt stay in the store for the next start.
    pub async fn finish(&self) -> Result<usize> {
        let writable = || self.store().writable();
        self.0.scheduler.direct_ended(writable).await;
        if self.shares() {
            // The others go on with the rest.
            while self.is_working() && writable() {
                wait(10).await;
            }
            self.pause_queue();
            // One can have begun meanwhile. The store needs the right to write
            // until its commit.
            self.0.scheduler.direct_ended(writable).await;
            return Ok(0);
        }
        let mut recovery = Recovery {
            ends: true,
            ..Recovery::default()
        };
        while !self.recover_page(&mut recovery, PAGE, &|| false).await? {}
        self.pause_queue();
        // One can have begun meanwhile.
        self.0.scheduler.direct_ended(writable).await;
        Ok(recovery.count)
    }
    /// A document whose job cannot run keeps its queue, and the others go on.
    /// After an error the next call goes on with the same document. True at the
    /// end.
    async fn recover_page(
        &self,
        at: &mut Recovery,
        limit: u32,
        stopped: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<bool> {
        self.begin_carefully().await?;
        self.verify_profile().await?;
        self.settle_held().await?;
        match at.stage {
            Stage::Jobs if self.queue_paused() => {
                at.stage = Stage::Views;
                at.after = None;
            }
            Stage::Jobs => {
                let after = at.after.as_deref();
                let page = self.store().scan(QUEUE, "", after, limit).await?;
                let last = page.len() < limit as usize;
                for entry in page {
                    if stopped() {
                        return Ok(false);
                    }
                    self.recover_queue(at, &entry).await?;
                    at.round.push((entry.key.clone(), entry.revision));
                    at.after = Some(entry.key);
                }
                if last {
                    self.end_round(at).await?;
                }
            }
            Stage::Views if !self.projections_enabled() => at.stage = Stage::Done,
            Stage::Views => {
                let after = at.after.as_deref();
                let page = self.store().scan(PROJECT, "", after, limit).await?;
                let last = page.len() < limit as usize;
                for entry in page {
                    if stopped() {
                        return Ok(false);
                    }
                    if !self.projections_enabled() {
                        break;
                    }
                    self.publish_unfinished(&entry.key).await?;
                    at.after = Some(entry.key);
                }
                if last {
                    at.stage = Stage::Done;
                }
            }
            Stage::Done => {}
        }
        Ok(at.stage == Stage::Done)
    }
    async fn recover_queue(&self, at: &mut Recovery, entry: &Entry) -> Result<()> {
        if at.blocked.contains(&entry.key) || self.queue_paused() {
            return Ok(());
        }
        match self.run_first(entry, at.ends).await {
            Ok((ended, later)) => {
                at.progress += ended;
                at.waiting.extend(later);
            }
            Err(error) if refusal::is_passing(&error) => return Err(error),
            Err(error) => {
                report_blocked(entry, &ph_wire::reason(&error));
                at.blocked.insert(entry.key.clone());
            }
        }
        Ok(())
    }
    /// Jobs can depend on those of a later queue, so rounds follow each other
    /// until one of them ends no job.
    async fn end_round(&self, at: &mut Recovery) -> Result<()> {
        let mut last = at.round.is_empty() || at.progress == 0 && !at.waiting.is_empty();
        if !last && at.progress == 0 && !self.queue_paused() {
            // A competing host or a newly woken successor may have
            // won every turn while we were reading the queue heads.
            let after = self.entries(QUEUE).await?;
            let place = |e: &Entry| (e.key.clone(), e.revision);
            if after.iter().map(place).eq(at.round.iter().cloned()) {
                for entry in after.iter().filter(|e| !at.blocked.contains(&e.key)) {
                    report_blocked(entry, "it waits for another job that cannot be finished");
                }
                last = true;
            }
        }
        // New writes can change the queues all the time. Each of them runs its
        // own queue, so this need not wait for a round without them.
        at.idle = if at.progress == 0 { at.idle + 1 } else { 0 };
        last |= at.idle == IDLE_ROUNDS;
        at.count += std::mem::take(&mut at.progress);
        at.after = None;
        at.round.clear();
        if last {
            at.stage = Stage::Views;
        } else {
            at.waiting.clear();
        }
        Ok(())
    }
    /// Run the queue of one document. The result names the document if its next
    /// job waits for a retry, or for another job unless the host `ends`.
    async fn run_first(&self, entry: &Entry, ends: bool) -> Result<(usize, Option<DocumentKey>)> {
        let queue = Queue::deserialize(&entry.value)?;
        let Some(first) = queue.jobs.front() else {
            return Ok((0, None));
        };
        let Some(job) = self.record::<Job>(JOB, first).await?.1 else {
            return Ok((0, None));
        };
        // Nothing else must wait for a retry of this document, for the computer
        // of its model, or for a long job of a document that runs already.
        let waits = match ends {
            true => Waits::Jobs,
            false => Waits::Nothing,
        };
        let (ended, delay) = self.run_ready(&job.key(), waits).await?;
        Ok((ended, delay.map(|_| job.key())))
    }
    pub(crate) async fn publish_unfinished(&self, id: &str) -> Result<()> {
        let error = match self.project(id).await {
            Ok(()) => return Ok(()),
            Err(error) if refusal::is_passing(&error) => return Err(error),
            Err(error) => error,
        };
        // Its document stays as it was for readers. The others go on.
        let document = match self.record::<Value>(JOB, id).await? {
            (_, Some(job)) => job["documentId"].as_str().map(str::to_owned),
            _ => None,
        };
        tracing::error!(
            job = id,
            document,
            "a stored write cannot be published: {}",
            ph_wire::reason(&error)
        );
        Ok(())
    }
}

/// Tell the operator which document takes no more writes, and why.
fn report_blocked(queue: &Entry, reason: &str) {
    let document = DocumentKey::from_storage_key(&queue.key).map(|key| key.document_id);
    tracing::error!(
        document = document.as_deref().unwrap_or(&queue.key),
        job = queue.value["jobs"][0].as_str(),
        "an accepted write cannot be finished, and the later ones of its document wait: {reason}"
    );
}
