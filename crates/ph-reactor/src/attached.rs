//! What the maker of a new document adds to the job that links it to a parent.
//! A document and its place then get their owner in one commit.
//!
//! This only saves a commit. Nobody stores it with the job, so the maker looks
//! afterwards what the store has, and writes the rest itself.
use crate::{
    ACCOUNTS, DocumentKey, Entering, HEAD, QUEUE, Reactor, SLUG, VIEW,
    index::{CARD, NODE, part_of},
    links::{INCOMING, Incoming, incoming_key},
    scheduler::Scheduler,
};
use anyhow::Result;
use ph_store::Commit;
use serde::Deserialize;
use std::sync::Arc;

/// Changes that belong to the link of this document. Their guards count for the
/// whole commit. If one fails, the job runs again without them.
pub struct Attached {
    pub document: String,
    pub changes: Commit,
}

/// The job can use them until its maker no longer waits for it.
pub(crate) struct Waiting {
    scheduler: Arc<Scheduler>,
    job: String,
}
impl Drop for Waiting {
    fn drop(&mut self) {
        self.scheduler.take_attached(&self.job);
    }
}

impl Reactor {
    /// The requests for a new document ask for these records one after the other,
    /// and the store has none of most of them. So a store that is far away gives
    /// them all with one answer. `others` are the ones that the host asks for.
    pub async fn expect_new(
        &self,
        document: &DocumentKey,
        parent: Option<&DocumentKey>,
        others: &[(&str, &str)],
    ) -> Result<()> {
        let (id, name) = (document.document_id.as_str(), document.storage_key());
        let main = DocumentKey::main(id).storage_key();
        let mut names = vec![(HEAD, main), (crate::CREATED, id.to_owned())];
        let own = [HEAD, QUEUE, ACCOUNTS, SLUG, VIEW, CARD];
        names.extend(own.map(|namespace| (namespace, name.clone())));
        if let Some(parent) = parent {
            let drive = parent.storage_key();
            names.push((NODE, format!("{}:{id}", part_of(&drive))));
            let kinds = ["child", ph_drive::CHILD];
            names.extend(kinds.map(|kind| (INCOMING, incoming_key(parent, id, kind))));
            names.push((QUEUE, drive));
        }
        let names = names.iter().map(|(namespace, key)| (*namespace, &**key));
        let names: Vec<_> = names.chain(others.iter().copied()).collect();
        Ok(self.store().expect(&names, &[id]).await?)
    }
    pub(crate) fn attach(&self, job: &str, attached: Vec<Attached>) -> Option<Arc<Waiting>> {
        if attached.is_empty() {
            return None;
        }
        let scheduler = self.0.scheduler.clone();
        scheduler.attach(job, attached);
        let job = job.to_owned();
        Some(Arc::new(Waiting { scheduler, job }))
    }
    /// Add what belongs to the links that this commit of the job makes. A later
    /// attempt of the job gets nothing. Keep the result until the commit is done.
    pub(crate) fn add_attached(
        &self,
        job: &str,
        source: &DocumentKey,
        batch: &mut Commit,
    ) -> Vec<Entering> {
        let mut entered = vec![];
        for Attached { document, changes } in self.0.scheduler.take_attached(job) {
            let links = |(namespace, _, value): &(String, String, Option<serde_json::Value>)| {
                let link = value.as_ref().filter(|_| namespace == INCOMING);
                let link = link.and_then(|link| Incoming::deserialize(link).ok());
                link.is_some_and(|link| {
                    link.edge.is_some() && link.target == document && link.source == *source
                })
            };
            if !batch.changes.iter().any(links) {
                continue;
            }
            // The document can be on its way to another server.
            let Ok(entering) = self.enter([document]) else {
                continue;
            };
            entered.extend(entering);
            batch.guards.extend(changes.guards);
            batch.changes.extend(changes.changes);
        }
        entered
    }
}
