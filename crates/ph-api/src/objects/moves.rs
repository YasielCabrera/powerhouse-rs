//! What requests see of a drive that moves to another object. The host in front
//! carries the documents over, and tells this one how far it is.
use super::{ELSEWHERE, Lost, Objects};
use crate::Host;
use anyhow::{Context, Result};
use axum::http::StatusCode;
use ph_reactor::DocumentKey;
use ph_rt::time::{Instant, sleep};
use ph_wire::Fault;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, PoisonError, RwLock},
    time::Duration,
};

/// The documents of a drive that moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Moving {
    /// They are here, and take no write.
    Leaving,
    /// Requests that run can still read them. A new one has to come again.
    Closing,
    /// No object answers for them for a moment. A request has to come again.
    Between,
    /// They are in another object, and their rows here go.
    Gone,
}
#[derive(Clone, Default)]
pub(crate) struct Movers {
    documents: Arc<RwLock<BTreeMap<String, Moving>>>,
    changes: ph_rt::duty::Changes,
}
impl Movers {
    pub fn of(&self, id: &str) -> Option<Moving> {
        let documents = self.documents.read();
        let documents = documents.unwrap_or_else(PoisonError::into_inner);
        documents.get(id).copied()
    }
    /// Whether nobody may see the document here.
    pub fn hides(&self, id: &str) -> bool {
        matches!(self.of(id), Some(Moving::Between | Moving::Gone))
    }
}

/// While somebody has it, the request counts as running.
#[derive(Clone)]
pub struct Visit(#[allow(dead_code, reason = "its clones are counted")] Arc<()>);
/// The requests that run. Each group began before the next one.
pub(super) struct Running(Mutex<Vec<Arc<()>>>);
impl Default for Running {
    fn default() -> Self {
        Self(Mutex::new(vec![Arc::default()]))
    }
}
impl Running {
    fn groups(&self) -> std::sync::MutexGuard<'_, Vec<Arc<()>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub fn enter(&self) -> Visit {
        Visit(self.groups().last().cloned().unwrap_or_default())
    }
    /// Wait until every request ended that began before this call. False if
    /// one takes longer.
    async fn drain(&self, limit: Duration) -> bool {
        self.groups().push(Arc::default());
        let began = Instant::now();
        loop {
            {
                let mut groups = self.groups();
                let last = groups.pop();
                groups.retain(|group| Arc::strong_count(group) > 1);
                let done = groups.is_empty();
                groups.extend(last);
                if done {
                    return true;
                }
            }
            if began.elapsed() > limit {
                return false;
            }
            sleep(Duration::from_millis(10)).await;
        }
    }
}

pub(crate) const MOVING: Lost = Lost {
    status: StatusCode::SERVICE_UNAVAILABLE,
    code: "DRIVE_MOVING",
    message: "The drive of this request moves to another object of this server. Nothing was stored. Send the same request again in a few seconds.",
};

impl Host {
    /// Say how far the documents are, or `None` for documents that are here.
    /// Subscriptions to documents that left end.
    pub fn set_moving(&self, ids: &BTreeSet<String>, moving: Option<Moving>) {
        let movers = &self.permissions.5.movers;
        {
            let documents = movers.documents.write();
            let mut documents = documents.unwrap_or_else(PoisonError::into_inner);
            for id in ids {
                match moving {
                    Some(moving) => documents.insert(id.clone(), moving),
                    None => documents.remove(id),
                };
            }
        }
        self.permissions.moved();
        movers.changes.tell();
        // The WebSockets of the drive close.
        self.recheck.tell();
    }
    /// Wait for the requests that began before this call.
    pub async fn drain_requests(&self, limit: Duration) -> Result<bool> {
        let objects = self.objects.as_ref().context("this is one object")?;
        Ok(objects.running.drain(limit).await)
    }
    /// The names of documents that go are not reserved here any more, also if
    /// somebody made them a moment ago.
    pub async fn free_names(&self, ids: &BTreeSet<String>) -> Result<()> {
        let objects = self.objects.as_ref().context("this is one object")?;
        let names: Vec<_> = objects.coming().keys().cloned().collect();
        for name in names {
            let key = DocumentKey::main(&name);
            let key = match self.reactor.resolve(&key).await {
                // A peer has the ID of a new document as a slug.
                Err(error) if Fault::AMBIGUOUS_IDENTIFIER.caused(&error) => key,
                key => key?,
            };
            if ids.contains(&key.document_id) {
                objects.coming().remove(&name);
            }
        }
        Ok(())
    }
    /// Refuse a request about a document whose drive moves now.
    pub async fn settled(&self, id_or_slug: &str) -> Result<()> {
        if self.objects.is_none() || ph_wire::validate_name(id_or_slug).is_err() {
            return Ok(());
        }
        let key = self.reactor.resolve(&DocumentKey::main(id_or_slug)).await?;
        let moving = self.permissions.5.movers.of(&key.document_id);
        anyhow::ensure!(
            !matches!(moving, Some(Moving::Closing | Moving::Between)),
            Fault::DRIVE_MOVING.because(MOVING.message)
        );
        Ok(())
    }
    /// Why a push for this channel cannot run here.
    pub(crate) async fn lacks_channel(&self, id: &str) -> Result<Option<Lost>> {
        Ok(match self.sync.served_drive(id).await? {
            None => Some(ELSEWHERE),
            Some(drive) => match self.permissions.5.movers.of(&drive) {
                None => None,
                Some(Moving::Gone) => Some(ELSEWHERE),
                Some(_) => Some(MOVING),
            },
        })
    }
    /// Ends when one of these documents or the drive of a connection left.
    pub(crate) async fn departure(&self, ids: BTreeSet<String>) {
        let movers = &self.permissions.5.movers;
        let mut changes = movers.changes.listen();
        while !ids.iter().any(|id| movers.hides(id)) {
            if changes.changed().await.is_err() {
                return std::future::pending().await;
            }
        }
    }
    /// Whether the client connected to a drive that is not here any more.
    pub(crate) fn left(&self, headers: &crate::Headers) -> bool {
        let drive = headers.get("drive-id");
        drive.is_some_and(|drive| self.permissions.5.movers.hides(drive))
    }
}
impl Objects {
    /// The request of a client begins.
    pub(crate) fn enter(&self) -> Visit {
        self.running.enter()
    }
}
