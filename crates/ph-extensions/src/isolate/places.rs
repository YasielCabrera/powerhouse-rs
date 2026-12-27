//! How many isolates work at once. The platform ends the requests of an object
//! that calls more than ten, so the others wait for their turn.
use crate::Result;
use anyhow::Context;
use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const RUNNING: usize = 8;
/// A subscription can last for days. The other places stay for the rest.
const STREAMING: usize = 4;
/// A step of a workflow can last for minutes. The calls of clients need the
/// rest.
pub(super) const PIECES: usize = 3;
/// The time until the turn of a package.
pub(super) const TURN: Duration = Duration::from_secs(30);

pub(super) struct Places {
    running: Arc<Semaphore>,
    streaming: Arc<Semaphore>,
    pieces: Arc<Semaphore>,
}
impl Places {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            running: Arc::new(Semaphore::new(RUNNING)),
            streaming: Arc::new(Semaphore::new(STREAMING)),
            pieces: Arc::new(Semaphore::new(PIECES)),
        })
    }
}

/// The calls that one isolate works on. Together they need one place.
pub(super) struct Usage {
    places: Arc<Places>,
    calls: Arc<Shared>,
    streams: Arc<Shared>,
}
#[derive(Default)]
struct Held {
    calls: usize,
    place: Option<OwnedSemaphorePermit>,
}
#[derive(Default)]
struct Shared {
    /// Only one call at a time waits for the place of all.
    turn: tokio::sync::Mutex<()>,
    held: Mutex<Held>,
}
impl Shared {
    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }
    async fn enter(self: &Arc<Self>, places: &Arc<Semaphore>) -> Result<Entered> {
        let _turn = self.turn.lock().await;
        if let Some(entered) = self.join() {
            return Ok(entered);
        }
        let place = places.clone().acquire_owned().await?;
        let mut held = self.held();
        held.calls += 1;
        held.place = Some(place);
        drop(held);
        Ok(Entered(self.clone()))
    }
    /// Use the place of the other calls.
    fn join(self: &Arc<Self>) -> Option<Entered> {
        let mut held = self.held();
        held.place.as_ref()?;
        held.calls += 1;
        Some(Entered(self.clone()))
    }
}
struct Entered(Arc<Shared>);
impl Drop for Entered {
    fn drop(&mut self) {
        let mut held = self.0.held();
        held.calls -= 1;
        if held.calls == 0 {
            held.place = None;
        }
    }
}
/// The place stays as long as this.
pub(super) struct Stay {
    _call: Entered,
    _stream: Option<Entered>,
}
impl Usage {
    pub fn new(places: Arc<Places>) -> Self {
        Self {
            places,
            calls: Default::default(),
            streams: Default::default(),
        }
    }
    /// For another isolate of the same export.
    pub fn beside(&self) -> Self {
        Self::new(self.places.clone())
    }
    /// Wait for the turn of a piece, however long that takes. A step of a
    /// workflow has time.
    pub async fn piece(&self) -> Result<OwnedSemaphorePermit> {
        Ok(self.places.pieces.clone().acquire_owned().await?)
    }
    /// The same for the place of a call or a subscription.
    pub async fn wait(&self, stream: bool) -> Result<Stay> {
        let stream = match stream {
            true => Some(self.streams.enter(&self.places.streaming).await?),
            false => None,
        };
        Ok(Stay {
            _stream: stream,
            _call: self.calls.enter(&self.places.running).await?,
        })
    }
    /// Wait for a place while somebody waits for the answer.
    pub async fn enter(&self, stream: bool) -> Result<Stay> {
        let entered = ph_rt::time::timeout(TURN, self.wait(stream)).await;
        entered.ok().with_context(|| {
            let seconds = TURN.as_secs();
            ph_api::Consequence(match stream {
                true => format!("{STREAMING} exports of packages have open subscriptions, and a server in an object has no place for another one"),
                false => format!("{RUNNING} exports of packages work already, and none ended in {seconds} seconds"),
            })
        })?
    }
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_isolate_has_one_place_for_all_of_its_calls() -> Result<()> {
        let places = Places::new();
        let usages: Vec<_> = (0..=RUNNING).map(|_| Usage::new(places.clone())).collect();
        let mut stays = vec![];
        for usage in &usages[..RUNNING] {
            stays.push(usage.enter(false).await?);
            stays.push(usage.enter(false).await?);
        }
        let mut waiting = Box::pin(usages[RUNNING].enter(false));
        assert!(futures::poll!(&mut waiting).is_pending());
        stays.remove(0);
        assert!(futures::poll!(&mut waiting).is_pending());
        stays.remove(0);
        assert!(futures::poll!(&mut waiting).is_ready());
        Ok(())
    }

    #[tokio::test]
    async fn subscriptions_leave_places_for_the_calls() -> Result<()> {
        let places = Places::new();
        let usages: Vec<_> = (0..RUNNING).map(|_| Usage::new(places.clone())).collect();
        let mut stays = vec![];
        for usage in &usages[..STREAMING] {
            stays.push(usage.enter(true).await?);
        }
        let mut next = Box::pin(usages[STREAMING].enter(true));
        assert!(futures::poll!(&mut next).is_pending());
        for usage in &usages[STREAMING..] {
            stays.push(usage.enter(false).await?);
        }
        Ok(())
    }
}
