//! One document or page is loaded at a time on a host with little memory. Nobody
//! knows its size before that.
use crate::Reactor;
use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// How long one load can hold up the others. The work of a client that stopped
/// to read can stand still.
const TURN: Duration = Duration::from_secs(10);

/// The place for one load, and the number of the loads that had it.
struct Place(Arc<Semaphore>, u64);
impl Default for Place {
    fn default() -> Self {
        Self(Arc::new(Semaphore::new(1)), 0)
    }
}

#[derive(Default)]
pub(crate) struct Loads(Mutex<Place>);
impl Loads {
    fn place(&self) -> MutexGuard<'_, Place> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    async fn next(&self) -> OwnedSemaphorePermit {
        loop {
            let (place, seen) = {
                let place = self.place();
                (place.0.clone(), place.1)
            };
            let turn = place.clone().acquire_owned();
            let turn = ph_rt::time::timeout(TURN, turn).await;
            let mut now = self.place();
            if !Arc::ptr_eq(&now.0, &place) {
                continue;
            }
            match turn {
                Ok(Ok(turn)) => {
                    now.1 += 1;
                    return turn;
                }
                // The load that has the place stands still, so it loses it.
                _ if now.1 == seen => *now = Place::default(),
                _ => {}
            }
        }
    }
}

impl Reactor {
    /// The turn to load a document or a page, with [`Config::page_weight`]. Hold
    /// it until the value is complete. It must never wait for a package, which
    /// can ask this server again.
    ///
    /// [`Config::page_weight`]: crate::Config::page_weight
    pub async fn turn(&self) -> Option<OwnedSemaphorePermit> {
        self.config().page_weight?;
        Some(self.0.loads.next().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{
        FutureExt,
        future::{join_all, select},
    };
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    #[tokio::test(start_paused = true)]
    async fn a_long_queue_loads_one_after_the_other() {
        let (loads, running) = (Loads::default(), AtomicUsize::new(0));
        join_all((0..100).map(|_| async {
            let _turn = loads.next().await;
            assert_eq!(running.fetch_add(1, SeqCst), 0);
            ph_rt::time::sleep(Duration::from_secs(1)).await;
            running.fetch_sub(1, SeqCst);
        }))
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_load_that_stands_still_loses_its_place_to_one_other() {
        let loads = Loads::default();
        let stands = loads.next().await;
        let (one, two) = (Box::pin(loads.next()), Box::pin(loads.next()));
        let (_turn, other) = select(one, two).await.factor_first();
        assert!(other.now_or_never().is_none());
        // Its end makes no second place.
        drop(stands);
        assert!(loads.next().now_or_never().is_none());
    }
}
