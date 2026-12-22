//! A large file on a slow line needs any amount of time. So a transfer ends
//! when nothing moves for a while, never because it takes long.
use futures::{Stream, StreamExt};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

/// When something moved last.
#[derive(Clone)]
pub struct Progress(Arc<Mutex<Instant>>);
impl Default for Progress {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }
}
impl Progress {
    fn last(&self) -> Instant {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn moved(&self) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now();
    }
    /// Notice every block that somebody takes from this stream.
    pub fn follow<S: Stream>(&self, blocks: S) -> impl Stream<Item = S::Item> + use<S> {
        let progress = self.clone();
        blocks.inspect(move |_| progress.moved())
    }
    /// The result of the work, or nothing if there was no progress for `limit`.
    pub async fn watch<T>(&self, limit: Duration, work: impl Future<Output = T>) -> Option<T> {
        tokio::pin!(work);
        loop {
            let due = self.last() + limit;
            tokio::select! {
                biased;
                result = &mut work => return Some(result),
                _ = tokio::time::sleep_until(due) => {
                    if self.last() + limit <= Instant::now() {
                        return None;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn work_ends_when_nothing_moves() {
        let limit = Duration::from_secs(30);
        let progress = Progress::default();
        let step = |n: u64| async move {
            tokio::time::sleep(Duration::from_secs(20)).await;
            n
        };
        let blocks = futures::stream::iter(0..10).then(step);
        let blocks = progress.follow(blocks).collect::<Vec<_>>();
        assert_eq!(progress.watch(limit, blocks).await.unwrap().len(), 10);
        let started = Instant::now();
        let stuck = futures::future::pending::<()>();
        assert!(progress.watch(limit, stuck).await.is_none());
        assert_eq!(started.elapsed(), limit);
    }
}
