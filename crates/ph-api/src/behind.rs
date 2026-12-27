//! The processors that have not seen the last changes yet.
use futures::future::BoxFuture;
use ph_rt::time::{Instant, timeout};
use std::{
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};
use tokio::sync::Mutex;

/// A processor with much work left, or with work that fails.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lagging {
    pub processor: String,
    /// How many entries of the log it has not seen.
    pub entries: u64,
    pub failing: bool,
}
type Look = dyn Fn() -> BoxFuture<'static, Vec<Lagging>> + Send + Sync;

/// Who can tell this. The processors are not a part of the API, so the server
/// that has them sets it once.
#[derive(Clone, Default)]
pub struct Behind(Arc<Inner>);
#[derive(Default)]
struct Inner {
    look: OnceLock<Weak<Look>>,
    last: Mutex<Option<(Instant, Option<Vec<Lagging>>)>>,
}
/// The server keeps this as long as it has the processors. The API does not,
/// because processors can hold the API.
#[must_use]
pub struct Looking(#[expect(dead_code, reason = "it only has to live")] Arc<Look>);

impl Behind {
    /// Everybody can ask for `/ready`, and each look reads the store.
    const FRESH: Duration = Duration::from_secs(2);
    const ANSWER: Duration = Duration::from_secs(2);

    /// The first call counts.
    pub fn ask(
        &self,
        look: impl Fn() -> BoxFuture<'static, Vec<Lagging>> + Send + Sync + 'static,
    ) -> Looking {
        let look: Arc<Look> = Arc::new(look);
        let _ = self.0.look.set(Arc::downgrade(&look));
        Looking(look)
    }
    /// The answer of the last seconds. `None` if the store did not tell in time.
    pub async fn list(&self) -> Option<Vec<Lagging>> {
        let Some(look) = self.0.look.get().and_then(Weak::upgrade) else {
            return Some(vec![]);
        };
        let mut last = self.0.last.lock().await;
        match &*last {
            Some((at, found)) if at.elapsed() < Self::FRESH => found.clone(),
            _ => {
                let found = timeout(Self::ANSWER, look()).await.ok();
                *last = Some((Instant::now(), found.clone()));
                found
            }
        }
    }
}
