//! Requests that wait for a run, such as a synchronous webhook.
use crate::{Engine, Result, Run};
use std::{sync::Arc, time::Duration};
use tokio::sync::broadcast::{self, Receiver, error::RecvError};

/// Tells which runs changed. A waiting request then reads only its own one.
#[derive(Clone)]
pub(crate) struct States {
    news: broadcast::Sender<Arc<str>>,
    /// See [`crate::Builder::on_wait`].
    pub on_wait: Option<Arc<dyn Fn() + Send + Sync>>,
}
impl Default for States {
    fn default() -> Self {
        Self {
            news: broadcast::Sender::new(256),
            on_wait: None,
        }
    }
}
impl States {
    /// Call this after each commit that changes the state of a run.
    pub fn tell(&self, run: &str) {
        if self.news.receiver_count() > 0 {
            let _ = self.news.send(run.into());
        }
    }
}
/// Ends when this run changed, or when it can have changed.
async fn changed(news: &mut Receiver<Arc<str>>, id: &str) {
    loop {
        match news.recv().await {
            Ok(run) if &*run != id => {}
            Ok(_) | Err(RecvError::Lagged(_)) => return,
            // The engine has the sender, so this cannot happen.
            Err(RecvError::Closed) => std::future::pending().await,
        }
    }
}

/// The time between two looks at a run that nobody told about. Something else
/// than the engine can delete it.
const LOOK: Duration = Duration::from_secs(1);
/// The same if another server can execute the run. The pause grows up to this.
const SHARED_LOOK: Duration = Duration::from_millis(100);

impl Engine {
    /// Follow a run until `done` holds or `limit` ends, and then give its
    /// current state as an error. The scheduler executes the run, so it goes on
    /// whatever happens to the caller. The answer does not have the steps.
    pub(crate) async fn watch(
        &self,
        id: &str,
        limit: impl Future<Output = ()>,
        done: impl Fn(&Run) -> bool,
    ) -> Result<std::result::Result<Run, Run>> {
        tokio::pin!(limit);
        // It must hear of a change after the first look.
        let mut news = self.states.news.subscribe();
        let shared = self.store.shared().is_some();
        let mut pause = if shared {
            Duration::from_millis(5)
        } else {
            LOOK
        };
        let mut wake = self.states.on_wait.as_ref();
        loop {
            let run = self.state(id).await?;
            if done(&run) {
                return Ok(Ok(run));
            }
            if let Some(wake) = wake.take() {
                wake();
            }
            tokio::select! {
                () = &mut limit => return Ok(Err(self.state(id).await?)),
                () = changed(&mut news, id) => {}
                () = ph_rt::time::sleep(pause) => {
                    if shared {
                        pause = (pause * 2).min(SHARED_LOOK);
                    }
                }
            }
        }
    }
}
