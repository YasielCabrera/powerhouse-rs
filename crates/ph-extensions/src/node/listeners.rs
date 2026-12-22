//! Each GraphQL subscription has its own listener set, including when two
//! clients use different streams on the same plugin worker. Never dispatch
//! callbacks under another caller's identity.
use super::*;
use futures::{Stream, future::poll_fn, task::AtomicWaker};
use ph_sdk::{ChangeFeed, ChangeSearch, DocumentChange};
use std::{pin::Pin, sync::Mutex, task::Poll};
use tokio_stream::StreamMap;

#[derive(Default)]
pub(crate) struct Listeners {
    feeds: Mutex<StreamMap<u64, ChangeFeed>>,
    waiting: AtomicWaker,
}
impl Listeners {
    pub(super) fn update(&self, ctx: &RequestContext, method: &str, args: &Value) -> Result<Value> {
        let id = args["listener"].as_u64().context("invalid listener")?;
        let mut feeds = self
            .feeds
            .lock()
            .map_err(|_| anyhow::anyhow!("listener closed"))?;
        if method == "events.close" {
            feeds.remove(&id);
        } else {
            ensure!(method == "events.open", "unknown event method");
            ensure!(
                feeds.len() < 32 && !feeds.contains_key(&id),
                "invalid subscription or listener limit exceeded"
            );
            let search = ChangeSearch::from_filters(&args["search"], &args["view"])?;
            feeds.insert(id, ctx.changes(search)?);
        }
        drop(feeds);
        self.waiting.wake();
        Ok(Value::Null)
    }
    async fn next(&self) -> Result<(u64, DocumentChange)> {
        poll_fn(|cx| {
            self.waiting.register(cx.waker());
            let mut feeds = self.feeds.lock().unwrap_or_else(|e| e.into_inner());
            if feeds.is_empty() {
                return Poll::Pending;
            }
            match Pin::new(&mut *feeds).poll_next(cx) {
                Poll::Ready(Some((id, event))) => Poll::Ready(event.map(|e| (id, e))),
                Poll::Ready(None) => Poll::Ready(Err(anyhow::anyhow!("document feed closed"))),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
    }
}

impl super::Node {
    pub(crate) async fn subscribe(
        &self,
        request: Value,
        ctx: &RequestContext,
        feeds: &Listeners,
    ) -> Result<()> {
        let connection = self.connection().await?;
        tokio::time::timeout(
            self.0.options.timeout,
            connection.exchange_in(
                request,
                Scope {
                    context: Some(ctx),
                    listeners: Some(feeds),
                    ..Default::default()
                },
            ),
        )
        .await
        .context("subscription setup deadline exceeded")??;
        Ok(())
    }
    /// Drive notifications alongside the package's pending AsyncIterator.
    /// Keep this future alive across yields so a racing iterator result cannot
    /// consume or cancel another callback. Callback errors end the stream.
    pub(crate) async fn forward_changes(
        &self,
        ctx: &RequestContext,
        stream: u64,
        feeds: &Listeners,
    ) -> Result<()> {
        let connection = self.connection().await?;
        loop {
            let (listener, change) = feeds.next().await?;
            ctx.valid()?;
            let request = json!({"method":"notify","listener":listener,"stream":stream,"event":change.as_ph_event()});
            tokio::time::timeout(
                self.0.options.timeout,
                connection.exchange_in(
                    request,
                    Scope {
                        context: Some(ctx),
                        listeners: Some(feeds),
                        ..Default::default()
                    },
                ),
            )
            .await
            .context("document listener deadline exceeded")??;
        }
    }
}
