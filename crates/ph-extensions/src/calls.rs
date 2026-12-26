//! What the code of a package asks the server during a request, and the answers.
use crate::{PieceHost, RequestContext, Result, Value, json};
use anyhow::{Context, ensure};
use futures::{Stream, future::poll_fn, task::AtomicWaker};
use ph_sdk::{ChangeFeed, ChangeSearch, DocumentChange};
use std::{pin::Pin, sync::Mutex, task::Poll};
use tokio_stream::StreamMap;

/// What answers the service calls of one request.
#[derive(Clone, Copy, Default)]
pub(crate) struct Services<'a> {
    pub context: Option<&'a RequestContext>,
    pub caller: Option<&'a RequestContext>,
    pub write: bool,
    pub listeners: Option<&'a Listeners>,
    pub piece: Option<&'a dyn PieceHost>,
}

impl Services<'_> {
    /// Run a service call with the rights of the request that it belongs to.
    pub async fn serve(
        &self,
        package: Option<&str>,
        method: &str,
        args: &mut Value,
    ) -> Result<Value> {
        if method == "resource" && args["name"] == "webhooks" {
            args["input"]["owner"] = json!(package.context("unbound route owner")?);
        }
        if let Some(method) = method.strip_prefix("piece.") {
            let host = self.piece.context("no workflow step is active")?;
            return host.call(method, args.take()).await;
        }
        if let Some(method) = method.strip_prefix("access.") {
            let caller = self.caller.context(crate::access::NO_CALLER)?;
            return crate::access::service(caller, method, args, self.write).await;
        }
        let ctx = self.context.context("no caller is active")?;
        if method.starts_with("events.") {
            let feeds = self
                .listeners
                .context("a live document listener needs a subscription resolver")?;
            return feeds.update(ctx, method, args);
        }
        let value = crate::clients::service(ctx, &json!(method), args, self.write).await;
        let Some(host) = self.piece else {
            return value;
        };
        // An error can quote the document too.
        let found = value.as_ref().unwrap_or(&Value::Null);
        let documents = crate::clients::documents(ctx, args, found).await?;
        host.handed(documents).await?;
        value
    }
}

#[derive(Default)]
pub(crate) struct Listeners {
    feeds: Mutex<StreamMap<u64, ChangeFeed>>,
    waiting: AtomicWaker,
}
impl Listeners {
    fn update(&self, ctx: &RequestContext, method: &str, args: &Value) -> Result<Value> {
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
    pub async fn next(&self) -> Result<(u64, DocumentChange)> {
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
