//! What the code of a package asks the server during a request, and the answers.
use crate::{PieceHost, RequestContext, Result, Value, clients::pieces::ReactorError, json};
use anyhow::{Context, ensure};
use futures::{Stream, StreamExt, future::poll_fn, stream::BoxStream, task::AtomicWaker};
use ph_sdk::{ChangeSearch, DocumentChange, Event};
use std::{
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::Poll,
};
use tokio_stream::StreamMap;

/// The requests that run for the caller in their context.
const CALLER_METHODS: [&str; 8] = [
    "resolve",
    "subscribe",
    "live",
    "next",
    "notify",
    "http",
    "webhook",
    "webhookPolicy",
];
/// Whether this request runs for a caller, who also reads its errors.
pub(crate) fn has_caller(request: &Value) -> bool {
    CALLER_METHODS.contains(&request["method"].as_str().unwrap_or_default())
}

/// What answers the service calls of one request.
#[derive(Clone, Copy, Default)]
pub struct Services<'a> {
    pub(crate) context: Option<&'a RequestContext>,
    pub(crate) caller: Option<&'a RequestContext>,
    write: bool,
    listeners: Option<&'a Listeners>,
    piece: Option<&'a dyn PieceHost>,
    /// The request runs a workflow piece.
    of_piece: bool,
}

impl<'a> Services<'a> {
    /// Setup, lifecycle hooks and processors run for nobody. They learn the
    /// settings of the host, but they get no answer about a caller.
    pub fn new(request: &Value, context: Option<&'a RequestContext>, write: bool) -> Self {
        Self {
            context,
            caller: context.filter(|_| has_caller(request)),
            write,
            of_piece: request["method"] == "piece",
            ..Default::default()
        }
    }
    pub(crate) fn step(mut self, piece: Option<&'a dyn PieceHost>) -> Self {
        self.piece = piece;
        self
    }
    /// For the resolver of a subscription, which can wait for documents.
    pub fn listeners(mut self, listeners: Option<&'a Listeners>) -> Self {
        self.listeners = listeners;
        self
    }
    /// The settings of the host, and what the caller may do.
    pub fn access(&self) -> Result<Value> {
        let Some(ctx) = self.context else {
            return Ok(Value::Null);
        };
        let caller = self.caller.map(RequestContext::caller_access).transpose()?;
        Ok(json!({"settings":ctx.access_settings()?,"caller":caller}))
    }
    /// The error of a call whose answer is too large, if a plain one would let
    /// a workflow step write again.
    pub(crate) fn oversized(
        &self,
        method: &str,
        args: &Value,
        answer: &Result<Value>,
    ) -> Option<ReactorError> {
        let answer = answer.as_ref().ok().filter(|_| self.of_piece)?;
        crate::clients::pieces::oversized(method, args, answer)
    }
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
        let value = match self.of_piece {
            true => crate::clients::pieces::service(ctx, method, args, self.write).await,
            false => crate::clients::service(ctx, &json!(method), args, self.write).await,
        };
        let Some(host) = self.piece else {
            return value;
        };
        // An error can quote the document too.
        let found = value.as_ref().unwrap_or(&Value::Null);
        let noted = match crate::clients::documents(ctx, args, found).await {
            Ok(documents) => host.handed(documents).await,
            Err(error) => Err(error),
        };
        match noted {
            Ok(()) => value,
            Err(error) if self.of_piece => {
                Err(crate::clients::pieces::unnoted(method, args, &value, error))
            }
            Err(error) => Err(error),
        }
    }
}

/// An event for a listener, and what the listener wants to know about it.
type Heard = (Arc<(RequestContext, ChangeSearch)>, Result<Event>);

/// The changes of documents that one open subscription waits for.
///
/// The store is read for one of them at a time, and [`Self::next`] returns after
/// that read. A listener in the middle of a read would keep a connection to the
/// store while the package works on the change of another one, and that work can
/// wait for the connection.
#[derive(Default)]
pub struct Listeners {
    feeds: Mutex<StreamMap<u64, BoxStream<'static, Heard>>>,
    waiting: AtomicWaker,
}
impl Listeners {
    fn feeds(&self) -> MutexGuard<'_, StreamMap<u64, BoxStream<'static, Heard>>> {
        self.feeds.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn update(&self, ctx: &RequestContext, method: &str, args: &Value) -> Result<Value> {
        let id = args["listener"].as_u64().context("invalid listener")?;
        let mut feeds = self.feeds();
        if method == "events.close" {
            feeds.remove(&id);
        } else {
            ensure!(method == "events.open", "unknown event method");
            ensure!(
                feeds.len() < 32 && !feeds.contains_key(&id),
                "invalid subscription or listener limit exceeded"
            );
            let search = ChangeSearch::from_filters(&args["search"], &args["view"])?;
            let events = ctx.change_events()?;
            let search = Arc::new((ctx.clone(), search));
            let events = events.map(move |event| (search.clone(), event));
            feeds.insert(id, events.boxed());
        }
        drop(feeds);
        self.waiting.wake();
        Ok(Value::Null)
    }
    /// The next change, with the number that the code gave its listener.
    pub async fn next(&self) -> Result<(u64, DocumentChange)> {
        loop {
            let heard = poll_fn(|cx| {
                self.waiting.register(cx.waker());
                let mut feeds = self.feeds();
                if feeds.is_empty() {
                    return Poll::Pending;
                }
                Pin::new(&mut *feeds).poll_next(cx)
            });
            let (id, (search, event)) = heard.await.context("document feed closed")?;
            let (ctx, search) = &*search;
            let change = ctx.change(search, event?).await?;
            // The code can have closed its listener meanwhile.
            if let Some(change) = change.filter(|_| self.feeds().contains_key(&id)) {
                return Ok((id, change));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_api::{Host, Identity};
    use ph_sdk::{Action, Reactor};
    use ph_store::Store;
    use std::time::Duration;

    #[tokio::test]
    async fn the_other_listeners_keep_no_connection_after_a_change() -> Result<()> {
        // It has one connection.
        let store = Arc::new(ph_store_sqlite::SqliteStore::memory().await?);
        let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
        let reactor = reactor.build()?;
        let doc = reactor.create(ph_examples::SPRINT, Default::default());
        let key = doc.await?.document().await?.key();
        let ctx = Host::open(reactor.clone()).request(Identity::default());
        let listeners = Listeners::default();
        for listener in 0..8 {
            listeners.update(&ctx, "events.open", &json!({"listener":listener}))?;
        }
        for goal in ["one", "two", "three"] {
            let edit = Action::new("SET_GOAL", json!({"goal":goal}));
            reactor.execute(&key, vec![edit]).await?.ensure_applied()?;
            for _ in 0..8 {
                listeners.next().await?;
                // This is the work of the package.
                let read = store.get("test", "a");
                let read = tokio::time::timeout(Duration::from_secs(10), read).await;
                read.context("a listener keeps the connection")??;
            }
        }
        Ok(())
    }
}
