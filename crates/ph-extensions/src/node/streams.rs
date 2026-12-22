//! The subscriptions of a package share its process. Each one has its own
//! number, caller and listener set. Never dispatch callbacks under another
//! caller's identity.
use super::*;
use futures::{Stream, future::poll_fn, task::AtomicWaker};
use ph_api::Events;
use ph_sdk::{ChangeFeed, ChangeSearch, DocumentChange};
use std::{
    pin::Pin,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::Poll,
};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot, watch};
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

/// How many events the client asked for, and how many it has got.
#[derive(Default)]
struct Demand {
    asked: u64,
    sent: u64,
}
impl Demand {
    fn waits(&self) -> bool {
        self.asked > self.sent
    }
}

/// One open subscription. It ends with the process that it started in.
struct Subscription {
    node: super::Node,
    connection: Arc<Connection>,
    ctx: RequestContext,
    id: u64,
    feeds: Listeners,
    demand: Arc<watch::Sender<Demand>>,
}
impl Subscription {
    async fn ask(&self, mut request: Value) -> Result<Value> {
        request["stream"] = json!(self.id);
        let scope = Scope {
            context: Some(&self.ctx),
            listeners: Some(&self.feeds),
            ..Default::default()
        };
        self.connection.exchange_in(request, scope).await
    }
    async fn ask_in_time(&self, request: Value) -> Result<Value> {
        tokio::time::timeout(self.node.timeout(), self.ask(request))
            .await
            .map_err(|_| self.node.overdue("answer"))?
    }
    /// Pull an event only when the client asks for it. An event that waits for
    /// its client could show what the caller may no longer read.
    async fn pull(
        &self,
        request: Value,
        started: &mut Option<oneshot::Sender<Result<()>>>,
        events: &mpsc::Sender<Result<Value>>,
    ) -> Result<()> {
        self.ask_in_time(request).await?;
        if let Some(started) = started.take() {
            let _ = started.send(Ok(()));
        }
        let mut demand = self.demand.subscribe();
        loop {
            demand.wait_for(Demand::waits).await?;
            let mut event = self.ask(json!({"method":"next"})).await?;
            if event["done"] == true {
                return Ok(());
            }
            self.ctx.valid()?;
            self.demand.send_modify(|demand| demand.sent += 1);
            if events.send(Ok(event["value"].take())).await.is_err() {
                return Ok(());
            }
        }
    }
    /// Tell the listeners about changes while the client waits for an event.
    /// Otherwise a slow client would fill the memory of the package.
    async fn forward_changes(&self) -> Result<()> {
        let mut demand = self.demand.subscribe();
        loop {
            demand.wait_for(Demand::waits).await?;
            let (listener, change) = self.feeds.next().await?;
            self.ctx.valid()?;
            let event = change.as_ph_event();
            self.ask_in_time(json!({"method":"notify","listener":listener,"event":event}))
                .await?;
        }
    }
    /// An event can take hours. Check the caller and the process meanwhile.
    async fn watch(&self) -> Result<()> {
        let limit = self.node.timeout();
        let every = limit.min(Duration::from_secs(2));
        loop {
            tokio::time::sleep(every).await;
            self.ctx.valid()?;
            tokio::time::timeout(limit, self.connection.check(every))
                .await
                .map_err(|_| self.node.overdue("answer"))??;
        }
    }
    /// Serve the package until the client or the package ends the stream. This
    /// must not wait for the client, because code that blocks the process of
    /// the package until the server answers would stop all other streams.
    async fn run(
        &self,
        request: Value,
        started: &mut Option<oneshot::Sender<Result<()>>>,
        events: &mpsc::Sender<Result<Value>>,
    ) -> Result<()> {
        tokio::select! {
            biased;
            _=events.closed()=>Ok(()),
            _=self.node.0.closing.cancelled()=>bail!("extension has retired"),
            // Its scope serves the code that no other request of the stream runs.
            result=self.ask(json!({"method":"live"}))=>result.map(|_|()),
            result=self.pull(request,started,events)=>result,
            result=self.forward_changes()=>result,
            result=self.watch()=>result,
        }
    }
    /// Let the generator of the package run its cleanup.
    async fn close(&self) {
        if self.connection.alive() && !self.node.0.closing.is_cancelled() {
            let request = json!({"method":"unsubscribe","stream":self.id});
            let answer = self.connection.exchange(request, None, false, None);
            let _ = tokio::time::timeout(Duration::from_secs(5), answer).await;
        }
    }
}

impl super::Node {
    pub(crate) async fn subscribe(
        &self,
        mut request: Value,
        ctx: RequestContext,
        place: OwnedSemaphorePermit,
    ) -> Result<Events> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        request["method"] = json!("subscribe");
        let stream = Subscription {
            node: self.clone(),
            connection: self.connection().await?,
            ctx,
            id: NEXT.fetch_add(1, Ordering::Relaxed),
            feeds: Default::default(),
            demand: Default::default(),
        };
        let demand = stream.demand.clone();
        let (events, mut receiver) = mpsc::channel(1);
        let (started, ready) = oneshot::channel();
        tokio::spawn(async move {
            let _place = place;
            let mut started = Some(started);
            let result = stream.run(request, &mut started, &events).await;
            stream.close().await;
            if let Err(error) = result {
                match started {
                    Some(started) => drop(started.send(Err(error))),
                    None => drop(events.send(Err(error)).await),
                }
            }
        });
        ready.await.context("the subscription stopped")??;
        let mut taken = 0;
        Ok(Box::pin(futures::stream::poll_fn(move |cx| {
            let event = receiver.poll_recv(cx);
            match event {
                Poll::Ready(_) => taken += 1,
                Poll::Pending => {
                    demand.send_if_modified(|demand| {
                        let new = demand.asked <= taken;
                        demand.asked = taken + 1;
                        new
                    });
                }
            }
            event
        })))
    }
}
