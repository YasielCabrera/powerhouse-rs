//! A resolver over the in-memory store never waits, so a long query would
//! hold its thread and outlive its deadline. Pause between fields once a
//! query has run for a while, so timers and other requests get their turn.
//!
//! The clock of a serverless Worker stands still while code runs. So a query
//! also pauses after an amount of work, whatever the clock says.
use async_graphql::{
    Request, Response, ServerResult, Value,
    extensions::{
        Extension, ExtensionContext, ExtensionFactory, NextExecute, NextPrepareRequest,
        NextResolve, NextSubscribe, ResolveInfo,
    },
};
use async_trait::async_trait;
use futures::{
    FutureExt, StreamExt,
    future::BoxFuture,
    stream::{self, BoxStream},
    task::AtomicWaker,
};
use ph_rt::time::{Duration, Instant};
use std::{
    future::poll_fn,
    pin::pin,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    task::{Context, Poll, Wake, Waker, ready},
};

const SLICE: Duration = Duration::from_millis(10);
/// The work between two pauses, in bytes of the answer. A native server needs
/// about as long as [`SLICE`] for it.
const WORK: usize = 4 * 1024 * 1024;
/// A field takes as much time as this many bytes.
pub(crate) const FIELD: usize = 512;
/// A row of a list, without its fields.
pub(crate) const ROW: usize = 512;

/// The work behind the answer of one field, without that of the fields in it.
fn work(answer: &ServerResult<Option<Value>>, leaf: bool) -> usize {
    match answer {
        Ok(Some(value)) if leaf => bytes(value),
        Ok(Some(Value::List(rows))) => rows.len().saturating_mul(ROW),
        _ => 0,
    }
}
/// About the size of a value as JSON.
pub(crate) fn bytes(value: &Value) -> usize {
    match value {
        Value::String(text) => text.len(),
        Value::Binary(bytes) => bytes.len(),
        Value::List(items) => items.iter().map(bytes).sum::<usize>() + items.len(),
        Value::Object(fields) => {
            let field = |(name, value): (&async_graphql::Name, &Value)| name.len() + bytes(value);
            fields.iter().map(field).sum::<usize>() + fields.len()
        }
        _ => 8,
    }
}

pub(crate) struct Pace;
impl ExtensionFactory for Pace {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Turn::default())
    }
}
/// What the fields of one operation share, because they all run inside one task.
#[derive(Clone, Default)]
pub(crate) struct Turn(Arc<Mutex<Slice>>);
#[derive(Default)]
struct Slice {
    /// When the runtime last resumed the operation.
    resumed: Option<Instant>,
    /// The work since the last pause. In a Worker, an operation that waits for
    /// another task goes on before anything else, so only a pause counts.
    work: usize,
    /// The fields that wait for the end of the next pause.
    waiting: Vec<Waker>,
    /// The present pause. There is one for all fields, because it costs a
    /// timer in a Worker.
    pause: Option<Pause>,
}
/// One turn for everything else. A query is often resumed for another reason,
/// and `yield_now` of Tokio then ends before the runtime looked at its sockets
/// and timers. So this ends only when the turn itself says so.
struct Pause {
    turn: BoxFuture<'static, ()>,
    over: Arc<Over>,
}
#[derive(Default)]
struct Over {
    told: AtomicBool,
    query: AtomicWaker,
}
impl Wake for Over {
    fn wake(self: Arc<Self>) {
        self.told.store(true, SeqCst);
        self.query.wake();
    }
}
impl Pause {
    fn begin() -> Self {
        let over = Arc::new(Over::default());
        // The first look starts the turn.
        over.told.store(true, SeqCst);
        let turn = ph_rt::yield_now().boxed();
        Self { turn, over }
    }
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.over.query.register(cx.waker());
        if !self.over.told.swap(false, SeqCst) {
            return Poll::Pending;
        }
        let waker = self.over.clone().into();
        self.turn.as_mut().poll(&mut Context::from_waker(&waker))
    }
}
impl Slice {
    fn is_over(&self) -> bool {
        let over = |at: Instant| self.work >= WORK || at.elapsed() > SLICE;
        self.resumed.is_some_and(over)
    }
    fn resume(&mut self) {
        self.pause = None;
        self.work = 0;
        self.waiting.drain(..).for_each(Waker::wake);
    }
}
impl Turn {
    fn slice(&self) -> MutexGuard<'_, Slice> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// Poll the operation, or go on with its pause. An event of a subscription
    /// is an operation inside another one.
    fn during<T>(
        &self,
        cx: &mut Context<'_>,
        poll: impl FnOnce(&mut Context<'_>) -> Poll<T>,
    ) -> Poll<T> {
        let mut slice = self.slice();
        if let Some(pause) = &mut slice.pause {
            ready!(pause.poll(cx));
            slice.resume();
        }
        let outer = slice.resumed;
        slice.resumed = outer.or_else(|| Some(Instant::now()));
        drop(slice);
        let progress = poll(cx);
        let mut slice = self.slice();
        slice.resumed = outer;
        if progress.is_pending() && !slice.waiting.is_empty() && slice.pause.is_none() {
            let mut pause = Pause::begin();
            match pause.poll(cx) {
                Poll::Pending => slice.pause = Some(pause),
                Poll::Ready(()) => slice.resume(),
            }
        }
        progress
    }
    /// Wait for the next pause if one is due, and count the work that starts
    /// then. All rows of a list can start before the first one ends.
    pub(crate) async fn start(&self, work: usize) {
        poll_fn(|cx| {
            let mut slice = self.slice();
            if slice.is_over() {
                slice.waiting.push(cx.waker().clone());
                return Poll::Pending;
            }
            slice.work += work;
            Poll::Ready(())
        })
        .await
    }
    /// Count work that is done.
    pub(crate) fn add(&self, work: usize) {
        self.slice().work += work;
    }
}
#[async_trait]
impl Extension for Turn {
    /// A resolver can do the work of many fields.
    async fn prepare_request(
        &self,
        ctx: &ExtensionContext<'_>,
        request: Request,
        next: NextPrepareRequest<'_>,
    ) -> ServerResult<Request> {
        Ok(next.run(ctx, request).await?.data(self.clone()))
    }
    async fn execute(
        &self,
        ctx: &ExtensionContext<'_>,
        name: Option<&str>,
        next: NextExecute<'_>,
    ) -> Response {
        let mut running = pin!(next.run(ctx, name));
        poll_fn(|cx| self.during(cx, |cx| running.as_mut().poll(cx))).await
    }
    /// Operations on a WebSocket or an event stream arrive here instead.
    fn subscribe<'s>(
        &self,
        ctx: &ExtensionContext<'_>,
        stream: BoxStream<'s, Response>,
        next: NextSubscribe<'_>,
    ) -> BoxStream<'s, Response> {
        let mut events = next.run(ctx, stream);
        let turn = self.clone();
        stream::poll_fn(move |cx| turn.during(cx, |cx| events.poll_next_unpin(cx))).boxed()
    }
    async fn resolve(
        &self,
        ctx: &ExtensionContext<'_>,
        info: ResolveInfo<'_>,
        next: NextResolve<'_>,
    ) -> ServerResult<Option<Value>> {
        self.start(FIELD).await;
        let leaf = info.field.selection_set.node.items.is_empty();
        let answer = next.run(ctx, info).await;
        self.add(work(&answer, leaf));
        answer
    }
}
