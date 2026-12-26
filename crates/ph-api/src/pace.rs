//! A resolver over the in-memory store never waits, so a long query would
//! hold its thread and outlive its deadline. Pause between fields once a
//! query has run for a while, so timers and other requests get their turn.
use async_graphql::{
    Response, ServerResult, Value,
    extensions::{
        Extension, ExtensionContext, ExtensionFactory, NextExecute, NextResolve, NextSubscribe,
        ResolveInfo,
    },
};
use async_trait::async_trait;
use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use ph_rt::time::{Duration, Instant};
use std::{
    future::poll_fn,
    pin::pin,
    sync::{Arc, Mutex},
};

const SLICE: Duration = Duration::from_millis(10);

pub(crate) struct Pace;
impl ExtensionFactory for Pace {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Turn::default())
    }
}
/// When the runtime last resumed this operation. The fields of an operation
/// share it, because they all run inside one task.
#[derive(Clone, Default)]
struct Turn(Arc<Mutex<Option<Instant>>>);
impl Turn {
    fn set(&self, at: Option<Instant>) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = at;
    }
    /// Time one poll of the operation.
    fn during<T>(&self, poll: impl FnOnce() -> T) -> T {
        self.set(Some(Instant::now()));
        let progress = poll();
        self.set(None);
        progress
    }
    fn spent(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some_and(|at| at.elapsed() > SLICE)
    }
}
#[async_trait]
impl Extension for Turn {
    async fn execute(
        &self,
        ctx: &ExtensionContext<'_>,
        name: Option<&str>,
        next: NextExecute<'_>,
    ) -> Response {
        let mut running = pin!(next.run(ctx, name));
        poll_fn(|cx| self.during(|| running.as_mut().poll(cx))).await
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
        stream::poll_fn(move |cx| turn.during(|| events.poll_next_unpin(cx))).boxed()
    }
    async fn resolve(
        &self,
        ctx: &ExtensionContext<'_>,
        info: ResolveInfo<'_>,
        next: NextResolve<'_>,
    ) -> ServerResult<Option<Value>> {
        while self.spent() {
            ph_rt::yield_now().await;
        }
        next.run(ctx, info).await
    }
}
