//! A server with the role `requests`. Its platform can freeze it as soon as
//! nobody waits for an answer, and can end it at any time.
//!
//! So a request first learns what happened in the meantime. And before the
//! answer, the server ends the jobs that it accepted, and tells the server with
//! the background work about the rest.
use crate::{fleet::Others, metrics::Token};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
    routing::get,
};
use ph_api::{self as api, Api};
use ph_extensions::{CancellationToken, Passes, Task};
use ph_rt::duty::{Duty, Place};
use ph_runtime::{Crew, Runtime};
use ph_sdk::Reactor;
use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

/// How long a request waits for the lease of a server that slept.
const BACK: Duration = Duration::from_secs(5);
/// How long it waits for the packages and drives that others added. An
/// installation can take longer, and goes on beside the requests.
const NEWS: Duration = Duration::from_secs(2);
/// How long an answer waits for the jobs of its server. What is left stays in
/// the store for another one.
const JOBS: Duration = Duration::from_secs(10);
/// WebSockets make work without an answer of their own.
const CALLS: Duration = Duration::from_millis(100);
/// The pause when the store does not answer.
const PAUSE: Duration = Duration::from_secs(5);
/// The longest `run-due`. A platform calls it each minute.
const RUN: Duration = Duration::from_secs(30);

pub(crate) const RUN_DUE: &str = "/operator/run-due";
const ALONE: &str = "no background server was seen for a minute, so schedules, processors and links to other servers wait. Start a server with node.role \"background\", or call /operator/run-due each minute";

pub(crate) struct Requests {
    crew: Crew,
    reactor: Reactor,
    /// The work of the runtime, and the work of the services.
    duties: Vec<Arc<dyn Duty>>,
    passes: Passes,
    pub others: OnceLock<Arc<Others>>,
    /// The requests without a complete answer.
    active: AtomicUsize,
}
struct Active(Option<Arc<Requests>>);
impl Active {
    fn new(requests: &Arc<Requests>) -> Self {
        requests.active.fetch_add(1, SeqCst);
        Self(Some(requests.clone()))
    }
    /// True for the last one. Two that end together never both leave the rest
    /// to the other.
    fn end(mut self) -> bool {
        let requests = self.0.take();
        requests.is_some_and(|requests| requests.active.fetch_sub(1, SeqCst) == 1)
    }
}
/// The client gave up. What it wrote still ends, but the platform knows of no
/// request that needs the server for it.
impl Drop for Active {
    fn drop(&mut self) {
        if let Some(requests) = self.0.take()
            && requests.active.fetch_sub(1, SeqCst) == 1
            && ph_rt::in_runtime()
        {
            ph_rt::spawn(async move { requests.hand_over().await });
        }
    }
}
impl Requests {
    /// None for a server with another role.
    pub fn new(runtime: &Runtime, passes: &Passes) -> Option<Arc<Self>> {
        Some(Arc::new(Self {
            crew: runtime.crew()?,
            reactor: runtime.reactor().clone(),
            duties: runtime.duties(),
            passes: passes.clone(),
            others: OnceLock::new(),
            active: AtomicUsize::new(0),
        }))
    }
    /// What the server with the background work does.
    fn duties(&self) -> Vec<Arc<dyn Duty>> {
        let mut all = self.passes.duties();
        all.retain(|duty| duty.place() == Place::Store);
        all.extend(self.duties.iter().cloned());
        all
    }
    /// End the jobs of this server, and tell the others about the rest.
    async fn hand_over(&self) {
        self.reactor.settle_writes(JOBS).await;
        self.crew.wake(&self.duties()).await;
    }
    pub async fn answer(self: Arc<Self>, request: Request, next: Next) -> Response {
        if request.uri().path() == "/health" {
            return next.run(request).await;
        }
        let active = Active::new(&self);
        self.crew.back(BACK).await;
        if let Some(others) = self.others.get() {
            others.learn(NEWS).await;
        }
        let response = next.run(request).await;
        // The platform keeps the server as long as another request runs, and
        // the last one looks after the jobs of all.
        if active.end() {
            self.hand_over().await;
        }
        response
    }
    /// A line for `/ready`.
    pub async fn notice(&self) -> Option<String> {
        let alone = matches!(self.crew.has_worker().await, Ok(false));
        alone.then(|| ALONE.to_owned())
    }
    /// The route for the timer of a platform. Vercel calls with GET, and the
    /// token keeps everybody else out.
    pub fn run_due(self: &Arc<Self>, api: &Api, token: Token, time: Duration) -> Router {
        let state = RunDue {
            requests: self.clone(),
            token,
            // The answer has to come before the time of a request ends.
            time: RUN.min(time / 2),
            stop: (*api.host.shutdown).clone(),
        };
        Router::new()
            .route(RUN_DUE, get(run_due).post(run_due))
            .with_state(state)
    }
}
#[derive(Clone)]
struct RunDue {
    requests: Arc<Requests>,
    token: Token,
    time: Duration,
    stop: CancellationToken,
}
async fn run_due(State(state): State<RunDue>, headers: HeaderMap) -> Response {
    if !state.token.allows(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    // A caller that hangs up must not end a pass in the middle.
    let run = ph_rt::spawn(async move {
        let RunDue {
            requests,
            time,
            stop,
            ..
        } = state;
        let duties = || requests.duties();
        requests.crew.run_due(duties, time, &stop).await
    });
    let error = match run.await {
        Ok(Ok(report)) => {
            return ([(header::CACHE_CONTROL, "no-store")], Json(report)).into_response();
        }
        Ok(Err(error)) => error,
        Err(error) => error.into(),
    };
    tracing::warn!(target: crate::LOG, "the background work did not run: {error:#}");
    let status = StatusCode::SERVICE_UNAVAILABLE;
    api::failure(
        status,
        api::STORE_UNAVAILABLE,
        "The background work did not run. See the log",
    )
}
/// Tells the other server also about work that no request made.
pub(crate) struct Calls(pub Arc<Requests>);
#[ph_rt::async_trait]
impl Task for Calls {
    fn name(&self) -> &str {
        "powerhouse/background-calls"
    }
    async fn run(&self, stop: CancellationToken) -> ph_extensions::Result<()> {
        let mut pause = CALLS;
        loop {
            let ended = stop.run_until_cancelled(tokio::time::sleep(pause)).await;
            pause = match self.0.crew.wake(&self.0.duties()).await {
                true => CALLS,
                false => PAUSE,
            };
            if ended.is_none() {
                return Ok(());
            }
        }
    }
}
