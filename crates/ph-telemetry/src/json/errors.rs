//! The reporter for a service that understands the Sentry protocol.
use super::{Outcome, Trouble, lock};
use crate::{
    ErrorReports,
    options::Dsn,
    report::{Report, Window, source},
};
use anyhow::Result;
use ph_http::{Body, Client, HeaderName, Options, Request, header};
use ph_reactor::{Observation, Observer};
use ph_rt::time::Instant;
use serde_json::{Value as Json, json};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};
use uuid::Uuid;

const TIMEOUT: Duration = Duration::from_secs(5);
/// So many events can wait for a service that does not answer.
const WAITING: usize = 100;
/// It gets no request for so long then.
const PAUSE: Duration = Duration::from_secs(60);
const AGENT: &str = concat!("powerhouse-rs/", env!("CARGO_PKG_VERSION"));

pub struct Reporter {
    client: Arc<dyn Client>,
    dsn: Dsn,
    release: String,
    environment: Option<String>,
    window: Mutex<Window>,
    waiting: Mutex<Vec<(Uuid, Json)>>,
    news: AtomicBool,
    /// The end of the pause after an error.
    pub(super) pause: Mutex<Option<Instant>>,
    trouble: Trouble,
}
impl std::fmt::Debug for Reporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Reporter")
    }
}
impl Reporter {
    pub fn open(options: ErrorReports) -> Result<Self> {
        let dsn = options.address()?;
        let release = options.release;
        Ok(Self {
            client: ph_http::open(Options::within(TIMEOUT))?,
            dsn,
            release: release
                .unwrap_or_else(|| concat!("powerhouse-rs@", env!("CARGO_PKG_VERSION")).into()),
            environment: options.environment,
            window: Mutex::new(Window::new()),
            waiting: Mutex::default(),
            news: AtomicBool::new(false),
            pause: Mutex::default(),
            trouble: Trouble::new("the error report"),
        })
    }
    /// An earlier program of this server ended with a panic. Its text has the
    /// form of `std` with the place in front. Only the place is reported.
    pub fn panicked(&self, text: &str) {
        let place = text.strip_prefix("panicked at ").and_then(|rest| {
            // The text comes after it, in a line of its own if the host kept it.
            let place = rest.split([' ', '\n']).next()?.trim_end_matches(':');
            // The column says nothing more.
            let (place, _) = place.rsplit_once(':')?;
            let (file, line) = place.rsplit_once(':')?;
            Some(format!("{}:{line}", source(file)))
        });
        let report = match place {
            Some(place) => Report::panic(&place),
            // For example, the memory was full.
            None => Report::new("The server ended with an error", "trap", &[]),
        };
        if let Some(id) = self.add(report) {
            tracing::error!("error report {} describes the last end", id.simple());
        }
    }
    fn add(&self, report: Report) -> Option<Uuid> {
        if !lock(&self.window).admit(&report.names) {
            return None;
        }
        let id = Uuid::new_v4();
        let now = opentelemetry::time::now().duration_since(SystemTime::UNIX_EPOCH);
        let mut event = json!({
            "event_id": id.simple().to_string(),
            "timestamp": now.unwrap_or_default().as_secs_f64(),
            "platform": "native",
            "level": "error",
            "logger": "powerhouse",
            "message": report.message,
            "fingerprint": report.group().collect::<Vec<_>>(),
            "release": self.release,
            "tags": report.names,
        });
        if let Some(environment) = &self.environment {
            event["environment"] = environment.as_str().into();
        }
        let mut waiting = lock(&self.waiting);
        if waiting.len() < WAITING {
            waiting.push((id, event));
        }
        self.news.store(true, Ordering::Relaxed);
        Some(id)
    }
    /// Whether there are events since the last `send`.
    pub fn has_news(&self) -> bool {
        self.news.load(Ordering::Relaxed)
    }
    /// Send the events. If the service does not answer, they wait for the first
    /// call after a pause.
    pub async fn send(&self) {
        self.news.store(false, Ordering::Relaxed);
        if lock(&self.pause).is_some_and(|end| Instant::now() < end) {
            return;
        }
        let mut waiting = std::mem::take(&mut *lock(&self.waiting)).into_iter();
        while let Some((id, event)) = waiting.next() {
            if self.post(id, &event).await == Outcome::Later {
                *lock(&self.pause) = Some(Instant::now() + PAUSE);
                let rest = [(id, event)].into_iter().chain(waiting);
                let mut waiting = lock(&self.waiting);
                waiting.splice(..0, rest);
                waiting.truncate(WAITING);
                return;
            }
        }
    }
    async fn post(&self, id: Uuid, event: &Json) -> Outcome {
        let answer = async {
            let body = event.to_string();
            let length = body.len();
            let head = json!({ "event_id": id.simple().to_string() });
            let item = json!({ "type": "event", "length": length });
            let auth = HeaderName::from_static("x-sentry-auth");
            let key = &self.dsn.key;
            let who = format!("Sentry sentry_version=7, sentry_client={AGENT}, sentry_key={key}");
            let mut request = Request::post(self.dsn.envelopes.clone())
                .header(header::CONTENT_TYPE, "application/x-sentry-envelope")?
                .header(auth, &who)?;
            request.body = Body::Bytes(format!("{head}\n{item}\n{body}\n").into());
            Ok(self.client.send(request).await?.status)
        };
        self.trouble.judge(answer.await)
    }
}
impl Observer for Reporter {
    fn record(&self, event: Observation<'_>) {
        let Observation::Failure(failure) = event else {
            return;
        };
        if let Some(id) = Report::of(&failure).and_then(|report| self.add(report)) {
            tracing::warn!("error report {} describes: {failure:?}", id.simple());
        }
    }
}
