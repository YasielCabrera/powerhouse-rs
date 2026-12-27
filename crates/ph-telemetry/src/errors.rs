//! Reports failures to a service that understands the Sentry protocol. Each
//! server has its own client. An event says where something failed, never
//! why: the text of an error can hold a token or a part of a document. The
//! log has that text beside the ID of the event.
use crate::{
    ErrorReports,
    report::{Report, Window, source},
};
use anyhow::{Context, Result};
use ph_reactor::{Failure, Observation, Observer};
use sentry::{
    Client, ClientOptions, Hub, Level,
    protocol::{Event, Uuid},
    transports::DefaultTransportFactory,
};
use std::{
    io::Write,
    panic::PanicHookInfo,
    sync::{Arc, Mutex, Once, Weak},
    time::Duration,
};

const FLUSH: Duration = Duration::from_secs(3);

#[derive(Clone)]
pub struct Reporter(Arc<Inner>);
struct Inner {
    client: Arc<Client>,
    hub: Hub,
    window: Mutex<Window>,
}
impl std::fmt::Debug for Reporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Reporter")
    }
}
/// The reporters of this process that a panic must reach.
static LIVE: Mutex<Vec<Weak<Inner>>> = Mutex::new(vec![]);

impl Reporter {
    pub async fn open(options: ErrorReports) -> Result<Self> {
        options.validate()?;
        let mut settings = ClientOptions::new()
            .dsn(&options.dsn)
            .release(
                options
                    .release
                    .unwrap_or_else(|| concat!("powerhouse-rs@", env!("CARGO_PKG_VERSION")).into()),
            )
            .default_integrations(false)
            .send_default_pii(false)
            .max_breadcrumbs(0);
        settings.environment = options.environment.map(Into::into);
        settings.transport = Some(Arc::new(DefaultTransportFactory));
        ph_http::use_ring();
        // The transport starts a thread with its own HTTP client.
        let client =
            tokio::task::spawn_blocking(move || Arc::new(Client::with_options(settings))).await?;
        let reporter = Self(Arc::new(Inner {
            hub: Hub::new(Some(client.clone()), Default::default()),
            client,
            window: Mutex::new(Window::new()),
        }));
        watch_panics();
        let mut live = LIVE.lock().unwrap_or_else(|e| e.into_inner());
        live.retain(|other| other.strong_count() > 0);
        live.push(Arc::downgrade(&reporter.0));
        Ok(reporter)
    }
    /// The server could not start.
    pub fn start_failed(&self) {
        if let Some(id) = self
            .0
            .send(Report::new("The server did not start", "start", &[]))
        {
            tracing::error!("error report {} describes this start", id.simple());
        }
    }
    /// A process of package code ended although nobody stopped it.
    pub fn worker(&self, package: &str, part: &str) {
        self.record(Observation::Failure(Failure::Worker { package, part }));
    }
    /// Send what is left. The reporter does nothing after this.
    pub async fn close(&self) -> Result<()> {
        let client = self.0.client.clone();
        tokio::task::spawn_blocking(move || client.close(Some(FLUSH)))
            .await
            .context("error reporter")?;
        Ok(())
    }
}
impl Inner {
    fn send(&self, report: Report) -> Option<Uuid> {
        let mut window = self.window.lock().unwrap_or_else(|e| e.into_inner());
        if !self.client.is_enabled() || !window.admit(&report.names) {
            return None;
        }
        drop(window);
        let id = self.hub.capture_event(Event {
            level: Level::Error,
            message: Some(report.message.clone()),
            logger: Some("powerhouse".into()),
            fingerprint: report.group().map(Into::into).collect(),
            tags: report.names,
            ..Default::default()
        });
        Some(id)
    }
}
impl Observer for Reporter {
    fn record(&self, event: Observation<'_>) {
        let Observation::Failure(failure) = event else {
            return;
        };
        let id = Report::of(&failure).and_then(|report| self.0.send(report));
        if let Some(id) = id {
            tracing::warn!("error report {} describes: {failure:?}", id.simple());
        }
    }
}

/// Only the place of a panic is reported. Its message can hold anything.
fn watch_panics() {
    static HOOK: Once = Once::new();
    HOOK.call_once(|| {
        let earlier = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info: &PanicHookInfo<'_>| {
            earlier(info);
            let place = info
                .location()
                .map(|at| format!("{}:{}", source(at.file()), at.line()))
                .unwrap_or_default();
            // `try_lock`, because the panic can come from inside a report.
            if let Ok(live) = LIVE.try_lock() {
                for reporter in live.iter().filter_map(Weak::upgrade) {
                    if let Some(id) = reporter.send(Report::panic(&place)) {
                        // Not the log: it can be the code that panicked.
                        let line = format!("error report {} describes this panic", id.simple());
                        let _ = writeln!(std::io::stderr(), "{line}");
                    }
                }
            }
        }));
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_wrong_address_does_not_show_its_key() {
        let options = ErrorReports {
            dsn: "https://secret-key@".into(),
            ..Default::default()
        };
        let error = options.validate().unwrap_err().to_string();
        assert!(!error.contains("secret-key") && !format!("{options:?}").contains("secret-key"));
    }
}
