//! Reports failures to a service that understands the Sentry protocol. Each
//! server has its own client. An event says where something failed, never
//! why: the text of an error can hold a token or a part of a document. The
//! log has that text beside the ID of the event.
use anyhow::{Context, Result, ensure};
use ph_reactor::{Failure, Observation, Observer};
use sentry::{
    Client, ClientOptions, Hub, Level,
    protocol::{Event, Uuid},
    transports::DefaultTransportFactory,
    types::Dsn,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    io::Write,
    panic::PanicHookInfo,
    sync::{Arc, Mutex, Once, Weak},
    time::{Duration, Instant},
};

/// A failure that repeats must not fill the quota of the service, or keep
/// another failure from being reported.
const PER_MINUTE: u32 = 60;
const SAME_PER_MINUTE: u32 = 10;
const FLUSH: Duration = Duration::from_secs(3);

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct ErrorReports {
    /// Where to send events. It has a key, so do not log it.
    pub dsn: String,
    /// The environment in each report, such as `production`.
    pub environment: Option<String>,
    /// The release in each report.
    pub release: Option<String>,
}
impl std::fmt::Debug for ErrorReports {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ErrorReports")
            .field("environment", &self.environment)
            .field("release", &self.release)
            .finish_non_exhaustive()
    }
}
impl ErrorReports {
    pub fn validate(&self) -> Result<()> {
        // The error of the parser can repeat the address with its key.
        ensure!(
            self.dsn.parse::<Dsn>().is_ok(),
            "SENTRY_DSN is not a valid address"
        );
        Ok(())
    }
}

struct Window {
    since: Instant,
    sent: u32,
    /// By the names in the event.
    same: HashMap<BTreeMap<String, String>, u32>,
}
impl Window {
    fn new() -> Self {
        Self {
            since: Instant::now(),
            sent: 0,
            same: HashMap::new(),
        }
    }
    fn admit(&mut self, names: &BTreeMap<String, String>) -> bool {
        if self.since.elapsed() >= Duration::from_secs(60) {
            *self = Self::new();
        }
        if self.sent == PER_MINUTE {
            return false;
        }
        let same = self.same.entry(names.clone()).or_default();
        if *same == SAME_PER_MINUTE {
            return false;
        }
        *same += 1;
        self.sent += 1;
        true
    }
}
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
        if let Some(id) = self.0.send("The server did not start", "start", &[]) {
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
    fn send(&self, message: &str, kind: &'static str, tags: &[(&str, &str)]) -> Option<Uuid> {
        let mut names = BTreeMap::from([("kind".to_owned(), kind.to_owned())]);
        names.extend(tags.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())));
        let mut window = self.window.lock().unwrap_or_else(|e| e.into_inner());
        if !self.client.is_enabled() || !window.admit(&names) {
            return None;
        }
        drop(window);
        // Events with the same names are one issue.
        let group: Vec<_> = names.values().cloned().map(Into::into).collect();
        let id = self.hub.capture_event(Event {
            level: Level::Error,
            message: Some(message.to_owned()),
            logger: Some("powerhouse".into()),
            fingerprint: group.into(),
            tags: names,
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
        let id = match failure {
            Failure::Resolver {
                graph,
                package,
                parent,
                field,
            } => {
                let mut tags = vec![("subgraph", graph), ("type", parent), ("field", field)];
                tags.extend(package.map(|name| ("package", name)));
                let message = format!("The resolver of {parent}.{field} failed");
                self.0.send(&message, "resolver", &tags)
            }
            Failure::Route { package } => {
                let message = format!("An HTTP route of {package} failed");
                self.0.send(&message, "route", &[("package", package)])
            }
            Failure::Worker { package, part } => {
                let message = format!("A worker of {package} ended unexpectedly");
                let tags = [("package", package), ("part", part)];
                self.0.send(&message, "worker", &tags)
            }
            _ => None,
        };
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
                    let tags = [("place", place.as_str())];
                    if let Some(id) = reporter.send("The server panicked", "panic", &tags) {
                        // Not the log: it can be the code that panicked.
                        let line = format!("error report {} describes this panic", id.simple());
                        let _ = writeln!(std::io::stderr(), "{line}");
                    }
                }
            }
        }));
    });
}
/// A source path without the folders of the machine that built the server.
fn source(path: &str) -> String {
    let path = path.replace('\\', "/");
    for folder in ["/registry/src/", "/checkouts/", "/crates/"] {
        if let Some((_, rest)) = path.split_once(folder) {
            return rest.to_owned();
        }
    }
    if path.starts_with('/') || path.contains(':') {
        return path.rsplit('/').next().unwrap_or_default().to_owned();
    }
    path
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_source_path_has_no_folder_of_a_person() {
        for (path, expected) in [
            ("crates/ph-api/src/http.rs", "crates/ph-api/src/http.rs"),
            ("/home/a/work/crates/ph-api/src/lib.rs", "ph-api/src/lib.rs"),
            (
                "/home/a/.cargo/registry/src/index-1/tokio-1/src/lib.rs",
                "index-1/tokio-1/src/lib.rs",
            ),
            (r"C:\Users\a\work\main.rs", "main.rs"),
            ("/home/a/main.rs", "main.rs"),
        ] {
            assert_eq!(source(path), expected);
        }
    }
    #[test]
    fn a_failure_that_repeats_leaves_room_for_others() {
        let mut window = Window::new();
        let mut admit = |name: String| window.admit(&BTreeMap::from([("field".into(), name)]));
        let first = (0..100).filter(|_| admit("first".into())).count();
        assert_eq!(first, SAME_PER_MINUTE as usize);
        let others = (0..100).filter(|n| admit(n.to_string())).count();
        assert_eq!(first + others, PER_MINUTE as usize);
    }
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
