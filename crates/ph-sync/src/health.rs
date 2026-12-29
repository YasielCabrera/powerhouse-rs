//! How the exchanges with each remote went since this process started.
use crate::{Exchange, Role, SyncManager};
use std::sync::MutexGuard;

/// Times are in milliseconds since 1970.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Health {
    /// Failures after the last success.
    pub failures: u64,
    pub last_success_at: Option<i64>,
    pub last_failure_at: Option<i64>,
    /// Without credentials and values of documents. Without a failure, it is
    /// about the whole channel, see [`crate::Channel::notice`].
    pub last_error: Option<String>,
    /// The peer refused the user of the last exchange.
    pub requires_auth: bool,
    /// Pushes that failed after the last one that arrived.
    pub push_failures: u64,
}

/// The state of the connection in the words of TypeScript. `exchanged` is
/// whether the channel ever had an exchange.
pub fn connection(role: Role, exchanged: bool, health: Option<&Health>) -> &'static str {
    match (role, health) {
        (Role::Serve, _) if exchanged => "connected",
        (Role::Serve, _) => "connecting",
        (Role::Request, None) => "disconnected",
        (Role::Request, Some(h)) if h.failures > 0 || h.last_error.is_some() => "error",
        (Role::Request, Some(h)) if h.last_success_at.is_some() => "connected",
        (Role::Request, Some(_)) => "connecting",
    }
}

type All = std::collections::BTreeMap<String, Health>;

impl SyncManager {
    /// `None` if this process has not started an exchange with the remote.
    pub fn health(&self, remote_id: &str) -> Option<Health> {
        self.healths().get(remote_id).cloned()
    }
    fn healths(&self) -> MutexGuard<'_, All> {
        self.health.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// An exchange can panic, so the record of it depends on this value.
    pub(crate) fn observe(&self, remote_id: &str) -> Observed<'_> {
        self.healths().entry(remote_id.into()).or_default();
        Observed {
            manager: self,
            id: remote_id.into(),
            ended: false,
        }
    }
    pub(crate) fn push_ended(&self, remote_id: &str, arrived: bool) {
        if let Some(health) = self.healths().get_mut(remote_id) {
            health.push_failures = match arrived {
                true => 0,
                false => health.push_failures + 1,
            };
        }
    }
}

pub(crate) struct Observed<'a> {
    manager: &'a SyncManager,
    id: String,
    ended: bool,
}
impl Observed<'_> {
    pub fn end(mut self, result: &anyhow::Result<Exchange>) {
        match result {
            Ok(exchange) => self.record(|health| {
                *health = Health {
                    last_success_at: now(),
                    last_failure_at: health.last_failure_at,
                    push_failures: health.push_failures,
                    last_error: exchange.notice.clone(),
                    ..Health::default()
                }
            }),
            Err(error) => {
                let refused = refused(&format!("{error:#}"));
                self.fail(ph_wire::reason(error), refused);
            }
        }
        self.ended = true;
    }
    fn fail(&self, reason: String, requires_auth: bool) {
        self.record(|health| {
            health.failures += 1;
            health.last_failure_at = now();
            health.last_error = Some(reason);
            health.requires_auth = requires_auth;
        });
    }
    fn record(&self, change: impl FnOnce(&mut Health)) {
        change(self.manager.healths().entry(self.id.clone()).or_default());
    }
}
impl Drop for Observed<'_> {
    fn drop(&mut self) {
        // A caller that stops the exchange is not a failure of the peer.
        if !self.ended && std::thread::panicking() {
            self.fail("the exchange panicked".into(), false);
        }
    }
}

fn now() -> Option<i64> {
    ph_wire::parse_millis(&ph_wire::timestamp()).ok()
}
/// The statuses and the messages that TypeScript also takes for this.
fn refused(error: &str) -> bool {
    let error = error.to_ascii_lowercase();
    [
        "http 401",
        "http 403",
        "unauthenticated",
        "unauthorized",
        "forbidden",
        "channelownermismatcherror",
    ]
    .iter()
    .any(|mark| error.contains(mark))
}
