use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// A package worker receives a body as one string, and V8 refuses strings of
/// 512 MiB.
pub(crate) const MAX_SIZE: usize = 256 * 1024 * 1024;

/// How much one client may ask of the server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Limits {
    /// The largest request body.
    pub max_body_bytes: usize,
    /// Other body limits by GraphQL path without the mount prefix, for
    /// instance `/graphql/r` for sync pushes.
    pub route_body_bytes: BTreeMap<String, usize>,
    /// The most operations in one sync push.
    pub max_push_operations: usize,
    /// The largest WebSocket message.
    pub max_message_bytes: usize,
    /// Open connections, including WebSocket and event streams.
    pub max_connections: usize,
    /// How long a connection may wait for a complete request header.
    pub header_seconds: u64,
    /// Running operations on one WebSocket, and open subscriptions of package
    /// subgraphs for one caller.
    pub max_subscriptions: usize,
    /// Open subscriptions of package subgraphs, for all clients together.
    pub max_package_subscriptions: usize,
    /// Running queries and mutations of one caller. Others wait in line.
    pub max_running_queries: usize,
    /// Estimated work in one operation.
    pub max_query_cost: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_body_bytes: 50 * 1024 * 1024,
            route_body_bytes: BTreeMap::new(),
            max_push_operations: ph_sync::MAX_PUSH_OPERATIONS,
            max_message_bytes: 50 * 1024 * 1024,
            max_connections: 1024,
            header_seconds: 60,
            max_subscriptions: 256,
            max_package_subscriptions: 1024,
            max_running_queries: 64,
            max_query_cost: 1_000_000,
        }
    }
}
impl Limits {
    pub fn validate(&self) -> Result<()> {
        let size = 1..=MAX_SIZE;
        ensure!(
            size.contains(&self.max_body_bytes)
                && size.contains(&self.max_message_bytes)
                && self.route_body_bytes.values().all(|n| size.contains(n)),
            "a size in server.limits must be from 1 byte to 256 MiB"
        );
        ensure!(
            self.route_body_bytes
                .keys()
                .all(|path| path == "/graphql" || path.starts_with("/graphql/")),
            "server.limits.routeBodyBytes takes GraphQL paths such as /graphql/r"
        );
        let count = 1..=1_000_000;
        ensure!(
            count.contains(&self.max_connections)
                && count.contains(&self.max_push_operations)
                && count.contains(&self.max_subscriptions)
                && count.contains(&self.max_package_subscriptions)
                && count.contains(&self.max_running_queries)
                && self.max_query_cost > 0
                && (1..=3600).contains(&self.header_seconds),
            "a limit in server.limits is out of range"
        );
        Ok(())
    }
    /// How many of the connections can be event streams and WebSockets. They
    /// last for as long as the client likes, so they cannot take the last
    /// places.
    pub fn max_streams(&self) -> usize {
        let max = self.max_connections;
        max - (max / 8).max(1).min(max - 1)
    }
    pub(crate) fn body(&self, path: &str) -> usize {
        self.route_body_bytes
            .get(path)
            .copied()
            .unwrap_or(self.max_body_bytes)
    }
}

/// One line of running queries per caller, so that a busy caller waits for
/// itself and not for the others.
#[derive(Clone, Default)]
pub(crate) struct Callers(Arc<Mutex<HashMap<String, Arc<Semaphore>>>>);
impl Callers {
    fn line(&self, caller: &str, limit: usize) -> Arc<Semaphore> {
        let mut lines = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if lines.len() >= 1024 {
            lines.retain(|_, line| Arc::strong_count(line) > 1);
        }
        lines
            .entry(caller.to_owned())
            .or_insert_with(|| Arc::new(Semaphore::new(limit)))
            .clone()
    }
    pub async fn enter(&self, caller: &str, limit: usize) -> Option<OwnedSemaphorePermit> {
        self.line(caller, limit).acquire_owned().await.ok()
    }
}

/// The open subscriptions of package subgraphs.
#[derive(Clone, Default)]
pub(crate) struct Subscriptions {
    all: Arc<OnceLock<Arc<Semaphore>>>,
    callers: Callers,
}
/// The place of one open subscription, until it is dropped.
pub struct SubscriptionPlace {
    _all: OwnedSemaphorePermit,
    _caller: Option<OwnedSemaphorePermit>,
}
impl Subscriptions {
    /// Without a caller, the application itself asks.
    pub fn enter(
        &self,
        caller: Option<&str>,
        limits: &Limits,
    ) -> Result<SubscriptionPlace, crate::Refusal> {
        let full = |who: &str, limit: usize| {
            crate::Refusal::too_many_subscriptions(format!(
                "This {who} already runs {limit} subscriptions of packages."
            ))
        };
        let own = limits.max_subscriptions;
        let _caller = caller
            .map(|caller| self.callers.line(caller, own).try_acquire_owned())
            .transpose()
            .map_err(|_| full("caller", own))?;
        let limit = limits.max_package_subscriptions;
        let places = self.all.get_or_init(|| Arc::new(Semaphore::new(limit)));
        let _all = places
            .clone()
            .try_acquire_owned()
            .map_err(|_| full("server", limit))?;
        Ok(SubscriptionPlace { _all, _caller })
    }
}
