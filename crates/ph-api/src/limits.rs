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
const MAX_PARSED: usize = MAX_SIZE.saturating_mul(16);

/// A service that runs the server and has limits of its own in front of it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Platform {
    /// Vercel refuses a request above 4.5 MB, and an answer above 4.5 MB that
    /// is not streamed.
    Vercel,
}
impl Platform {
    /// The largest request. A page of an earlier Rust peer has 4 MiB of
    /// operations and a little around them, and must fit.
    pub const fn max_request(self) -> usize {
        match self {
            Self::Vercel => 4_400_000,
        }
    }
    /// The largest answer in one piece.
    pub const fn max_answer(self) -> usize {
        match self {
            Self::Vercel => 4 * 1024 * 1024,
        }
    }
}
impl std::str::FromStr for Platform {
    type Err = anyhow::Error;
    fn from_str(name: &str) -> Result<Self> {
        match name.trim() {
            "vercel" => Ok(Self::Vercel),
            name => anyhow::bail!("\"{name}\" is not a known platform. Use \"vercel\""),
        }
    }
}

/// How much one client may ask of the server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Limits {
    /// The platform that runs this server. `vercel` accepts requests of at
    /// most 4.4 MB, so `maxBodyBytes` and `routeBodyBytes` cannot be higher,
    /// and the server streams larger answers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform: Option<Platform>,
    /// The largest request body.
    pub max_body_bytes: usize,
    /// The largest body of a sync push, if a host takes larger ones of them.
    #[serde(skip)]
    pub max_push_bytes: Option<usize>,
    /// Other body limits by GraphQL path without the mount prefix, for
    /// instance `/graphql/r` for sync pushes.
    pub route_body_bytes: BTreeMap<String, usize>,
    /// The most operations in one sync push.
    pub max_push_operations: usize,
    /// The largest WebSocket message.
    pub max_message_bytes: usize,
    /// The memory for the values of all requests that run at the same time, as
    /// an estimate. One caller can have half of it. Others wait for a place.
    /// The values of all GraphQL answers have as much again. One answer can have
    /// half of it, and at least 20 MiB.
    /// Without it, this is 16 times the largest request, and at least 256 MiB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_parsed_bytes: Option<usize>,
    /// Open connections, including WebSocket and event streams.
    pub max_connections: usize,
    /// How long a connection may wait for a complete request header.
    pub header_seconds: u64,
    /// How long one WebSocket or event stream of a subscription stays open.
    /// Then the server ends it, and the client opens it again. Set it below
    /// the longest time that the platform gives to a request. Without it there
    /// is no such end.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection_seconds: Option<u64>,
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
            platform: None,
            max_body_bytes: 50 * 1024 * 1024,
            max_push_bytes: None,
            route_body_bytes: BTreeMap::new(),
            max_push_operations: ph_sync::MAX_PUSH_OPERATIONS,
            max_message_bytes: 50 * 1024 * 1024,
            max_parsed_bytes: None,
            max_connections: 1024,
            header_seconds: 60,
            connection_seconds: None,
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
        ensure!(
            self.max_parsed_bytes
                .is_none_or(|bytes| (1024 * 1024..=MAX_PARSED).contains(&bytes)),
            "server.limits.maxParsedBytes must be from 1 MiB to 4 GiB"
        );
        let count = 1..=1_000_000;
        ensure!(
            count.contains(&self.max_connections)
                && count.contains(&self.max_push_operations)
                && count.contains(&self.max_subscriptions)
                && count.contains(&self.max_package_subscriptions)
                && count.contains(&self.max_running_queries)
                && self.max_query_cost > 0
                && (1..=3600).contains(&self.header_seconds)
                && self
                    .connection_seconds
                    .is_none_or(|n| count.contains(&(n as usize))),
            "a limit in server.limits is out of range"
        );
        Ok(())
    }
    /// These limits, with those of the platform.
    pub fn on_platform(&self) -> Self {
        let mut limits = self.clone();
        if let Some(platform) = self.platform {
            let most = platform.max_request();
            let routes = limits.route_body_bytes.values_mut();
            for bytes in routes.chain([&mut limits.max_body_bytes]) {
                *bytes = most.min(*bytes);
            }
        }
        limits
    }
    /// How many of the connections can be event streams and WebSockets. They
    /// last for as long as the client likes, so they cannot take the last
    /// places.
    pub fn max_streams(&self) -> usize {
        let max = self.max_connections;
        max - (max / 8).max(1).min(max - 1)
    }
    /// Ends when a connection of a subscription that opens now has to end.
    #[cfg(feature = "native")]
    pub(crate) fn connection_end(&self) -> impl Future<Output = ()> + Send + use<> {
        let limit = self.connection_seconds.map(std::time::Duration::from_secs);
        async move {
            match limit {
                Some(limit) => ph_rt::time::sleep(limit).await,
                None => std::future::pending().await,
            }
        }
    }
    /// The platform has the connections, so it ends them.
    #[cfg(not(feature = "native"))]
    pub(crate) fn connection_end(&self) -> std::future::Pending<()> {
        std::future::pending()
    }
    /// The largest body for this GraphQL path without the mount prefix.
    pub fn body(&self, path: &str) -> usize {
        self.route_body_bytes
            .get(path)
            .copied()
            .unwrap_or(self.max_body_bytes)
    }
    /// The room for the values of all requests. A usual operation of a sync
    /// push weighs about seven times its text, and one caller has half of this.
    pub(crate) fn parsed(&self) -> usize {
        let routes = self.route_body_bytes.values();
        let sizes = routes.chain([&self.max_body_bytes, &self.max_message_bytes]);
        let largest = sizes.max().copied().unwrap_or_default();
        let usual = largest.saturating_mul(16).max(256 * 1024 * 1024);
        self.max_parsed_bytes.unwrap_or(usual)
    }
    pub(crate) fn push(&self, path: &str) -> usize {
        let own = self.route_body_bytes.get(path).copied();
        own.or(self.max_push_bytes).unwrap_or(self.max_body_bytes)
    }
}

/// One line of running queries per caller, so that a busy caller waits for
/// itself and not for the others.
#[derive(Clone, Default)]
pub(crate) struct Callers(Arc<Mutex<HashMap<String, Arc<Semaphore>>>>);
impl Callers {
    pub(crate) fn line(&self, caller: &str, limit: usize) -> Arc<Semaphore> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// A body that fits finds a place for its values too.
    #[test]
    fn the_largest_usual_push_finds_room() {
        let signer = json!({"user":{"address":"0x000000000000000000000000000000000000aaaa",
                "networkId":"eip155","chainId":1},
            "app":{"name":"connect","key":format!("did:key:{}", "z".repeat(49))},
            "signatures":[["1764547200","k".repeat(44),"h".repeat(28),"h".repeat(28),
                format!("0x{}", "s".repeat(128))]]});
        for context in [json!({}), json!({ "signer": signer })] {
            let id = "01a2c040-2f6a-716a-98f2-87fbf1330e14";
            let time = "2026-12-01T00:00:00.000Z";
            let row = json!({
                "operation":{"index":100,"skip":0,"timestampUtcMs":time,"id":"i".repeat(32),
                    "hash":"h".repeat(28),"action":{"id":id,"type":"SET_GOAL","scope":"global",
                    "timestampUtcMs":time,"input":{"goal":"A goal"},"context":context}},
                "context":{"documentId":id,"documentType":"lab/sprint","scope":"global",
                    "branch":"main","ordinal":100},
            });
            let text = row.to_string();
            let limits = Limits::default();
            let count = limits.max_body_bytes.div_ceil(text.len());
            let weight = ph_wire::Weight::of(text.as_bytes()).total() * count;
            assert!(weight < limits.parsed() / 2, "{count} operations: {weight}");
        }
    }
}
