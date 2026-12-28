//! One export of a package and its messages. A process of Node and an isolate
//! only carry them, so every host has the same calls, rights and limits.
mod changes;
mod connection;
mod http;
mod streams;
mod wire;
use crate::{
    NodeOptions, PackageEntry, PieceHost, Result, Value, calls::Listeners, host::describe_host,
    json,
};
use anyhow::{Context, bail, ensure};
pub(crate) use changes::Watched;
pub(crate) use connection::Connection;
pub(crate) use http::send;
use ph_api::RequestContext;
use ph_sdk::CancellationToken;
use std::{sync::Arc, time::Duration};
pub(crate) use streams::open as subscribe;
#[cfg(feature = "native")]
pub(crate) use wire::Routes;
pub use wire::{Frame, Kind};
pub(crate) use wire::{Held, Place, Wire, number};

/// What a single request may reach while it runs.
#[derive(Default)]
pub(crate) struct Scope<'a> {
    pub context: Option<&'a RequestContext>,
    pub write: bool,
    pub transfer: Option<&'a mut http::Transfer>,
    pub listeners: Option<&'a Listeners>,
    pub piece: Option<&'a dyn PieceHost>,
}

/// An export that a host has started, and starts again if its place ends.
#[async_trait::async_trait]
pub(crate) trait Export: Clone + Send + Sync + 'static {
    type Held: Held;
    fn entry(&self) -> &PackageEntry;
    fn options(&self) -> &NodeOptions;
    fn closing(&self) -> &CancellationToken;
    /// The running code, or a new start. `stream` is a subscription, which can
    /// need it for a long time.
    async fn connection(&self, stream: bool) -> Result<Self::Held>;

    async fn exchange_with(
        &self,
        connection: &Connection,
        request: Value,
        scope: Scope<'_>,
        timeout: Duration,
    ) -> Result<Value> {
        ph_rt::time::timeout(timeout, async {
            tokio::select! {
                result=connection.exchange_in(request,scope)=>result,
                _=self.closing().cancelled()=>bail!("extension has retired"),
            }
        })
        .await
        .map_err(|_| self.entry().overdue("answer", timeout))?
    }
    fn overdue(&self, action: &str) -> anyhow::Error {
        self.entry().overdue(action, self.options().timeout)
    }
}

/// How long code that is not blocked may take for an answer without work.
const PING: Duration = Duration::from_secs(2);
/// Whether the code answers a question that reaches no handler.
pub(crate) async fn answers(export: &impl Export) -> bool {
    let ping = async {
        let held = export.connection(false).await?;
        held.exchange(json!({"method":"ping"}), None, false, None)
            .await
    };
    matches!(ph_rt::time::timeout(PING, ping).await, Ok(Ok(_)))
}

/// The setup of a processor reads like its deliveries. Everything else starts
/// without rights and gets the context of each caller.
fn setup_context(host: &ph_api::Host, kind: &str) -> RequestContext {
    match kind {
        "processor" => host.processor_context(),
        _ => host.request(Default::default()),
    }
}

/// Serve what its code does without a request, as soon as it has a place.
pub(crate) fn attach(
    connection: &Arc<Connection>,
    entry: &PackageEntry,
    options: &NodeOptions,
    host: Option<&ph_api::Host>,
) {
    // A piece has no analytics, and it must be idle between its calls.
    let Some(host) = host.filter(|_| entry.kind() != "piece") else {
        return;
    };
    let context = setup_context(host, entry.kind());
    connection.serve_background(context, entry.kind() != "processor");
    changes::forward(connection, host, options.timeout);
}
/// Start an export in its place, and wait for its description. `specifier` is
/// its file there, and `approved` has the files that it may load.
pub(crate) async fn open(
    connection: &Connection,
    entry: &PackageEntry,
    host: Option<&ph_api::Host>,
    specifier: &str,
    approved: Value,
    database: Value,
) -> Result<Value> {
    let setup = host.map(|h| setup_context(h, entry.kind()));
    let request = json!({
        "method":"open",
        "background":connection.background(),
        "kind":entry.kind,
        "specifier":specifier,
        "export":entry.export,
        "options":entry.options,
        "network":entry.network,
        "approvedSources":approved,
        "package":entry.package.as_ref().map(|p|&p.name),
        "prefix":host.map(|h|&h.prefix),
        "database":database,
        "key":host.map(|h|h.reactor.identity().did()),
        "host":host.map(describe_host).transpose()?,
        "publicOrigin":host.and_then(|h|h.trust.public()),
    });
    connection
        .exchange(request, setup.as_ref(), false, None)
        .await
}
