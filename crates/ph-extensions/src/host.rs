//! The code of packages, wherever it runs. A native server starts Node
//! processes for it. Another host implements [`PackageHost`].
use crate::{PackageEntry, Result, Value, calls::Services, json};
use anyhow::ensure;
use bytes::Bytes;
use futures::{Stream, StreamExt};
use ph_api::{Events, RequestContext, SubscriptionPlace};
use ph_model_js::NodeOptions;
use std::{any::Any, collections::BTreeSet, pin::Pin, sync::Arc, time::Duration};

/// Starts the exports of packages. See [`PackageEntry::on`].
///
/// A start is an asynchronous call, so a host can load the code from a store
/// and run it in an isolate of its platform.
#[async_trait::async_trait]
pub trait PackageHost: Send + Sync + 'static {
    /// Start one export and wait for its description. `server` is the server
    /// that the export belongs to. A tool that only calls a function has none.
    async fn start(
        &self,
        entry: &PackageEntry,
        options: &NodeOptions,
        server: Option<&ph_api::Host>,
    ) -> Result<Arc<dyn Code>>;
}

/// The code of one export that a host started. The requests and answers have
/// the form that `extension.mjs` reads and writes.
#[async_trait::async_trait]
pub trait Code: Send + Sync + 'static {
    /// How the export describes itself, such as the name and the SDL of a
    /// subgraph.
    fn description(&self) -> &Value;
    /// Send one request. The time of a start that is necessary first does not
    /// count towards `limit`.
    async fn call(&self, request: Value, scope: CallScope<'_>, limit: Duration) -> Result<Value>;
    /// Send a request to a route, with the body of its caller as a stream.
    async fn http(
        &self,
        request: Value,
        ctx: RequestContext,
        write: bool,
        body: Option<ByteStream>,
    ) -> Result<HttpReply>;
    /// Open a subscription. The host keeps `place` until it ends.
    async fn subscribe(
        &self,
        request: Value,
        ctx: RequestContext,
        place: SubscriptionPlace,
    ) -> Result<Events>;
    /// Get ready for one call of a piece, before its time counts.
    async fn reserve(&self) -> Result<PieceProcess> {
        Ok(PieceProcess::default())
    }
    /// The identity of the code, if it should run only while there is work for
    /// it, because something else has to start for it.
    fn on_demand(&self) -> Option<String> {
        None
    }
    /// Whether the code has tables that can keep the position of a processor.
    fn has_tables(&self) -> bool {
        false
    }
    /// Whether the database of the code has one session. A call then waits as
    /// long as another one has a transaction open.
    fn has_one_session(&self) -> bool {
        false
    }
    /// Each process of the code that starts from now on replays this before its
    /// first call. False if the code has one process for its whole life.
    fn replays(&self, _: Arc<crate::Replay>) -> bool {
        false
    }
    /// Start the code again if it ended.
    async fn ready(&self) -> Result<()> {
        Ok(())
    }
    /// Whether the code ended although nobody closed it.
    async fn ended(&self) -> Option<Ended> {
        None
    }
    /// Whether the code still answers while one of its calls takes too long. If
    /// it does not, another call can be the one that blocks it.
    async fn answers(&self) -> bool {
        true
    }
    /// End the code and wait for that. A server that removes a subgraph drops
    /// the code instead, after the last request that uses it. So a host that
    /// keeps something open for the code also needs a `Drop`.
    async fn close(&self) -> Result<()>;
}

/// Why code ended that should run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ended {
    /// Its own work can have been the reason.
    ByItself,
    /// Another export ended the place that both ran in, or the connection to
    /// that place ended.
    ByAnother,
}

/// What the code may reach while it answers one request.
#[derive(Default)]
pub struct CallScope<'a> {
    pub context: Option<&'a RequestContext>,
    /// Whether the code may change documents.
    pub write: bool,
    /// The workflow step that calls a piece.
    pub piece: Option<&'a dyn PieceHost>,
    /// From [`Code::reserve`].
    pub process: Option<PieceProcess>,
}
impl<'a> CallScope<'a> {
    /// What answers the calls of the code to the server during this request.
    pub fn services(&self, request: &Value) -> Services<'a> {
        Services::new(request, self.context, self.write).step(self.piece)
    }
}

/// What a host keeps for one call of a piece. It gets it back with the call,
/// or drops it.
#[derive(Default)]
pub struct PieceProcess(Option<Box<dyn Any + Send + Sync>>);
impl PieceProcess {
    pub fn new(kept: impl Any + Send + Sync) -> Self {
        Self(Some(Box::new(kept)))
    }
    pub fn get<T: Any>(&self) -> Option<&T> {
        self.0.as_ref()?.downcast_ref()
    }
}

/// Other calls of pieces took all places for too long, so this one never began.
#[derive(Debug)]
pub struct Crowded;
impl std::fmt::Display for Crowded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("other workflow pieces work already, and none ended in time")
    }
}
impl std::error::Error for Crowded {}

/// Services a workflow gives one piece call. The worker holds no handle to
/// them, and none outlives the call.
#[async_trait::async_trait]
pub trait PieceHost: Send + Sync {
    async fn call(&self, method: &str, arguments: Value) -> Result<Value>;
    /// The call is about to get data of these documents from the Reactor.
    async fn handed(&self, _documents: BTreeSet<String>) -> Result<()> {
        Ok(())
    }
}
#[derive(Default)]
pub struct PieceCall<'a> {
    pub arguments: Value,
    pub context: Option<&'a RequestContext>,
    pub write: bool,
    pub host: Option<&'a dyn PieceHost>,
    pub timeout: Option<Duration>,
    /// From [`Node::reserve`]. Without it, a process may have to start first.
    pub process: Option<PieceProcess>,
}

pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>;
pub struct HttpReply {
    pub head: Value,
    pub body: ByteStream,
}

pub async fn execute_package(
    specifier: &str,
    export: &str,
    args: Vec<Value>,
    options: NodeOptions,
) -> Result<Value> {
    let entry = PackageEntry::trusted(specifier, export, "function", Value::Null);
    invoke(entry, args, options).await
}
pub async fn invoke(entry: PackageEntry, args: Vec<Value>, options: NodeOptions) -> Result<Value> {
    ensure!(entry.kind() == "function", "expected a function export");
    let node = Node::open(entry, options).await?;
    let value = node
        .request(json!({"method":"invoke","args":args}), None, false)
        .await?;
    node.close().await?;
    Ok(value)
}

/// What TypeScript tells a processor about its host.
pub(crate) fn describe_host(host: &ph_api::Host) -> Result<Value> {
    let policy = host.read_settings(|auth| auth.policy())?;
    Ok(
        json!({"key":host.reactor.identity().did(),"address":host.reactor.subject().address,
        "requiresPerson":policy != ph_identity::AuthorizationPolicy::Open}),
    )
}

struct Running {
    entry: PackageEntry,
    options: NodeOptions,
    code: Arc<dyn Code>,
}
/// One export of a package that runs, on the host of its entry.
#[derive(Clone)]
pub struct Node(Arc<Running>);
impl Node {
    pub async fn open(entry: PackageEntry, options: NodeOptions) -> Result<Self> {
        Self::open_with(entry, options, None).await
    }
    pub(crate) async fn open_with(
        entry: PackageEntry,
        options: NodeOptions,
        setup: Option<ph_api::Host>,
    ) -> Result<Self> {
        let code = match &entry.host {
            Some(host) => host.start(&entry, &options, setup.as_ref()).await?,
            #[cfg(feature = "native")]
            None => {
                crate::node::Processes
                    .start(&entry, &options, setup.as_ref())
                    .await?
            }
            #[cfg(not(feature = "native"))]
            None => anyhow::bail!(
                "{} {} of {} cannot run, because this server has no host for the code of packages",
                entry.kind(),
                entry.export(),
                entry.owner()
            ),
        };
        Ok(Self(Arc::new(Running {
            entry,
            options,
            code,
        })))
    }
    pub fn description(&self) -> &Value {
        self.0.code.description()
    }
    pub fn package(&self) -> Option<&str> {
        self.0.entry.package.as_ref().map(|p| p.name.as_str())
    }
    pub fn kind(&self) -> &str {
        self.0.entry.kind()
    }
    pub fn export(&self) -> &str {
        self.0.entry.export()
    }
    /// Call a block using only the per-call Reactor facade and services granted
    /// by the workflow host. The entry itself was resolved when mounting the
    /// package. The step's own deadline replaces the package default.
    pub async fn piece(&self, call: PieceCall<'_>) -> Result<Value> {
        let mut request = call.arguments;
        ensure!(
            self.0.entry.kind() == "piece" && request.is_object(),
            "expected an installed workflow piece"
        );
        request["method"] = json!("piece");
        request["reactor"] = json!(call.context.is_some());
        let scope = CallScope {
            context: call.context,
            write: call.write,
            piece: call.host,
            process: call.process,
        };
        let timeout = call.timeout.unwrap_or(self.0.options.timeout);
        self.0.code.call(request, scope, timeout).await
    }
    /// Get a process for one call of a piece, before the time of the call
    /// counts. Nothing was sent yet, so a failure here is no lost answer.
    pub async fn reserve(&self) -> Result<PieceProcess> {
        self.0.code.reserve().await
    }
    pub async fn handle_http(
        &self,
        ctx: &RequestContext,
        method: &str,
        mut input: Value,
        write: bool,
    ) -> Result<Value> {
        ensure!(
            matches!(method, "http" | "webhook" | "webhookPolicy"),
            "invalid route method"
        );
        input["method"] = json!(method);
        if method == "http" {
            use base64::{Engine, engine::general_purpose::STANDARD};
            let mut response = self.stream_http(ctx.clone(), input, write, None).await?;
            let mut bytes = vec![];
            while let Some(chunk) = response.body.next().await {
                let data = chunk?;
                ensure!(
                    bytes.len() + data.len() <= 8 * 1024 * 1024,
                    "use stream_http for a large response"
                );
                bytes.extend_from_slice(&data);
            }
            response.head["body"] = json!(STANDARD.encode(bytes));
            return Ok(response.head);
        }
        self.request(input, Some(ctx), write).await
    }
    pub async fn stream_http(
        &self,
        ctx: RequestContext,
        mut request: Value,
        write: bool,
        body: Option<ByteStream>,
    ) -> Result<HttpReply> {
        request["method"] = json!("http");
        self.0.code.http(request, ctx, write, body).await
    }
    pub(crate) async fn subscribe(
        &self,
        mut request: Value,
        ctx: RequestContext,
        place: SubscriptionPlace,
    ) -> Result<Events> {
        request["method"] = json!("subscribe");
        self.0.code.subscribe(request, ctx, place).await
    }
    pub(crate) fn on_demand(&self) -> Option<String> {
        self.0.code.on_demand()
    }
    pub(crate) fn has_tables(&self) -> bool {
        self.0.code.has_tables()
    }
    pub(crate) fn has_one_session(&self) -> bool {
        self.0.code.has_one_session()
    }
    pub(crate) fn replays(&self, replay: Arc<crate::Replay>) -> bool {
        self.0.code.replays(replay)
    }
    /// Start the code if it does not run.
    pub(crate) async fn start(&self) -> Result<()> {
        self.0.code.ready().await
    }
    pub(crate) async fn ended(&self) -> Option<Ended> {
        self.0.code.ended().await
    }
    pub(crate) async fn answers(&self) -> bool {
        self.0.code.answers().await
    }
    pub(crate) fn timeout(&self) -> Duration {
        self.0.options.timeout
    }
    pub(crate) fn max_frame_bytes(&self) -> usize {
        self.0.options.max_frame_bytes
    }
    /// Run a processor handler with the time that its batch needs.
    pub(crate) async fn run(
        &self,
        request: Value,
        ctx: &RequestContext,
        write: bool,
        limit: Duration,
    ) -> Result<Value> {
        let scope = CallScope {
            context: Some(ctx),
            write,
            ..Default::default()
        };
        self.0.code.call(request, scope, limit).await
    }
    pub(crate) async fn request(
        &self,
        request: Value,
        ctx: Option<&RequestContext>,
        write: bool,
    ) -> Result<Value> {
        let scope = CallScope {
            context: ctx,
            write,
            ..Default::default()
        };
        self.0.code.call(request, scope, self.timeout()).await
    }
    pub async fn close(&self) -> Result<()> {
        self.0.code.close().await
    }
}
