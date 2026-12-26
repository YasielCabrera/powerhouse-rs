mod changes;
mod connection;
mod http;
mod pool;
mod process;
mod source;
mod streams;
use crate::{Database, Result, Value, json};
use anyhow::{Context, bail, ensure};
use connection::Connection;
pub use http::{ByteStream, HttpReply};
use ph_api::RequestContext;
pub use ph_model_js::{NodeOptions, Output};
use ph_packages::VerifiedPackage;
pub use pool::PieceProcess;
pub use process::SharedProcess;
pub(crate) use process::forward;
use process::{Lease, Process};
use std::{collections::BTreeSet, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStderr, ChildStdin, ChildStdout, Command},
    sync::Mutex,
};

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
/// What a single request may reach while it runs.
#[derive(Default)]
pub(crate) struct Scope<'a> {
    context: Option<&'a RequestContext>,
    write: bool,
    transfer: Option<&'a mut http::Transfer>,
    listeners: Option<&'a streams::Listeners>,
    piece: Option<&'a dyn PieceHost>,
}

/// An operator-approved entrypoint. Reverify immutable artifacts before
/// every cold worker start, including restarts caused by a trapped extension.
#[derive(Clone)]
pub struct PackageEntry {
    pub(crate) specifier: String,
    pub(crate) export: String,
    pub(crate) kind: String,
    pub(crate) options: Value,
    pub(crate) package: Option<Arc<VerifiedPackage>>,
    pub(crate) database: Option<Arc<Database>>,
    pub(crate) shared: Option<Arc<SharedProcess>>,
}
impl PackageEntry {
    pub fn approved(package: Arc<VerifiedPackage>, index: usize) -> Result<Self> {
        let entry = package
            .extensions
            .get(index)
            .context("missing package extension")?;
        Ok(Self {
            specifier: entry
                .path
                .to_str()
                .context("invalid extension path")?
                .to_owned(),
            export: entry.export.clone(),
            kind: entry.kind.clone(),
            options: entry.options.clone(),
            package: Some(package),
            database: None,
            shared: None,
        })
    }
    /// Set a host-controlled option on top of the package's own.
    pub fn option(mut self, name: &str, value: Value) -> Self {
        if !self.options.is_object() {
            self.options = json!({});
        }
        self.options[name] = value;
        self
    }
    /// The default database, for an entry that has no other one.
    pub fn database(mut self, database: Arc<Database>) -> Self {
        self.database = Some(database);
        self
    }
    /// Run in one process with the other exports of the package.
    pub fn shared(mut self, process: Arc<SharedProcess>) -> Self {
        self.shared = Some(process);
        self
    }
    /// Explicit development use only. No path in a received document is
    /// ever passed here. Importing JavaScript executes trusted application code.
    pub fn trusted(specifier: &str, export: &str, kind: &str, options: Value) -> Self {
        Self {
            specifier: specifier.to_owned(),
            export: export.to_owned(),
            kind: kind.to_owned(),
            options,
            package: None,
            database: None,
            shared: None,
        }
    }
    pub fn kind(&self) -> &str {
        &self.kind
    }
    pub fn options(&self) -> &Value {
        &self.options
    }
    /// Override only the settings passed to the plugin factory. Execution
    /// capabilities come from the approved manifest itself.
    pub fn plugin_config(mut self, config: &serde_json::Map<String, Value>) -> Result<Self> {
        ensure!(self.kind == "plugin", "expected a plugin export");
        if self.options.is_null() {
            self.options = json!({});
        }
        ensure!(self.options.is_object(), "invalid plugin options");
        self.options["config"] = json!(config);
        Ok(self)
    }
    pub fn export(&self) -> &str {
        &self.export
    }
    pub fn specifier(&self) -> &str {
        &self.specifier
    }
    /// The name that a log shows.
    pub(crate) fn owner(&self) -> &str {
        self.package.as_ref().map_or(&self.specifier, |p| &p.name)
    }
    fn overdue(&self, action: &str, limit: Duration) -> anyhow::Error {
        let (package, extension) = (self.owner(), self.export());
        let seconds = limit.as_secs_f64();
        let message = format!("{package} did not {action} in {seconds} seconds");
        tracing::warn!(target: ph_model_js::LOG_TARGET, package, extension, "{message}");
        ph_api::Refusal::timeout(message).into()
    }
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
    let policy = host.read_permissions(|auth| auth.policy())?;
    Ok(
        json!({"key":host.reactor.identity().did(),"address":host.reactor.subject().address,
        "requiresPerson":policy != ph_identity::AuthorizationPolicy::Open}),
    )
}

/// Read the files of a package again without stopping the other work of this
/// thread. A server with one CPU has only one.
pub(crate) async fn check(package: &Arc<VerifiedPackage>) -> Result<()> {
    let package = package.clone();
    Ok(tokio::task::spawn_blocking(move || package.recheck()).await??)
}

impl Connection {
    async fn start_in_time(
        entry: &PackageEntry,
        options: &NodeOptions,
        host: Option<&ph_api::Host>,
    ) -> Result<(Lease, Value)> {
        let limit = options.startup_timeout.max(options.timeout);
        tokio::time::timeout(limit, Self::start(entry, options, host))
            .await
            .map_err(|_| entry.overdue("start", limit))?
    }
    async fn start(
        entry: &PackageEntry,
        options: &NodeOptions,
        host: Option<&ph_api::Host>,
    ) -> Result<(Lease, Value)> {
        loop {
            let session = Process::join(entry, options).await?;
            match session.open(entry, options, host).await {
                Ok(description) => return Ok((session, description)),
                // Another export can have ended the process. The one that did
                // has its own process from now on, so this ends.
                Err(_) if session.lost_to_another().await => {}
                Err(error) => return Err(error),
            }
        }
    }
    async fn open(
        self: &Arc<Self>,
        entry: &PackageEntry,
        options: &NodeOptions,
        host: Option<&ph_api::Host>,
    ) -> Result<Value> {
        let session = self;
        let approved = match &entry.package {
            Some(package) => Some(package.approved_paths()),
            None => options.approved_sources.clone(),
        };
        let approved = approved.as_ref().map(|paths| {
            paths
                .iter()
                .map(|p| dunce::simplified(p))
                .collect::<Vec<_>>()
        });
        // A piece has no analytics, and it must be idle between its calls.
        if let Some(host) = host.filter(|_| entry.kind() != "piece") {
            let context = setup_context(host, entry.kind());
            session.serve_background(context, entry.kind() != "processor");
            changes::forward(session, host, options.timeout);
        }
        let setup = host.map(|h| setup_context(h, entry.kind()));
        session
            .exchange(
                json!({"method":"open","background":session.background(),"kind":entry.kind,"specifier":entry.specifier,
            "export":entry.export,"options":entry.options,"approvedSources":approved,
            "package":entry.package.as_ref().map(|p|&p.name),"prefix":host.map(|h|&h.prefix),
            "database":entry.database.as_ref().map(|d|d.description()),
            "key":host.map(|h|h.reactor.identity().did()),"host":host.map(describe_host).transpose()?,"publicOrigin":host.and_then(|h|h.trust.public())}),
                setup.as_ref(),
                false,None,
            )
            .await
    }
}
/// The setup of a processor reads like its deliveries. Everything else starts
/// without rights and gets the context of each caller.
fn setup_context(host: &ph_api::Host, kind: &str) -> RequestContext {
    match kind {
        "processor" => host.processor_context(),
        _ => host.request(Default::default()),
    }
}
struct Worker {
    setup: Option<ph_api::Host>,
    entry: PackageEntry,
    options: NodeOptions,
    description: Value,
    live: Mutex<Option<Arc<Connection>>>,
    /// The processes of a piece, which has none in `live`.
    pool: pool::Pool,
    closing: ph_sdk::CancellationToken,
}
#[derive(Clone)]
pub struct Node(Arc<Worker>);
impl Node {
    pub async fn open(entry: PackageEntry, options: NodeOptions) -> Result<Self> {
        Self::open_with(entry, options, None).await
    }
    pub(crate) async fn open_with(
        entry: PackageEntry,
        options: NodeOptions,
        setup: Option<ph_api::Host>,
    ) -> Result<Self> {
        let (session, description) =
            Connection::start_in_time(&entry, &options, setup.as_ref()).await?;
        let session = session.0.clone();
        let (live, idle) = match entry.kind() {
            "piece" => (None, Some(session)),
            _ => (Some(session), None),
        };
        let worker = Arc::new(Worker {
            setup,
            entry,
            options,
            description,
            live: Mutex::new(live),
            pool: pool::Pool::new(idle),
            closing: Default::default(),
        });
        pool::watch(&worker);
        Ok(Self(worker))
    }
    pub fn description(&self) -> &Value {
        &self.0.description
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
        let scope = Scope {
            context: call.context,
            write: call.write,
            piece: call.host,
            ..Default::default()
        };
        let (_turn, process) = match call.process {
            Some(process) => (None, process),
            None => {
                let turn = self.0.pool.turn().await?;
                (Some(turn), self.reserve().await?)
            }
        };
        let timeout = call.timeout.unwrap_or(self.0.options.timeout);
        self.exchange_with(process.connection(), request, scope, timeout)
            .await
    }
    pub fn package(&self) -> Option<&str> {
        self.0.entry.package.as_ref().map(|p| p.name.as_str())
    }
    pub fn export(&self) -> &str {
        self.0.entry.export()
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
            use futures::StreamExt;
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
    /// The running worker, or a new one. A start imports the package again, so
    /// it has the startup deadline and not the deadline of the waiting call.
    async fn connection(&self) -> Result<Lease> {
        tokio::select! {
            result = self.connect() => result,
            _ = self.0.closing.cancelled() => bail!("extension has retired"),
        }
    }
    async fn connect(&self) -> Result<Lease> {
        let mut live = self.0.live.lock().await;
        ensure!(!self.0.closing.is_cancelled(), "extension has retired");
        if let Some(lease) = live.as_ref().and_then(Process::lease) {
            return Ok(lease);
        }
        ensure!(
            self.0.entry.kind() != "plugin",
            "lifecycle plugin stopped, restart the host"
        );
        if let Some(connection) = &*live {
            // Its code cleans up before another process starts.
            connection.process.ended.cancelled().await;
        }
        let (lease, desc) = self.restart().await?;
        ensure!(desc == self.0.description, "extension changed on restart");
        *live = Some(lease.0.clone());
        Ok(lease)
    }
    /// Another process of the same package, and how it describes itself.
    async fn restart(&self) -> Result<(Lease, Value)> {
        Connection::start_in_time(&self.0.entry, &self.0.options, self.0.setup.as_ref()).await
    }
    /// Start the process if it does not run.
    pub(crate) async fn start(&self) -> Result<()> {
        self.connection().await?;
        Ok(())
    }
    pub(crate) fn timeout(&self) -> Duration {
        self.0.options.timeout
    }
    pub(crate) fn max_frame_bytes(&self) -> usize {
        self.0.options.max_frame_bytes
    }
    /// Whether the process ended although nobody closed it.
    pub(crate) async fn lost(&self) -> bool {
        !self.0.closing.is_cancelled()
            && self.0.live.lock().await.as_ref().is_none_or(|c| !c.alive())
    }
    /// Whether the process ended, and maybe not because of this export.
    pub(crate) async fn lost_to_another(&self) -> bool {
        match &*self.0.live.lock().await {
            Some(connection) => connection.lost_to_another().await,
            None => false,
        }
    }
    /// Run a processor handler with the time that its batch needs.
    pub(crate) async fn run(
        &self,
        request: Value,
        ctx: &RequestContext,
        write: bool,
        limit: Duration,
    ) -> Result<Value> {
        let scope = Scope {
            context: Some(ctx),
            write,
            ..Default::default()
        };
        self.request_in(request, scope, limit).await
    }
    pub(crate) async fn request(
        &self,
        request: Value,
        ctx: Option<&RequestContext>,
        write: bool,
    ) -> Result<Value> {
        let scope = Scope {
            context: ctx,
            write,
            ..Default::default()
        };
        self.request_in(request, scope, self.0.options.timeout)
            .await
    }
    async fn request_in(
        &self,
        request: Value,
        scope: Scope<'_>,
        timeout: Duration,
    ) -> Result<Value> {
        // A new process must not lose its start to the limit of one call.
        let worker = self.connection().await?;
        self.exchange_with(&worker, request, scope, timeout).await
    }
    async fn exchange_with(
        &self,
        worker: &Connection,
        request: Value,
        scope: Scope<'_>,
        timeout: Duration,
    ) -> Result<Value> {
        tokio::time::timeout(timeout, async {
            tokio::select! {
                result=worker.exchange_in(request,scope)=>result,
                _=self.0.closing.cancelled()=>bail!("extension has retired"),
            }
        })
        .await
        .map_err(|_| self.0.entry.overdue("answer", timeout))?
    }
    pub(crate) fn overdue(&self, action: &str) -> anyhow::Error {
        self.0.entry.overdue(action, self.0.options.timeout)
    }
    pub async fn close(&self) -> Result<()> {
        self.0.closing.cancel();
        let mut sessions = self.0.pool.drain();
        sessions.extend(self.0.live.lock().await.take());
        let limit = self.0.options.timeout.min(Duration::from_secs(5));
        let closed = sessions
            .iter()
            .filter(|s| s.alive())
            .map(|s| s.close(limit));
        let closed = futures::future::join_all(closed).await;
        closed.into_iter().collect()
    }
}
