mod changes;
mod connection;
mod http;
mod pool;
mod process;
mod source;
mod streams;
use crate::{
    ByteStream, CallScope, Code, Database, Ended, HttpReply, NodeOptions, PackageEntry,
    PackageHost, PieceHost, PieceProcess, Result, Value, async_trait, calls::Listeners,
    host::describe_host, json,
};
use anyhow::{Context, bail, ensure};
use connection::Connection;
use ph_api::RequestContext;
use ph_packages::VerifiedPackage;
use pool::Reserved;
pub use process::SharedProcess;
pub(crate) use process::forward;
use process::{Lease, Process};
use std::{collections::BTreeSet, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStderr, ChildStdin, ChildStdout, Command},
    sync::Mutex,
};

/// What a single request may reach while it runs.
#[derive(Default)]
struct Scope<'a> {
    context: Option<&'a RequestContext>,
    write: bool,
    transfer: Option<&'a mut http::Transfer>,
    listeners: Option<&'a Listeners>,
    piece: Option<&'a dyn PieceHost>,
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
/// The host of a native server.
pub(crate) struct Processes;
#[async_trait]
impl PackageHost for Processes {
    async fn start(
        &self,
        entry: &PackageEntry,
        options: &NodeOptions,
        server: Option<&ph_api::Host>,
    ) -> Result<Arc<dyn Code>> {
        let (session, description) = Connection::start_in_time(entry, options, server).await?;
        let session = session.0.clone();
        let (live, idle) = match entry.kind() {
            "piece" => (None, Some(session)),
            _ => (Some(session), None),
        };
        let worker = Arc::new(Worker {
            setup: server.cloned(),
            entry: entry.clone(),
            options: options.clone(),
            description,
            live: Mutex::new(live),
            pool: pool::Pool::new(idle),
            closing: Default::default(),
        });
        pool::watch(&worker);
        Ok(Arc::new(Local(worker)))
    }
}

/// An export in a process of this computer.
#[derive(Clone)]
struct Local(Arc<Worker>);
#[async_trait]
impl Code for Local {
    fn description(&self) -> &Value {
        &self.0.description
    }
    async fn call(
        &self,
        request: Value,
        mut scope: CallScope<'_>,
        limit: Duration,
    ) -> Result<Value> {
        let process = scope.process.take();
        let scope = Scope {
            context: scope.context,
            write: scope.write,
            piece: scope.piece,
            ..Default::default()
        };
        if self.0.entry.kind() == "piece" {
            let (_turn, process) = match process {
                Some(process) => (None, process),
                None => {
                    let turn = self.0.pool.turn().await?;
                    (Some(turn), self.reserve().await?)
                }
            };
            let process = process.get::<Reserved>();
            let process = process.context("expected a process of this host")?;
            let connection = process.connection();
            return self.exchange_with(connection, request, scope, limit).await;
        }
        // A new process must not lose its start to the limit of one call.
        let worker = self.connection().await?;
        self.exchange_with(&worker, request, scope, limit).await
    }
    async fn http(
        &self,
        request: Value,
        ctx: RequestContext,
        write: bool,
        body: Option<ByteStream>,
    ) -> Result<HttpReply> {
        self.stream_http(request, ctx, write, body).await
    }
    async fn subscribe(
        &self,
        request: Value,
        ctx: RequestContext,
        place: ph_api::SubscriptionPlace,
    ) -> Result<ph_api::Events> {
        self.open_stream(request, ctx, place).await
    }
    async fn reserve(&self) -> Result<PieceProcess> {
        Ok(PieceProcess::new(self.free_process().await?))
    }
    async fn ready(&self) -> Result<()> {
        self.connection().await?;
        Ok(())
    }
    async fn ended(&self) -> Option<Ended> {
        let live = self.0.live.lock().await;
        if let Some(connection) = &*live
            && connection.lost_to_another().await
        {
            return Some(Ended::ByAnother);
        }
        let runs = live.as_ref().is_some_and(|c| c.alive());
        (!runs && !self.0.closing.is_cancelled()).then_some(Ended::ByItself)
    }
    async fn close(&self) -> Result<()> {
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
impl Local {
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
    fn overdue(&self, action: &str) -> anyhow::Error {
        self.0.entry.overdue(action, self.0.options.timeout)
    }
}
