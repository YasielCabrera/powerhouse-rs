mod pool;
mod process;
mod source;
use crate::{
    ByteStream, CallScope, Code, Database, Ended, HttpReply, NodeOptions, PackageEntry,
    PackageHost, PieceProcess, Result, Value, async_trait, json,
    link::{self, Connection, Export, Scope},
};
use anyhow::{Context, bail, ensure};
use ph_api::RequestContext;
use ph_packages::VerifiedPackage;
use pool::Reserved;
pub use process::SharedProcess;
pub(crate) use process::forward;
#[cfg(feature = "companion")]
pub(crate) use process::{Describe, command, launch};
use process::{Lease, Live, Process};
use std::{collections::BTreeSet, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStderr, ChildStdin, ChildStdout, Command},
    sync::Mutex,
};

/// Read the files of a package again without stopping the other work of this
/// thread. A server with one CPU has only one.
pub(crate) async fn check(package: &Arc<VerifiedPackage>) -> Result<()> {
    let package = package.clone();
    Ok(tokio::task::spawn_blocking(move || package.recheck()).await??)
}

async fn start_in_time(
    entry: &PackageEntry,
    options: &NodeOptions,
    host: Option<&ph_api::Host>,
) -> Result<(Lease, Value)> {
    let limit = options.startup_timeout.max(options.timeout);
    tokio::time::timeout(limit, start(entry, options, host))
        .await
        .map_err(|_| entry.overdue("start", limit))?
}
async fn start(
    entry: &PackageEntry,
    options: &NodeOptions,
    host: Option<&ph_api::Host>,
) -> Result<(Lease, Value)> {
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
    let approved = json!(approved);
    let database = entry.database.as_ref().map(|d| d.description());
    let database = json!(database);
    loop {
        let session = Process::join(entry, options).await?;
        let (approved, database) = (approved.clone(), database.clone());
        let specifier = &entry.specifier;
        link::attach(&session, entry, options, host);
        let opened = link::open(&session, entry, host, specifier, approved, database);
        match opened.await {
            Ok(description) => return Ok((session, description)),
            // Another export can have ended the process. The one that did
            // has its own process from now on, so this ends.
            Err(_) if session.lost_to_another().await => {}
            Err(error) => return Err(error),
        }
    }
}
struct Worker {
    setup: Option<ph_api::Host>,
    entry: PackageEntry,
    options: NodeOptions,
    description: Value,
    live: Mutex<Option<Live>>,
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
        let (session, description) = start_in_time(entry, options, server).await?;
        let session = session.live();
        let (live, idle) = match entry.kind() {
            "piece" => (None, Some(session.0)),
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
        let worker = self.connection(false).await?;
        self.exchange_with(&worker, request, scope, limit).await
    }
    async fn http(
        &self,
        request: Value,
        ctx: RequestContext,
        write: bool,
        body: Option<ByteStream>,
    ) -> Result<HttpReply> {
        link::send(self, request, ctx, write, body).await
    }
    async fn subscribe(
        &self,
        request: Value,
        ctx: RequestContext,
        place: ph_api::SubscriptionPlace,
    ) -> Result<ph_api::Events> {
        link::subscribe(self, request, ctx, place).await
    }
    async fn reserve(&self) -> Result<PieceProcess> {
        Ok(PieceProcess::new(self.free_process().await?))
    }
    fn has_one_session(&self) -> bool {
        let entry = &self.0.entry;
        let database = entry.database.as_ref();
        entry.options["database"] == "memory" || database.is_some_and(|d| d.has_one_session())
    }
    async fn ready(&self) -> Result<()> {
        self.connection(false).await?;
        Ok(())
    }
    async fn ended(&self) -> Option<Ended> {
        let live = self.0.live.lock().await;
        if let Some(connection) = live.as_ref().map(|live| &live.0)
            && connection.lost_to_another().await
        {
            return Some(Ended::ByAnother);
        }
        let runs = live.as_ref().is_some_and(|live| live.0.alive());
        (!runs && !self.0.closing.is_cancelled()).then_some(Ended::ByItself)
    }
    async fn answers(&self) -> bool {
        link::answers(self).await
    }
    async fn close(&self) -> Result<()> {
        self.0.closing.cancel();
        let mut sessions = self.0.pool.drain();
        sessions.extend(self.0.live.lock().await.take().map(|live| live.0));
        let limit = self.0.options.timeout.min(Duration::from_secs(5));
        let closed = sessions
            .iter()
            .filter(|s| s.alive())
            .map(|s| s.close(limit));
        let closed = futures::future::join_all(closed).await;
        closed.into_iter().collect()
    }
}
#[async_trait]
impl Export for Local {
    type Held = Lease;
    fn entry(&self) -> &PackageEntry {
        &self.0.entry
    }
    fn options(&self) -> &NodeOptions {
        &self.0.options
    }
    fn closing(&self) -> &ph_sdk::CancellationToken {
        &self.0.closing
    }
    /// A start imports the package again, so it has the startup deadline and
    /// not the deadline of the waiting call.
    async fn connection(&self, _: bool) -> Result<Lease> {
        tokio::select! {
            result = self.connect() => result,
            _ = self.0.closing.cancelled() => bail!("extension has retired"),
        }
    }
}
impl Local {
    async fn connect(&self) -> Result<Lease> {
        let mut live = self.0.live.lock().await;
        ensure!(!self.0.closing.is_cancelled(), "extension has retired");
        if let Some(lease) = live.as_ref().and_then(Lease::again) {
            return Ok(lease);
        }
        ensure!(
            self.0.entry.kind() != "plugin",
            "lifecycle plugin stopped, restart the host"
        );
        if let Some(connection) = live.as_ref().map(|live| &live.0) {
            // Its code cleans up before another process starts.
            connection.place_ended().await;
        }
        let (lease, desc) = self.restart().await?;
        ensure!(desc == self.0.description, "extension changed on restart");
        *live = Some(lease.live());
        Ok(lease)
    }
    /// Another process of the same package, and how it describes itself.
    async fn restart(&self) -> Result<(Lease, Value)> {
        start_in_time(&self.0.entry, &self.0.options, self.0.setup.as_ref()).await
    }
}
