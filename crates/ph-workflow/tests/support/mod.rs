//! A running engine for tests: routes, scheduler and a way to wait for it.
use anyhow::{Context, Result};
use ph_api::{Api, ApiBuilder, Host, Identity};
use ph_extensions::{CancellationToken, Task};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::Reactor;
use ph_secrets::{MasterKey, Vault};
use ph_store::{Commit, MemoryStore, Store};
use ph_workflow::*;
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub use crate::places::Place;

pub fn flow(id: &str, trigger: Value, steps: Vec<Value>) -> Result<Workflow> {
    let mut previous = trigger["id"].as_str().unwrap_or("start").to_owned();
    let mut edges = vec![];
    for step in &steps {
        let next = step["id"].as_str().context("step id")?;
        edges.push(
            json!({"id":format!("{previous}-{next}"),"from":previous,"to":next,"port":"next"}),
        );
        previous = next.into();
    }
    let trigger = if trigger.is_null() {
        json!({"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"manual"})
    } else {
        trigger
    };
    Ok(serde_json::from_value(
        json!({"id":id,"definition":{"trigger":trigger,"steps":steps,"edges":edges}}),
    )?)
}
const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";
/// The two GraphQL APIs for an administrator.
pub async fn api(engine: &Engine, store: &Arc<dyn Store>) -> Result<(Api, Identity)> {
    let policy = AuthorizationPolicy::DocumentPermissions;
    let permissions = Authorization::new(policy, [ADMIN.into()], true);
    let credentials = Credentials::default();
    let key = AppKey::generate();
    let claims = Claims {
        address: ADMIN.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    credentials.grant(&claims, None)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let token = key.bearer(ADMIN, "eip155", 1, now, 3600, None)?;
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let host = Host::new(reactor, permissions, credentials);
    let admin = host.authenticate(Some(&token))?;
    let vault = Vault::open(store.clone(), MasterKey::generate()).await?;
    let graph = RuntimeGraph::new(engine.clone(), vault, RuntimeOptions::default());
    let api = ApiBuilder::new(host).graph(graph)?.graph(engine.clone())?;
    Ok((api.build()?, admin))
}

pub fn memory() -> Arc<dyn Store> {
    Arc::new(MemoryStore::default())
}
/// Add to `batch` what says that the lists of runs do not have each run. A test
/// that writes the row of a run needs it, as for a run of an earlier version.
pub async fn unlisted(store: &Arc<dyn Store>, batch: &mut Commit) -> Result<()> {
    let slots = store.get("workflow.scheduler", "slots").await?;
    let mut pool = slots
        .value
        .unwrap_or_else(|| json!({"pending":[],"active":{},"waiting":{},"parked":[]}));
    pool.as_object_mut().context("slots")?.remove("indexed");
    batch.put("workflow.scheduler", "slots", pool);
    Ok(())
}
pub struct Server {
    pub http: ph_api::Server,
    pub base: String,
    pub stop: CancellationToken,
    pub task: tokio::task::JoinHandle<Result<()>>,
}
/// The routes and the scheduler of one engine, as a host runs them.
pub async fn serve(builder: Builder) -> Result<(Engine, Server)> {
    let port = std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .port();
    let base = format!("http://127.0.0.1:{port}");
    let engine = builder.public_url(&base)?.build()?;
    let http = ph_api::serve_router(
        webhooks(engine.clone()),
        format!("127.0.0.1:{port}").parse()?,
    )
    .await?;
    let stop = CancellationToken::new();
    let task = tokio::spawn({
        let (engine, stop) = (engine.clone(), stop.clone());
        async move { Task::run(&engine, stop).await }
    });
    Ok((
        engine,
        Server {
            http,
            base,
            stop,
            task,
        },
    ))
}
impl Server {
    pub async fn stop(self) -> Result<()> {
        self.stop.cancel();
        self.task.await??;
        self.http.stop().await?;
        Ok(())
    }
}
pub async fn until<T>(what: &str, mut ready: impl AsyncFnMut() -> Result<Option<T>>) -> Result<T> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        if let Some(value) = ready().await? {
            return Ok(value);
        }
        anyhow::ensure!(tokio::time::Instant::now() < deadline, "waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
pub async fn ended(engine: &Engine, id: &str) -> Result<Run> {
    let ended = until("the run to end", async || {
        Ok(Some(engine.get(id).await?).filter(|run| run.status.terminal()))
    });
    match ended.await {
        Ok(run) => Ok(run),
        Err(e) => Err(e.context(format!("{:?}", engine.get(id).await?))),
    }
}

/// The messages of a level and of the more serious ones.
#[derive(Clone)]
pub struct Log(Arc<std::sync::Mutex<Vec<String>>>, tracing::Level);
impl Log {
    pub fn of(level: tracing::Level) -> Self {
        // A test without a log can be the first to reach a message. `tracing`
        // could then keep that nobody wants it, also for this test.
        let _ = tracing::subscriber::set_global_default(Undecided);
        Self(Default::default(), level)
    }
    pub fn text(&self) -> String {
        self.0.lock().unwrap().join(" ")
    }
}
/// It wants nothing, but each message has to ask again.
struct Undecided;
impl tracing::Subscriber for Undecided {
    fn register_callsite(
        &self,
        _: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        tracing::subscriber::Interest::sometimes()
    }
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        false
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}
impl tracing::field::Visit for Log {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let line = format!("{field}={value:?}");
        self.0.lock().unwrap().push(line);
    }
}
impl tracing::Subscriber for Log {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        *metadata.level() <= self.1
    }
    fn new_span(&self, span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        span.record(&mut self.clone());
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut self.clone());
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}
