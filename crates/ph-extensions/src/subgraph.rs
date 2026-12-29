use crate::{
    CancellationToken, Delivery, Node, NodeOptions, PackageEntry, Processor, RequestContext,
    Result, Succession, Task, Value, async_trait, json,
};
use anyhow::{Context, ensure};
use futures::StreamExt;
use ph_api::{Events, FieldRequest, OperationKind, Refusal, Scalars, Subgraph};
use ph_processors::{FactoryHost, HandlerFailed};
use ph_rt::{
    duty::{Budget, Changes, Duty, Next},
    time::{SystemTime, UNIX_EPOCH},
};
use ph_store::{Commit, Share, Store};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tracing::Instrument;

#[derive(Clone)]
pub struct NodeGraph {
    attached: bool,
    /// The entry with the scalars of its package.
    scalars: bool,
    worker: Node,
    name: String,
    sdl: String,
    fields: BTreeSet<String>,
    /// The enums and scalars whose values its code changes.
    leaves: BTreeSet<String>,
}
impl NodeGraph {
    pub async fn open(entry: PackageEntry, options: NodeOptions) -> Result<Self> {
        Self::open_with(entry, options, None).await
    }
    pub async fn open_with(
        entry: PackageEntry,
        options: NodeOptions,
        setup: Option<ph_api::Host>,
    ) -> Result<Self> {
        ensure!(
            matches!(entry.kind(), "subgraph" | "scalars"),
            "expected a subgraph entry"
        );
        let scalars = entry.kind() == "scalars";
        let worker = Node::open_with(entry, options, setup).await?;
        let graph = Self::from_description(&worker, worker.description(), false)?;
        Ok(Self { scalars, ..graph })
    }
    pub(crate) fn from_description(worker: &Node, d: &Value, attached: bool) -> Result<Self> {
        let name = d["name"]
            .as_str()
            .context("subgraph has no name")?
            .to_owned();
        let sdl = d["sdl"]
            .as_str()
            .context("subgraph has no schema")?
            .to_owned();
        let fields = serde_json::from_value(d["fields"].clone())?;
        // A host of another program can leave them out.
        let leaves = serde_json::from_value(d["leaves"].clone()).unwrap_or_default();
        Ok(Self {
            attached,
            scalars: false,
            worker: worker.clone(),
            name,
            sdl,
            fields,
            leaves,
        })
    }
    fn request(&self, ctx: &RequestContext, field: FieldRequest) -> Value {
        json!({"method":"resolve","field":field,"headers":**ctx.headers(),
            "driveId":ctx.drive(),
            "pluginGraph":self.attached.then_some(&self.name)})
    }
    pub async fn close(&self) -> Result<()> {
        if self.attached {
            Ok(())
        } else {
            self.worker.close().await
        }
    }
    pub fn node(&self) -> Node {
        self.worker.clone()
    }
}
#[async_trait]
impl Subgraph for NodeGraph {
    fn name(&self) -> &str {
        &self.name
    }
    fn package(&self) -> Option<&str> {
        self.worker.package()
    }
    fn sdl(&self) -> &str {
        &self.sdl
    }
    fn shared_types(&self) -> bool {
        true
    }
    fn scalars(&self) -> Option<&dyn Scalars> {
        self.scalars.then_some(self as _)
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        self.fields.contains(&format!("{parent}.{field}"))
    }
    fn needs_info(&self) -> bool {
        true
    }
    fn converts(&self, leaf: &str) -> bool {
        self.leaves.contains(leaf)
    }
    fn holds_state(&self) -> bool {
        true
    }
    async fn resolve(&self, ctx: &RequestContext, field: FieldRequest) -> Result<Value> {
        let write = field.operation == OperationKind::Mutation;
        let request = self.request(ctx, field);
        let (worker, ctx) = (self.worker.clone(), ctx.clone());
        // Code of the package can block its process until the server answers.
        // A client that reads slowly must not keep that answer back.
        let ended = CancellationToken::new();
        let _end = ended.clone().drop_guard();
        let call = async move {
            let answer = worker.request(request, Some(&ctx), write);
            ended.run_until_cancelled(answer).await
        };
        let answer = ph_rt::spawn(Share::now().hold(call).in_current_span()).await?;
        answer.context("the call stopped")?.map_err(shown)
    }
    async fn subscribe(&self, ctx: RequestContext, field: FieldRequest) -> Result<Events> {
        let place = ctx.package_subscription()?;
        let request = self.request(&ctx, field);
        let events = self.worker.subscribe(request, ctx, place).await;
        let events = events.map_err(shown)?;
        Ok(events.map(|event| event.map_err(shown)).boxed())
    }
}
/// The client reads why the package could not answer, such as an answer that
/// is too large.
fn shown(error: anyhow::Error) -> anyhow::Error {
    match error.downcast::<HandlerFailed>() {
        Ok(HandlerFailed(reason)) => Refusal::thrown(reason, Default::default()).into(),
        Err(error) => error,
    }
}
#[async_trait]
impl Scalars for NodeGraph {
    async fn parse(
        &self,
        values: Vec<(String, Value)>,
    ) -> Result<Vec<std::result::Result<Value, String>>> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "lowercase")]
        enum Answer {
            Value(Value),
            Refused(String),
        }
        let request = json!({"method":"scalars","values":values});
        let answers = self.worker.request(request, None, false).await;
        let answers: Vec<Answer> = serde_json::from_value(answers.map_err(shown)?)?;
        let answers = answers.into_iter().map(|answer| match answer {
            Answer::Value(value) => Ok(value),
            Answer::Refused(reason) => Err(reason),
        });
        Ok(answers.collect())
    }
}
pub struct NodeProcessor {
    factory: Option<crate::factory::Factory>,
    worker: Node,
    name: String,
    revision: String,
    succession: Succession,
    initial: Value,
    types: BTreeSet<String>,
    scopes: BTreeSet<String>,
}
impl NodeProcessor {
    pub async fn open(entry: PackageEntry, options: NodeOptions) -> Result<Self> {
        Self::open_with(entry, options, None).await
    }
    pub async fn open_with(
        entry: PackageEntry,
        options: NodeOptions,
        setup: Option<ph_api::Host>,
    ) -> Result<Self> {
        ensure!(entry.kind() == "processor", "expected processor");
        let settings = entry.options().clone();
        let is_factory = entry.export() == "processorFactory"
            || settings["factory"] == true
            || settings["mode"] == "factory";
        let factory = is_factory
            .then(|| crate::factory::Factory::new(&settings))
            .transpose()?;
        let filters = |name: &str| -> Result<BTreeSet<String>> {
            if settings[name].is_null() {
                return Ok(BTreeSet::new());
            }
            Ok(serde_json::from_value(settings[name].clone())?)
        };
        let types = filters("types")?;
        let scopes = filters("scopes")?;
        let initial = settings.get("initial").cloned().unwrap_or(json!({}));
        let declared = settings["revision"].as_str();
        // As in TypeScript, an update goes on unless its author asks for more.
        let succession = match declared {
            Some(_) => Succession::Rebuild,
            None => Succession::Continue,
        };
        let revision = if let Some(s) = declared {
            s.into()
        } else {
            let mut sha = Sha256::new();
            sha.update(settings.to_string());
            if let Some(package) = &entry.package {
                sha.update(package.digest()?);
                sha.update(entry.export());
            }
            hex::encode(sha.finalize())
        };
        let worker = Node::open_with(entry, options, setup).await?;
        let advertised = worker.description()["name"]
            .as_str()
            .context("processor needs a name")?;
        let name = match worker.package() {
            Some(owner) if is_factory && settings["name"].is_null() => {
                format!("{owner}/{advertised}")
            }
            _ => advertised.to_owned(),
        };
        Ok(Self {
            factory,
            worker,
            name,
            revision,
            succession,
            initial,
            types,
            scopes,
        })
    }
    pub fn node(&self) -> Node {
        self.worker.clone()
    }
    /// Deliver the operations of this host. The processors read every
    /// document, whoever may see it.
    pub async fn with_host(mut self, host: ph_api::Host) -> Result<Self> {
        if let Some(factory) = &mut self.factory {
            factory.attach(host).await?;
        }
        Ok(self)
    }
}
#[ph_rt::async_trait]
impl Processor for NodeProcessor {
    fn name(&self) -> &str {
        &self.name
    }
    fn revision(&self) -> &str {
        &self.revision
    }
    fn succession(&self) -> Succession {
        self.succession
    }
    fn initial(&self) -> Value {
        if let Some(f) = &self.factory {
            return f.initial();
        }
        self.initial.clone()
    }
    fn accepts(&self, ty: &str, scope: &str) -> bool {
        (self.types.is_empty() || self.types.contains(ty))
            && (self.scopes.is_empty() || self.scopes.contains(scope))
    }
    fn factory(&self) -> Result<Option<Box<dyn FactoryHost + '_>>> {
        let Some(factory) = &self.factory else {
            return Ok(None);
        };
        Ok(Some(Box::new(factory.context(&self.worker)?)))
    }
    async fn process(
        &self,
        delivery: &Delivery,
        state: &mut Value,
        _: &mut ph_store::Commit,
    ) -> Result<()> {
        ensure!(
            self.factory.is_none(),
            "a processor factory receives operations per drive"
        );
        *state = self
            .worker
            .request(
                json!({"method":"process","state":state,"delivery":delivery}),
                None,
                false,
            )
            .await?;
        Ok(())
    }
    async fn clear(&self, _: &mut ph_store::Commit) -> Result<()> {
        if let Some(f) = &self.factory {
            f.clear(&self.worker).await?;
        }
        Ok(())
    }
}
/// When each job is due, by its name.
const JOBS: &str = "extensions.jobs";
/// A job that comes back sooner than this has its next time only in memory. A
/// restart then runs it a little too early, and saves many writes.
const SOON: Duration = Duration::from_secs(10);

/// Where the next time of a job is.
#[derive(Clone)]
enum Due {
    Memory(Arc<Mutex<Option<SystemTime>>>),
    Store(Arc<dyn Store>),
}

/// A job of a package, which its process does each time it is due.
#[derive(Clone)]
pub struct NodeTask {
    worker: Node,
    name: String,
    period: Duration,
    changes: Changes,
    due: Due,
}
impl NodeTask {
    pub async fn open(entry: PackageEntry, options: NodeOptions) -> Result<Self> {
        ensure!(entry.kind() == "job", "expected job");
        let millis = entry.options()["intervalMs"].as_u64().unwrap_or(60_000);
        ensure!((50..=86_400_000).contains(&millis), "invalid job interval");
        let period = Duration::from_millis(millis);
        let worker = Node::open(entry, options).await?;
        let name = worker.description()["name"]
            .as_str()
            .context("job requires a name")?
            .to_owned();
        Ok(Self {
            worker,
            name,
            period,
            changes: Changes::default(),
            due: Due::Memory(Default::default()),
        })
    }
    /// The changes of the store of this server. If several processes share the
    /// store, only one of them does the job at a time.
    #[must_use]
    pub fn following(mut self, changes: &Changes) -> Self {
        self.changes = changes.clone();
        self
    }
    /// Keep the next time in this store, so that a restart does not run the job
    /// before it is due, and no other server with this store does.
    #[must_use]
    pub fn kept_in(mut self, store: Arc<dyn Store>) -> Self {
        if self.period >= SOON {
            self.due = Due::Store(store);
        }
        self
    }
    /// The time that is left. Nobody knows one before the first run ever.
    async fn rest(&self) -> Result<Duration> {
        let due = match &self.due {
            Due::Memory(due) => *due.lock().unwrap_or_else(PoisonError::into_inner),
            Due::Store(store) => {
                let millis = store.get(JOBS, &self.name).await?.value;
                let millis = millis.as_ref().and_then(Value::as_u64);
                millis.map(|millis| UNIX_EPOCH + Duration::from_millis(millis))
            }
        };
        let rest = due.map(|due| due.duration_since(SystemTime::now()).unwrap_or_default());
        // Somebody can set the clock back, or make the interval shorter.
        Ok(rest.unwrap_or_default().min(self.period))
    }
    async fn ran(&self) -> Result<()> {
        let next = SystemTime::now() + self.period;
        match &self.due {
            Due::Memory(due) => {
                *due.lock().unwrap_or_else(PoisonError::into_inner) = Some(next);
            }
            Due::Store(store) => {
                let millis = next.duration_since(UNIX_EPOCH).unwrap_or_default();
                let mut batch = Commit::default();
                batch.put(JOBS, &self.name, json!(millis.as_millis() as u64));
                store.commit(batch).await?;
            }
        }
        Ok(())
    }
    pub fn node(&self) -> Node {
        self.worker.clone()
    }
}
#[ph_rt::async_trait]
impl Task for NodeTask {
    fn name(&self) -> &str {
        &self.name
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        ph_rt::duty::run(self, &self.changes, &stop).await
    }
    fn duties(&self) -> Vec<Arc<dyn Duty>> {
        vec![Arc::new(self.clone())]
    }
}
#[ph_rt::async_trait]
impl Duty for NodeTask {
    fn name(&self) -> &str {
        &self.name
    }
    /// The package does its work in one request, so a budget cannot divide it.
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let rest = self.rest().await?;
        if !rest.is_zero() {
            return Ok(Next::after(rest));
        }
        let tick = json!({"method":"tick"});
        self.worker.request(tick, None, false).await?;
        budget.item();
        self.ran().await?;
        Ok(Next::after(self.period))
    }
    async fn close(&self) -> Result<()> {
        self.worker.close().await
    }
}
