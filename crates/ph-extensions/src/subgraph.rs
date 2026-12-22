use crate::{
    CancellationToken, Delivery, Node, NodeOptions, PackageEntry, Processor, RequestContext,
    Result, Task, Value, async_trait, json,
};
use anyhow::{Context, ensure};
use ph_api::{Events, FieldRequest, Subgraph};
use ph_processors::FactoryHost;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, time::Duration};

// A cancelled client drops its event stream, including a pending next().
// Send the iterator a shutdown signal as well as cancelling the request so
// an async generator can release its own subscriptions and run finally.
struct LiveIterator {
    worker: Option<Node>,
    stream: u64,
    attached: bool,
}
impl LiveIterator {
    async fn close(worker: Node, stream: u64, attached: bool) -> Result<()> {
        if attached {
            worker
                .request(json!({"method":"unsubscribe","stream":stream}), None, false)
                .await?;
            Ok(())
        } else {
            worker.close().await
        }
    }
}
impl Drop for LiveIterator {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(Self::close(worker, self.stream, self.attached));
        }
    }
}

#[derive(Clone)]
pub struct NodeGraph {
    attached: bool,
    worker: Node,
    name: String,
    sdl: String,
    fields: BTreeSet<String>,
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
        ensure!(entry.kind() == "subgraph", "expected a subgraph entry");
        let worker = Node::open_with(entry, options, setup).await?;
        Self::from_description(&worker, worker.description(), false)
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
        Ok(Self {
            attached,
            worker: worker.clone(),
            name,
            sdl,
            fields,
        })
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
    fn sdl(&self) -> &str {
        &self.sdl
    }
    fn shared_types(&self) -> bool {
        true
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        self.fields.contains(&format!("{parent}.{field}"))
    }
    async fn resolve(&self, ctx: &RequestContext, field: FieldRequest) -> Result<Value> {
        let write = field.parent_type == "Mutation";
        self.worker
            .request(json!({"method":"resolve","field":field,"headers":**ctx.headers(),"pluginGraph":self.attached.then_some(&self.name)}), Some(ctx), write)
            .await
    }
    async fn subscribe(&self, ctx: RequestContext, field: FieldRequest) -> Result<Events> {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let stream = NEXT.fetch_add(1, Ordering::Relaxed);
        // A package subgraph can be loaded in a separate process per stream.
        // A lifecycle plugin must never run its startup effects a second time.
        let node = if self.attached {
            self.worker.clone()
        } else {
            self.worker.independent().await?
        };
        let mut live = LiveIterator {
            worker: Some(node.clone()),
            stream,
            attached: self.attached,
        };
        let feeds = crate::node::Listeners::default();
        node.subscribe(
            json!({"method":"subscribe","stream":stream,"field":field,"headers":**ctx.headers(),
            "pluginGraph":self.attached.then_some(&self.name)}),
            &ctx,
            &feeds,
        )
        .await?;
        Ok(Box::pin(async_stream::try_stream! {
            {
                let forwarding = node.forward_changes(&ctx,stream,&feeds);
                tokio::pin!(forwarding);
                loop{
                    ctx.valid()?;
                    let response=tokio::select! {
                        next=node.next_event(&ctx,stream,&feeds)=>next,
                        result=&mut forwarding=>result.map(|_|json!({"done":true})),
                    }?;
                    if response["done"]==true{break}
                    ctx.valid()?;
                    yield response["value"].clone();
                }
            }
            if let Some(worker)=live.worker.take(){LiveIterator::close(worker,stream,live.attached).await?;}
        }))
    }
}
pub struct NodeProcessor {
    factory: Option<crate::factory::Factory>,
    worker: Node,
    name: String,
    revision: String,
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
        let revision = if let Some(s) = settings["revision"].as_str() {
            s.into()
        } else {
            let mut sha = Sha256::new();
            sha.update(settings.to_string());
            if let Some(package) = &entry.package {
                package.recheck()?;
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
#[async_trait]
impl Processor for NodeProcessor {
    fn name(&self) -> &str {
        &self.name
    }
    fn revision(&self) -> &str {
        &self.revision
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
pub struct NodeTask {
    worker: Node,
    name: String,
    period: Duration,
}
impl NodeTask {
    pub async fn open(entry: PackageEntry, options: NodeOptions) -> Result<Self> {
        ensure!(entry.kind() == "job", "expected job");
        let millis = entry.options()["intervalMs"].as_u64().unwrap_or(60_000);
        ensure!((50..=86_400_000).contains(&millis), "invalid job interval");
        let worker = Node::open(entry, options).await?;
        let name = worker.description()["name"]
            .as_str()
            .context("job requires a name")?
            .to_owned();
        Ok(Self {
            worker,
            name,
            period: Duration::from_millis(millis),
        })
    }
    pub fn node(&self) -> Node {
        self.worker.clone()
    }
}
#[async_trait]
impl Task for NodeTask {
    fn name(&self) -> &str {
        &self.name
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        while !stop.is_cancelled() {
            self.worker
                .request(json!({"method":"tick"}), None, false)
                .await?;
            tokio::select! {_=stop.cancelled()=>break,_=tokio::time::sleep(self.period)=>{}}
        }
        self.worker.close().await
    }
}
