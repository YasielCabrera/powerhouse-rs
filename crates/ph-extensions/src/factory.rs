//! Native adapter for the shared per-drive processor runtime.
use crate::{Delivery, Node, RequestContext, Result, Value, async_trait, json};
use anyhow::Context;
use ph_api::{Host, Identity};
use ph_processors::{DriveFactory, FactoryHost};
use ph_sdk::{Document, DocumentKey, Filter, OperationFilter, reactor::Row};

pub(crate) struct Factory {
    driver: DriveFactory,
    host: Option<Host>,
    principal: Identity,
    allow_dispatch: bool,
}
struct Native<'a> {
    ctx: RequestContext,
    worker: &'a Node,
    key: &'a str,
    allow_dispatch: bool,
}
#[async_trait]
impl FactoryHost for Native<'_> {
    fn app_key(&self) -> &str {
        self.key
    }
    async fn find(&self, filter: &Filter) -> Result<Vec<Document>> {
        self.ctx.find(filter).await
    }
    async fn get(&self, key: &DocumentKey) -> Result<Option<Document>> {
        self.ctx.get(key).await
    }
    async fn may_deliver(&self, row: &Row) -> Result<bool> {
        self.ctx.may_deliver(row).await
    }
    async fn snapshot(&self, key: &DocumentKey) -> Result<Option<Document>> {
        self.ctx.processor_document(key, None).await
    }
    async fn operations(&self, key: &DocumentKey, filter: &OperationFilter) -> Result<Vec<Row>> {
        self.ctx.operations(key, filter).await
    }
    async fn request(&self, payload: Value) -> Result<Value> {
        let write = self.allow_dispatch && payload["method"] == "deliver";
        self.worker.request(payload, Some(&self.ctx), write).await
    }
}
impl Factory {
    pub fn new(options: &Value) -> Result<Self> {
        Ok(Self {
            driver: DriveFactory::new(options)?,
            host: None,
            principal: Identity::default(),
            allow_dispatch: options["allowDispatch"] == true,
        })
    }
    pub async fn attach(&mut self, host: Host, principal: Identity) -> Result<()> {
        self.driver.installed_at(host.reactor.store().head().await?);
        self.principal = principal;
        self.host = Some(host);
        Ok(())
    }
    fn context<'a>(&'a self, worker: &'a Node) -> Result<Native<'a>> {
        let host = self
            .host
            .as_ref()
            .context("processor factory needs a host")?;
        let ctx = host.request(self.principal.clone());
        ctx.valid()?;
        Ok(Native {
            ctx,
            worker,
            allow_dispatch: self.allow_dispatch,
            key: host.reactor.identity().did(),
        })
    }
    pub fn initial(&self) -> Value {
        self.driver.initial()
    }
    pub async fn prepare(&self, worker: &Node) -> Result<()> {
        self.driver.prepare(&self.context(worker)?).await
    }
    pub async fn process(
        &self,
        worker: &Node,
        delivery: &Delivery,
        state: &mut Value,
    ) -> Result<()> {
        self.driver
            .process(&self.context(worker)?, delivery, state)
            .await
    }
    pub async fn clear(&self, worker: &Node) -> Result<()> {
        self.context(worker)?
            .request(json!({"method":"clearProcessor"}))
            .await?;
        Ok(())
    }
}
