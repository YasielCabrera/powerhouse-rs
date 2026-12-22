//! Native adapter for the shared per-drive processor runtime.
use crate::{Node, RequestContext, Result, Value, async_trait, json};
use anyhow::{Context, ensure};
use ph_api::{Host, Identity};
use ph_processors::{DriveFactory, FactoryHost, HandlerFailed};
use ph_sdk::{Document, DocumentKey, Filter, OperationFilter, reactor::Row};
use std::time::Duration;

pub(crate) struct Factory {
    driver: DriveFactory,
    host: Option<Host>,
    allow_dispatch: bool,
}
struct Native<'a> {
    ctx: RequestContext,
    worker: &'a Node,
    factory: &'a Factory,
    host: &'a Host,
}
#[async_trait]
impl FactoryHost for Native<'_> {
    fn factory(&self) -> &DriveFactory {
        &self.factory.driver
    }
    fn describe(&self) -> Result<Value> {
        crate::node::describe_host(self.host)
    }
    fn timeout(&self) -> Duration {
        self.worker.timeout()
    }
    fn batch_bytes(&self) -> usize {
        self.worker.max_frame_bytes() / 2
    }
    async fn find(&self, filter: &Filter) -> Result<Vec<Document>> {
        self.ctx.find(filter).await
    }
    async fn get(&self, key: &DocumentKey) -> Result<Option<Document>> {
        self.ctx.get(key).await
    }
    async fn operations(&self, key: &DocumentKey, filter: &OperationFilter) -> Result<Vec<Row>> {
        self.ctx.operations(key, filter).await
    }
    async fn ready(&self) -> Result<()> {
        self.worker.start().await
    }
    async fn request(&self, payload: Value, limit: Duration) -> Result<Value> {
        let write = self.factory.allow_dispatch && payload["method"] == "deliver";
        // The caller already enforces the limit.
        let limit = limit.saturating_add(Duration::from_secs(1));
        for attempt in 0.. {
            match self
                .worker
                .run(payload.clone(), &self.ctx, write, limit)
                .await
            {
                // The process may have died for another reason. A handler
                // that stops it again is at fault.
                Err(_) if attempt == 0 && self.worker.lost().await => self.ready().await?,
                Err(error) if self.worker.lost().await => {
                    return Err(HandlerFailed(error.to_string()).into());
                }
                result => return result,
            }
        }
        unreachable!("the second attempt always answers")
    }
}
impl Factory {
    pub fn new(options: &Value) -> Result<Self> {
        Ok(Self {
            driver: DriveFactory::new(options)?,
            host: None,
            allow_dispatch: options["allowDispatch"] == true,
        })
    }
    pub async fn attach(&mut self, host: Host) -> Result<()> {
        self.driver.installed_at(host.reactor.store().head().await?);
        self.host = Some(host);
        Ok(())
    }
    pub fn context<'a>(&'a self, worker: &'a Node) -> Result<impl FactoryHost + 'a> {
        let host = self
            .host
            .as_ref()
            .context("processor factory needs a host")?;
        let ctx = host.request(Identity::default());
        ctx.valid()?;
        Ok(Native {
            ctx,
            worker,
            factory: self,
            host,
        })
    }
    pub fn initial(&self) -> Value {
        self.driver.initial()
    }
    pub async fn clear(&self, worker: &Node) -> Result<()> {
        let answer = self
            .context(worker)?
            .request(json!({"method":"clearProcessor"}), worker.timeout())
            .await?;
        ensure!(
            answer["error"].is_null(),
            "processor clear failed: {}",
            answer["error"]
        );
        Ok(())
    }
}
