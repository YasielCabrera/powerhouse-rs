//! Native adapter for the shared per-drive processor runtime.
use crate::{Ended, Node, RequestContext, Result, Value, json};
use anyhow::{Context, ensure};
use ph_api::Host;
use ph_processors::{DriveFactory, FactoryHost, GuestEnded};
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
#[ph_rt::async_trait]
impl FactoryHost for Native<'_> {
    fn factory(&self) -> &DriveFactory {
        &self.factory.driver
    }
    fn describe(&self) -> Result<Value> {
        crate::host::describe_host(self.host)
    }
    fn timeout(&self) -> Duration {
        self.worker.timeout()
    }
    fn batch_bytes(&self) -> usize {
        self.worker.max_frame_bytes() / 2
    }
    fn on_demand(&self) -> Option<String> {
        self.worker.on_demand()
    }
    fn positions(&self) -> bool {
        self.worker.has_tables()
    }
    async fn ready(&self) -> Result<()> {
        self.worker.start().await
    }
    async fn answers(&self) -> bool {
        // Another call can have had the only session of the tables.
        !self.worker.has_one_session() && self.worker.answers().await
    }
    async fn request(&self, payload: Value, limit: Duration) -> Result<Value> {
        let write = self.factory.allow_dispatch && payload["method"] == "deliver";
        let clears = payload["method"] == "clearProcessor";
        // The caller already enforces the limit.
        let limit = limit.saturating_add(Duration::from_secs(1));
        let answer = self.worker.run(payload, &self.ctx, write, limit);
        let error = match answer.await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        match self.worker.ended().await {
            // A new process has no processors, so it would clear nothing.
            Some(Ended::ByItself) if !clears => Err(GuestEnded(error.to_string()).into()),
            // The runner sends the batch again, with all of its time.
            _ => Err(error),
        }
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
        let ctx = host.processor_context();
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
