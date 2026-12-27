//! Native adapter for the shared per-drive processor runtime.
use crate::{Ended, Node, RequestContext, Result, Value, json};
use anyhow::{Context, ensure};
use ph_api::Host;
use ph_processors::{DriveFactory, FactoryHost, HandlerFailed};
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
    async fn request(&self, mut payload: Value, limit: Duration) -> Result<Value> {
        let write = self.factory.allow_dispatch && payload["method"] == "deliver";
        // The caller already enforces the limit.
        let limit = limit.saturating_add(Duration::from_secs(1));
        for attempt in 0.. {
            let answer = self.worker.run(payload.clone(), &self.ctx, write, limit);
            let error = match answer.await {
                Ok(value) => return Ok(value),
                Err(error) => error,
            };
            match self.worker.ended().await {
                // The runner sends the batch again, with all of its time.
                Some(Ended::ByAnother) | None => return Err(error),
                // A new process has no processors, so it would clear nothing.
                Some(Ended::ByItself) if payload["method"] == "clearProcessor" => {
                    return Err(error);
                }
                // The process may have died for another reason. A handler
                // that stops it again is at fault.
                Some(Ended::ByItself) if attempt == 0 => {
                    if payload["position"].is_object() {
                        // Its tables can have the rows already.
                        let head = self.host.reactor.store().head().await?;
                        payload["position"]["check"] = json!(true);
                        payload["position"]["head"] = json!(head);
                    }
                    self.ready().await?;
                }
                Some(Ended::ByItself) => return Err(HandlerFailed(error.to_string()).into()),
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
