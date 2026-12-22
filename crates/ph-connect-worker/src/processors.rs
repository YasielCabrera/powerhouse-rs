//! A worker owns a processor group for one authenticated profile. Each
//! processor uses the same fenced cursor and retry rules as Switchboard.
use super::*;
use ph_processors::{Priority, Runner};
use ph_wire::Fault;
use std::time::Duration;

#[derive(Default)]
pub(crate) struct Processors {
    pub priority: Priority,
    #[cfg(target_arch = "wasm32")]
    pub stop: Mutex<ph_sdk::CancellationToken>,
    pub runners: Mutex<BTreeMap<String, Runner>>,
}
impl Processors {
    #[cfg(target_arch = "wasm32")]
    pub fn runner(&self, id: &str) -> Result<Runner> {
        self.runners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(id)
            .cloned()
            .context("ProcessorNotFoundError")
    }
    pub async fn inspect(&self, method: &str, args: &Value, head: u64) -> Result<Value> {
        let runners: Vec<_> = self
            .runners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect();
        match method {
            "processors.getAll" | "processors.timing" | "catchUp.status" => {
                let field = match method {
                    "processors.timing" => "processorTiming",
                    "catchUp.status" => "catchUpStatus",
                    _ => "processors",
                };
                ph_processors::inspect_processors(field, "worker", head, &runners, |_| false).await
            }
            "catchUp.priority" if runners.is_empty() => Ok(ph_inspector::no_priority()),
            "catchUp.priority" => Ok(self.priority.status()),
            "catchUp.setPriority" => {
                let level = args[0]
                    .get("level")
                    .map(|level| serde_json::from_value(level.clone()))
                    .transpose()?;
                self.priority.set(text(&args[0]["mode"])?, level)?;
                Ok(Value::Null)
            }
            "processors.retry" | "processors.rerun" => {
                let id = text(&args[0])?;
                let runner = Runner::owner_of(&runners, id).await?;
                if method == "processors.rerun" {
                    let from = args[1]["fromOrdinal"]
                        .as_u64()
                        .context(Fault::BAD_USER_INPUT.because("invalid ordinal"))?;
                    runner.rerun(id, from, args[1]["clear"] == true).await?;
                } else {
                    runner.retry(id).await?;
                }
                runner.wait_for(id, head, Duration::from_secs(2)).await?;
                Ok(Value::Null)
            }
            "catchUp.sweepNow" => {
                let mut results = Vec::new();
                for runner in runners {
                    let start = web_time::Instant::now();
                    let before = runner.checkpoint().await?;
                    runner.wake();
                    runner.wait_through(head, Duration::from_secs(2)).await?;
                    let after = runner.checkpoint().await?;
                    results.push(json!({"consumerId":runner.name(),"from":before.ordinal,"to":after.ordinal,
                        "durationMs":start.elapsed().as_millis(),"replayed":after.processed.saturating_sub(before.processed),
                        "reapplied":0}));
                }
                Ok(json!(results))
            }
            _ => anyhow::bail!("InspectorUnsupportedError: {method}"),
        }
    }
}

#[cfg(target_arch = "wasm32")]
mod guest {
    use super::*;
    use ph_processors::{Commit, Delivery, DriveFactory, FactoryHost, Processor, async_trait};
    use ph_reactor::Row;
    use ph_sdk::{Document, OperationFilter, Reactor};
    use wasm_bindgen::prelude::*;

    #[wasm_bindgen]
    extern "C" {
        #[wasm_bindgen(catch,js_name=phProcessorCall)]
        async fn invoke(host: u32, request: String) -> std::result::Result<JsValue, JsValue>;
    }

    struct Package {
        host: u32,
        name: String,
        revision: String,
        reactor: Reactor,
        factory: DriveFactory,
    }
    impl Package {
        /// The project installed this code, so it sees the whole store.
        fn view(&self) -> ph_reactor::View {
            self.reactor.local().unrestricted()
        }
    }
    #[async_trait(?Send)]
    impl FactoryHost for &Package {
        fn factory(&self) -> &DriveFactory {
            &self.factory
        }
        fn describe(&self) -> Result<Value> {
            // The owner built the module, and it has no server policy.
            Ok(Value::Null)
        }
        async fn find(&self, filter: &Filter) -> Result<Vec<Document>> {
            self.view().find(filter).await
        }
        async fn get(&self, key: &DocumentKey) -> Result<Option<Document>> {
            self.view().get(key).await
        }
        async fn operations(
            &self,
            key: &DocumentKey,
            filter: &OperationFilter,
        ) -> Result<Vec<Row>> {
            self.view().operations(key, filter).await
        }
        async fn request(&self, payload: Value, _: Duration) -> Result<Value> {
            self.reactor.check_author()?;
            let result = invoke(self.host, payload.to_string())
                .await
                .map_err(|e| anyhow::anyhow!("processor {}: {e:?}", self.name))?;
            Ok(serde_json::from_str(
                &result.as_string().context("invalid processor reply")?,
            )?)
        }
    }
    #[async_trait(?Send)]
    impl Processor for Package {
        fn name(&self) -> &str {
            &self.name
        }
        fn revision(&self) -> &str {
            &self.revision
        }
        fn initial(&self) -> Value {
            self.factory.initial()
        }
        fn factory(&self) -> Result<Option<Box<dyn FactoryHost + '_>>> {
            Ok(Some(Box::new(self)))
        }
        async fn process(&self, _: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
            anyhow::bail!("a processor factory receives operations per drive")
        }
        async fn clear(&self, _batch: &mut Commit) -> Result<()> {
            let answer = self
                .request(json!({"method":"clearProcessor"}), Duration::MAX)
                .await?;
            ensure!(
                answer["error"].is_null(),
                "processor clear failed: {}",
                answer["error"]
            );
            Ok(())
        }
    }
    impl Processors {
        pub async fn install(&self, reactor: &Reactor, input: &str) -> Result<()> {
            reactor.check_author()?;
            let opened = reactor.store().head().await?;
            let mut runners = BTreeMap::new();
            for mut spec in serde_json::from_str::<Vec<Value>>(input)? {
                let name = text(&spec["name"])?.to_owned();
                ensure!(!runners.contains_key(&name), "DuplicateProcessorError");
                spec["processorApp"] = json!("connect");
                let mut factory = DriveFactory::new(&spec)?;
                factory.installed_at(opened);
                let processor = Package {
                    host: serde_json::from_value(spec["host"].clone())?,
                    revision: text(&spec["revision"])?.to_owned(),
                    reactor: reactor.clone(),
                    factory,
                    name: name.clone(),
                };
                let runner =
                    Runner::new(reactor.clone(), processor)?.controlled_by(self.priority.clone());
                runners.insert(name, runner);
            }
            let mut stop = self.stop.lock().unwrap_or_else(|e| e.into_inner());
            let mut current = self.runners.lock().unwrap_or_else(|e| e.into_inner());
            ensure!(
                current.is_empty() || stop.is_cancelled(),
                "ProcessorsAlreadyRunning"
            );
            *stop = ph_sdk::CancellationToken::new();
            *current = runners;
            Ok(())
        }
        pub fn token(&self) -> ph_sdk::CancellationToken {
            self.stop.lock().unwrap_or_else(|e| e.into_inner()).clone()
        }
    }
}
