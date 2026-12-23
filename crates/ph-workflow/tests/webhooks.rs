//! What a sender of a core webhook gets, and which deliveries start a run.
use anyhow::{Context, Result};
use ph_store::{MemoryStore, Store};
use ph_workflow::*;
use std::sync::Arc;

fn core(id: &str, action: &str, config: Value) -> Value {
    json!({"id":id,"key":id,"pieceName":CORE,"pieceVersion":"1","actionName":action,"config":config})
}
fn workflow(config: Value, policy: Value) -> Result<Workflow> {
    let step = core("a", "assert", json!({"value":"{{trigger.payload.method}}"}));
    Ok(serde_json::from_value(
        json!({"id":"flow","policy":policy,"definition":{
        "trigger":{"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"webhook","config":config},
        "steps":[step],"edges":[{"id":"1","from":"start","to":"a","port":"next"}]}}),
    )?)
}
/// The routes of an engine without its scheduler, so its runs stay queued.
struct Site {
    engine: Engine,
    server: ph_api::Server,
    http: reqwest::Client,
    url: String,
}
impl Site {
    async fn open(flow: Workflow, limits: Limits) -> Result<Self> {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let engine = Builder::new(store)
            .limits(limits)
            .public_url("http://localhost")?
            .workflow(flow)?
            .build()?;
        let server = ph_api::serve_router(webhooks(engine.clone()), "127.0.0.1:0".parse()?).await?;
        let address = engine.webhook_address("flow").await?.context("address")?;
        let path = address.strip_prefix("http://localhost").context("path")?;
        let url = format!("http://{}{path}", server.address);
        Ok(Self {
            engine,
            server,
            http: reqwest::Client::new(),
            url,
        })
    }
    /// The status and the body of the answer.
    async fn post(&self, query: &str, body: &Value) -> Result<(u16, String)> {
        let url = format!("{}{query}", self.url);
        let answer = self.http.post(url).json(body).send().await?;
        Ok((answer.status().as_u16(), answer.text().await?))
    }
    async fn runs(&self) -> Result<Vec<Run>> {
        self.engine.list(None, 100).await
    }
}

#[tokio::test]
async fn equal_deliveries_without_a_field_all_run() -> Result<()> {
    let site = Site::open(
        workflow(json!({"scheme":"none"}), json!({}))?,
        Limits::default(),
    )
    .await?;
    for _ in 0..2 {
        assert_eq!(site.post("", &json!({"ping":true})).await?.0, 202);
    }
    let runs = site.runs().await?;
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|run| run.trigger_kind == "webhook"));
    site.server.stop().await
}

/// As in TypeScript: the sender did its part, and the run says what happened.
#[tokio::test]
async fn an_asynchronous_sender_gets_202_for_a_refused_run() -> Result<()> {
    for (policy, reason) in [
        (json!({"concurrency":"SINGLETON"}), "SINGLETON"),
        (json!({"concurrency":"QUEUE"}), "queued"),
    ] {
        let limits = Limits {
            max_queued_per_workflow: 1,
            ..Default::default()
        };
        let site = Site::open(workflow(json!({"scheme":"none"}), policy)?, limits).await?;
        assert_eq!(site.post("", &json!({})).await?.0, 202);
        assert_eq!(site.post("", &json!({})).await?.0, 202);
        let mut runs = site.runs().await?;
        runs.retain(|run| run.status == Status::Cancelled);
        assert_eq!(runs.len(), 1);
        let error = runs[0].error.as_deref().context("reason")?;
        assert!(error.contains(reason), "{error}");
        site.server.stop().await?;
    }
    Ok(())
}
