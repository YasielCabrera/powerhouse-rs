//! What a sender of a core webhook gets, and which deliveries start a run.
use anyhow::{Context, Result};
use hmac::{Hmac, Mac};
use ph_store::{Commit, MemoryStore, Store};
use ph_workflow::*;
use std::sync::Arc;
#[allow(dead_code)]
mod support;

const KEY: &str = "fixture-secret-webhook-7";
struct Vault;
#[async_trait]
impl Secrets for Vault {
    async fn resolve(&self, _: &str, _: &str, _: &str) -> Result<Secret> {
        Secret::new(KEY.into())
    }
}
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
    store: Arc<dyn Store>,
    server: ph_api::Server,
    http: reqwest::Client,
    url: String,
}
impl Site {
    async fn open(flow: Workflow, limits: Limits) -> Result<Self> {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let engine = Builder::new(store.clone())
            .limits(limits)
            .secrets(Vault)
            .public_url("http://localhost")?
            .workflow(flow)?
            .build()?;
        let server = ph_api::serve_router(webhooks(engine.clone()), "127.0.0.1:0".parse()?).await?;
        let address = engine.webhook_address("flow").await?.context("address")?;
        let path = address.strip_prefix("http://localhost").context("path")?;
        let url = format!("http://{}{path}", server.address);
        Ok(Self {
            engine,
            store,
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
    /// Let the store say that a run started and ended earlier.
    async fn age(&self, id: &str, by: u64) -> Result<()> {
        let mut row = self.store.get("workflow.runs", id).await?.value;
        let run = &mut row.as_mut().context("run")?["run"];
        run["firedAt"] = json!(run["firedAt"].as_u64().context("time")? - by);
        run["finishedAt"] = run["firedAt"].clone();
        run["status"] = json!("SUCCEEDED");
        let mut batch = Commit::default();
        batch.put("workflow.runs", id, row.context("run")?);
        support::unlisted(&self.store, &mut batch).await?;
        self.store.commit(batch).await?;
        Ok(())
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

#[tokio::test]
async fn a_field_names_the_event() -> Result<()> {
    let event = |id: Value, text: &str| json!({"data":{"object":{"id":id}},"list":[{"id":id}],"id":id,"text":text});
    for (field, by_query) in [
        (json!("body:data.object.id"), false),
        (json!({"body":"data.object.id"}), false),
        (json!(" Body : list.0.id "), false),
        (json!("id"), true),
    ] {
        let config = json!({"scheme":"none","dedupeField":field});
        let site = Site::open(workflow(config, json!({}))?, Limits::default()).await?;
        assert_eq!(site.post("", &event(json!("1"), "a")).await?.0, 202);
        // The same event, also with another body, is a success without a run.
        for text in ["a", "b"] {
            let again = site.post("", &event(json!("1"), text)).await?;
            assert_eq!(again, (200, String::new()), "{field}");
        }
        assert_eq!(site.runs().await?.len(), 1, "{field}");
        assert_eq!(site.post("", &event(json!(2), "a")).await?.0, 202);
        // Nothing says which event these are.
        for value in [Value::Null, json!(""), json!({"deep":1})] {
            assert_eq!(site.post("", &event(value, "a")).await?.0, 202, "{field}");
        }
        assert_eq!(site.post("", &json!(["1"])).await?.0, 202);
        assert_eq!(site.runs().await?.len(), 6, "{field}");
        if by_query {
            // A plain name is a query parameter first.
            assert_eq!(site.post("?id=9", &event(json!("1"), "a")).await?.0, 202);
            assert_eq!(site.post("?id=9", &event(json!("3"), "a")).await?.0, 200);
        }
        site.server.stop().await?;
    }
    let vague = json!({"scheme":"none","dedupeField":{"cookie":"id"}});
    let refused = Builder::new(Arc::new(MemoryStore::default()))
        .workflow(workflow(vague, json!({}))?)?
        .build();
    let error = refused.err().context("accepted")?.to_string();
    assert!(error.contains("header"), "{error}");
    Ok(())
}

#[tokio::test]
async fn an_event_can_come_again_after_its_time() -> Result<()> {
    let config = json!({"scheme":"none","dedupeField":"header:X-Delivery","dedupeTtlSeconds":600});
    let site = Site::open(workflow(config, json!({}))?, Limits::default()).await?;
    let post = async |body: &str| -> Result<u16> {
        let request = site.http.post(&site.url).header("x-delivery", "7");
        let request = request.header("content-type", "text/plain");
        Ok(request.body(body.to_owned()).send().await?.status().into())
    };
    assert_eq!(post("a").await?, 202);
    let first = site.runs().await?.remove(0).id;
    site.age(&first, 590_000).await?;
    assert_eq!(post("a").await?, 200);
    site.age(&first, 20_000).await?;
    assert_eq!(post("b").await?, 202);
    let runs = site.runs().await?;
    assert_eq!(runs.len(), 2);
    // The first run ends without the claim that the second one has now.
    let now = site.store.now_ms().await?;
    assert_eq!(site.engine.expire(now - 300_000).await?, 1);
    assert_eq!(site.runs().await?[0].trigger["body"], "b");
    assert_eq!(post("c").await?, 200);
    // A claim without its run says nothing.
    let second = site.runs().await?.remove(0).id;
    let mut batch = Commit::default();
    batch.delete("workflow.runs", second);
    site.store.commit(batch).await?;
    assert_eq!(post("d").await?, 202);
    site.server.stop().await
}

#[tokio::test]
async fn deliveries_of_one_event_at_once_start_one_run() -> Result<()> {
    let config = json!({"scheme":"none","dedupeField":"id"});
    let site = Site::open(workflow(config, json!({}))?, Limits::default()).await?;
    let body = json!({"id":"same"});
    let posts = (0..8).map(|_| site.post("", &body));
    let mut found = futures::future::try_join_all(posts).await?;
    found.sort_by_key(|(status, _)| *status);
    let statuses = found.iter().map(|(status, _)| *status).collect::<Vec<_>>();
    assert_eq!(statuses, [200, 200, 200, 200, 200, 200, 200, 202]);
    assert_eq!(site.runs().await?.len(), 1);
    site.server.stop().await
}

#[tokio::test]
async fn a_workflow_reads_the_headers_but_not_the_credentials() -> Result<()> {
    let config = json!({"scheme":"hmac-prefixed","secretRef":"github","dedupeField":"header:x-github-delivery"});
    let mut flow = workflow(config, json!({}))?;
    let branch = json!({"left":"{{trigger.payload.headers.x-github-event}}","operator":"TEXT_EXACTLY_MATCHES","right":"push"});
    let steps = json!([
        core("kind", "branch", branch),
        core("push", "assert", json!({"value":"pushed"})),
        core("other", "assert", json!({"value":"other"})),
    ]);
    flow.definition.steps = serde_json::from_value(steps)?;
    flow.definition.edges = serde_json::from_value(json!([
        {"id":"1","from":"start","to":"kind","port":"next"},
        {"id":"2","from":"kind","to":"push","port":"true"},
        {"id":"3","from":"kind","to":"other","port":"false"},
    ]))?;
    let site = Site::open(flow, Limits::default()).await?;
    let body = json!({"ref":"main"}).to_string();
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(KEY.as_bytes())?;
    mac.update(body.as_bytes());
    let signature = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));
    for (event, delivery) in [("push", "1"), ("issues", "2")] {
        let answer = site
            .http
            .post(&site.url)
            .header("x-hub-signature-256", &signature)
            .header("x-github-event", event)
            .header("x-github-delivery", delivery)
            .header("authorization", "private-authorization")
            .header("cookie", "private=cookie")
            .header("x-api-key", "private-key")
            .header("x-echo", format!("key {KEY}"))
            .header("content-type", "application/json")
            .body(body.clone())
            .send()
            .await?;
        assert_eq!(answer.status(), 202);
        let mut runs = site.runs().await?;
        runs.retain(|run| run.trigger["headers"]["x-github-event"] == event);
        assert_eq!(runs.len(), 1);
        let run = site.engine.drive(&runs[0].id).await?;
        assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
        let taken = if event == "push" { "push" } else { "other" };
        assert_eq!(
            run.step(taken).context("step")?.status,
            StepStatus::Succeeded
        );
        let headers = &run.trigger["headers"];
        for name in [
            "x-hub-signature-256",
            "authorization",
            "cookie",
            "x-api-key",
        ] {
            assert_eq!(headers[name], "[redacted]", "{name}");
        }
        assert_eq!(headers["x-echo"], "key [redacted:secret]");
    }
    let rows = site.store.scan("workflow.runs", "", None, 10).await?;
    let stored = rows.iter().map(|r| r.value.to_string()).collect::<String>();
    for text in [KEY, "private", signature.as_str()] {
        assert!(!stored.contains(text), "{text}");
    }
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

/// The sender did its part, and the history shows the run.
#[tokio::test]
async fn a_parked_workflow_records_what_it_refuses() -> Result<()> {
    for (mode, expected) in [("async", 202), ("sync", 409)] {
        let policy = json!({"onFailure":"PARK"});
        let config = json!({"scheme":"none","responseMode":mode,"dedupeField":"n"});
        let mut flow = workflow(config, policy)?;
        flow.definition.steps[0].config = json!({"value":""});
        let site = Site::open(flow, Limits::default()).await?;
        let failed = site.engine.run("flow", "webhook/1", json!({})).await?;
        assert_eq!(failed.status, Status::Failed);
        assert!(site.engine.parked().await?.contains("flow"));
        let (status, body) = site.post("", &json!({"n":1})).await?;
        assert_eq!(status, expected, "{body}");
        let id = serde_json::from_str::<Value>(&body)?["runId"].clone();
        let run = site.engine.get(id.as_str().context("run")?).await?;
        assert_eq!(run.status, Status::Cancelled);
        assert_eq!(run.error_name.as_deref(), Some("WorkflowParked"));
        assert_eq!(run.trigger["body"]["n"], 1);

        // The event did nothing yet, so it can come again.
        site.engine.unpark("flow").await?;
        if mode == "async" {
            let (status, body) = site.post("", &json!({"n":1})).await?;
            assert_eq!(status, 202);
            assert_eq!(serde_json::from_str::<Value>(&body)?["status"], "PENDING");
            assert_eq!(site.post("", &json!({"n":1})).await?.0, 200);
        }
        site.server.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_malformed_body_arrives_as_text() -> Result<()> {
    let config = json!({"scheme":"none"});
    let site = Site::open(workflow(config, json!({}))?, Limits::default()).await?;
    for kind in ["application/json", "application/cloudevents+json"] {
        let request = site.http.post(&site.url).header("content-type", kind);
        let answer = request.body("{\"open\":").send().await?;
        assert_eq!(answer.status(), 202, "{kind}");
    }
    let mut kinds = Vec::new();
    for run in site.runs().await? {
        assert_eq!(run.trigger["body"], "{\"open\":");
        kinds.push(run.trigger["headers"]["content-type"].clone());
    }
    kinds.sort_by_key(Value::to_string);
    assert_eq!(kinds, ["application/cloudevents+json", "application/json"]);
    site.server.stop().await
}

#[tokio::test]
async fn numbers_can_be_text_and_fractions() -> Result<()> {
    let refused = |config: Value| -> Result<bool> {
        let builder = Builder::new(Arc::new(MemoryStore::default())).secrets(Vault);
        Ok(builder
            .workflow(workflow(config, json!({}))?)?
            .build()
            .is_err())
    };
    for (status, expected) in [
        (json!("201"), 201),
        (json!(203.0), 203),
        (json!(" 2.04e2 "), 204),
        // TypeScript takes the default for what is no number.
        (json!(""), 202),
        (json!("ok"), 202),
        (json!(null), 202),
    ] {
        let config = json!({"scheme":"none","responseStatus":status,"dedupeTtlSeconds":"0.5"});
        let site = Site::open(workflow(config, json!({}))?, Limits::default()).await?;
        assert_eq!(site.post("", &json!({})).await?.0, expected, "{status}");
        site.server.stop().await?;
    }
    for status in [json!(201.5), json!("199"), json!(600), json!(-1)] {
        let config = json!({"scheme":"none","responseStatus":status});
        assert!(refused(config)?, "{status}");
    }
    for ttl in [json!(0), json!("-1"), json!("Infinity")] {
        let config = json!({"scheme":"none","dedupeTtlSeconds":ttl});
        assert!(refused(config)?, "{ttl}");
    }
    let signed = json!({"scheme":"hmac-timestamped","secretRef":"x","toleranceSeconds":"0.5"});
    assert!(!refused(signed)?);

    let config = json!({"scheme":"none","dedupeField":"id","dedupeTtlSeconds":"600.5"});
    let site = Site::open(workflow(config, json!({}))?, Limits::default()).await?;
    let event = json!({"id":"1"});
    assert_eq!(site.post("", &event).await?.0, 202);
    let first = site.runs().await?.remove(0).id;
    site.age(&first, 590_000).await?;
    assert_eq!(site.post("", &event).await?.0, 200);
    site.age(&first, 11_000).await?;
    assert_eq!(site.post("", &event).await?.0, 202);
    site.server.stop().await
}

/// The headers and the query also count, so a body under the limit can be too
/// large. A sender that got 503 would send it again and again.
#[tokio::test]
async fn a_delivery_over_the_limit_gets_413() -> Result<()> {
    let limits = Limits {
        input_bytes: 4096,
        ..Default::default()
    };
    let site = Site::open(workflow(json!({"scheme":"none"}), json!({}))?, limits).await?;
    for (size, expected) in [(3000, 202), (4090, 413), (5000, 413)] {
        let request = site.http.post(&site.url);
        let request = request.header("content-type", "text/plain");
        let answer = request.body("x".repeat(size)).send().await?;
        assert_eq!(answer.status(), expected, "{size}");
    }
    assert_eq!(site.runs().await?.len(), 1);
    site.server.stop().await
}
