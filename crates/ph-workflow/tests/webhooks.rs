//! What a sender of a core webhook gets, and which deliveries start a run.
use crate::support;
use crate::watched::Watched;
use anyhow::{Context, Result};
use hmac::{Hmac, Mac};
use ph_extensions::Task;
use ph_rt::duty::{Budget, Duty};
use ph_secrets::MasterKey;
use ph_store::{Commit, MemoryStore, Store};
use ph_workflow::*;
use std::{sync::Arc, time::SystemTime};
use support::{ended, flow, serve, until};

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

const PIECE: &str = "@test/doors";
/// The trigger of a piece. A delivery names the size of each of its items.
struct Doors;
#[async_trait]
impl PieceTrigger for Doors {
    fn descriptor(&self) -> Value {
        json!({"displayName":"Doors","strategy":"WEBHOOK"})
    }
    async fn enable(&self, call: TriggerCall<'_>) -> Result<(), Failure> {
        let address = call.webhook_url.map(|url| json!(url));
        let kept = call.services.set_value("address", true, address).await;
        kept.map_err(|error| Failure::new("Store", error.to_string()))
    }
    async fn run(&self, call: TriggerCall<'_>) -> Result<Vec<Value>, Failure> {
        let body = call.payload.map(|request| request["body"].clone());
        if body.as_ref().is_some_and(|body| body["fail"] == true) {
            return Err(Failure::new("Error", "the provider is away"));
        }
        let sizes = body.as_ref().and_then(Value::as_array);
        let sizes = sizes.into_iter().flatten().filter_map(Value::as_u64);
        Ok(sizes
            .map(|size| json!({"size":size,"text":"x".repeat(size as usize)}))
            .collect())
    }
}
fn doors(policy: Value, rejected: Value) -> Result<Workflow> {
    let config = json!({"value":"{{trigger.payload.size}}","rejectValues":rejected});
    let trigger =
        json!({"id":"start","pieceName":PIECE,"pieceVersion":"1","triggerName":"open","config":{}});
    let mut flow = flow("doors", trigger, vec![core("a", "assert", config)])?;
    flow.policy = serde_json::from_value(policy)?;
    Ok(flow)
}
async fn open_doors(
    store: &Arc<dyn Store>,
    flow: Workflow,
    limits: Limits,
) -> Result<(Engine, support::Server, String)> {
    let builder = Builder::new(store.clone())
        .limits(limits)
        .describe(PIECE, "1", json!({"displayName":"Doors"}))?
        .trigger(PIECE, "1", "open", Doors)?
        .workflow(flow)?;
    let (engine, server) = serve(builder).await?;
    let base = server.base.clone();
    let address = until("the registration", async || {
        let stored = engine.shared_value("address").await?;
        let stored = stored.and_then(|v| v.as_str().map(str::to_owned));
        Ok(stored.filter(|address| address.starts_with(&base)))
    })
    .await?;
    Ok((engine, server, address))
}

#[tokio::test]
async fn an_item_that_is_too_large_is_a_failed_run() -> Result<()> {
    for policy in ["NOTIFY", "PARK"] {
        let limits = Limits {
            input_bytes: 2_000,
            ..Limits::default()
        };
        let parks = policy == "PARK";
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let flow = doors(json!({"onFailure":policy}), json!([]))?;
        let (engine, server, address) = open_doors(&store, flow.clone(), limits).await?;
        let http = reqwest::Client::new();
        for sizes in [json!([5_000, 3]), json!([4])] {
            let sent = http.post(&address).json(&sizes).send().await?;
            assert_eq!(sent.status(), 200);
        }
        let runs = async |engine: &Engine, count: usize| {
            until("the runs", async || {
                let mut runs = engine.list(None, 10).await?;
                runs.sort_by_key(|run| run.id.clone());
                Ok((runs.len() == count).then_some(runs))
            })
            .await
        };
        // With `PARK`, the other item and the other delivery wait.
        let lost = &runs(&engine, if parks { 1 } else { 3 }).await?[0];
        assert_eq!((lost.status, lost.steps.len()), (Status::Failed, 0));
        assert_eq!(lost.trigger_kind, "piece");
        assert_eq!(lost.error_name.as_deref(), Some("TriggerItemTooLarge"));
        let error = lost.error.as_deref().context("error")?;
        assert!(
            error.contains("inputBytes") && error.contains("2000"),
            "{error}"
        );
        // The history has the size, and not the item.
        assert!(lost.trigger.to_string().len() < 200, "{}", lost.trigger);
        assert!(lost.trigger["bytes"].as_u64() > Some(5_000));
        let error = engine.rerun(&lost.id, "again").await.unwrap_err();
        assert!(error.to_string().contains("cannot be replayed"), "{error}");
        assert_eq!(engine.parked().await?.contains("doors"), parks);
        server.stop().await?;
        // The server goes on with the rest, also with another limit.
        let (engine, server, _) = open_doors(&store, flow, Limits::default()).await?;
        if parks {
            engine.unpark("doors").await?;
        }
        let all = runs(&engine, 3).await?;
        assert_eq!(all[0].id, lost.id);
        for (run, size) in all[1..].iter().zip([3, 4]) {
            assert_eq!(run.trigger["size"], size);
            assert_eq!(ended(&engine, &run.id).await?.status, Status::Succeeded);
        }
        server.stop().await?;
    }
    Ok(())
}

/// The provider got its answer and does not send the event again.
#[tokio::test]
async fn deliveries_wait_until_a_parked_workflow_goes_on() -> Result<()> {
    for way in ["unpark", "publish", "remove"] {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let limits = Limits {
            max_queued: 3,
            input_bytes: 2_000,
            ..Limits::default()
        };
        let park = json!({"onFailure":"PARK"});
        let flow = doors(park.clone(), json!([1]))?;
        // An item that is too large parks the workflow before the next one.
        let first = match way {
            "remove" => json!([5_000, 9]),
            _ => json!([1]),
        };
        let (engine, server, address) = open_doors(&store, flow, limits.clone()).await?;
        let http = reqwest::Client::new();
        let deliver = async |sizes: Value| -> Result<u16> {
            let sent = http.post(&address).json(&sizes).send().await?;
            Ok(sent.status().as_u16())
        };
        let send = async |size: u64| deliver(json!([size])).await;
        assert_eq!(deliver(first).await?, 200);
        until("the park", async || {
            Ok(engine.parked().await?.contains("doors").then_some(()))
        })
        .await?;
        for size in [2, 3, 4] {
            assert_eq!(send(size).await?, 200);
        }
        // This one can come again later.
        assert_eq!(send(5).await?, 503);
        let error = engine.poll_now("doors").await.unwrap_err();
        assert!(error.to_string().contains("parked"), "{error:#}");
        assert_eq!(engine.list(None, 10).await?.len(), 1);
        let waiting = async || store.scan("workflow.sources.calls", "", None, 10).await;
        assert_eq!(waiting().await?.len(), 3);

        let (engine, server) = match way {
            "unpark" => {
                engine.unpark("doors").await?;
                (engine, server)
            }
            // The next version reads the deliveries that it finds.
            "publish" => {
                server.stop().await?;
                let next = doors(park, json!([9]))?;
                let (engine, server, _) = open_doors(&store, next, limits).await?;
                (engine, server)
            }
            _ => {
                server.stop().await?;
                let engine = Builder::new(store.clone()).build()?;
                engine.tick().await?;
                assert!(waiting().await?.is_empty());
                assert_eq!(engine.list(None, 10).await?.len(), 1);
                let sources = store.scan("workflow.sources", "", None, 10).await?;
                assert!(sources.is_empty(), "{sources:?}");
                // A server that ended in the middle left a call.
                let mut left = Commit::default();
                let row = json!({"attempts":0,"payload":{}});
                left.put("workflow.sources.calls", format!("gone/{:020}/1", 1), row)
                    .put("workflow.sources.calls.count", "gone", json!(1));
                store.commit(left).await?;
                engine.tick().await?;
                assert!(waiting().await?.is_empty());
                continue;
            }
        };
        let mut runs = until("the deliveries", async || {
            let runs = engine.list(None, 10).await?;
            Ok((runs.len() == 4).then_some(runs))
        })
        .await?;
        runs.sort_by_key(|run| run.id.clone());
        let sizes: Vec<_> = runs.iter().map(|run| &run.trigger["size"]).collect();
        assert_eq!(sizes, [1, 2, 3, 4], "{way}");
        for run in &runs[1..] {
            assert_eq!(ended(&engine, &run.id).await?.status, Status::Succeeded);
        }
        assert!(waiting().await?.is_empty());
        server.stop().await?;
    }
    Ok(())
}

/// The webhook of `Doors` without a scheduler, so its calls wait.
struct Waiting {
    memory: Arc<MemoryStore>,
    store: Arc<Watched>,
    engine: Engine,
    server: ph_api::Server,
    http: reqwest::Client,
    url: String,
}
impl Waiting {
    async fn open() -> Result<Self> {
        let memory = Arc::new(MemoryStore::default());
        let store = Watched::new(memory.clone());
        let vault = ph_secrets::Vault::open(store.clone(), MasterKey::generate()).await?;
        let engine = Builder::new(store.clone())
            .secrets(vault)
            .public_url("http://localhost")?
            .describe(PIECE, "1", json!({"displayName":"Doors"}))?
            .trigger(PIECE, "1", "open", Doors)?
            .workflow(doors(json!({}), json!([]))?)?
            .build()?;
        engine.tick().await?;
        let server = ph_api::serve_router(webhooks(engine.clone()), "127.0.0.1:0".parse()?).await?;
        let address = engine.webhook_address("doors").await?.context("address")?;
        let path = address.strip_prefix("http://localhost").context("path")?;
        Ok(Self {
            url: format!("http://{}{path}", server.address),
            http: reqwest::Client::new(),
            memory,
            store,
            engine,
            server,
        })
    }
    async fn send(&self, body: Value) -> Result<()> {
        let request = self.http.post(&self.url).json(&body);
        let sent = request.header("authorization", KEY).send().await?;
        anyhow::ensure!(sent.status() == 200, "{}", sent.status());
        Ok(())
    }
    /// The rows that one more call reads and how often it asks for some.
    async fn cost(&self) -> Result<(usize, usize)> {
        self.store.take();
        self.store.take_reads();
        self.send(json!([1])).await?;
        Ok((self.store.take().read, self.store.take_reads()))
    }
    fn triggers(&self) -> Result<Arc<dyn Duty>> {
        let mut duties = self.engine.duties().into_iter();
        let found = duties.find(|duty| duty.name() == "workflows/triggers");
        found.context("no triggers")
    }
    async fn sizes(&self) -> Result<Vec<Value>> {
        let mut runs = self.engine.list(None, 100).await?;
        runs.sort_by_key(|run| run.id.clone());
        Ok(runs.iter().map(|run| run.trigger["size"].clone()).collect())
    }
}

#[tokio::test]
async fn each_waiting_call_costs_the_same() -> Result<()> {
    use futures::{StreamExt, TryStreamExt, stream};
    let site = Waiting::open().await?;
    site.send(json!([1])).await?;
    let second = site.cost().await?;
    let more = stream::iter(2..999).map(|_| site.send(json!([1])));
    more.buffer_unordered(16).try_collect::<Vec<_>>().await?;
    assert_eq!(site.cost().await?, second);
    // All of them count, also those that came at the same time.
    for _ in 1000..1024 {
        site.send(json!([1])).await?;
    }
    assert!(site.send(json!([1])).await.is_err());
    // A call that is over makes room.
    site.triggers()?.pass(&Budget::new(1, 1)).await?;
    site.send(json!([1])).await?;
    site.server.stop().await
}

#[tokio::test]
async fn calls_that_fail_do_not_delay_a_later_one() -> Result<()> {
    let site = Waiting::open().await?;
    for _ in 0..32 {
        site.send(json!({"fail":true})).await?;
    }
    site.send(json!([7])).await?;
    let triggers = site.triggers()?;
    let next = triggers.pass(&Budget::unlimited()).await?;
    assert_eq!(site.sizes().await?, Vec::<Value>::new());
    assert!(next.at().context("no time")? <= SystemTime::now());
    triggers.pass(&Budget::unlimited()).await?;
    assert_eq!(site.sizes().await?, [7]);
    // The others are tried again.
    let left = site.memory.scan("workflow.sources.calls", "", None, 99);
    assert_eq!(left.await?.len(), 32);
    site.server.stop().await
}

#[tokio::test]
async fn a_waiting_call_is_sealed() -> Result<()> {
    let site = Waiting::open().await?;
    let stored = async || anyhow::Ok(serde_json::to_string(&site.memory.export().await?)?);
    site.send(json!([3])).await?;
    assert!(!stored().await?.contains(KEY));
    // The clean-up knows that somebody still needs it.
    let mut duties = site.engine.duties().into_iter();
    let cleaning = duties.find(|duty| duty.name() == "workflows/clean-up");
    let cleaning = cleaning.context("no clean-up")?;
    cleaning.pass(&Budget::unlimited()).await?;
    site.engine.tick().await?;
    assert_eq!(site.sizes().await?, [3]);
    assert!(!stored().await?.contains(KEY));
    let sealed = site.memory.scan(ph_secrets::CALL_VALUES, "", None, 9);
    assert!(sealed.await?.is_empty());
    site.server.stop().await
}

#[tokio::test]
async fn a_call_that_cannot_be_read_holds_up_no_other() -> Result<()> {
    let site = Waiting::open().await?;
    let mut batch = Commit::default();
    batch
        .put("workflow.sources.inbox", "doors/1", json!({"form":"other"}))
        .put(
            "workflow.sources.calls",
            format!("doors/{:020}/2", 1),
            json!({"form":"other"}),
        )
        .put("workflow.sources.calls.count", "doors", json!(1));
    site.store.commit(batch).await?;
    let source = async || -> Result<Value> {
        let row = site.memory.get("workflow.sources", "doors").await?;
        row.value.context("no trigger")
    };
    let triggers = site.triggers()?;
    triggers.pass(&Budget::unlimited()).await?;
    let told = |row: &Value| {
        let error = row["error"].as_str();
        error.is_some_and(|text| text.contains("cannot be read"))
    };
    let row = source().await?;
    assert!(told(&row), "{row}");
    site.send(json!([3])).await?;
    site.engine.tick().await?;
    assert_eq!(site.sizes().await?, [3]);
    let mut row = source().await?;
    assert!(told(&row), "{row}");
    // Another problem of the trigger is more important, and stays too.
    row["error"] = json!("HTTP 401");
    let mut batch = Commit::default();
    batch.put("workflow.sources", "doors", row);
    site.store.commit(batch).await?;
    let revision = async || site.memory.get("workflow.sources", "doors").await;
    let before = revision().await?.revision;
    site.engine.tick().await?;
    assert_eq!(source().await?["error"], "HTTP 401");
    assert_eq!(revision().await?.revision, before);
    // Another version of the server can still know what they are.
    for space in ["workflow.sources.inbox", "workflow.sources.calls"] {
        assert_eq!(site.memory.scan(space, "", None, 9).await?.len(), 1);
    }
    site.server.stop().await
}

/// A server with the earlier version works on them with this lease.
#[tokio::test]
async fn calls_of_an_earlier_version_wait_for_its_lease() -> Result<()> {
    let site = Waiting::open().await?;
    let store = &site.memory;
    let lease = store
        .acquire_lease("workflow/source/doors", "earlier", 600_000)
        .await?;
    let mut batch = Commit::default();
    let row = json!({"payload":{"headers":{},"body":[1]},"attempts":0,"due":1});
    batch.put("workflow.sources.inbox", "doors/1", row);
    site.store.commit(batch).await?;
    site.engine.tick().await?;
    let left = async || store.scan("workflow.sources.inbox", "", None, 9).await;
    assert_eq!(left().await?.len(), 1);
    store.release_lease(&lease).await?;
    site.engine.tick().await?;
    assert!(left().await?.is_empty());
    assert_eq!(site.sizes().await?, [1]);
    site.server.stop().await
}

#[tokio::test]
async fn calls_that_an_earlier_version_stored_start_their_runs() -> Result<()> {
    let site = Waiting::open().await?;
    let mut batch = Commit::default();
    for (id, size, due) in [("1", 1, 1), ("2", 2, 2), ("3", 3, u64::MAX / 4)] {
        let payload = json!({"headers":{"authorization":KEY},"body":[size]});
        let row = json!({"payload":payload,"attempts":1,"due":due});
        batch.put("workflow.sources.inbox", format!("doors/{id}"), row);
    }
    site.store.commit(batch).await?;
    site.send(json!([4])).await?;
    site.engine.tick().await?;
    assert_eq!(site.sizes().await?, [1, 2, 4]);
    // One of them waits for its next attempt.
    let left = site.memory.scan("workflow.sources.inbox", "", None, 9);
    assert!(left.await?.is_empty());
    let left = site
        .memory
        .scan("workflow.sources.calls", "", None, 9)
        .await?;
    assert_eq!((left.len(), &left[0].value["attempts"]), (1, &json!(1)));
    assert!(!serde_json::to_string(&site.memory.export().await?)?.contains(KEY));
    site.server.stop().await
}
