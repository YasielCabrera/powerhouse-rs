//! The host side of the piece context, with a fixture piece in a real worker.
use crate::{places::on_each_host, support};
use anyhow::{Context, Result};
use ph_extensions::{Node, NodeOptions, PackageEntry, PieceCall};
use ph_store::Store;
use ph_workflow::{pieces::Access, *};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use support::*;

on_each_host! {
    props_errors_retries_and_stored_values,
    resume_links_and_held_answers_over_http,
    files_stay_with_their_run,
    polled_items_start_once_and_a_failed_poll_keeps_its_place,
    provider_webhooks_are_registered_verified_and_released,
    a_long_step_reports_progress_and_holds_up_nobody,
    a_call_that_times_out_ends_alone,
    the_defaults_of_a_piece_apply_after_the_settings_of_the_author,
    a_piece_with_client_credentials_is_refused_at_the_start,
    a_piece_that_keeps_memory_gets_another_process,
    a_process_of_a_piece_has_a_number_of_calls,
}

const PIECE: &str = "@test/piece";
struct Connections;
#[async_trait]
impl Secrets for Connections {
    async fn resolve(&self, _: &str, _: &str, _: &str) -> Result<Secret> {
        Secret::new(json!({"user":"ada","password":"hunter2-secret"}).to_string())
    }
}
fn step(id: &str, action: &str, config: Value) -> Value {
    json!({"id":id,"key":id,"actionName":action,"pieceName":PIECE,"pieceVersion":"1","config":config})
}
fn trigger(name: &str, config: Value) -> Value {
    json!({"id":"start","pieceName":PIECE,"pieceVersion":"1","triggerName":name,"config":config})
}
async fn builder(place: Place, store: Arc<dyn Store>) -> Result<Builder> {
    let options = json!({"name":PIECE,"version":"1","effects":{"props":"PURE","flaky":"EXTERNAL"}});
    piece(place, Builder::new(store), options).await
}
async fn piece(place: Place, builder: Builder, package: Value) -> Result<Builder> {
    fixture(place, builder, "piece.mjs", package).await
}
fn entry(place: Place, file: &str, package: Value) -> Result<(PackageEntry, NodeOptions, Access)> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let options = NodeOptions {
        project_root: root.join("../..").canonicalize()?,
        ..Default::default()
    };
    let path = root.join("tests/fixtures").join(file);
    let entry = place.entry(path.to_str().context("path")?, "piece", "piece", package)?;
    let access = Access::new(BTreeMap::new(), || anyhow::bail!("no identity"));
    Ok((entry, options, access))
}
async fn fixture(place: Place, builder: Builder, file: &str, package: Value) -> Result<Builder> {
    let (entry, options, access) = entry(place, file, package)?;
    builder
        .secrets(Connections)
        .piece(entry, options, access)
        .await
}
async fn props_errors_retries_and_stored_values(place: Place) -> Result<()> {
    let store = memory();
    let mut leak = step("leak", "leak", json!({}));
    leak["connectionId"] = json!("login");
    let mut dynamic = step("a", "props", json!({"name":"x","extra":{"from":""}}));
    dynamic["propertySettings"] = json!([{"prop":"extra","schema":{
        "from":{"displayName":"Sender","required":true}}}]);
    let engine = builder(place, store.clone())
        .await?
        .workflow(flow(
            "props",
            Value::Null,
            vec![step(
                "a",
                "props",
                json!({"count":"42","on":"true","tags":[1,2],"day":"2026-02-03","name":"{{trigger.payload.name}}"}),
            )],
        )?)?
        .workflow(flow("dynamic", Value::Null, vec![dynamic])?)?
        .workflow(flow("flaky", Value::Null, vec![step("a", "flaky", json!({}))])?)?
        .workflow(flow("leak", Value::Null, vec![leak])?)?
        .workflow(flow(
            "store",
            Value::Null,
            vec![
                step("mine", "store", json!({"add":2})),
                step("ours", "store", json!({"add":5,"scope":"COLLECTION"})),
            ],
        )?)?
        .build()?;
    let run = engine.run("props", "1", json!({"name":"Ada"})).await?;
    let out = &run.steps[0].output;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    assert_eq!(out["count"], 42);
    assert_eq!(out["on"], true);
    assert_eq!(out["tags"], json!([1, 2]));
    assert_eq!(out["mode"], "fast");
    assert_eq!(out["name"], "Ada");
    assert!(
        out["day"].as_str().unwrap().starts_with("2026-02-03T"),
        "{out}"
    );
    let run = engine.run("props", "2", json!({"name":null})).await?;
    assert_eq!(
        run.steps[0].error_name.as_deref(),
        Some("PropsValidationError")
    );

    let run = engine.run("dynamic", "1", json!({})).await?;
    assert_eq!(
        run.steps[0].error_name.as_deref(),
        Some("DynamicPropertiesError")
    );
    assert!(run.error.context("error")?.contains("Sender (from)"));

    // The piece said no. That is a definite answer, so its default retry applies
    // even though its effect is external.
    let run = engine.run("flaky", "1", json!({})).await?;
    assert_eq!(run.status, Status::Waiting, "{:?}", run.error);
    assert_eq!(run.steps[0].error_name.as_deref(), Some("RateLimitError"));
    assert_eq!(run.waiting.as_ref().unwrap().kind, WaitKind::Retry);

    let run = engine.run("leak", "1", json!({})).await?;
    let step = &run.steps[0];
    assert_eq!(step.status, StepStatus::Failed);
    assert_eq!(
        step.error.as_deref(),
        Some("login failed for [redacted:secret]")
    );
    assert!(!serde_json::to_string(&store.export().await?)?.contains("hunter2"));

    for (delivery, own, shared) in [("1", 2, 5), ("2", 4, 10)] {
        let run = engine.run("store", delivery, json!({})).await?;
        assert_eq!(run.steps[0].output["total"], own);
        assert_eq!(run.steps[1].output["total"], shared);
    }
    // A step test keeps its own values.
    let test = engine.test_step("store", "mine").await?;
    let test = engine.drive(&test.id).await?;
    assert_eq!(test.steps[0].output["total"], 2, "{:?}", test.error);
    let run = engine.run("store", "3", json!({})).await?;
    assert_eq!(run.steps[0].output["total"], 6);
    Ok(())
}

async fn resume_links_and_held_answers_over_http(place: Place) -> Result<()> {
    let hook = |id: &str, steps| {
        flow(
            id,
            json!({"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"webhook",
                "config":{"scheme":"token","secretRef":"token","responseMode":"sync"}}),
            steps,
        )
    };
    let core = |id: &str, action: &str, config: Value| json!({"id":id,"key":id,"actionName":action,"pieceName":CORE,"pieceVersion":"1","config":config});
    let limits = Limits {
        input_bytes: 8192,
        ..Default::default()
    };
    let (engine, server) = serve(
        builder(place, memory())
            .await?
            .limits(limits)
            .workflow(hook("respond", vec![step("a", "respond", json!({}))])?)?
            .workflow(hook(
                "stop",
                vec![
                    step("a", "respond", json!({"stop":"yes"})),
                    step("never", "props", json!({"name":"x"})),
                ],
            )?)?
            .workflow(hook(
                "ask",
                vec![
                    core("ask", "waitForWebhook", json!({"body":{"queued":true}})),
                    core(
                        "end",
                        "stop",
                        json!({"status":203,"body":{"got":"{{steps.ask.output.body.n}}"}}),
                    ),
                ],
            )?)?
            .workflow(hook(
                "legacy",
                vec![step("a", "wait", json!({"legacy":"yes"}))],
            )?)?
            .workflow(flow(
                "early",
                Value::Null,
                vec![step("a", "wait", json!({"early":"yes"}))],
            )?)?
            .workflow(flow(
                "delay",
                Value::Null,
                vec![step("a", "delay", json!({"ms":300}))],
            )?)?,
    )
    .await?;
    let http = reqwest::Client::new();
    let secret = Connections.resolve("", "", "").await?.expose().to_owned();
    let call = |id: &str| {
        http.post(format!("{}/workflows/{id}/webhook", server.base))
            .header("x-webhook-token", &secret)
            .json(&json!({"for":id}))
            .send()
    };
    let reply = call("respond").await?;
    assert_eq!(reply.status(), 201);
    assert_eq!(reply.headers()["x-kind"], "fixture");
    assert_eq!(reply.headers()["content-security-policy"], "sandbox");
    assert!(reply.headers().get("set-cookie").is_none());
    assert_eq!(reply.json::<Value>().await?["said"], "hello");
    assert_eq!(call("stop").await?.status(), 201);

    let reply = call("ask").await?;
    let link = reply.headers()["x-resume-webhook-url"].to_str()?.to_owned();
    assert_eq!(
        reply.json::<Value>().await?,
        json!({"queued":true,"resumeUrl":link})
    );
    // Opening a link never uses it.
    let page = http.get(&link).send().await?;
    assert_eq!(page.headers()["referrer-policy"], "no-referrer");
    let page = page.text().await?;
    assert!(page.contains("Confirm your response") && page.contains("/confirm?action=approve"));
    // The headers count too. The sender can use the link again.
    let large = http.post(&link).body("x".repeat(8190)).send().await?;
    assert_eq!(large.status(), 413);
    let reply = http
        .post(format!("{link}/sync"))
        .json(&json!({"n":7}))
        .send()
        .await?;
    assert_eq!(reply.status(), 203);
    assert_eq!(reply.json::<Value>().await?, json!({"got":7}));
    let again = http.post(&link).send().await?;
    assert_eq!(again.status(), 200);
    assert_eq!(again.json::<Value>().await?["status"], "already");
    let unknown = http
        .post(format!("{}/workflows/waitpoints/nothing", server.base))
        .send()
        .await?;
    assert_eq!(unknown.status(), 410);

    let link = call("legacy").await?.json::<Value>().await?["link"]
        .as_str()
        .context("no link")?
        .to_owned();
    assert!(link.ends_with("?action=approve"), "{link}");
    let decided = http
        .post(link.replace('?', "/confirm?"))
        .header("accept", "text/html")
        .header("content-type", "application/x-www-form-urlencoded")
        .body("reason=looks+%3Cgood%3E")
        .send()
        .await?;
    assert!(decided.text().await?.contains("You approved this request."));
    let run = until("the approved run", async || {
        Ok(engine
            .list(None, 100)
            .await?
            .into_iter()
            .find(|r| r.workflow_id == "legacy" && r.status == Status::Succeeded))
    })
    .await?;
    assert_eq!(run.steps[0].output["resumed"]["reason"], "looks <good>");

    // Somebody uses the link while the step that made it is still running.
    let run = engine.fire("early", "1", json!({})).await?;
    let link = until("the early link", async || {
        let stored = engine.stored_value("early", "early").await?;
        Ok(stored.and_then(|v| v.as_str().map(str::to_owned)))
    })
    .await?;
    let early = http.post(&link).json(&json!("in time")).send().await?;
    assert_eq!(early.json::<Value>().await?["status"], "resumed");
    let run = ended(&engine, &run.id).await?;
    assert_eq!(run.steps[0].output["resumed"], "in time", "{:?}", run.error);
    let run = engine.fire("delay", "1", json!({})).await?;
    let run = ended(&engine, &run.id).await?;
    assert_eq!(run.steps[0].output["resumed"], true, "{:?}", run.error);
    server.stop().await
}

#[derive(Default)]
struct Shelf(Mutex<BTreeMap<String, File>>);
#[async_trait]
impl Files for Shelf {
    async fn write(&self, file: File) -> Result<String> {
        let mut files = self.0.lock().unwrap();
        let reference = format!("attachment://shelf/{}", files.len());
        files.insert(reference.clone(), file);
        Ok(reference)
    }
    async fn read(&self, reference: &str) -> Result<File> {
        let files = self.0.lock().unwrap();
        let file = files.get(reference).context("no such file")?;
        Ok(File {
            name: file.name.clone(),
            mime_type: file.mime_type.clone(),
            data: file.data.clone(),
        })
    }
}
async fn files_stay_with_their_run(place: Place) -> Result<()> {
    let engine = builder(place, memory())
        .await?
        .files(Shelf::default())
        .workflow(flow(
            "own",
            Value::Null,
            vec![
                step("w", "write", json!({})),
                step("r", "read", json!({"file":"{{steps.w.output.file}}"})),
            ],
        )?)?
        .workflow(flow(
            "other",
            Value::Null,
            vec![step("r", "read", json!({"file":"attachment://shelf/0"}))],
        )?)?
        .build()?;
    let run = engine.run("own", "1", json!({})).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    assert_eq!(run.steps[1].output["text"], "quarterly numbers");
    assert_eq!(run.steps[1].output["name"], "report.txt");
    let run = engine.run("other", "1", json!({})).await?;
    assert!(run.error.context("read")?.contains("may not read"));
    Ok(())
}
/// Fetch refuses some ports up to 10080 by itself. Windows can assign them.
async fn listener() -> Result<(tokio::net::TcpListener, std::net::SocketAddr)> {
    loop {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        if address.port() > 10080 {
            return Ok((listener, address));
        }
    }
}
/// The test of the Worker does this for an isolate.
#[tokio::test]
async fn a_private_address_is_refused() -> Result<()> {
    let (listener, address) = listener().await?;
    let engine = builder(Place::Node, memory())
        .await?
        .workflow(flow(
            "connect",
            Value::Null,
            vec![step(
                "c",
                "connect",
                json!({"url":format!("http://{address}")}),
            )],
        )?)?
        .build()?;
    let run = engine.run("connect", "1", json!({})).await?;
    let error = run.error.context("connected")?;
    assert!(error.contains("127.0.0.1"), "{error}");
    assert!(
        tokio::time::timeout(Duration::from_millis(50), listener.accept())
            .await
            .is_err(),
        "a piece reached a private address"
    );
    Ok(())
}
/// The answer of the DNS server in the piece says that a query left it.
#[tokio::test]
async fn a_piece_has_only_the_network_of_its_requests() -> Result<()> {
    let (listener, address) = listener().await?;
    let site = axum::Router::new().route("/", axum::routing::get(|| async { "here" }));
    let site = tokio::spawn(async move { axum::serve(listener, site).await });
    let package = json!({"name":PIECE,"version":"1","allowAddresses":["127.0.0.1"]});
    for (guard, others) in [(true, "EgressDeniedError"), (false, "works")] {
        let (entry, options, _) = entry(Place::Node, "piece.mjs", package.clone())?;
        // The server turns it off only where the platform has its own.
        let entry = entry.option("guardNetwork", json!(guard));
        let node = Node::open(entry, options).await?;
        let input = json!({"url":format!("http://{address}")});
        let call = PieceCall {
            arguments: json!({"task":"run","kind":"action","name":"network",
                "context":{"version":"1","propsValue":input}}),
            ..Default::default()
        };
        let reply = node.piece(call).await?;
        node.close().await?;
        assert_eq!(
            reply["value"],
            json!({"named":true,"fetch":200,"listen":others,"bind":others,"send":others,
                "resolve4":others,"reverse":others,"resolver":others,"promised":others}),
            "guard: {guard}, {reply}"
        );
    }
    site.abort();
    Ok(())
}

async fn polled_items_start_once_and_a_failed_poll_keeps_its_place(place: Place) -> Result<()> {
    let store = memory();
    let build = |crash: Value| {
        let store = store.clone();
        async move {
            builder(place, store)
                .await?
                .workflow(flow(
                    "feed",
                    trigger(
                        "feed",
                        json!({"size":2,"crash":crash,"pollEverySeconds":3600}),
                    ),
                    vec![step("a", "props", json!({"name":"{{trigger.payload.id}}"}))],
                )?)?
                .build()
        }
    };
    let ids = async |engine: &Engine| -> Result<Vec<Value>> {
        let runs = engine.list(None, 100).await?;
        assert!(runs.iter().all(|r| r.trigger_kind == "piece"));
        Ok(runs.iter().map(|r| r.trigger["id"].clone()).collect())
    };
    let engine = build(Value::Null).await?;
    engine.tick().await?;
    assert!(ids(&engine).await?.is_empty(), "enabling is not a poll");
    engine.poll_now("feed").await?;
    engine.poll_now("feed").await?;
    assert_eq!(ids(&engine).await?, [0, 1, 2, 3].map(|n| json!(n)));
    // A restart goes on from the same place, without enabling again.
    let engine = build(Value::Null).await?;
    engine.poll_now("feed").await?;
    assert_eq!(ids(&engine).await?.len(), 6);
    // Another configuration is another trigger, which starts over. Its first
    // poll moves the cursor and then fails, so nothing it stored is kept.
    let engine = build(json!("yes")).await?;
    let error = engine.poll_now("feed").await.unwrap_err();
    assert!(error.to_string().contains("provider is down"), "{error:#}");
    assert_eq!(engine.stored_value("feed", "cursor").await?, Some(json!(0)));
    assert_eq!(engine.stored_value("feed", "failed").await?, None);
    Ok(())
}

/// Counts up. A webhook delivery gives its body instead.
struct Ticker(&'static str);
#[async_trait]
impl PieceTrigger for Ticker {
    fn descriptor(&self) -> Value {
        json!({"displayName":"Tick","strategy":self.0,"sampleData":{"n":1}})
    }
    async fn enable(&self, call: TriggerCall<'_>) -> Result<(), Failure> {
        let store = |value| call.services.set_value("n", false, Some(value));
        store(json!(0)).await.map_err(failed)?;
        let address = call.webhook_url.map(|url| json!(url));
        let shared = call.services.set_value("address", true, address).await;
        shared.map_err(failed)
    }
    async fn disable(&self, call: TriggerCall<'_>) -> Result<(), Failure> {
        let gone = Some(json!(call.input["name"]));
        let shared = call.services.set_value("gone", true, gone).await;
        shared.map_err(failed)
    }
    async fn run(&self, call: TriggerCall<'_>) -> Result<Vec<Value>, Failure> {
        if let Some(request) = call.payload {
            return Ok(vec![request["body"].clone()]);
        }
        if self.0 == "WEBHOOK" {
            return Ok(vec![]);
        }
        let n = call.services.value("n", false).await.map_err(failed)?;
        let n = n.and_then(|n| n.as_u64()).unwrap_or_default() + 1;
        let kept = call.services.set_value("n", false, Some(json!(n))).await;
        kept.map_err(failed)?;
        match call.input["crash"].as_str() {
            Some("yes") => return Err(Failure::new("Down", "provider is down")),
            Some("panic") => panic!("a mistake of the author"),
            _ => Ok(vec![json!({"n":n})]),
        }
    }
}
/// Asks for a hook that only a JavaScript trigger can have.
struct Unsupported(&'static str);
#[async_trait]
impl PieceTrigger for Unsupported {
    fn descriptor(&self) -> Value {
        let mut descriptor = json!({});
        descriptor[self.0] = json!({"cronExpression":"0 0 * * *"});
        descriptor
    }
    async fn run(&self, _call: TriggerCall<'_>) -> Result<Vec<Value>, Failure> {
        Ok(vec![])
    }
}
fn failed(error: anyhow::Error) -> Failure {
    Failure::new("Store", error.to_string())
}

#[tokio::test]
async fn a_trigger_in_rust_polls_and_gets_deliveries() -> Result<()> {
    let store = memory();
    let native = |strategy| {
        Builder::new(store.clone())
            .describe(PIECE, "1", json!({"displayName":"Clock"}))?
            .trigger(PIECE, "1", "tick", Ticker(strategy))
    };
    let clock = |config| flow("clock", trigger("tick", config), vec![]);
    let numbers = async |engine: &Engine| -> Result<Vec<Value>> {
        let runs = engine.list(None, 100).await?;
        Ok(runs.iter().map(|run| run.trigger["n"].clone()).collect())
    };
    let calm = json!({"name":"calm"});
    let engine = native("POLLING")?.workflow(clock(calm.clone())?)?.build()?;
    engine.tick().await?;
    assert!(numbers(&engine).await?.is_empty(), "enabling is not a poll");
    engine.poll_now("clock").await?;
    engine.poll_now("clock").await?;
    assert_eq!(numbers(&engine).await?, [json!(1), json!(2)]);
    // A restart goes on, and a new configuration starts over.
    let engine = native("POLLING")?.workflow(clock(calm)?)?.build()?;
    engine.poll_now("clock").await?;
    assert_eq!(numbers(&engine).await?.len(), 3);
    let crash = clock(json!({"crash":"yes"}))?;
    let engine = native("POLLING")?.workflow(crash)?.build()?;
    let error = engine.poll_now("clock").await.unwrap_err();
    assert!(error.to_string().contains("provider is down"), "{error:#}");
    assert_eq!(engine.shared_value("gone").await?, Some(json!("calm")));
    assert_eq!(engine.stored_value("clock", "n").await?, Some(json!(0)));

    // A mistake in the code of one trigger does not stop the other workflows.
    let broken = flow("broken", trigger("tick", json!({"crash":"panic"})), vec![])?;
    let engine = native("POLLING")?.workflow(broken)?.build()?;
    let error = engine.poll_now("broken").await.unwrap_err();
    assert!(
        error.to_string().contains("the trigger crashed"),
        "{error:#}"
    );

    let hook = clock(json!({"name":"hook"}))?;
    let (engine, server) = serve(native("WEBHOOK")?.workflow(hook)?).await?;
    let address = until("the registration", async || {
        let stored = engine.shared_value("address").await?;
        Ok(stored.and_then(|v| v.as_str().map(str::to_owned)))
    })
    .await?;
    let http = reqwest::Client::new();
    let sent = http.post(&address).json(&json!({"n":"sent"})).send();
    assert_eq!(sent.await?.status(), 200);
    until("the delivery", async || {
        let found = numbers(&engine).await?.contains(&json!("sent"));
        Ok(found.then_some(()))
    })
    .await?;
    server.stop().await?;
    assert!(native("SOMETIMES").is_err());
    let add = |hook: &'static str| {
        let more = Builder::new(store.clone());
        more.trigger(PIECE, "1", "tick", Unsupported(hook))
    };
    assert!(add("renew").is_err() && add("handshake").is_err());
    Ok(())
}

async fn provider_webhooks_are_registered_verified_and_released(place: Place) -> Result<()> {
    let store = memory();
    let (engine, server) = serve(builder(place, store.clone()).await?.workflow(flow(
        "hook",
        trigger("hook", json!({})),
        vec![step(
            "a",
            "props",
            json!({"name":"{{trigger.payload.body.token}}"}),
        )],
    )?)?)
    .await?;
    let address = until("the registration", async || {
        let stored = engine.shared_value("address").await?;
        Ok(stored.and_then(|v| v.as_str().map(str::to_owned)))
    })
    .await?;
    assert!(address.starts_with(&server.base), "{address}");
    let http = reqwest::Client::new();
    let probe = http.get(format!("{address}?challenge=abc")).send().await?;
    assert_eq!(probe.text().await?, "abc");
    let send = |signature: &'static str, n: u32| {
        http.post(&address)
            .header("x-signature", signature)
            .header("authorization", "Bearer private-token")
            .json(&json!({"n":n,"token":"tok-1"}))
            .send()
    };
    assert_eq!(send("wrong-signature", 1).await?.status(), 200);
    assert_eq!(send("right-signature", 2).await?.status(), 200);
    let run = until("the delivery", async || {
        Ok(engine
            .list(None, 10)
            .await?
            .into_iter()
            .find(|r| r.status.terminal()))
    })
    .await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    assert_eq!(run.trigger["body"]["n"], 2);
    // The step reads the token that the sender put into the body.
    assert_eq!(run.trigger["body"]["token"], "[redacted:token]");
    assert_eq!(run.steps[0].output["name"], "tok-1");
    assert_eq!(
        run.trigger["headers"]["authorization"],
        "[redacted:authorization]"
    );
    assert_eq!(
        engine.stored_value("hook", "started").await?,
        Some(json!([run.id, 2]))
    );
    assert_eq!(engine.list(None, 10).await?.len(), 1);
    let data = serde_json::to_string(&store.export().await?)?;
    assert!(!data.contains("private-token") && !data.contains("right-signature"));
    let bad = format!("{}/workflows/hooks/guess", server.base);
    assert_eq!(http.post(bad).send().await?.status(), 401);
    server.stop().await?;
    // The workflow is gone from the configuration. The provider is told.
    let engine = builder(place, store).await?.build()?;
    engine.tick().await?;
    assert_eq!(engine.shared_value("address").await?, Some(Value::Null));
    Ok(())
}

async fn a_long_step_reports_progress_and_holds_up_nobody(place: Place) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let file = directory.path().join("finish");
    let (engine, server) = serve(
        builder(place, memory())
            .await?
            .workflow(flow(
                "slow",
                Value::Null,
                vec![step("a", "progress", json!({"file":file}))],
            )?)?
            .workflow(flow(
                "quick",
                Value::Null,
                vec![step("a", "props", json!({"name":"x"}))],
            )?)?,
    )
    .await?;
    let slow = engine.fire("slow", "1", json!({})).await?;
    until("the slow step", async || {
        Ok(engine
            .step_progress(&slow.id)
            .filter(|v| v["percent"] == 40))
    })
    .await?;
    let quick = engine.fire("quick", "1", json!({})).await?;
    ended(&engine, &quick.id).await?;
    assert!(!engine.get(&slow.id).await?.status.terminal());
    // Stopping lets the step finish, and the next start needs no repair. The
    // step can end only after the stop began.
    let (stopped, finished) = tokio::join!(server.stop(), async { std::fs::write(&file, "") });
    finished?;
    stopped?;
    let run = engine.get(&slow.id).await?;
    assert_eq!(run.steps[0].output["percent"], 100);
    assert_eq!(engine.drive(&slow.id).await?.status, Status::Succeeded);
    Ok(())
}

/// Send a request to a server that never answers. Gives the finished run and
/// the number of requests that arrived.
async fn send(action: &str, config: Value, effect: Value) -> Result<(Run, usize)> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const HTTP: &str = "@activepieces/piece-http";
    let hits = Arc::new(AtomicUsize::new(0));
    let site = axum::Router::new().fallback({
        let hits = hits.clone();
        move || async move {
            hits.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<String>().await
        }
    });
    let site = ph_api::serve_router(site, "127.0.0.1:0".parse()?).await?;
    let mut request = step("send", action, config);
    request["pieceName"] = json!(HTTP);
    request["config"]["url"] = json!(format!("http://{}/", site.address));
    request["timeoutSeconds"] = json!(1);
    request["retry"] = json!({"maxAttempts":2});
    if !effect.is_null() {
        request["effect"] = effect;
    }
    let mut flow = flow("send", Value::Null, vec![request])?;
    let recover = json!({"id":"recover","key":"recover","actionName":"assert","pieceName":CORE,"pieceVersion":"1","config":{"value":"{{steps.send.error}}"}});
    flow.definition.steps.push(serde_json::from_value(recover)?);
    let edge = json!({"id":"error","from":"send","to":"recover","port":"error"});
    flow.definition.edges.push(serde_json::from_value(edge)?);
    let options = json!({"name":HTTP,"version":"1","allowAddresses":["127.0.0.1"]});
    let builder = piece(Place::Node, Builder::new(memory()), options).await?;
    let engine = builder.workflow(flow)?.build()?;
    let run = engine.run("send", "1", json!({})).await?;
    let _ = tokio::time::timeout(Duration::from_secs(5), site.stop()).await;
    Ok((run, hits.load(Ordering::SeqCst)))
}
#[tokio::test]
async fn only_a_request_that_is_safe_to_repeat_is_sent_again() -> Result<()> {
    let request = |method: &str| json!({"method":method});
    let (get, look, stated, post, careful) = tokio::try_join!(
        send("send_request", request("GET"), Value::Null),
        send("look", json!({}), Value::Null),
        send("send_request", request("POST"), json!("IDEMPOTENT")),
        send("send_request", request("POST"), Value::Null),
        send("send_request", request("GET"), json!("EXTERNAL")),
    )?;
    for (run, hits) in [get, look, stated] {
        assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
        assert_eq!(run.steps[0].attempts, 2);
        assert_eq!(
            run.steps[0].error_name.as_deref(),
            Some("PieceWorkerTimeoutError")
        );
        assert_eq!(
            run.step("recover").context("recover")?.status,
            StepStatus::Succeeded
        );
        assert_eq!(hits, 2);
    }
    for (run, hits) in [post, careful] {
        assert_eq!(run.status, Status::Failed);
        assert_eq!(run.steps[0].status, StepStatus::Indeterminate);
        assert_eq!(hits, 1);
    }
    Ok(())
}

#[tokio::test]
async fn a_step_says_that_its_process_ended() -> Result<()> {
    let quit = step("a", "quit", json!({"name":"Ada"}));
    let engine = builder(Place::Node, memory())
        .await?
        .workflow(flow("quit", Value::Null, vec![quit])?)?
        .build()?;
    let run = engine.run("quit", "1", json!({})).await?;
    assert_eq!(run.status, Status::Failed);
    let step = &run.steps[0];
    assert_eq!(step.status, StepStatus::Indeterminate);
    assert_eq!(step.error_name.as_deref(), Some("WorkerError"));
    let reason = "@test/piece: the process of the package ended: exit code 3";
    assert_eq!(step.error.as_deref(), Some(reason));
    assert!(run.error.context("error")?.contains(reason));
    Ok(())
}

async fn a_call_that_times_out_ends_alone(place: Place) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let file = directory.path().join("trace");
    let nap = |id: &str, ms: u32| flow(id, Value::Null, vec![step("a", "nap", json!({"ms":ms}))]);
    let haunt = step("a", "haunt", json!({"file":file}));
    let engine = builder(place, memory())
        .await?
        .workflow(nap("long", 2_500)?)?
        .workflow(nap("short", 0)?)?
        .workflow(flow("haunt", Value::Null, vec![haunt])?)?
        .build()?;
    let (long, late) = tokio::try_join!(
        engine.run("long", "1", json!({})),
        engine.run("haunt", "1", json!({})),
    )?;
    assert_eq!(late.steps[0].status, StepStatus::Indeterminate, "{late:?}");
    assert_eq!(long.status, Status::Succeeded, "{:?}", long.error);
    // The late call is over, so it does nothing more behind its outcome.
    let size = || std::fs::metadata(&file).map(|file| file.len());
    let before = size().context("the call did nothing")?;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(size()?, before);
    // Calls that follow each other share one process.
    let mut processes = std::collections::BTreeSet::new();
    for delivery in ["1", "2", "3"] {
        let run = engine.run("short", delivery, json!({})).await?;
        processes.insert(run.steps[0].output["process"].to_string());
    }
    assert_eq!(processes.len(), 1, "{processes:?}");
    Ok(())
}

async fn the_defaults_of_a_piece_apply_after_the_settings_of_the_author(
    place: Place,
) -> Result<()> {
    let once = json!({"maxAttempts":1});
    let twice = json!({"maxAttempts":2});
    let workflow = |id: &str, own: &Value, shared: &Value| -> Result<Workflow> {
        let mut step = step("a", "stubborn", json!({}));
        step["retry"] = own.clone();
        let mut flow = flow(id, Value::Null, vec![step])?;
        flow.policy.default_retry = serde_json::from_value(shared.clone())?;
        Ok(flow)
    };
    let engine = builder(place, memory())
        .await?
        .workflow(workflow("piece", &Value::Null, &Value::Null)?)?
        .workflow(workflow("unset", &Value::Null, &once)?)?
        .workflow(workflow("workflow", &Value::Null, &twice)?)?
        .workflow(workflow("step", &once, &twice)?)?
        .workflow(flow(
            "slow",
            Value::Null,
            vec![step("a", "sluggish", json!({}))],
        )?)?
        .build()?;
    for (id, attempts) in [("piece", 3), ("unset", 3), ("workflow", 2), ("step", 1)] {
        let run = engine.run(id, "1", json!({})).await?;
        assert_eq!(run.status, Status::Failed);
        assert_eq!(run.steps[0].attempts, attempts, "{id}");
    }
    // A step test reports the first failure.
    let test = engine.test_step("piece", "a").await?;
    let test = engine.drive(&test.id).await?;
    assert_eq!(test.status, Status::Failed, "{test:?}");
    assert_eq!(test.steps[0].attempts, 1);
    let started = std::time::Instant::now();
    let run = engine.run("slow", "1", json!({})).await?;
    assert!(
        run.error
            .context("error")?
            .contains("timed out after 1000ms")
    );
    assert!(started.elapsed() < Duration::from_secs(15));
    Ok(())
}

async fn a_piece_with_client_credentials_is_refused_at_the_start(place: Place) -> Result<()> {
    let action = step("a", "go", json!({}));
    for flow in [
        flow("step", Value::Null, vec![action])?,
        flow("trigger", trigger("go", json!({})), vec![])?,
    ] {
        let package = json!({"name":PIECE,"version":"1"});
        let builder = fixture(
            place,
            Builder::new(memory()),
            "client-credentials.mjs",
            package,
        )
        .await?;
        let error = builder.workflow(flow)?.build().err().context("started")?;
        let reason = "that cannot run: the piece \"@test/piece\" cannot run here: OAuth2 client credentials is not supported yet";
        assert!(error.to_string().contains(reason), "{error}");
    }
    Ok(())
}

/// As on a host whose packages come and go while it runs.
#[tokio::test]
async fn pieces_come_and_go_while_the_engine_runs() -> Result<()> {
    const PACKAGE: &str = "@test/package";
    let open = async || {
        let package = json!({"name":PIECE,"version":"1"});
        let (entry, options, access) = entry(Place::Node, "piece.mjs", package)?;
        Piece::open(entry, options, access, &Limits::default()).await
    };
    let feed = trigger("feed", json!({"size":2,"pollEverySeconds":3600}));
    let store = memory();
    let engine = Builder::new(store.clone())
        .changing_pieces()
        .workflow(flow("feed", feed, vec![])?)?
        .workflow(flow(
            "props",
            Value::Null,
            vec![step("a", "props", json!({"name":"x"}))],
        )?)?
        .build()?;
    let absent = |starts| Absent {
        reason: "its code did not start".into(),
        starts,
    };
    let names = || vec![(PIECE.to_owned(), "1".to_owned())];
    // The run waits for the code, and does not fail.
    engine.suspend_pieces(PACKAGE, Some(names()), absent(true));
    let run = engine.fire("props", "1", json!({})).await?;
    assert_eq!(engine.drive(&run.id).await?.status, Status::Pending);
    engine.replace_pieces(PACKAGE, vec![open().await?])?;
    engine.tick().await?;
    let run = until("the run", async || {
        let run = engine.drive(&run.id).await?;
        Ok(run.status.terminal().then_some(run))
    });
    assert_eq!(run.await?.status, Status::Succeeded);
    engine.poll_now("feed").await?;

    // Whether it starts soon or not at all, the trigger keeps its position.
    for starts in [true, false] {
        engine.suspend_pieces(PACKAGE, Some(names()), absent(starts));
        assert!(engine.poll_now("feed").await.is_err());
        let key = format!("while absent, {starts}");
        let run = engine.fire("props", &key, json!({})).await?;
        let run = engine.drive(&run.id).await?;
        assert_eq!(run.status, Status::Pending);
        engine.tick().await?;
        engine.replace_pieces(PACKAGE, vec![open().await?])?;
        engine.tick().await?;
        engine.poll_now("feed").await?;
    }
    let cursor = engine.stored_value("feed", "cursor").await?;
    assert_eq!(cursor, Some(json!(6)));
    // Another package cannot take the name of a piece.
    let same = vec![open().await?];
    assert!(engine.check_pieces("@test/other", &same).is_err());
    assert!(engine.replace_pieces("@test/other", same).is_err());

    // Nobody can go on where an uninstalled piece was.
    engine.replace_pieces(PACKAGE, vec![])?;
    engine.tick().await?;
    assert_eq!(engine.stored_value("feed", "cursor").await?, None);
    let run = engine.run("props", "2", json!({})).await?;
    assert_eq!(run.status, Status::Failed);
    Ok(())
}

/// The outputs of an action that a loop calls.
async fn repeat(place: Place, limits: Limits, action: &str, times: usize) -> Result<Vec<Value>> {
    let options = json!({"name":PIECE,"version":"1"});
    let edge = |from: &str, port: &str, to: &str| json!({"id":to,"from":from,"to":to,"port":port});
    let items: Vec<_> = (0..times).collect();
    let mut each = step("loop", "loop", json!({"items":items}));
    each["pieceName"] = json!(CORE);
    let flow = json!({"id":"repeat","definition":{
        "steps":[each, step("call", action, json!({}))],
        "edges":[edge("start", "next", "loop"), edge("loop", "each", "call")],
        "trigger":{"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"manual"}}});
    let engine = piece(place, Builder::new(memory()).limits(limits), options)
        .await?
        .workflow(serde_json::from_value(flow)?)?
        .build()?;
    let run = engine.run("repeat", "1", json!({})).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    let calls = run.steps.iter().filter(|step| step.key == "call");
    Ok(calls.map(|step| step.output.clone()).collect())
}
async fn a_piece_that_keeps_memory_gets_another_process(place: Place) -> Result<()> {
    let mut limits = Limits {
        worker_memory_mb: Some(128),
        ..Default::default()
    };
    if place == Place::Isolate {
        // The platform does not tell how much memory it uses.
        limits.worker_max_requests = 10;
    }
    let outputs = repeat(place, limits, "hoard", 200).await?;
    assert_eq!(outputs.len(), 200);
    let most = outputs.iter().filter_map(|output| output["kept"].as_u64());
    let most = most.max().context("no output")?;
    assert!((2..=20).contains(&most), "{most}");
    Ok(())
}
async fn a_process_of_a_piece_has_a_number_of_calls(place: Place) -> Result<()> {
    let limits = Limits {
        worker_max_requests: 3,
        ..Default::default()
    };
    let outputs = repeat(place, limits, "count", 7).await?;
    let counts: Vec<_> = outputs.iter().map(|output| &output["count"]).collect();
    assert_eq!(json!(counts), json!([1, 2, 3, 1, 2, 3, 1]));
    Ok(())
}
