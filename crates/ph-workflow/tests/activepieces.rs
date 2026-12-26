//! Published Activepieces packages, unmodified, in real workers.
use anyhow::{Context, Result};
use ph_extensions::{NodeOptions, PackageEntry};
use ph_workflow::{pieces::Access, *};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc};
use tokio::sync::Semaphore;
#[allow(dead_code)]
mod support;
use support::*;

/// A step that works until somebody lets it end.
struct Gate(Arc<Semaphore>);
#[async_trait]
impl Action for Gate {
    async fn execute(&self, _: Call<'_>) -> std::result::Result<Outcome, Failure> {
        self.0.acquire().await.expect("the gate is open").forget();
        Ok(Outcome::next(Value::Null))
    }
}
struct Connections;
#[async_trait]
impl Secrets for Connections {
    async fn resolve(&self, _: &str, _: &str, _: &str) -> Result<Secret> {
        Secret::new("unused".into())
    }
}
fn name(piece: &str) -> String {
    format!("@activepieces/piece-{piece}")
}
fn step(id: &str, piece: &str, action: &str, config: Value) -> Value {
    json!({"id":id,"key":id,"actionName":action,"pieceName":name(piece),"pieceVersion":"1","config":config})
}
fn trigger(piece: &str, trigger: &str, config: Value) -> Value {
    json!({"id":"start","pieceName":name(piece),"pieceVersion":"1","triggerName":trigger,"config":config})
}
async fn builder(pieces: &[(&str, &str)], addresses: &[&str]) -> Result<Builder> {
    on(memory(), pieces, addresses).await
}
async fn on(
    store: Arc<dyn ph_store::Store>,
    pieces: &[(&str, &str)],
    addresses: &[&str],
) -> Result<Builder> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut builder = Builder::new(store).secrets(Connections);
    for (piece, export) in pieces {
        let options = NodeOptions {
            project_root: root.canonicalize()?,
            ..Default::default()
        };
        let entry = PackageEntry::trusted(
            &name(piece),
            export,
            "piece",
            json!({"name":name(piece),"version":"1","allowAddresses":addresses}),
        );
        let access = Access::new(BTreeMap::new(), || anyhow::bail!("no identity"));
        builder = builder.piece(entry, options, access).await?;
    }
    Ok(builder)
}
async fn find(engine: &Engine, workflow: &str) -> Result<Run> {
    until("the run", async || {
        let runs = engine.list(None, 100).await?;
        Ok(runs
            .into_iter()
            .find(|r| r.workflow_id == workflow && r.status.terminal()))
    })
    .await
}

#[tokio::test]
#[ignore = "run npm ci first, it uses the published Activepieces packages"]
async fn flows_call_flows_and_wait_for_their_answer() -> Result<()> {
    let call = |child: &str, wait: bool| {
        step(
            "call",
            "subflows",
            "callFlow",
            json!({"flowId":child,"mode":"simple","waitForResponse":wait,
                "flowProps":{"payload":{"n":"{{trigger.payload.n}}"}}}),
        )
    };
    let callable = || {
        trigger(
            "subflows",
            "callableFlow",
            json!({"mode":"simple","exampleData":{}}),
        )
    };
    let put = |id: &str, action: &str, value: Value| {
        step(
            id,
            "store",
            action,
            json!({"key":"list","value":value,"store_scope":"COLLECTION"}),
        )
    };
    let reply = step(
        "reply",
        "subflows",
        "returnResponse",
        json!({"mode":"simple","response":{"response":{"n":"{{trigger.payload.data.n}}"}}}),
    );
    let (engine, server) = serve(
        builder(&[("subflows", "flows"), ("store", "storage")], &[])
            .await?
            .workflow(flow(
                "parent",
                Value::Null,
                vec![
                    call("child", true),
                    put("keep", "put", json!("{{steps.call.output.data.n}}")),
                ],
            )?)?
            .workflow(flow("child", callable(), vec![reply])?)?
            .workflow(flow("unlucky", Value::Null, vec![call("broken", true)])?)?
            .workflow(flow("careless", Value::Null, vec![call("broken", false)])?)?
            .workflow(flow(
                "broken",
                callable(),
                vec![step("a", "store", "get", json!({"store_scope":"FLOW"}))],
            )?)?,
    )
    .await?;
    let run = engine.fire("parent", "1", json!({"n":"seven"})).await?;
    let run = ended(&engine, &run.id).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    assert_eq!(run.steps[0].output["data"], json!({"n":"seven"}));
    assert_eq!(engine.shared_value("list").await?, Some(json!("seven")));
    let child = find(&engine, "child").await?;
    assert_eq!(child.status, Status::Succeeded, "{:?}", child.error);

    // A failed flow fails the caller that waits for it, and only that one.
    let run = engine.fire("unlucky", "1", json!({"n":"x"})).await?;
    let run = ended(&engine, &run.id).await?;
    assert_eq!(run.status, Status::Failed);
    assert_eq!(find(&engine, "broken").await?.status, Status::Failed);
    let run = engine.fire("careless", "1", json!({"n":"x"})).await?;
    let run = ended(&engine, &run.id).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    server.stop().await
}

#[tokio::test]
#[ignore = "run npm ci first, it uses the published Activepieces packages"]
async fn webhooks_are_checked_caught_and_answered_twice() -> Result<()> {
    let answer = |id: &str, action: &str, body: Value| {
        step(
            id,
            "webhook",
            action,
            json!({"responseType":"json","respond":"stop","fields":{"status":201,"headers":{"x-step":id},"body":body}}),
        )
    };
    let key = json!({"authType":"header","authFields":{"headerName":"x-key","headerValue":"open-sesame"}});
    let keep =
        json!({"key":"item","value":"{{trigger.payload.body.item}}","store_scope":"COLLECTION"});
    let (engine, server) = serve(
        builder(&[("webhook", "webhook"), ("store", "storage")], &[])
            .await?
            .workflow(flow(
                "caught",
                trigger("webhook", "catch_webhook", key),
                vec![step("keep", "store", "put", keep)],
            )?)?
            .workflow(flow(
                "order",
                json!({"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"webhook",
                    "config":{"scheme":"none","responseMode":"sync"}}),
                vec![
                    answer(
                        "first",
                        "return_response_and_wait_for_next_webhook",
                        json!({"asked":"{{trigger.payload.body.item}}"}),
                    ),
                    answer(
                        "second",
                        "return_response",
                        json!({"paid":"{{steps.first.output.body.amount}}"}),
                    ),
                ],
            )?)?,
    )
    .await?;
    let http = reqwest::Client::new();
    let address = until("the webhook address", async || {
        engine.webhook_address("caught").await
    })
    .await?;
    for (key, item) in [("guess", "coffee"), ("open-sesame", "tea")] {
        let sent = http.post(&address).header("x-key", key);
        let sent = sent.json(&json!({"item":item})).send().await?;
        assert_eq!(sent.status(), 200);
    }
    let run = find(&engine, "caught").await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    assert_eq!(engine.shared_value("item").await?, Some(json!("tea")));
    assert_eq!(engine.list(None, 10).await?.len(), 1);

    let guess = format!("{}/workflows/order/webhook", server.base);
    assert_eq!(http.post(&guess).send().await?.status(), 401);
    assert_eq!(
        http.post(format!("{guess}/guess")).send().await?.status(),
        401
    );
    let order = engine.webhook_address("order").await?.context("address")?;
    assert_eq!(
        engine.webhook_address("order").await?.as_ref(),
        Some(&order)
    );
    let reply = http
        .post(&order)
        .json(&json!({"item":"tea"}))
        .send()
        .await?;
    assert_eq!(reply.status(), 201);
    assert_eq!(reply.headers()["x-step"], "first");
    let link = reply.headers()["x-activepieces-resume-webhook-url"]
        .to_str()?
        .to_owned();
    assert_eq!(reply.json::<Value>().await?, json!({"asked":"tea"}));
    let paid = json!({"amount":"3.50"});
    let reply = http.post(&link).json(&paid).send().await?;
    assert_eq!(reply.status(), 201);
    assert_eq!(reply.headers()["x-step"], "second");
    assert_eq!(reply.json::<Value>().await?, json!({"paid":"3.50"}));
    server.stop().await
}

/// A feed that grows by one item each time somebody posts to it.
fn feed() -> axum::Router {
    use axum::{extract::State, http::header::CONTENT_TYPE, routing::get};
    let items = Arc::new(std::sync::atomic::AtomicUsize::new(2));
    let order = std::sync::atomic::Ordering::SeqCst;
    axum::Router::new()
        .route(
            "/feed",
            get(move |State(items): State<Arc<std::sync::atomic::AtomicUsize>>| async move {
                let items: String = (0..items.load(order))
                    .rev()
                    .map(|n| {
                        format!(
                            "<item><title>Item {n}</title><guid>item-{n}</guid>\
                             <pubDate>{:02} Dec 2025 10:00:00 GMT</pubDate></item>",
                            n + 1
                        )
                    })
                    .collect();
                let page = format!(
                    "<rss version=\"2.0\"><channel><title>News</title>{items}</channel></rss>"
                );
                ([(CONTENT_TYPE, "application/rss+xml")], page)
            })
            .post(
                move |State(items): State<Arc<std::sync::atomic::AtomicUsize>>, body: String| async move {
                    items.fetch_add(1, order);
                    axum::Json(json!({"received":body}))
                },
            ),
        )
        .with_state(items)
}
#[tokio::test]
#[ignore = "run npm ci first, it uses the published Activepieces packages"]
async fn a_feed_is_polled_and_a_request_is_sent_to_allowed_addresses() -> Result<()> {
    let site = ph_api::serve_router(feed(), "127.0.0.1:0".parse()?).await?;
    let url = format!("http://{}/feed", site.address);
    let send = || {
        flow(
            "send",
            Value::Null,
            vec![step(
                "send",
                "http",
                "send_request",
                json!({"method":"POST","url":url,"authType":"NONE","authFields":{},"body_type":"json",
                    "body":{"data":{"title":"{{trigger.payload.title}}"}}}),
            )],
        )
    };
    let engine = builder(&[("rss", "rssFeed"), ("http", "http")], &["127.0.0.1"])
        .await?
        .workflow(flow(
            "news",
            trigger("rss", "new-item", json!({"rss_feed_url":url})),
            vec![],
        )?)?
        .workflow(send()?)?
        .build()?;
    engine.tick().await?;
    engine.poll_now("news").await?;
    assert!(
        engine.list(None, 10).await?.is_empty(),
        "these were there before"
    );
    let run = engine.run("send", "1", json!({"title":"extra"})).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    assert_eq!(
        run.steps[0].output["body"]["received"],
        json!({"title":"extra"}).to_string()
    );
    engine.poll_now("news").await?;
    engine.poll_now("news").await?;
    let runs = engine.list(None, 10).await?;
    let news: Vec<_> = runs.iter().filter(|r| r.workflow_id == "news").collect();
    assert_eq!(news.len(), 1);
    assert_eq!(news[0].trigger["title"], "Item 2");

    let engine = builder(&[("http", "http")], &[])
        .await?
        .workflow(send()?)?
        .build()?;
    let run = engine.run("send", "1", json!({"title":"no"})).await?;
    let error = run.error.context("the request went out")?;
    assert!(error.contains("127.0.0.1"), "{error}");
    site.stop().await?;
    Ok(())
}

/// The position of the feed moves only when each item gets a run, and an edit
/// that keeps the trigger keeps it.
#[tokio::test]
#[ignore = "run npm ci first, it uses the published Activepieces packages"]
async fn a_busy_or_edited_workflow_gets_each_item_of_its_feed() -> Result<()> {
    let site = ph_api::serve_router(feed(), "127.0.0.1:0".parse()?).await?;
    let url = format!("http://{}/feed", site.address);
    let client = reqwest::Client::new();
    let more = async || -> Result<()> {
        client.post(&url).send().await?.error_for_status()?;
        Ok(())
    };
    let (store, gate) = (memory(), Arc::new(Semaphore::new(0)));
    let open = async |trigger: &Value, policy: &str| -> Result<Engine> {
        let work = json!({"id":"work","key":"work","actionName":"work","pieceName":"example",
            "pieceVersion":"1","config":{}});
        let mut news = flow("news", trigger.clone(), vec![work])?;
        news.policy = serde_json::from_value(json!({"concurrency":policy}))?;
        on(store.clone(), &[("rss", "rssFeed")], &["127.0.0.1"])
            .await?
            .action("example", "1", "work", Gate(gate.clone()))?
            .workflow(news)?
            .build()
    };
    let mut trigger = trigger("rss", "new-item", json!({"rss_feed_url":url}));
    open(&trigger, "SINGLETON").await?.tick().await?;
    let mut items = 2;
    let edits = [
        ("SINGLETON", json!({})),
        ("QUEUE", json!({"connectionId":"other"})),
        (
            "SINGLETON",
            json!({"config":{"rss_feed_url":url,"pollEverySeconds":600}}),
        ),
    ];
    for (policy, edit) in edits {
        // An item that nobody saw before the edit.
        more().await?;
        let fields = edit.as_object().context("edit")?.clone();
        trigger.as_object_mut().context("trigger")?.extend(fields);
        let engine = open(&trigger, policy).await?;
        let stop = ph_extensions::CancellationToken::new();
        let task = tokio::spawn({
            let (engine, stop) = (engine.clone(), stop.clone());
            async move { ph_extensions::Task::run(&engine, stop).await }
        });
        let titles = async || -> Result<Vec<(String, Status)>> {
            let runs = engine.list(None, 100).await?;
            let title = |run: &Run| run.trigger["title"].as_str().unwrap_or_default().to_owned();
            let mut titles: Vec<_> = runs.iter().map(|run| (title(run), run.status)).collect();
            titles.sort_by_key(|(title, _)| (title.len(), title.clone()));
            Ok(titles)
        };
        engine.poll_now("news").await?;
        until("the first run", async || {
            let last = titles().await?.pop();
            Ok(last.filter(|last| *last == (format!("Item {items}"), Status::Running)))
        })
        .await?;
        // The workflow is busy, so the next items stay in the feed.
        more().await?;
        more().await?;
        for _ in 0..3 {
            engine.poll_now("news").await?;
            assert_eq!(titles().await?.len(), items - 1, "{edit}");
        }
        items += 3;
        gate.add_permits(3);
        let expected: Vec<_> = (2..items)
            .map(|item| (format!("Item {item}"), Status::Succeeded))
            .collect();
        until("a run of each item", async || {
            Ok((titles().await? == expected).then_some(()))
        })
        .await?;
        stop.cancel();
        task.await??;
    }
    site.stop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "run npm ci first, it uses the published Activepieces packages"]
async fn a_get_request_is_sent_again_after_a_timeout_and_a_post_is_not() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let hits = Arc::new(AtomicUsize::new(0));
    let site = axum::Router::new().fallback({
        let hits = hits.clone();
        move || async move {
            hits.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<String>().await
        }
    });
    let site = ph_api::serve_router(site, "127.0.0.1:0".parse()?).await?;
    let url = format!("http://{}/", site.address);
    let request = |method: &str| -> Result<Workflow> {
        let mut send = step(
            "send",
            "http",
            "send_request",
            json!({"method":method,"url":url,"authType":"NONE","authFields":{},"body_type":"none","body":{}}),
        );
        send["timeoutSeconds"] = json!(1);
        send["retry"] = json!({"maxAttempts":3});
        flow(method, Value::Null, vec![send])
    };
    let engine = builder(&[("http", "http")], &["127.0.0.1"])
        .await?
        .workflow(request("GET")?)?
        .workflow(request("POST")?)?
        .build()?;
    let run = engine.run("GET", "1", json!({})).await?;
    assert_eq!(run.steps[0].status, StepStatus::Failed, "{run:?}");
    assert_eq!(hits.swap(0, Ordering::SeqCst), 3);
    let run = engine.run("POST", "1", json!({})).await?;
    assert_eq!(run.steps[0].status, StepStatus::Indeterminate, "{run:?}");
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), site.stop()).await;
    Ok(())
}
