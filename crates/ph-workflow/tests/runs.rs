use anyhow::Result;
use ph_store::{MemoryStore, Store};
use ph_store_sqlite::SqliteStore;
use ph_workflow::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn step(id: &str, action: &str, config: Value) -> Value {
    let piece = if matches!(action, "work" | "external" | "read") {
        "example"
    } else {
        CORE
    };
    json!({"id":id,"key":id,"actionName":action,"pieceName":piece,"pieceVersion":"1","config":config})
}
fn edge(from: &str, to: &str, port: &str) -> Value {
    json!({"id":format!("{from}-{to}-{port}"),"from":from,"to":to,"port":port})
}
fn flow(steps: Vec<Value>, edges: Vec<Value>, policy: Value) -> Workflow {
    serde_json::from_value(
        json!({"id":"flow","definition":{"steps":steps,"edges":edges},"policy":policy}),
    )
    .unwrap()
}
fn memory() -> Arc<dyn Store> {
    Arc::new(MemoryStore::default())
}

#[derive(Clone, Default)]
struct Probe(Arc<AtomicUsize>);
#[async_trait]
impl Action for Probe {
    fn effect(&self) -> Effect {
        Effect::Idempotent
    }
    async fn execute(&self, c: Call<'_>) -> std::result::Result<Outcome, Failure> {
        self.0.fetch_add(1, Ordering::SeqCst);
        if c.input["fail"] == true && c.attempt < 3 {
            return Err(Failure::new("Throttled", "HTTP 429"));
        }
        Ok(Outcome::next(c.input.clone()))
    }
}

#[tokio::test]
async fn retry_branch_loop_join_duplicate_and_explicit_rerun() -> Result<()> {
    let mut def = flow(
        vec![
            step(
                "check",
                "branch",
                json!({"left":"{{trigger.payload.n}}","operator":"NUMBER_IS_GREATER_THAN","right":1}),
            ),
            step("unused", "stop", json!({})),
            step(
                "loop",
                "loop",
                json!({"items":"{{trigger.payload.values}}"}),
            ),
            step(
                "post",
                "work",
                json!({"fail":true,"value":"{{steps.loop.output.item}}"}),
            ),
            step(
                "finish",
                "assert",
                json!({"value":"{{steps.loop.output.iterations[1].steps.post.value}}","allowValues":["two"]}),
            ),
        ],
        vec![
            edge("entry", "check", "next"),
            edge("check", "unused", "false"),
            edge("check", "loop", "true"),
            edge("loop", "post", "each"),
            edge("unused", "finish", "next"),
            edge("loop", "finish", "next"),
        ],
        json!({"defaultRetry":{"maxAttempts":6,"retryOn":["429"]}}),
    );
    def.definition.trigger = Some(serde_json::from_value(
        json!({"id":"entry","triggerName":"manual","pieceName":CORE,"pieceVersion":"1"}),
    )?);
    let probe = Probe::default();
    let w = Builder::new(memory())
        .action("example", "1", "work", probe.clone())?
        .workflow(def)?
        .build()?;
    let payload = json!({"n":2,"values":["one","two"]});
    let run = w.run("flow", "delivery", payload.clone()).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    assert_eq!(run.step("post").unwrap().attempts, 3);
    assert_eq!(run.step("post").unwrap().path, "loop[2]/post");
    assert_eq!(run.step("finish").unwrap().output["value"], "two");
    assert_eq!(run.step("unused").unwrap().status, StepStatus::Skipped);
    assert_eq!(probe.0.load(Ordering::SeqCst), 6);
    assert_eq!(w.run("flow", "delivery", payload).await?.id, run.id);
    assert!(w.fire("flow", "delivery", Value::Null).await.is_err());
    let id = w.rerun(&run.id, "rerun").await?.id;
    let rerun = w.drive(&id).await?;
    assert_eq!(rerun.status, Status::Succeeded);
    assert_eq!(rerun.step("post").unwrap().status, StepStatus::Replayed);
    assert_eq!(probe.0.load(Ordering::SeqCst), 6);
    assert_eq!(w.expire(u64::MAX).await?, 2);
    assert!(w.list(None, 100).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn resume_approval_once_after_restarting_sqlite() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("jobs.db");
    let def = flow(
        vec![
            step("approve", "approval", json!({})),
            step(
                "confirm",
                "assert",
                json!({"value":"{{steps.approve.output.approved}}","allowValues":["true"]}),
            ),
        ],
        vec![edge("approve", "confirm", "next")],
        json!({}),
    );
    let (id, token) = {
        let engine = Builder::new(Arc::new(SqliteStore::open(&path).await?))
            .workflow(def.clone())?
            .build()?;
        let run = engine.run("flow", "a", json!({})).await?;
        assert_eq!(run.status, Status::Waiting);
        (run.id, run.waiting.unwrap().waitpoint_id)
    };
    let engine = Builder::new(Arc::new(SqliteStore::open(&path).await?))
        .workflow(def)?
        .build()?;
    assert_eq!(engine.tick().await?, 0);
    assert!(engine.resume(&id, "wrong", json!({})).await.is_err());
    engine
        .resume(&id, &token, json!({"body":{"approved":true}}))
        .await?;
    assert!(engine.resume(&id, &token, json!({})).await.is_err());
    engine.tick().await?;
    let r = engine.get(&id).await?;
    assert_eq!(r.status, Status::Succeeded, "{:?}", r.error);
    assert_eq!(r.steps.len(), 2);
    Ok(())
}

struct Hold(Arc<tokio::sync::Notify>, Effect);
#[async_trait]
impl Action for Hold {
    fn effect(&self) -> Effect {
        self.1
    }
    async fn execute(&self, _: Call<'_>) -> std::result::Result<Outcome, Failure> {
        self.0.notify_one();
        std::future::pending().await
    }
}
#[tokio::test]
async fn crashed_external_call_is_never_blindly_repeated() -> Result<()> {
    let store = memory();
    let def = flow(
        vec![step("send", "external", json!({}))],
        vec![],
        json!({"concurrency":"SINGLETON","onFailure":"PARK","defaultRetry":{"maxAttempts":10}}),
    );
    let signal = Arc::new(tokio::sync::Notify::new());
    let create = || {
        Builder::new(store.clone())
            .limits(Limits {
                lease_ms: 120,
                ..Default::default()
            })
            .action(
                "example",
                "1",
                "external",
                Hold(signal.clone(), Effect::External),
            )?
            .workflow(def.clone())?
            .build()
    };
    let a = create()?;
    let r = a.fire("flow", "event", json!({})).await?;
    let id = r.id.clone();
    let handle = tokio::spawn(async move { a.drive(&id).await });
    tokio::time::timeout(Duration::from_secs(2), signal.notified()).await?;
    let b = create()?;
    assert_eq!(
        b.fire("flow", "duplicate", json!({})).await?.status,
        Status::Cancelled
    );
    assert_eq!(b.drive(&r.id).await?.status, Status::Running);
    handle.abort();
    let _ = handle.await;
    tokio::time::sleep(Duration::from_millis(155)).await;
    let recovered = tokio::time::timeout(Duration::from_secs(2), b.drive(&r.id)).await??;
    assert_eq!(recovered.status, Status::Failed);
    assert_eq!(recovered.steps[0].status, StepStatus::Indeterminate);
    assert!(b.rerun(&r.id, "retry").await.is_err());
    assert!(b.parked().await?.contains("flow"));
    assert!(b.fire("flow", "new", Value::Null).await.is_err());
    b.unpark("flow").await?;
    assert!(b.parked().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn queue_deadlines_and_failure_edges() -> Result<()> {
    let mut v = step("bad", "assert", json!({"value":"{{missing}}"}));
    v["retry"] = json!({"maxAttempts":10});
    let def = flow(
        vec![
            v,
            step("recover", "assert", json!({"value":"{{steps.bad.error}}"})),
        ],
        vec![edge("bad", "recover", "error")],
        json!({"concurrency":"QUEUE"}),
    );
    let w = Builder::new(memory()).workflow(def)?.build()?;
    let first = w.fire("flow", "first", Value::Null).await?;
    let next = w.fire("flow", "second", Value::Null).await?;
    assert_eq!(w.drive(&next.id).await?.status, Status::Pending);
    let r = w.drive(&first.id).await?;
    assert_eq!(r.status, Status::Succeeded);
    assert_eq!(r.steps[0].attempts, 0);
    assert_eq!(r.steps[0].error_name.as_deref(), Some("ExpressionError"));
    assert_eq!(w.drive(&next.id).await?.status, Status::Succeeded);
    let pending = w.fire("flow", "third", Value::Null).await?;
    w.cancel(&pending.id).await?;
    assert_eq!(w.drive(&pending.id).await?.status, Status::Cancelled);
    Ok(())
}

#[tokio::test]
async fn wait_history_restricts_approvers_reason_and_expiry() -> Result<()> {
    let config = json!({"title":"Publish","approvers":["did:pkh:eip155:1:0xabcd"],"reasonRequiredOn":"reject","expiresAfter":1,"expiresUnit":"hours"});
    let flow1 = flow(
        vec![step("approve", "approval", config)],
        vec![],
        json!({"maxSuspensionDays":1}),
    );
    let mut flow2 = flow(
        vec![step(
            "expire",
            "approval",
            json!({"expiresAfter":0.01,"expiresUnit":"seconds"}),
        )],
        vec![],
        json!({}),
    );
    flow2.id = "short".into();
    let engine = Builder::new(Arc::new(MemoryStore::default()))
        .workflow(flow1)?
        .workflow(flow2)?
        .build()?;
    let a = engine.run("flow", "first", json!({})).await?;
    let w = a.waiting.as_ref().unwrap();
    assert_eq!(w.record(&a)?["approval"]["title"], "Publish");
    assert!(
        engine
            .resume(
                &a.id,
                &w.waitpoint_id,
                json!({"decidedBy":"0xbbb","approved":true})
            )
            .await
            .is_err()
    );
    assert!(
        engine
            .resume(
                &a.id,
                &w.waitpoint_id,
                json!({"decidedBy":"0xABCD","approved":false})
            )
            .await
            .is_err()
    );
    engine
        .resume(
            &a.id,
            &w.waitpoint_id,
            json!({"decidedBy":"0xABCD","approved":false,"reason":"  revisit "}),
        )
        .await?;
    let done = engine.drive(&a.id).await?;
    assert_eq!(done.waitpoints.len(), 1);
    let record = done.waitpoints[0].record(&done)?;
    assert_eq!(record["status"], "CONSUMED");
    assert_eq!(record["decidedBy"], "0xABCD");
    assert_eq!(record["resolvedAt"], done.steps[0].output["decidedAt"]);
    assert_eq!(done.steps[0].output["reason"], "revisit");
    let short = engine.run("short", "second", json!({})).await?;
    tokio::time::sleep(Duration::from_millis(16)).await;
    assert!(
        engine
            .resume(
                &short.id,
                &short.waiting.unwrap().waitpoint_id,
                json!({"approved":true})
            )
            .await
            .is_err()
    );
    engine.tick().await?;
    let expired = engine.get(&short.id).await?;
    assert_eq!(expired.status, Status::Failed);
    assert_eq!(expired.waitpoints[0].record(&expired)?["status"], "EXPIRED");
    Ok(())
}
