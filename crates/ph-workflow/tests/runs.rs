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
#[allow(dead_code)]
mod support;
use support::{ended, until};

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

const DEFINITIONS: &str = "workflow.definitions";
async fn definitions(store: &Arc<dyn Store>) -> Result<Vec<String>> {
    let rows = store.scan(DEFINITIONS, "", None, 100).await?;
    Ok(rows.into_iter().map(|row| row.key).collect())
}
/// Leave the store as a version that kept no definitions did.
async fn forget_definitions(store: &Arc<dyn Store>) -> Result<()> {
    let mut batch = ph_store::Commit::default();
    for key in definitions(store).await? {
        batch.delete(DEFINITIONS, key);
    }
    store.commit(batch).await?;
    Ok(())
}
fn open(store: &Arc<dyn Store>, flows: &[&Workflow]) -> Result<Engine> {
    let mut builder = Builder::new(store.clone());
    for flow in flows {
        builder = builder.workflow((*flow).clone())?;
    }
    builder.build()
}
/// The scheduler of an engine, as a host runs it.
struct Scheduler(
    ph_extensions::CancellationToken,
    tokio::task::JoinHandle<Result<()>>,
);
impl Scheduler {
    fn start(engine: &Engine) -> Self {
        let stop = ph_extensions::CancellationToken::new();
        let (engine, token) = (engine.clone(), stop.clone());
        let task = tokio::spawn(async move { ph_extensions::Task::run(&engine, token).await });
        Self(stop, task)
    }
    async fn stop(self) -> Result<()> {
        self.0.cancel();
        self.1.await?
    }
}
/// An approval, then a step that shows which definition it came from.
fn approval(result: &str, policy: Value) -> Workflow {
    let steps = vec![
        step("approve", "approval", json!({})),
        step("result", "assert", json!({"value":result})),
    ];
    flow(steps, vec![edge("approve", "result", "next")], policy)
}

#[tokio::test]
async fn an_approval_finishes_on_the_definition_its_run_started_with() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("jobs.db");
    let (first, second) = (approval("old", json!({})), approval("new", json!({})));
    let old = {
        let store: Arc<dyn Store> = Arc::new(SqliteStore::open(&path).await?);
        open(&store, &[&first])?.run("flow", "a", json!({})).await?
    };
    let store: Arc<dyn Store> = Arc::new(SqliteStore::open(&path).await?);
    let engine = open(&store, &[&second])?;
    let new = engine.run("flow", "b", json!({})).await?;
    assert_eq!(definitions(&store).await?.len(), 2);
    let scheduler = Scheduler::start(&engine);
    for (run, value) in [(&old, "old"), (&new, "new")] {
        let wait = &run.waiting.as_ref().unwrap().waitpoint_id;
        engine
            .resume(&run.id, wait, json!({"approved":true}))
            .await?;
        let done = ended(&engine, &run.id).await?;
        assert_eq!(done.status, Status::Succeeded, "{:?}", done.error);
        assert_eq!(done.step("result").unwrap().output["value"], value);
    }
    scheduler.stop().await?;
    // The next cleanup finds no run that needs a definition.
    let scheduler = Scheduler::start(&engine);
    until("the definitions to go", async || {
        Ok(definitions(&store).await?.is_empty().then_some(()))
    })
    .await?;
    scheduler.stop().await
}

#[tokio::test]
async fn a_run_is_cancelled_after_its_workflow_changed_or_was_removed() -> Result<()> {
    let first = approval("old", json!({}));
    for stored in [true, false] {
        for next in [Some(approval("new", json!({}))), None] {
            let store = memory();
            let engine = open(&store, &[&first])?;
            let run = engine.run("flow", "a", json!({})).await?;
            if !stored {
                forget_definitions(&store).await?;
            }
            let engine = open(&store, &next.iter().collect::<Vec<_>>())?;
            let scheduler = Scheduler::start(&engine);
            if !stored || next.is_none() {
                let wait = &run.waiting.as_ref().unwrap().waitpoint_id;
                let refused = engine.resume(&run.id, wait, json!({"approved":true})).await;
                assert!(refused.unwrap_err().to_string().contains("Cancel the run"));
                assert_eq!(engine.get(&run.id).await?.status, Status::Waiting);
            }
            engine.cancel(&run.id).await?;
            let done = ended(&engine, &run.id).await?;
            assert_eq!(done.status, Status::Cancelled);
            assert_eq!(done.waitpoints[0].resolution, Some(Resolution::Cancelled));
            scheduler.stop().await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_run_of_a_removed_workflow_stays_out_of_the_way() -> Result<()> {
    let steps = vec![
        step("pause", "delay", json!({"amount":0.05,"unit":"seconds"})),
        step("result", "assert", json!({"value":"done"})),
    ];
    let delayed = flow(steps, vec![edge("pause", "result", "next")], json!({}));
    let store = memory();
    let engine = open(&store, &[&delayed])?;
    let waiting = engine.run("flow", "a", json!({})).await?;
    assert_eq!(waiting.status, Status::Waiting);
    let pending = engine.fire("flow", "b", json!({})).await?;
    let due = waiting.waiting.unwrap().resume_at.unwrap();
    until("the delay to end", async || {
        Ok((store.now_ms().await? > due).then_some(()))
    })
    .await?;
    let without = open(&store, &[])?;
    assert_eq!(without.tick().await?, 2);
    // The scheduler does not come back to them all the time.
    assert_eq!(without.tick().await?, 0);
    for id in [&waiting.id, &pending.id] {
        assert!(!without.get(id).await?.status.terminal());
    }
    // Installed again, the workflow goes on.
    let done = engine.drive(&waiting.id).await?;
    assert_eq!(done.status, Status::Succeeded, "{:?}", done.error);
    Ok(())
}

#[tokio::test]
async fn a_queue_goes_on_after_an_edit() -> Result<()> {
    let queue = json!({"concurrency":"QUEUE"});
    let first = approval("old", queue.clone());
    let mut second = flow(
        vec![step("result", "assert", json!({"value":"new"}))],
        vec![],
        queue,
    );
    for stored in [true, false] {
        let store = memory();
        let engine = open(&store, &[&first])?;
        let waiting = engine.run("flow", "waiting", json!({})).await?;
        let queued = engine.fire("flow", "queued", json!({})).await?;
        if !stored {
            forget_definitions(&store).await?;
        }
        let engine = open(&store, &[&second])?;
        let scheduler = Scheduler::start(&engine);
        let next = engine.fire("flow", "next", json!({})).await?;
        let done = ended(&engine, &next.id).await?;
        assert_eq!(done.status, Status::Succeeded, "{:?}", done.error);
        assert_eq!(engine.get(&waiting.id).await?.status, Status::Waiting);
        let queued_now = engine.get(&queued.id).await?;
        if stored {
            assert_eq!(queued_now.status, Status::Waiting);
        } else {
            assert_eq!(queued_now.status, Status::Pending);
            engine.cancel(&queued.id).await?;
            let done = ended(&engine, &queued.id).await?;
            assert_eq!(done.status, Status::Cancelled);
        }
        scheduler.stop().await?;
        second.definition.name = Some("Renamed".into());
    }
    Ok(())
}

#[tokio::test]
async fn a_run_of_an_earlier_version_continues_and_then_keeps_its_definition() -> Result<()> {
    let store = memory();
    let first = approval("old", json!({}));
    let run = open(&store, &[&first])?.run("flow", "a", json!({})).await?;
    forget_definitions(&store).await?;
    let scheduler = Scheduler::start(&open(&store, &[&first])?);
    until("the definition to be stored", async || {
        Ok((definitions(&store).await?.len() == 1).then_some(()))
    })
    .await?;
    scheduler.stop().await?;
    let engine = open(&store, &[&approval("new", json!({}))])?;
    let wait = &run.waiting.as_ref().unwrap().waitpoint_id;
    engine
        .resume(&run.id, wait, json!({"approved":true}))
        .await?;
    let done = engine.drive(&run.id).await?;
    assert_eq!(done.step("result").unwrap().output["value"], "old");
    Ok(())
}

/// Step `a`, a loop over the payload's rows, then step `b`, which can fail.
fn steps_to_rerun(a: &str, body: &str, b: &str) -> Workflow {
    flow(
        vec![
            step("a", "work", json!({"value":a})),
            step("each", "loop", json!({"items":"{{trigger.payload.rows}}"})),
            step("item", "work", json!({"value":body})),
            step("other", "work", json!({"value":"other"})),
            step("b", "assert", json!({"value":b})),
        ],
        vec![
            edge("a", "each", "next"),
            edge("each", "item", "each"),
            edge("each", "other", "each"),
            edge("each", "b", "next"),
        ],
        json!({}),
    )
}
/// Fail `first` at step `b`, rerun it as `second`, and count the calls of the
/// rerun. The statuses are of steps `a`, `item` and `other`.
async fn rerun_as(first: &Workflow, second: &Workflow) -> Result<(usize, [StepStatus; 3], Run)> {
    let store = memory();
    let open = |flow: &Workflow, probe: &Probe| {
        Builder::new(store.clone())
            .action("example", "1", "work", probe.clone())?
            .workflow(flow.clone())?
            .build()
    };
    let payload = json!({"rows":["x","y"]});
    let probe = Probe::default();
    let failed = open(first, &probe)?.run("flow", "first", payload).await?;
    assert_eq!(failed.status, Status::Failed);
    assert_eq!(probe.0.load(Ordering::SeqCst), 5);
    let probe = Probe::default();
    let engine = open(second, &probe)?;
    let id = engine.rerun(&failed.id, "second").await?.id;
    let run = engine.drive(&id).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    let status = ["a", "item", "other"].map(|key| run.step(key).unwrap().status);
    Ok((probe.0.load(Ordering::SeqCst), status, run))
}

#[tokio::test]
async fn a_rerun_repeats_only_the_steps_that_changed() -> Result<()> {
    use StepStatus::{Replayed, Succeeded};
    let first = steps_to_rerun("1", "item", "");
    let fixed = steps_to_rerun("1", "item", "fixed");
    let (calls, status, _) = rerun_as(&first, &fixed).await?;
    assert_eq!((calls, status), (0, [Replayed; 3]));

    // What only the editor shows, and how often a step is tried.
    let mut renamed = fixed.clone();
    renamed.definition.name = Some("Renamed".into());
    renamed.definition.steps[0].name = Some("Renamed".into());
    renamed.definition.steps[0].retry = Some(Default::default());
    let (calls, status, _) = rerun_as(&first, &renamed).await?;
    assert_eq!((calls, status), (0, [Replayed; 3]));

    let edited = steps_to_rerun("2", "item", "fixed");
    let (calls, status, run) = rerun_as(&first, &edited).await?;
    assert_eq!((calls, status), (1, [Succeeded, Replayed, Replayed]));
    assert_eq!(run.step("a").unwrap().output["value"], "2");
    Ok(())
}

#[tokio::test]
async fn a_rerun_repeats_a_loop_whose_body_changed() -> Result<()> {
    use StepStatus::{Replayed, Succeeded};
    let first = steps_to_rerun("1", "item", "");
    // Another step in the body has its own input, so only that step runs.
    let edited = steps_to_rerun("1", "edited", "fixed");
    let (calls, status, _) = rerun_as(&first, &edited).await?;
    assert_eq!((calls, status), (2, [Replayed, Succeeded, Replayed]));

    // Other edges make it another loop.
    let mut rewired = steps_to_rerun("1", "item", "fixed");
    rewired.definition.edges[2] = serde_json::from_value(edge("item", "other", "next"))?;
    let (calls, status, _) = rerun_as(&first, &rewired).await?;
    assert_eq!((calls, status), (4, [Replayed, Succeeded, Succeeded]));

    // An iteration replays only for the item that it had.
    let mut items = steps_to_rerun("1", "item", "fixed");
    let mut before = first.clone();
    before.definition.steps[1].config = json!({"items":"{{variables.rows}}"});
    let rows = |rows: Value| -> Result<Vec<Variable>> {
        Ok(vec![serde_json::from_value(
            json!({"key":"rows","value":rows}),
        )?])
    };
    before.definition.variables = rows(json!(["x", "y"]))?;
    items.definition.steps[1].config = before.definition.steps[1].config.clone();
    items.definition.variables = rows(json!(["x", "z"]))?;
    let (calls, _, run) = rerun_as(&before, &items).await?;
    let at = |path: &str| run.steps.iter().find(|s| s.path == path).unwrap().status;
    assert_eq!(calls, 2);
    assert_eq!(at("each[1]/item"), Replayed);
    assert_eq!(at("each[2]/item"), Succeeded);
    Ok(())
}
