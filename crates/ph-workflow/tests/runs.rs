use crate::{documents::clock::Clock, support};
use anyhow::{Context, Result};
use ph_store::{MemoryStore, Store};
use ph_store_sqlite::SqliteStore;
use ph_workflow::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use support::{Log, ended, until};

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
    let r = a.fire("flow", "webhook/event", json!({})).await?;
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
    let later = b.fire("flow", "webhook/new", Value::Null).await?;
    assert_eq!(later.status, Status::Cancelled);
    b.unpark("flow").await?;
    assert!(b.parked().await?.is_empty());
    Ok(())
}

/// Waits for its place the first time.
struct Crowd(Arc<tokio::sync::Notify>, Arc<AtomicBool>);
#[async_trait]
impl Action for Crowd {
    async fn prepare(&self) -> Result<Option<ph_extensions::PieceProcess>> {
        if !self.1.swap(true, Ordering::SeqCst) {
            self.0.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(None)
    }
    async fn execute(&self, c: Call<'_>) -> std::result::Result<Outcome, Failure> {
        Ok(Outcome::next(json!(c.attempt)))
    }
}
#[tokio::test]
async fn a_step_that_waited_for_its_place_was_not_sent() -> Result<()> {
    let store = memory();
    let (signal, waited) = (Arc::new(tokio::sync::Notify::new()), Arc::default());
    let create = || {
        let limits = Limits {
            lease_ms: 120,
            ..Default::default()
        };
        let crowd = Crowd(signal.clone(), Arc::clone(&waited));
        Builder::new(store.clone())
            .limits(limits)
            .action("example", "1", "external", crowd)?
            .workflow(flow(
                vec![step("send", "external", json!({}))],
                vec![],
                json!({}),
            ))?
            .build()
    };
    let first = create()?;
    let id = first.fire("flow", "1", json!({})).await?.id;
    let run = id.clone();
    let working = tokio::spawn(async move { first.drive(&run).await });
    tokio::time::timeout(Duration::from_secs(30), signal.notified()).await?;
    working.abort();
    let _ = working.await;
    let next = create()?;
    let run = until("the run", async || {
        let run = next.drive(&id).await?;
        Ok(run.status.terminal().then_some(run))
    });
    let run = run.await?;
    assert_eq!(run.status, Status::Succeeded, "{run:?}");
    assert_eq!(run.steps[0].output, json!(1));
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
    assert_eq!(
        r.steps[0].error_name.as_deref(),
        Some("UnresolvedReferenceError")
    );
    assert_eq!(w.drive(&next.id).await?.status, Status::Succeeded);
    let pending = w.fire("flow", "third", Value::Null).await?;
    w.cancel(&pending.id).await?;
    assert_eq!(w.drive(&pending.id).await?.status, Status::Cancelled);
    Ok(())
}

#[tokio::test]
async fn a_person_starts_a_workflow_only_with_its_inputs() -> Result<()> {
    let count = json!({"name":"count","type":"number","required":true});
    let day = json!({"name":"day","type":"text","required":true});
    let workflow = |inputs: Value| {
        let trigger = json!({"id":"start","pieceName":CORE,"pieceVersion":"1",
            "triggerName":"manual","config":{"inputs":inputs}});
        let check = json!({"value":"{{trigger.payload.count}}"});
        support::flow("flow", trigger, vec![step("check", "assert", check)])
    };
    let store = memory();
    let engine = Builder::new(store.clone())
        .workflow(workflow(json!([count]))?)?
        .build()?;
    let refused = engine.fire_manually("flow", "none", json!({})).await;
    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains("count"), "{refused}");
    assert!(engine.list(None, 10).await?.is_empty());

    let run = engine.fire_manually("flow", "text", json!({"count":"5"}));
    let first = engine.drive(&run.await?.id).await?;
    assert_eq!(first.trigger, json!({"count":5}));
    assert_eq!(first.steps[0].input["value"], 5);

    // The author adds an input that the stored payload does not have.
    let engine = Builder::new(store)
        .workflow(workflow(json!([count, day]))?)?
        .build()?;
    let refused = engine.fire_manually("flow", "old", json!({"count":5}));
    assert!(refused.await.is_err());
    let again = engine.rerun(&first.id, "again").await?;
    let again = engine.drive(&again.id).await?;
    assert_eq!(again.trigger, first.trigger);
    assert_eq!(again.status, Status::Succeeded);
    assert_eq!(engine.list(None, 10).await?.len(), 2);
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
        json!({"onFailure":"PARK"}),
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
    let short = engine.run("short", "webhook/1", json!({})).await?;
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
    assert_eq!(expired.status, Status::Cancelled);
    assert_eq!(expired.error_name.as_deref(), Some("WaitpointExpired"));
    assert_eq!(expired.runtime_record()?["errorName"], "WaitpointExpired");
    assert_eq!(expired.waitpoints[0].record(&expired)?["status"], "EXPIRED");
    let step = expired.step("expire").unwrap();
    assert_eq!(step.status, StepStatus::Failed);
    assert_eq!(step.error_name.as_deref(), Some("WaitpointExpired"));
    assert!(
        expired
            .error
            .unwrap()
            .contains("approval at step \"expire\"")
    );
    assert!(engine.parked().await?.is_empty());
    Ok(())
}

/// One approval, whose settings can use the values of the payload.
async fn ask(config: Value, payload: Value) -> Result<(Engine, Run)> {
    let workflow = flow(vec![step("approve", "approval", config)], vec![], json!({}));
    let engine = Builder::new(memory()).workflow(workflow)?.build()?;
    let run = engine.run("flow", "first", payload).await?;
    Ok((engine, run))
}

#[tokio::test]
async fn approvers_are_a_list_or_text() -> Result<()> {
    let (ada, bob) = ("did:pkh:eip155:1:0xAda", "0xb0b");
    let both = json!([ada, bob]);
    for (setting, value) in [
        (
            json!([" did:pkh:eip155:1:0xAda ", "0xb0b", "", null, "0xb0b"]),
            Value::Null,
        ),
        (json!("did:pkh:eip155:1:0xAda,0xb0b"), Value::Null),
        (json!("{{trigger.payload.who}}"), json!([ada, bob])),
        (
            json!("{{trigger.payload.who}}"),
            json!(format!("\t{ada} ,\n {bob},")),
        ),
        (json!(["{{trigger.payload.who}}", bob]), json!(ada)),
    ] {
        let case = format!("{setting} {value}");
        let (engine, run) = ask(json!({"approvers":setting}), json!({"who":value})).await?;
        let wait = run.waiting.as_ref().context(case.clone())?;
        assert_eq!(wait.record(&run)?["approval"]["approvers"], both, "{case}");
        let decide = async |actor: Value| {
            let answer = json!({"decidedBy":actor,"approved":true});
            engine.resume(&run.id, &wait.waitpoint_id, answer).await
        };
        assert!(decide(json!("0xEve")).await.is_err(), "{case}");
        assert!(decide(Value::Null).await.is_err(), "{case}");
        decide(json!("0xADA")).await.context(case)?;
    }
    Ok(())
}

#[tokio::test]
async fn an_approver_setting_that_names_nobody_opens_nothing() -> Result<()> {
    let from = |name: &str| json!(format!("{{{{trigger.payload.{name}?}}}}"));
    let payload = json!({"none":null,"blank":" , ","empty":[],"blanks":["",null],"number":7,"nested":[["0xada"]]});
    let mut settings = vec![json!(" "), json!([""]), json!(false)];
    let names = [
        "none", "blank", "empty", "blanks", "number", "nested", "missing",
    ];
    settings.extend(names.map(from));
    for setting in settings {
        let (_, run) = ask(json!({"approvers":setting}), payload.clone()).await?;
        assert_eq!(run.status, Status::Failed, "{setting}");
        // The author sees the error where the setting is.
        let failed = &run.steps[0];
        assert_eq!(failed.status, StepStatus::Failed, "{setting}");
        assert_eq!(failed.error_name.as_deref(), Some("CoreActionError"));
        let error = failed.error.as_deref().context("step error")?;
        assert!(error.contains("approver"), "{setting}: {error}");
        assert!(run.error.context("run error")?.contains(error), "{setting}");
    }
    // Without the setting, whoever may start the workflow may decide.
    for config in [
        json!({}),
        json!({"approvers":null}),
        json!({"approvers":""}),
        json!({"approvers":[]}),
    ] {
        let (_, run) = ask(config.clone(), json!({})).await?;
        assert_eq!(run.status, Status::Waiting, "{config}");
    }
    Ok(())
}

#[tokio::test]
async fn an_approval_that_an_earlier_version_left_open_accepts_nobody() -> Result<()> {
    let store = memory();
    let config = json!({"approvers":"{{trigger.payload.who}}"});
    let workflow = flow(vec![step("approve", "approval", config)], vec![], json!({}));
    let engine = Builder::new(store.clone()).workflow(workflow)?.build()?;
    let run = engine.run("flow", "first", json!({"who":"0xada"})).await?;
    let wait = &run.waiting.as_ref().context("waiting")?.waitpoint_id;

    // That version let the run wait although the expression gave nothing.
    let rows = store.scan("workflow.steps", &run.id, None, 2).await?;
    let [row] = rows.as_slice() else {
        anyhow::bail!("the run has {} steps", rows.len())
    };
    let mut stored = row.value.clone();
    stored["input"]["approvers"] = Value::Null;
    let mut change = ph_store::Commit::default();
    change
        .guard("workflow.steps", &row.key, row.revision)
        .put("workflow.steps", &row.key, stored);
    store.commit(change).await?;
    let answer = json!({"decidedBy":"0xeve","approved":true});
    let error = engine.resume(&run.id, wait, answer).await.err();
    let error = error.context("the decision must be refused")?;
    assert!(error.to_string().contains("names nobody"), "{error:#}");
    Ok(())
}

#[tokio::test]
async fn an_unknown_reason_rule_requires_no_reason() -> Result<()> {
    for (rule, expected) in [
        (json!("sometimes"), "none"),
        (json!(3), "none"),
        (Value::Null, "none"),
        (json!("both"), "both"),
    ] {
        let (engine, run) = ask(json!({"reasonRequiredOn":rule}), json!({})).await?;
        let wait = run.waiting.as_ref().context("waiting")?;
        assert_eq!(wait.record(&run)?["approval"]["reasonRequiredOn"], expected);
        let answer = json!({"decidedBy":"0xada","approved":false});
        let decided = engine.resume(&run.id, &wait.waitpoint_id, answer).await;
        assert_eq!(decided.is_ok(), expected == "none", "{rule}");
    }
    Ok(())
}

#[tokio::test]
async fn a_wait_with_an_invalid_expiration_fails_its_step() -> Result<()> {
    let steps = ["approval", "waitForWebhook"];
    for action in steps {
        let config = json!({"expiresAfter":"soon"});
        let workflow = flow(vec![step("wait", action, config)], vec![], json!({}));
        let engine = Builder::new(memory())
            .public_url("http://localhost")?
            .workflow(workflow)?
            .build()?;
        let run = engine.run("flow", "first", json!({})).await?;
        assert_eq!(run.status, Status::Failed, "{action}");
        assert_eq!(run.steps[0].status, StepStatus::Failed, "{action}");
        let title = match action {
            "approval" => "Request approval",
            _ => "Respond and wait for webhook",
        };
        let error = format!("{title}: \"soon\" is not a duration");
        assert_eq!(run.steps[0].error, Some(error));
    }
    Ok(())
}

async fn waits(action: &str, config: Value) -> Result<(Run, Value)> {
    let engine = Builder::new(memory())
        .public_url("http://localhost")?
        .workflow(flow(vec![step("wait", action, config)], vec![], json!({})))?
        .build()?;
    let run = engine.run("flow", "first", json!({})).await?;
    let wait = run.waiting.as_ref().map(|wait| wait.record(&run));
    Ok((run, wait.transpose()?.unwrap_or_default()))
}
#[tokio::test]
async fn an_empty_expiration_is_none() -> Result<()> {
    for action in ["approval", "waitForWebhook"] {
        for empty in [json!(""), json!(0), json!("0"), Value::Null] {
            let config = json!({"expiresAfter":empty,"expiresUnit":"hours"});
            let (run, wait) = waits(action, config).await?;
            assert_eq!(run.status, Status::Waiting, "{action} {empty}: {run:?}");
            assert_eq!(wait["expiresAt"], Value::Null, "{action} {empty}");
        }
        let (_, wait) = waits(action, json!({"expiresAfter":"2"})).await?;
        assert!(wait["expiresAt"].is_string(), "{wait}");
        for (config, reason) in [
            (json!({"expiresAfter":-1}), "-1 is not a duration"),
            (
                json!({"expiresAfter":1,"expiresUnit":"weeks"}),
                "unknown unit \"weeks\"",
            ),
        ] {
            let (run, _) = waits(action, config).await?;
            let error = run.steps[0].error.as_deref().unwrap_or_default();
            assert!(error.ends_with(reason), "{action}: {error}");
        }
    }
    Ok(())
}
#[tokio::test]
async fn an_approval_without_texts_has_those_of_typescript() -> Result<()> {
    let blank = json!({"title":" ","body":{"a":1},"approveLabel":"","rejectLabel":null});
    let shown = json!({"title":"Approval","body":null,"approveLabel":"Approve",
        "rejectLabel":"Reject","reasonRequiredOn":"none","approvers":[]});
    for (config, expected) in [
        (blank, shown.clone()),
        (json!({"body":""}), shown.clone()),
        (json!({"title":" Go ","body":" "}), {
            let mut shown = shown;
            shown["title"] = json!(" Go ");
            shown["body"] = json!(" ");
            shown
        }),
    ] {
        let (_, wait) = waits("approval", config).await?;
        assert_eq!(wait["approval"], expected);
    }
    Ok(())
}
#[tokio::test]
async fn a_delay_shows_when_it_ends() -> Result<()> {
    let (run, wait) = waits("delay", json!({"amount":2,"unit":"hours"})).await?;
    assert_eq!(run.status, Status::Waiting);
    assert_eq!(run.steps[0].output, json!({"resumeAt":wait["resumeAt"]}));
    assert!(wait["resumeAt"].is_string(), "{wait}");
    let (run, _) = waits("delay", json!({"amount":"","unit":"hours"})).await?;
    let error = run.steps[0].error.as_deref();
    assert_eq!(error, Some("Delay: an amount is required"));
    Ok(())
}

/// An output with this many levels, or a response of the workflow with them.
struct Nested(usize, bool);
#[async_trait]
impl Action for Nested {
    fn effect(&self) -> Effect {
        Effect::Idempotent
    }
    async fn execute(&self, _: Call<'_>) -> std::result::Result<Outcome, Failure> {
        let value = (0..self.0).fold(json!("deep"), |value, _| json!([value]));
        Ok(match self.1 {
            false => Outcome::next(value),
            true => Outcome::Respond {
                value: json!({}),
                stop: true,
                response: ph_workflow::RunResponse {
                    body: value,
                    ..Default::default()
                },
            },
        })
    }
}
#[tokio::test]
async fn an_output_that_the_store_cannot_keep_fails_its_step() -> Result<()> {
    for (levels, response, status) in [
        (100, false, Status::Succeeded),
        (101, false, Status::Failed),
        (100, true, Status::Succeeded),
        (118, true, Status::Failed),
    ] {
        let workflow = flow(vec![step("deep", "work", json!({}))], vec![], json!({}));
        let engine = Builder::new(memory())
            .action("example", "1", "work", Nested(levels, response))?
            .workflow(workflow)?
            .build()?;
        let run = engine.run("flow", "first", json!({})).await?;
        assert_eq!(run.status, status, "{levels}: {:?}", run.error);
        let name = run.steps[0].error_name.as_deref();
        assert_eq!(name, (levels > 100).then_some("OutputLimit"));
    }
    Ok(())
}

/// Sends as many bytes as its input says, or fails with them, and counts the
/// calls.
#[derive(Clone, Default)]
struct Sized(Arc<AtomicUsize>);
#[async_trait]
impl Action for Sized {
    fn effect(&self) -> Effect {
        Effect::External
    }
    async fn execute(&self, c: Call<'_>) -> std::result::Result<Outcome, Failure> {
        self.0.fetch_add(1, Ordering::SeqCst);
        let bytes = c.input["bytes"].as_u64().unwrap_or(0) as usize;
        let text = "x".repeat(bytes);
        match c.input["fails"].is_null() {
            true => Ok(Outcome::next(json!(text))),
            false => Err(Failure::new("Busy", text)),
        }
    }
}
#[tokio::test]
async fn the_limit_of_an_output_also_counts_for_the_step_that_reads_it() -> Result<()> {
    const KIB: usize = 1024;
    let calls = Sized::default();
    let limits = Limits {
        input_bytes: 256 * KIB,
        output_bytes: 1024 * KIB,
        ..Limits::default()
    };
    let send = json!({"bytes":"{{trigger.payload.bytes}}","fails":"{{trigger.payload.fails?}}"});
    let mut first = step("send", "external", send);
    first["retry"] = json!({"maxAttempts":3,"initialDelaySeconds":0,"maxDelaySeconds":0});
    let workflow = flow(
        vec![
            first,
            step("reads", "work", json!({"value":"{{steps.send.output}}"})),
            step("text", "work", json!({"value":"= {{steps.send.output}}"})),
        ],
        vec![edge("send", "reads", "next"), edge("reads", "text", "next")],
        json!({}),
    );
    let engine = Builder::new(memory())
        .limits(limits)
        .action("example", "1", "external", calls.clone())?
        .action("example", "1", "work", Probe::default())?
        .workflow(workflow)?
        .build()?;
    let run = engine
        .run("flow", "fits", json!({"bytes":768 * KIB}))
        .await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    for (key, extra) in [("reads", 0), ("text", 2)] {
        let output = &run.step(key).context("step")?.output["value"];
        assert_eq!(output.as_str().map(str::len), Some(768 * KIB + extra));
    }

    // The action returned, so its step is over. It is not called again by itself.
    let run = engine
        .run("flow", "too large", json!({"bytes":1280 * KIB}))
        .await?;
    let sent = run.step("send").context("step")?;
    assert_eq!(
        (run.status, sent.status),
        (Status::Failed, StepStatus::Failed)
    );
    assert_eq!(sent.error_name.as_deref(), Some("OutputLimit"));
    let error = sent.error.as_deref().unwrap_or_default();
    assert!(error.contains("workflowLimits.outputBytes"), "{error}");
    assert_eq!(calls.0.load(Ordering::SeqCst), 2);
    engine.rerun(&run.id, "again").await?;

    // A long error is no output. It keeps its name and its retries.
    calls.0.store(0, Ordering::SeqCst);
    let long = json!({"bytes":1280 * KIB,"fails":true});
    let run = engine.run("flow", "long error", long).await?;
    let sent = run.step("send").context("step")?;
    assert_eq!(sent.error_name.as_deref(), Some("Busy"));
    assert!(sent.error.as_ref().is_some_and(|text| text.ends_with('…')));
    assert_eq!(calls.0.load(Ordering::SeqCst), 3);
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
#[tokio::test]
async fn a_full_queue_does_not_stop_a_cancellation() -> Result<()> {
    let store = memory();
    let signal = Arc::new(tokio::sync::Notify::new());
    let mut busy = flow(vec![step("hold", "work", json!({}))], vec![], json!({}));
    busy.id = "busy".into();
    let engine = Builder::new(store.clone())
        .limits(Limits {
            max_parallel: 1,
            max_queued: 1,
            ..Default::default()
        })
        .action(
            "example",
            "1",
            "work",
            Hold(signal.clone(), Effect::Idempotent),
        )?
        .workflow(approval("done", json!({})))?
        .workflow(busy)?
        .build()?;
    let scheduler = Scheduler::start(&engine);
    engine.fire("busy", "1", json!({})).await?;
    signal.notified().await;
    // This one cannot start, and there is no room for another.
    let pending = engine.fire("flow", "1", json!({})).await?;
    let refused = engine.fire("flow", "2", json!({})).await.unwrap_err();
    assert_eq!(refused.to_string(), "workflow queue full");
    engine.cancel(&pending.id).await?;
    let run = ended(&engine, &pending.id).await?;
    assert_eq!(run.status, Status::Cancelled);
    engine.fire("flow", "2", json!({})).await?;
    scheduler.0.cancel();
    scheduler.1.abort();
    Ok(())
}

async fn slots(store: &Arc<dyn Store>) -> Result<Value> {
    let row = store.get("workflow.scheduler", "slots").await?;
    row.value.context("slots")
}
/// Only runs that did not start yet are in the line.
#[tokio::test]
async fn runs_that_wait_do_not_stop_other_workflows() -> Result<()> {
    let store = memory();
    let mut other = flow(vec![step("a", "stop", json!({}))], vec![], json!({}));
    other.id = "other".into();
    let engine = Builder::new(store.clone())
        .limits(Limits {
            max_queued: 1,
            ..Default::default()
        })
        .workflow(approval("done", json!({})))?
        .workflow(other)?
        .build()?;
    let mut sizes = vec![];
    let mut waiting = vec![];
    for n in 0..9 {
        let run = engine
            .run("flow", &format!("ask {n}"), json!({}))
            .await
            .with_context(|| format!("run {n}"))?;
        assert_eq!(run.status, Status::Waiting);
        waiting.push(run);
        sizes.push(slots(&store).await?.to_string().len());
        let run = engine.run("other", &n.to_string(), json!({})).await?;
        assert_eq!(run.status, Status::Succeeded);
    }
    assert!(sizes.iter().all(|size| *size == sizes[0]), "{sizes:?}");
    assert_eq!(engine.counts().await?.suspended, 9);
    for run in waiting {
        let wait = run.waiting.context("wait")?.waitpoint_id;
        let answer = json!({"approved":true});
        engine.resume(&run.id, &wait, answer).await?;
        assert_eq!(engine.drive(&run.id).await?.status, Status::Succeeded);
    }
    assert_eq!(engine.counts().await?, RunCounts::default());
    Ok(())
}

/// Fails until the test lets it work.
#[derive(Clone, Default)]
struct Flaky {
    calls: Arc<AtomicUsize>,
    works: Arc<AtomicBool>,
}
#[async_trait]
impl Action for Flaky {
    async fn execute(&self, _: Call<'_>) -> std::result::Result<Outcome, Failure> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.works.load(Ordering::SeqCst) {
            true => Ok(Outcome::next(Value::Null)),
            false => Err(Failure::new("Throttled", "HTTP 429")),
        }
    }
}
fn flaky(policy: Value, seconds: f64) -> Workflow {
    let mut send = step("send", "external", json!({}));
    send["retry"] = json!({"maxAttempts":5,"initialDelaySeconds":seconds});
    flow(vec![send], vec![], policy)
}
#[tokio::test]
async fn a_run_keeps_its_place_until_its_next_attempt() -> Result<()> {
    for (concurrency, refused) in [("SINGLETON", true), ("QUEUE", false)] {
        let store = memory();
        let send = Flaky::default();
        let create = || {
            let mut other = flow(vec![step("a", "stop", json!({}))], vec![], json!({}));
            other.id = "other".into();
            Builder::new(store.clone())
                .limits(Limits {
                    max_parallel: 1,
                    ..Default::default()
                })
                .action("example", "1", "external", send.clone())?
                .workflow(flaky(json!({"concurrency":concurrency}), 0.6))?
                .workflow(other)?
                .build()
        };
        let engine = create()?;
        let first = engine.run("flow", "1", json!({})).await?;
        assert_eq!(first.status, Status::Waiting);
        let second = engine.fire("flow", "2", json!({})).await?;
        assert_eq!(second.status == Status::Cancelled, refused);
        // Its worker is free for others.
        let other = engine.run("other", "1", json!({})).await?;
        assert_eq!(other.status, Status::Succeeded);

        // Also for a server that starts between the attempts.
        let engine = create()?;
        let third = engine.fire("flow", "3", json!({})).await?;
        assert_eq!(third.status == Status::Cancelled, refused);
        let status = engine.drive(&second.id).await?.status;
        assert!(matches!(status, Status::Cancelled | Status::Pending));
        assert_eq!(send.calls.load(Ordering::SeqCst), 1);
        send.works.store(true, Ordering::SeqCst);
        let scheduler = Scheduler::start(&engine);
        let first = ended(&engine, &first.id).await?;
        assert_eq!(first.status, Status::Succeeded, "{:?}", first.error);
        let mut before = first;
        for run in [second, third] {
            let run = ended(&engine, &run.id).await?;
            if !refused {
                assert_eq!(run.status, Status::Succeeded);
                assert!(before.finished_at.unwrap() <= run.steps[0].started_at);
                before = run;
            }
        }
        assert_eq!(engine.counts().await?, RunCounts::default());
        scheduler.stop().await?;
    }
    Ok(())
}
#[tokio::test]
async fn a_cancelled_or_overdue_retry_gives_its_place_back() -> Result<()> {
    for limit in [Value::Null, json!(3)] {
        let policy = json!({"concurrency":"SINGLETON","runTimeoutSeconds":limit});
        let send = Flaky::default();
        let engine = Builder::new(memory())
            .action("example", "1", "external", send.clone())?
            .workflow(flaky(policy, 60.))?
            .build()?;
        let first = engine.run("flow", "1", json!({})).await?;
        assert_eq!(first.status, Status::Waiting);
        let scheduler = Scheduler::start(&engine);
        if limit.is_null() {
            engine.cancel(&first.id).await?;
        }
        let first = ended(&engine, &first.id).await?;
        assert_eq!(first.status, Status::Cancelled);
        send.works.store(true, Ordering::SeqCst);
        let next = engine.fire("flow", "2", json!({})).await?;
        assert_eq!(ended(&engine, &next.id).await?.status, Status::Succeeded);
        assert_eq!(send.calls.load(Ordering::SeqCst), 2);
        scheduler.stop().await?;
    }
    Ok(())
}

/// Leave the runs that wait where a version without rows for them had them.
async fn as_before(store: &Arc<dyn Store>) -> Result<Value> {
    let mut pool = slots(store).await?;
    let mut batch = ph_store::Commit::default();
    let mut waiting = json!({});
    let mut after: Option<String> = None;
    loop {
        let rows = store.scan("workflow.scheduler.waiting", "", after.as_deref(), 256);
        let rows = rows.await?;
        after = rows.last().map(|row| row.key.clone());
        for row in &rows {
            waiting[&row.key] = row.value["due"].clone();
            batch.delete("workflow.scheduler.waiting", &row.key);
        }
        if rows.len() < 256 {
            break;
        }
    }
    let mut after: Option<String> = None;
    loop {
        let rows = store.scan("workflow.scheduler.due", "", after.as_deref(), 256);
        let rows = rows.await?;
        after = rows.last().map(|row| row.key.clone());
        for row in &rows {
            batch.delete("workflow.scheduler.due", &row.key);
        }
        if rows.len() < 256 {
            break;
        }
    }
    let known = pool.as_object_mut().context("slots")?;
    known.remove("suspended");
    known.remove("kept");
    if known.get("waiting").is_none() {
        known.insert("waiting".into(), waiting);
    }
    batch.put("workflow.scheduler", "slots", pool.clone());
    store.commit(batch).await?;
    Ok(pool)
}
#[tokio::test]
async fn the_waiting_runs_of_an_earlier_version_get_rows_of_their_own() -> Result<()> {
    let store = Watched::new(memory());
    let shared: Arc<dyn Store> = store.clone();
    let send = Flaky::default();
    let create = || {
        let mut single = flaky(json!({"concurrency":"SINGLETON"}), 1.);
        single.id = "single".into();
        Builder::new(shared.clone())
            .action("example", "1", "external", send.clone())?
            .workflow(approval("done", json!({})))?
            .workflow(single)?
            .build()
    };
    let engine = create()?;
    let mut asks = vec![];
    for n in 0..300 {
        asks.push(engine.run("flow", &n.to_string(), json!({})).await?);
    }
    let retry = engine.run("single", "1", json!({})).await?;
    let old = as_before(&shared).await?;
    assert_eq!(old["waiting"].as_object().context("runs")?.len(), 301);

    // The first server stops after one commit of the conversion.
    store.commits.store(1, Ordering::SeqCst);
    assert!(create()?.fire("single", "2", json!({})).await.is_err());
    store.commits.store(usize::MAX, Ordering::SeqCst);
    let half = slots(&shared).await?;
    assert_ne!(half, old);
    assert_eq!(create()?.counts().await?.suspended, 301);
    // Two others go on with it at the same time.
    let (one, two) = (create()?, create()?);
    *store.rival.lock().unwrap() = Some(("workflow.scheduler".into(), "slots".into()));
    let answer = json!({"approved":true});
    let waits = |run: &Run| run.waiting.as_ref().unwrap().waitpoint_id.clone();
    let (first, last) = (waits(&asks[0]), waits(&asks[299]));
    let (a, b, c) = tokio::join!(
        one.resume(&asks[0].id, &first, answer.clone()),
        two.resume(&asks[299].id, &last, answer.clone()),
        two.fire("single", "3", json!({})),
    );
    a?;
    b?;
    // The retry has its place back.
    assert_eq!(c?.status, Status::Cancelled);
    let counts = one.counts().await?;
    assert_eq!((counts.waiting, counts.suspended), (2, 299));

    send.works.store(true, Ordering::SeqCst);
    let scheduler = Scheduler::start(&one);
    for id in [&asks[0].id, &asks[299].id, &retry.id] {
        assert_eq!(ended(&one, id).await?.status, Status::Succeeded);
    }
    one.cancel(&asks[1].id).await?;
    let run = ended(&one, &asks[1].id).await?;
    assert_eq!(run.status, Status::Cancelled);
    assert_eq!(one.counts().await?.suspended, 297);
    scheduler.stop().await
}

/// The server stops while the last step of a run ends after the deadline.
#[tokio::test]
async fn a_run_whose_last_step_ended_late_succeeds_after_a_restart() -> Result<()> {
    let clock = Arc::new(Clock::default());
    let answer = Arc::new(tokio::sync::Notify::new());
    let open = || -> Result<Engine> {
        Builder::new(clock.clone())
            .action("example", "1", "external", Answer(answer.clone()))?
            .workflow(flow(
                vec![step("send", "external", json!({}))],
                vec![],
                json!({"runTimeoutSeconds":30}),
            ))?
            .build()
    };
    let engine = open()?;
    let scheduler = Scheduler::start(&engine);
    let id = engine.fire("flow", "1", json!({})).await?.id;
    until("the call", async || {
        let run = engine.get(&id).await?;
        Ok((!run.steps.is_empty()).then_some(()))
    })
    .await?;
    let late = async {
        clock.pass(31);
        answer.notify_one();
    };
    // The stop comes first, so the run cannot take its next look.
    let (stopped, ()) = tokio::join!(scheduler.stop(), late);
    stopped?;
    let run = engine.get(&id).await?;
    assert_eq!(run.status, Status::Running);
    assert_eq!(run.steps[0].status, StepStatus::Succeeded);
    let engine = open()?;
    engine.tick().await?;
    assert_eq!(engine.get(&id).await?.status, Status::Succeeded);
    Ok(())
}

/// A call that nobody can repeat, and that ends when the test says so.
struct Answer(Arc<tokio::sync::Notify>);
#[async_trait]
impl Action for Answer {
    async fn execute(&self, _: Call<'_>) -> std::result::Result<Outcome, Failure> {
        self.0.notified().await;
        Ok(Outcome::next(json!("sent")))
    }
}
/// A call that takes 31 seconds of the clock, and that nobody can repeat.
struct Slow(Arc<Clock>);
#[async_trait]
impl Action for Slow {
    async fn execute(&self, _: Call<'_>) -> std::result::Result<Outcome, Failure> {
        self.0.pass(31);
        Ok(Outcome::next(json!("sent")))
    }
}
#[tokio::test]
async fn the_deadline_of_a_run_does_not_cut_a_call_outside() -> Result<()> {
    let policy = json!({"runTimeoutSeconds":30,"onFailure":"PARK"});
    let send = || step("send", "external", json!({}));
    let next = step("next", "assert", json!({"value":"x"}));
    let two = flow(
        vec![send(), next],
        vec![edge("send", "next", "next")],
        policy.clone(),
    );
    let one = flow(vec![send()], vec![], policy);
    for (flow, status) in [(two, Status::Cancelled), (one, Status::Succeeded)] {
        let clock = Arc::new(Clock::default());
        let engine = Builder::new(clock.clone())
            .action("example", "1", "external", Slow(clock))?
            .workflow(flow)?
            .build()?;
        let run = engine.run("flow", "webhook/1", json!({})).await?;
        assert_eq!(run.status, status, "{:?}", run.error);
        assert_eq!(run.steps.len(), 1);
        assert_eq!(run.steps[0].status, StepStatus::Succeeded);
        assert_eq!(run.steps[0].output, "sent");
        let name = (status == Status::Cancelled).then_some("RunDeadlineExceeded");
        assert_eq!(run.error_name.as_deref(), name);
        assert!(engine.parked().await?.is_empty());
        if name.is_some() {
            engine.rerun(&run.id, "again").await?;
        }
    }
    // The limit of the step still counts.
    let engine = Builder::new(memory())
        .limits(Limits {
            step_timeout: Duration::from_millis(100),
            ..Default::default()
        })
        .action("example", "1", "external", Answer(Default::default()))?
        .workflow(flow(vec![send()], vec![], json!({"runTimeoutSeconds":30})))?
        .build()?;
    let run = engine.run("flow", "webhook/1", json!({})).await?;
    assert_eq!(run.steps[0].status, StepStatus::Indeterminate);
    assert_eq!(run.status, Status::Failed);
    Ok(())
}
#[tokio::test]
async fn a_damaged_schedule_or_callback_does_not_hold_up_the_others() -> Result<()> {
    let store = memory();
    let mut builder = Builder::new(store.clone());
    for id in ["a", "b"] {
        let mut timed = flow(vec![step("a", "stop", json!({}))], vec![], json!({}));
        timed.id = id.into();
        timed.definition.trigger = Some(serde_json::from_value(
            json!({"id":"t","triggerName":"schedule","pieceName":CORE,"pieceVersion":"1","config":{"mode":"interval","every":1,"unit":"minutes"}}),
        )?);
        builder = builder.workflow(timed)?;
    }
    let engine = builder.build()?;
    engine.tick().await?;
    let due = async |time: usize| -> Result<()> {
        let slot = store.get("workflow.schedules", "b").await?.value;
        let mut slot = slot.context("schedule")?;
        slot["next"] = json!(time);
        let mut batch = ph_store::Commit::default();
        let callback = json!({"run":"gone","waitpoint":"gone","payload":{}});
        batch
            .put("workflow.schedules", "a", json!("damaged"))
            .put("workflow.schedules", "b", slot)
            .put("workflow.callbacks", "0", json!({}))
            .put("workflow.callbacks", "1", callback);
        store.commit(batch).await?;
        Ok(())
    };
    let reported = async || -> Result<bool> {
        let rows = store.scan("workflow.callbacks", "", None, 10).await?;
        Ok(rows.len() == 1 && rows[0].key == "0")
    };
    due(1).await?;
    // A host that calls this itself still learns of the failure.
    assert!(engine.tick().await.is_err());
    assert!(reported().await?);
    let run = engine.list(None, 10).await?.remove(0);
    assert_eq!(
        (run.workflow_id.as_str(), run.status),
        ("b", Status::Succeeded)
    );

    let log = Log::of(tracing::Level::WARN);
    let guard = tracing::subscriber::set_default(log.clone());
    for expected in 2..=3 {
        // A scheduler that runs already knows when each schedule is due.
        due(expected).await?;
        let scheduler = Scheduler::start(&engine);
        until("the next run", async || {
            let runs = engine.list(None, 10).await?;
            let done = runs.iter().filter(|run| run.status.terminal()).count();
            Ok((done == expected && reported().await?).then_some(()))
        })
        .await?;
        scheduler.stop().await?;
    }
    assert!(log.text().contains("schedule"));
    drop(guard);
    Ok(())
}
#[tokio::test]
async fn an_empty_entry_in_retry_on_matches_no_error() -> Result<()> {
    for (entries, attempts) in [
        (json!(["", "  "]), 1),
        (json!(["", " 429 "]), 3),
        (json!([" throttled "]), 3),
        (json!([]), 3),
    ] {
        let mut work = step("a", "work", json!({"fail":true}));
        work["retry"] = json!({"maxAttempts":3,"retryOn":entries});
        let engine = Builder::new(memory())
            .action("example", "1", "work", Probe::default())?
            .workflow(flow(vec![work], vec![], json!({})))?
            .build()?;
        let run = engine.run("flow", "1", json!({})).await?;
        assert_eq!(run.steps[0].attempts, attempts, "{entries}");
    }
    Ok(())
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
    assert_eq!(engine.tick().await?, 0);
    let new = engine.run("flow", "b", json!({})).await?;
    assert_eq!(definitions(&store).await?.len(), 2);
    assert!(engine.resume(&old.id, "wrong", json!({})).await.is_err());
    let scheduler = Scheduler::start(&engine);
    for (run, value) in [(&old, "old"), (&new, "new")] {
        let wait = &run.waiting.as_ref().unwrap().waitpoint_id;
        let answer = json!({"approved":true});
        engine.resume(&run.id, wait, answer.clone()).await?;
        assert!(engine.resume(&run.id, wait, answer).await.is_err());
        let done = ended(&engine, &run.id).await?;
        assert_eq!(done.status, Status::Succeeded, "{:?}", done.error);
        assert_eq!(done.steps.len(), 2);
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

fn only_step(value: &str, policy: Value) -> Workflow {
    flow(
        vec![step("a", "assert", json!({"value":value}))],
        vec![],
        policy,
    )
}
#[tokio::test]
async fn only_a_triggers_run_parks_and_only_triggers_are_refused() -> Result<()> {
    let policy = json!({"onFailure":"PARK","concurrency":"QUEUE"});
    let store = memory();
    let broken = only_step("{{trigger.payload.value}}", policy.clone());
    let engine = open(&store, &[&broken])?;
    let bad = json!({"value":""});
    let manual = engine.run("flow", "manual", bad.clone()).await?;
    assert_eq!(manual.status, Status::Failed);
    let rerun = engine.rerun(&manual.id, "again").await?;
    assert_eq!(engine.drive(&rerun.id).await?.status, Status::Failed);
    assert!(engine.parked().await?.is_empty());

    let failing = engine.fire("flow", "webhook/1", bad.clone()).await?;
    let queued = engine.fire("flow", "webhook/2", bad.clone()).await?;
    assert_eq!(engine.drive(&failing.id).await?.status, Status::Failed);
    assert!(engine.parked().await?.contains("flow"));
    let refused = engine.fire("flow", "webhook/3", bad.clone()).await?;
    assert_eq!(refused.status, Status::Cancelled);
    assert_eq!(refused.error_name.as_deref(), Some("WorkflowParked"));
    // A trigger's run in the queue doesn't start any more. It would hold up
    // the manual runs that test a fix.
    let queued = engine.drive(&queued.id).await?;
    assert_eq!(queued.status, Status::Cancelled);
    assert_eq!(queued.error_name.as_deref(), Some("WorkflowParked"));
    let good = json!({"value":"fixed"});
    let manual = engine.run("flow", "test the fix", good.clone()).await?;
    assert_eq!(manual.status, Status::Succeeded, "{:?}", manual.error);

    // The state outlives a restart, but not a changed definition.
    let engine = open(&store, &[&broken])?;
    assert!(engine.parked().await?.contains("flow"));
    let fixed = open(&store, &[&only_step("fixed", policy)])?;
    assert!(fixed.parked().await?.is_empty());
    let run = fixed.run("flow", "webhook/4", bad.clone()).await?;
    assert_eq!(run.status, Status::Succeeded);
    // Going back does not bring it back.
    let engine = open(&store, &[&broken])?;
    assert!(engine.parked().await?.is_empty());

    engine.run("flow", "webhook/5", bad).await?;
    assert!(engine.parked().await?.contains("flow"));
    engine.unpark("flow").await?;
    let run = engine.run("flow", "webhook/6", good).await?;
    assert_eq!(run.status, Status::Succeeded);
    Ok(())
}

#[tokio::test]
async fn a_start_clears_the_parked_state_of_a_changed_workflow() -> Result<()> {
    let policy = json!({"onFailure":"PARK"});
    let (broken, fixed) = (only_step("", policy.clone()), only_step("fixed", policy));
    let store = memory();
    open(&store, &[&broken])?
        .run("flow", "webhook/1", json!({}))
        .await?;
    let parked = async |engine: &Engine| Ok::<_, anyhow::Error>(!engine.parked().await?.is_empty());
    let revision =
        || async { Ok::<_, anyhow::Error>(store.get("workflow.scheduler", "slots").await?) };
    // As an earlier version left it, without the revision that failed.
    let row = revision().await?;
    let mut slots = row.value.unwrap();
    slots.as_object_mut().unwrap().remove("parked_revisions");
    let mut batch = ph_store::Commit::default();
    batch.put("workflow.scheduler", "slots", slots);
    store.commit(batch).await?;
    for (flow, expected) in [(&broken, true), (&fixed, false), (&broken, false)] {
        let engine = open(&store, &[flow])?;
        assert_eq!(parked(&engine).await?, expected);
        let before = revision().await?;
        let scheduler = Scheduler::start(&engine);
        if before.value.unwrap()["parked"] != json!([]) {
            until("the parked state to be stored", async || {
                let slots = revision().await?.value.unwrap();
                let known = slots["parked_revisions"]["flow"].is_string();
                Ok(
                    (known == expected && (slots["parked"] == json!(["flow"])) == expected)
                        .then_some(()),
                )
            })
            .await?;
        }
        scheduler.stop().await?;
        assert_eq!(parked(&engine).await?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn a_run_of_a_former_definition_does_not_park_the_current_one() -> Result<()> {
    let policy = json!({"onFailure":"PARK"});
    let store = memory();
    let old = open(&store, &[&only_step("", policy.clone())])?;
    let run = old.fire("flow", "webhook/1", json!({})).await?;
    let engine = open(&store, &[&only_step("fixed", policy)])?;
    assert_eq!(engine.drive(&run.id).await?.status, Status::Failed);
    assert!(engine.parked().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn notify_logs_the_failed_run_of_a_trigger() -> Result<()> {
    let store = memory();
    let engine = open(&store, &[&only_step("", json!({"onFailure":"NOTIFY"}))])?;
    let log = Log::of(tracing::Level::ERROR);
    let _guard = tracing::subscriber::set_default(log.clone());
    engine.run("flow", "manual", json!({})).await?;
    assert_eq!(log.text(), "");
    let run = engine.run("flow", "webhook/1", json!({})).await?;
    assert_eq!(run.status, Status::Failed);
    let text = log.text();
    assert!(text.contains(&run.id) && text.contains("NOTIFY"), "{text}");
    assert!(engine.parked().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn the_run_timeout_does_not_count_the_time_of_an_approval() -> Result<()> {
    let clock = Arc::new(Clock::default());
    let store: Arc<dyn Store> = clock.clone();
    let signal = Arc::new(tokio::sync::Notify::new());
    let steps = vec![
        step("approve", "approval", json!({})),
        step("hang", "work", json!({})),
    ];
    let hanging = flow(
        steps,
        vec![edge("approve", "hang", "next")],
        json!({"runTimeoutSeconds":3,"onFailure":"PARK"}),
    );
    let mut finishing = approval("done", json!({"runTimeoutSeconds":3}));
    finishing.id = "finishing".into();
    let engine = Builder::new(store.clone())
        .action(
            "example",
            "1",
            "work",
            Hold(signal.clone(), Effect::Idempotent),
        )?
        .workflow(hanging)?
        .workflow(finishing)?
        .build()?;
    let scheduler = Scheduler::start(&engine);
    let mut runs = vec![];
    for flow in ["finishing", "flow"] {
        let id = engine.fire(flow, "webhook/a", json!({})).await?.id;
        let run = until("the approval", async || {
            Ok(Some(engine.get(&id).await?).filter(|run| run.waiting.is_some()))
        });
        let run = run.await?;
        assert_eq!(run.deadline, None);
        runs.push(run);
    }
    // As an earlier version left it, with the deadline of the whole run.
    let old = runs[0].fired_at + 3000;
    let row = store.get("workflow.runs", &runs[0].id).await?;
    let mut entry = row.value.unwrap();
    entry["run"]["deadline"] = json!(old);
    let mut batch = ph_store::Commit::default();
    batch.put("workflow.runs", &runs[0].id, entry);
    store.commit(batch).await?;

    // The answers come after the time that a run may take.
    clock.pass(4);
    for run in &runs {
        let wait = &run.waiting.as_ref().unwrap().waitpoint_id;
        engine
            .resume(&run.id, wait, json!({"approved":true}))
            .await?;
    }
    let done = ended(&engine, &runs[0].id).await?;
    assert_eq!(done.status, Status::Succeeded, "{:?}", done.error);

    tokio::time::timeout(Duration::from_secs(12), signal.notified()).await?;
    let resumed = engine.get(&runs[1].id).await?;
    let started = resumed.step("hang").unwrap().started_at;
    let deadline = resumed.deadline.unwrap();
    assert!(deadline > runs[1].fired_at + 6000 && deadline <= started + 3000);
    let stopped = ended(&engine, &resumed.id).await?;
    assert_eq!(stopped.status, Status::Cancelled, "{:?}", stopped.error);
    assert_eq!(stopped.error_name.as_deref(), Some("RunDeadlineExceeded"));
    assert_eq!(stopped.step("hang").unwrap().status, StepStatus::Failed);
    assert!(engine.parked().await?.is_empty());
    assert!(stopped.finished_at.unwrap() >= deadline);
    scheduler.stop().await
}

/// As while a computer slows its clock down to correct it.
#[tokio::test]
async fn a_clock_that_is_late_does_not_turn_a_deadline_into_a_failure() -> Result<()> {
    let store = Watched::new(memory());
    let signal = Arc::new(tokio::sync::Notify::new());
    let hanging = flow(
        vec![step("hang", "work", json!({}))],
        vec![],
        json!({"runTimeoutSeconds":1}),
    );
    let engine = Builder::new(store.clone())
        .action(
            "example",
            "1",
            "work",
            Hold(signal.clone(), Effect::Idempotent),
        )?
        .workflow(hanging)?
        .build()?;
    let (run, _) = tokio::join!(engine.run("flow", "1", json!({})), async {
        signal.notified().await;
        store.late.store(50, Ordering::SeqCst);
    });
    let run = run?;
    assert_eq!(run.status, Status::Cancelled, "{:?}", run.error);
    assert_eq!(run.error_name.as_deref(), Some("RunDeadlineExceeded"));
    Ok(())
}

#[tokio::test]
async fn a_paused_run_of_an_earlier_version_loses_its_old_deadline() -> Result<()> {
    let store = memory();
    let flow = approval("done", json!({"runTimeoutSeconds":600}));
    let engine = open(&store, &[&flow])?;
    let run = engine.run("flow", "a", json!({})).await?;
    assert_eq!(run.status, Status::Waiting, "{:?}", run.error);
    as_before(&store).await?;
    let mut batch = ph_store::Commit::default();
    for (space, key, path, value) in [
        ("workflow.runs", run.id.as_str(), "/run/deadline", json!(1)),
        (
            "workflow.scheduler",
            "slots",
            "/waiting",
            json!({&run.id:1}),
        ),
    ] {
        let mut row = store.get(space, key).await?.value.unwrap();
        *row.pointer_mut(path).unwrap() = value;
        batch.put(space, key, row);
    }
    store.commit(batch).await?;
    assert_eq!(engine.tick().await?, 1);
    let waiting = engine.get(&run.id).await?;
    assert_eq!((waiting.status, waiting.deadline), (Status::Waiting, None));
    // Nothing is due any more, so the scheduler does not come back to it.
    assert_eq!(engine.tick().await?, 0);
    Ok(())
}

#[tokio::test]
async fn a_delay_longer_than_the_limit_fails_at_once() -> Result<()> {
    let delay = |days: u32| {
        let steps = vec![step("a", "delay", json!({"amount":days,"unit":"days"}))];
        flow(steps, vec![], json!({"maxSuspensionDays":2}))
    };
    let run = open(&memory(), &[&delay(3)])?
        .run("flow", "a", json!({}))
        .await?;
    assert_eq!(run.status, Status::Failed);
    assert!(run.error.unwrap().contains("maxSuspensionDays"));
    let run = open(&memory(), &[&delay(1)])?
        .run("flow", "a", json!({}))
        .await?;
    // It ends by itself, so it cannot expire.
    assert_eq!(run.waiting.unwrap().expires_at, None);
    Ok(())
}

/// An external call that answers only after the given number of silent ones.
#[derive(Clone)]
struct Silent(Arc<AtomicUsize>, usize);
#[async_trait]
impl Action for Silent {
    async fn execute(&self, c: Call<'_>) -> std::result::Result<Outcome, Failure> {
        if self.0.fetch_add(1, Ordering::SeqCst) < self.1 {
            std::future::pending::<()>().await;
        }
        Ok(Outcome::next(c.input.clone()))
    }
}
/// A silent call with a retry and an `error` branch.
fn silent(effect: Value) -> Workflow {
    let mut send = step("send", "external", json!({"to":"x"}));
    send["retry"] = json!({"maxAttempts":3});
    if !effect.is_null() {
        send["effect"] = effect;
    }
    let steps = vec![
        send,
        step(
            "after",
            "assert",
            json!({"value":"{{steps.send.output.to}}"}),
        ),
        step("recover", "assert", json!({"value":"{{steps.send.error}}"})),
    ];
    let edges = vec![
        edge("send", "after", "next"),
        edge("send", "recover", "error"),
    ];
    flow(steps, edges, json!({}))
}
fn silent_engine(flow: &Workflow, silent: usize) -> Result<(Engine, Arc<AtomicUsize>)> {
    let calls = Arc::new(AtomicUsize::new(0));
    let engine = Builder::new(memory())
        .limits(Limits {
            step_timeout: Duration::from_millis(100),
            ..Default::default()
        })
        .action("example", "1", "external", Silent(calls.clone(), silent))?
        .workflow(flow.clone())?
        .build()?;
    Ok((engine, calls))
}

#[tokio::test]
async fn a_step_that_is_safe_to_repeat_is_retried_after_a_timeout() -> Result<()> {
    let log = Log::of(tracing::Level::WARN);
    let _guard = tracing::subscriber::set_default(log.clone());
    let safe = silent(json!("IDEMPOTENT"));
    let (engine, calls) = silent_engine(&safe, 9)?;
    assert_eq!(log.text(), "");
    let run = engine.run("flow", "1", json!({})).await?;
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let send = run.step("send").context("send")?;
    assert_eq!((send.status, send.attempts), (StepStatus::Failed, 3));
    assert_eq!(send.error_name.as_deref(), Some("PieceWorkerTimeoutError"));
    assert_eq!(
        run.step("recover").context("recover")?.status,
        StepStatus::Succeeded
    );
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);

    let (engine, calls) = silent_engine(&safe, 1)?;
    let run = engine.run("flow", "1", json!({})).await?;
    assert_eq!(
        run.step("after").context("after")?.status,
        StepStatus::Succeeded
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    // Finished work is not repeated, as in TypeScript.
    let rerun = engine.rerun(&run.id, "2").await?;
    let rerun = engine.drive(&rerun.id).await?;
    assert_eq!(
        rerun.step("send").context("send")?.status,
        StepStatus::Replayed
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn an_administrator_settles_or_repeats_an_unknown_outcome() -> Result<()> {
    let log = Log::of(tracing::Level::WARN);
    let _guard = tracing::subscriber::set_default(log.clone());
    let (engine, calls) = silent_engine(&silent(Value::Null), 3)?;
    let setting = r#""effect": "IDEMPOTENT""#;
    let warning = log.text();
    assert!(
        warning.contains(setting) && warning.contains("retry and `error` branch"),
        "{warning}"
    );
    let fail = async |delivery: &str| -> Result<Run> {
        let run = engine.run("flow", delivery, json!({})).await?;
        assert_eq!(run.status, Status::Failed);
        assert_eq!(run.steps.len(), 1);
        assert_eq!(run.steps[0].status, StepStatus::Indeterminate);
        assert_eq!(run.steps[0].attempts, 1);
        Ok(run)
    };
    let done = |output: Value| Settled::Succeeded {
        port: "next".into(),
        output,
    };
    let run = fail("1").await?;
    let error = run.error.context("error")?;
    assert!(
        error.contains(setting) && error.contains("settleWorkflowStep"),
        "{error}"
    );
    let refused = engine.rerun(&run.id, "refused").await.unwrap_err();
    assert!(
        refused.to_string().contains("repeatIndeterminate"),
        "{refused}"
    );

    // It worked. The rerun goes on with the output that the person gave.
    let admin = || Some("0xadmin".to_owned());
    assert!(
        engine
            .settle_step(&run.id, "other", Settled::Failed, admin())
            .await
            .is_err()
    );
    let typo = Settled::Succeeded {
        port: "nxt".into(),
        output: Value::Null,
    };
    let refused = engine.settle_step(&run.id, "send", typo, admin()).await;
    assert!(refused.unwrap_err().to_string().contains("nxt"));
    let settled = engine
        .settle_step(&run.id, "send", done(json!({"to":"seen"})), admin())
        .await?;
    let note = settled.steps[0].settled.as_ref().context("settlement")?;
    assert_eq!(note.by, admin());
    assert!(
        note.reason
            .as_ref()
            .is_some_and(|r| r.contains("timed out"))
    );
    assert_eq!(settled.status, Status::Failed);
    assert!(
        engine
            .settle_step(&run.id, "send", Settled::Failed, admin())
            .await
            .is_err()
    );
    let rerun = engine.rerun(&run.id, "worked").await?;
    let rerun = engine.drive(&rerun.id).await?;
    assert_eq!(rerun.status, Status::Succeeded, "{:?}", rerun.error);
    assert_eq!(
        rerun.step("send").context("send")?.status,
        StepStatus::Replayed
    );
    assert_eq!(
        rerun.step("after").context("after")?.output["value"],
        "seen"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // It did not work, so an ordinary rerun repeats it. This one is lost too.
    let run = fail("2").await?;
    engine
        .settle_step(&run.id, "send", Settled::Failed, admin())
        .await?;
    let rerun = engine.rerun(&run.id, "failed").await?;
    let rerun = engine.drive(&rerun.id).await?;
    assert_eq!(rerun.steps[0].status, StepStatus::Indeterminate);
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    // Nobody knows, and a person decides to repeat it.
    let again = engine.rerun_and_repeat(&rerun.id, "confirmed").await?;
    let again = engine.drive(&again.id).await?;
    assert_eq!(again.status, Status::Succeeded, "{:?}", again.error);
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    Ok(())
}

/// Reads, and fails while it is told to.
struct Look(Arc<AtomicBool>);
#[async_trait]
impl Action for Look {
    fn effect(&self) -> Effect {
        Effect::Read
    }
    async fn execute(&self, _: Call<'_>) -> std::result::Result<Outcome, Failure> {
        if self.0.load(Ordering::SeqCst) {
            return Err(Failure::new("Unavailable", "HTTP 503"));
        }
        Ok(Outcome::next(Value::Null))
    }
}
#[tokio::test]
async fn a_settled_step_is_not_repeated_after_a_rerun_that_did_not_reach_it() -> Result<()> {
    let (calls, broken) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicBool::new(false)),
    );
    let steps = vec![
        step("look", "read", json!({})),
        step("send", "external", json!({})),
    ];
    let engine = Builder::new(memory())
        .limits(Limits {
            step_timeout: Duration::from_millis(100),
            ..Default::default()
        })
        .action("example", "1", "external", Silent(calls.clone(), 1))?
        .action("example", "1", "read", Look(broken.clone()))?
        .workflow(flow(steps, vec![edge("look", "send", "next")], json!({})))?
        .build()?;
    let first = engine.run("flow", "1", json!({})).await?;
    let done = Settled::Succeeded {
        port: "next".into(),
        output: json!("paid"),
    };
    engine.settle_step(&first.id, "send", done, None).await?;

    broken.store(true, Ordering::SeqCst);
    let second = engine.rerun(&first.id, "2").await?;
    let second = engine.drive(&second.id).await?;
    assert_eq!(second.status, Status::Failed);
    assert!(second.step("send").is_none());

    broken.store(false, Ordering::SeqCst);
    let third = engine.rerun(&second.id, "3").await?;
    let third = engine.drive(&third.id).await?;
    let send = third.step("send").context("send")?;
    assert_eq!(
        (send.status, &send.output),
        (StepStatus::Replayed, &json!("paid"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

use crate::watched;
use watched::Watched;

/// Each of these changes a row that a run also changes while it is at work.
#[tokio::test]
async fn an_order_of_a_person_is_kept_if_the_run_changes_at_that_moment() -> Result<()> {
    let store = Watched::new(memory());
    let rival = |namespace: &str, key: &str| {
        let row = (namespace.to_owned(), key.to_owned());
        *store.rival.lock().unwrap() = Some(row);
    };
    let came = || store.rival.lock().unwrap().is_none();
    let ask = step("ask", "approval", json!({"title":"Go"}));
    let send = step("send", "external", json!({}));
    let mut other = flow(vec![send], vec![], json!({}));
    other.id = "other".into();
    let limits = Limits {
        step_timeout: Duration::from_millis(100),
        ..Default::default()
    };
    let engine = Builder::new(store.clone())
        .limits(limits)
        .action("example", "1", "external", Silent(Default::default(), 9))?
        .workflow(flow(vec![ask], vec![], json!({})))?
        .workflow(other)?
        .build()?;

    let run = engine.run("flow", "1", json!({})).await?;
    assert_eq!(run.status, Status::Waiting);
    rival("workflow.runs", &run.id);
    engine.cancel(&run.id).await.context("cancel")?;
    assert!(came());
    assert_eq!(engine.drive(&run.id).await?.status, Status::Cancelled);

    rival("workflow.scheduler", "slots");
    engine.unpark("flow").await.context("unpark")?;
    assert!(came());

    let run = engine.run("other", "1", json!({})).await?;
    assert_eq!(run.steps[0].status, StepStatus::Indeterminate, "{run:?}");
    rival("workflow.runs", &run.id);
    let settled = engine.settle_step(&run.id, "send", Settled::Failed, None);
    let settled = settled.await.context("settle")?;
    assert!(came());
    assert_eq!(settled.steps[0].status, StepStatus::Failed);
    Ok(())
}

/// Each start and each end of a run changes the same row of the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_starts_at_once_succeed_on_a_busy_computer() -> Result<()> {
    const STARTS: usize = 50;
    let folder = tempfile::tempdir()?;
    let store: Arc<dyn Store> = Arc::new(SqliteStore::open(folder.path().join("db")).await?);
    let flow = support::flow("flow", Value::Null, vec![step("one", "work", json!({}))])?;
    let builder = Builder::new(store).action("example", "1", "work", Probe::default())?;
    let (engine, server) = support::serve(builder.workflow(flow)?).await?;
    let done = Arc::new(AtomicBool::new(false));
    for _ in 0..std::thread::available_parallelism()?.get() {
        let done = done.clone();
        std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                std::hint::spin_loop();
            }
        });
    }
    let starts = (0..STARTS).map(|n| {
        let engine = engine.clone();
        tokio::spawn(async move { engine.fire("flow", &n.to_string(), json!({})).await })
    });
    let started = futures::future::join_all(starts.collect::<Vec<_>>()).await;
    done.store(true, Ordering::Relaxed);
    for run in started {
        let run = run??;
        assert_eq!(ended(&engine, &run.id).await?.status, Status::Succeeded);
    }
    server.stop().await
}
