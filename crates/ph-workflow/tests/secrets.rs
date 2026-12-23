//! Steps get the real values of secrets. The history, the answers and the
//! store do not have them in clear text.
use anyhow::{Context, Result};
use ph_secrets::{MasterKey, RUN_VALUES, Vault};
use ph_store::{Commit, MemoryStore, Store};
use ph_workflow::*;
use std::sync::{Arc, Mutex};
#[allow(dead_code)]
mod support;
use support::{Log, flow, until};

const PASSWORD: &str = "correct-horse-battery";

/// Without a vault, nothing can encrypt what a run needs later.
struct Keys(Option<Vault>);
#[async_trait]
impl Secrets for Keys {
    async fn resolve(&self, flow: &str, piece: &str, id: &str) -> Result<Secret> {
        match (&self.0, id) {
            (_, "login") => Secret::new(
                json!({"type":"BASIC_AUTH","username":"service-account","password":PASSWORD})
                    .to_string(),
            ),
            (Some(vault), id) => Secrets::resolve(vault, flow, piece, id).await,
            (None, _) => anyhow::bail!("no vault"),
        }
    }
    fn vault(&self) -> Option<&Vault> {
        self.0.as_ref()
    }
}
/// Signs in, and gives what the server would answer.
struct Login;
#[async_trait]
impl Action for Login {
    fn effect(&self) -> Effect {
        Effect::Idempotent
    }
    async fn execute(&self, call: Call<'_>) -> std::result::Result<Outcome, Failure> {
        let secret = call.credential.map(Secret::expose).unwrap_or("{}");
        let secret: Value = serde_json::from_str(secret).unwrap_or_default();
        Ok(Outcome::next(
            json!({"user":secret["username"],"echo":format!("got {PASSWORD}")}),
        ))
    }
}
/// What the steps after it receive.
#[derive(Clone, Default)]
struct Send(Arc<Mutex<Vec<Value>>>);
#[async_trait]
impl Action for Send {
    fn effect(&self) -> Effect {
        Effect::Idempotent
    }
    async fn execute(&self, call: Call<'_>) -> std::result::Result<Outcome, Failure> {
        self.0.lock().unwrap().push(call.input.clone());
        if call.input["fail"] == true {
            let message = format!("401 for {}", call.input["headers"]["x-key"]);
            return Err(Failure::new("Error", message));
        }
        Ok(Outcome::next(json!({"sent":call.input})))
    }
}
struct Setup {
    store: Arc<dyn Store>,
    vault: Option<Vault>,
    sent: Send,
}
impl Setup {
    async fn new(sealed: bool) -> Result<Self> {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let vault = match sealed {
            true => Some(Vault::open(store.clone(), MasterKey::generate()).await?),
            false => None,
        };
        Ok(Self {
            store,
            vault,
            sent: Send::default(),
        })
    }
    /// A server that starts with this store.
    fn engine(&self, flow: &Workflow) -> Result<Engine> {
        Builder::new(self.store.clone())
            .secrets(Keys(self.vault.clone()))
            .action("test", "1", "login", Login)?
            .action("test", "1", "send", self.sent.clone())?
            .workflow(flow.clone())?
            .build()
    }
    fn sent(&self) -> Vec<Value> {
        std::mem::take(&mut self.sent.0.lock().unwrap())
    }
    async fn sealed(&self) -> Result<usize> {
        Ok(self.store.scan(RUN_VALUES, "", None, 100).await?.len())
    }
    async fn assert_hidden(&self, run: &Run) -> Result<()> {
        let stored = serde_json::to_string(&self.store.export().await?)?;
        let shown = serde_json::to_string(run)?;
        assert!(!stored.contains(PASSWORD), "the store has it");
        assert!(!shown.contains(PASSWORD), "{shown}");
        Ok(())
    }
}
fn step(id: &str, action: &str, config: Value) -> Value {
    json!({"id":id,"key":id,"actionName":action,"pieceName":"test","pieceVersion":"1","config":config})
}
fn core(id: &str, action: &str, config: Value) -> Value {
    json!({"id":id,"key":id,"actionName":action,"pieceName":CORE,"pieceVersion":"1","config":config})
}
fn login() -> Value {
    let mut login = step("login", "login", json!({}));
    login["connectionId"] = json!("login");
    login
}
fn uses() -> Value {
    let config = json!({"user":"{{steps.login.output.user}}","echo":"{{steps.login.output.echo}}"});
    step("send", "send", config)
}
fn pause() -> Value {
    core("ask", "approval", json!({"title":"Go"}))
}
async fn approve(engine: &Engine, run: &Run) -> Result<Run> {
    let wait = run.waiting.as_ref().context("no question")?;
    let answer = json!({"approved":true});
    engine.resume(&run.id, &wait.waitpoint_id, answer).await?;
    engine.drive(&run.id).await
}
fn real() -> Value {
    json!({"user":"service-account","echo":format!("got {PASSWORD}")})
}

#[tokio::test]
async fn the_next_step_gets_the_real_values_and_the_history_does_not() -> Result<()> {
    for sealed in [true, false] {
        let s = Setup::new(sealed).await?;
        let engine = s.engine(&flow("flow", Value::Null, vec![login(), uses()])?)?;
        let run = engine.run("flow", "1", json!({})).await?;
        assert_eq!(run.status, Status::Succeeded, "{run:?}");
        assert_eq!(s.sent(), [real()]);
        let output = &run.steps[0].output;
        assert_eq!(output["user"], "service-account");
        assert_eq!(output["echo"], "got [redacted:secret]");
        s.assert_hidden(&run).await?;
        assert_eq!(s.sealed().await?, 0, "the run ended");
    }
    Ok(())
}

/// The redacted text must never pass for the value.
#[tokio::test]
async fn without_a_key_a_step_fails_after_a_restart_and_gets_no_mark() -> Result<()> {
    let s = Setup::new(false).await?;
    let flow = flow("flow", Value::Null, vec![login(), pause(), uses()])?;
    let engine = s.engine(&flow)?;
    let [first, second] = [
        engine.run("flow", "1", json!({})).await?,
        engine.run("flow", "2", json!({})).await?,
    ];
    let run = approve(&engine, &first).await?;
    assert_eq!(run.status, Status::Succeeded, "{run:?}");
    assert_eq!(s.sent(), [real()], "the process still has them");
    s.assert_hidden(&second).await?;

    let run = approve(&s.engine(&flow)?, &second).await?;
    assert_eq!(run.status, Status::Failed, "{run:?}");
    let error = run.step("send").context("step")?.error.clone();
    assert_eq!(
        error.context("error")?,
        "Output of step \"login\" is unavailable: the run journal holds it redacted at \"echo\""
    );
    assert!(s.sent().is_empty());
    Ok(())
}

/// An earlier version stored a run in one row, or in one for each step.
#[tokio::test]
async fn a_run_of_an_earlier_version_does_not_pass_on_its_mark() -> Result<()> {
    for one_row in [false, true] {
        let mut s = Setup::new(true).await?;
        let flow = flow("flow", Value::Null, vec![login(), pause(), uses()])?;
        let run = s.engine(&flow)?.run("flow", "1", json!({})).await?;
        let mut change = Commit::default();
        let mut steps = vec![];
        for row in s.store.scan("workflow.steps", "", None, 100).await? {
            let mut step = row.value;
            if step["key"] == "login" {
                step["output"] = json!({"user":"service-account","echo":"got [REDACTED]"});
            }
            steps.push(step.clone());
            change.put("workflow.steps", row.key, step);
        }
        let progress = s.store.get("workflow.progress", &run.id).await?;
        let mut old = progress.value.context("progress")?;
        let fields = old.as_object_mut().context("progress")?;
        assert_eq!(fields.remove("sealed"), Some(json!(true)));
        if one_row {
            let row = s.store.get("workflow.runs", &run.id).await?;
            let mut row = row.value.context("run")?;
            row["run"]["steps"] = json!(steps);
            row["run"]["waitpoints"] = json!([]);
            fields.remove("kept");
            row.as_object_mut().context("run")?.append(fields);
            // That version had no other rows of a run.
            change = Commit::default();
            change.put("workflow.runs", &run.id, row);
            for name in ["workflow.definitions", "workflow.pool"] {
                for row in s.store.scan(name, "", None, 100).await? {
                    change.put(name, row.key, row.value);
                }
            }
            s = Setup::new(true).await?;
        } else {
            change.put("workflow.progress", &run.id, old);
            for row in s.store.scan(RUN_VALUES, "", None, 100).await? {
                change.delete(RUN_VALUES, row.key);
            }
        }
        s.store.commit(change).await?;

        let engine = s.engine(&flow)?;
        // The text of an earlier version is no value either.
        let run = approve(&engine, &run).await?;
        assert_eq!(run.status, Status::Failed, "{one_row} {run:?}");
        let error = run.error.context("error")?;
        assert!(error.contains("is unavailable"), "{error}");
        assert!(s.sent().is_empty());
    }
    Ok(())
}
#[tokio::test]
async fn a_sample_of_an_earlier_version_is_no_input() -> Result<()> {
    let s = Setup::new(true).await?;
    let flow = flow("flow", Value::Null, vec![login(), uses()])?;
    let engine = s.engine(&flow)?;
    let test = engine.test_step("flow", "login").await?;
    engine.drive(&test.id).await?;
    let samples = s.store.scan("workflow.test.samples", "", None, 10).await?;
    let [row] = samples.as_slice() else {
        panic!("{samples:?}")
    };
    let mut old = row.value.clone();
    old["output"] = json!({"user":"[REDACTED]","echo":"x"});
    let mut change = Commit::default();
    change.put("workflow.test.samples", &row.key, old);
    s.store.commit(change).await?;
    let test = engine.test_step("flow", "send").await?;
    let test = engine.drive(&test.id).await?;
    assert_eq!(test.status, Status::Failed, "{test:?}");
    assert!(s.sent().is_empty());
    Ok(())
}
/// The answer of a person is all that the built-in step still needs.
#[tokio::test]
async fn a_question_that_showed_a_secret_can_be_answered_after_a_restart() -> Result<()> {
    let s = Setup::new(false).await?;
    let ask = core(
        "ask",
        "approval",
        json!({"title":"{{steps.login.output.echo}}"}),
    );
    let flow = flow("flow", Value::Null, vec![login(), ask])?;
    let run = s.engine(&flow)?.run("flow", "1", json!({})).await?;
    let run = approve(&s.engine(&flow)?, &run).await?;
    assert_eq!(run.status, Status::Succeeded, "{run:?}");
    s.assert_hidden(&run).await
}
#[tokio::test]
async fn a_start_deletes_the_values_that_no_run_needs() -> Result<()> {
    let s = Setup::new(true).await?;
    let flow = flow("flow", Value::Null, vec![login(), pause(), uses()])?;
    let run = s.engine(&flow)?.run("flow", "1", json!({})).await?;
    let kept = s.sealed().await?;
    let mut left = Commit::default();
    for key in ["gone/trigger", "gone/step/00000000", "batch/gone/items"] {
        left.put(RUN_VALUES, key, json!({"sealed":"x","files":[]}));
    }
    s.store.commit(left).await?;
    let engine = s.engine(&flow)?;
    let stop = ph_extensions::CancellationToken::new();
    let task = tokio::spawn({
        let (engine, stop) = (engine.clone(), stop.clone());
        async move { ph_extensions::Task::run(&engine, stop).await }
    });
    until("the cleanup", async || {
        Ok((s.sealed().await? == kept).then_some(()))
    })
    .await?;
    stop.cancel();
    task.await??;
    let run = approve(&engine, &run).await?;
    assert_eq!(run.status, Status::Succeeded, "{run:?}");
    assert_eq!(s.sent(), [real()]);
    Ok(())
}

#[tokio::test]
async fn the_log_of_a_failed_run_has_no_secret() -> Result<()> {
    let log = Log::of(tracing::Level::TRACE);
    let _guard = tracing::subscriber::set_default(log.clone());
    let s = Setup::new(true).await?;
    let headers = json!({"x-key":"{{steps.login.output.echo}}"});
    let fails = step("send", "send", json!({"headers":headers,"fail":true}));
    let mut flow = flow("flow", Value::Null, vec![login(), fails])?;
    flow.policy = serde_json::from_value(json!({"onFailure":"NOTIFY"}))?;
    // An operator already sees a run that a person started.
    let engine = s.engine(&flow)?;
    let run = engine.run("flow", "webhook/1", json!({}));
    assert_eq!(run.await?.status, Status::Failed);
    assert_eq!(s.sent()[0]["headers"]["x-key"], real()["echo"]);
    let log = log.text();
    assert!(log.contains("401 for"), "{log}");
    assert!(!log.contains(PASSWORD), "{log}");
    Ok(())
}
