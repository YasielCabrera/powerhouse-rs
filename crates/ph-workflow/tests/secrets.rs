//! Steps get the real values of secrets. The history, the answers and the
//! store do not have them in clear text.
use crate::support;
use anyhow::{Context, Result};
use ph_secrets::{MasterKey, RUN_VALUES, Vault};
use ph_store::{Commit, MemoryStore, Store};
use ph_workflow::*;
use std::sync::{Arc, Mutex};
use support::{Log, ended, flow, until};

const PASSWORD: &str = "correct-horse-battery";
const TOKEN: &str = "tok-fetched-at-runtime-123456";
const KEY: &str = "key-in-a-variable-7890";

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
            json!({"user":secret["username"],"echo":format!("got {PASSWORD}"),"access_token":TOKEN,
            "sessions":[{"token":TOKEN},{"token":"tok-of-another-session-1"}]}),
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
        for secret in [PASSWORD, TOKEN, KEY] {
            assert!(!stored.contains(secret), "the store has {secret}");
            assert!(!shown.contains(secret), "{shown}");
        }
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
    let config = json!({"user":"{{steps.login.output.user}}","echo":"{{steps.login.output.echo}}",
        "headers":{"authorization":"Bearer {{steps.login.output.access_token}}"}});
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
    json!({"user":"service-account","echo":format!("got {PASSWORD}"),
        "headers":{"authorization":format!("Bearer {TOKEN}")}})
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
        assert_eq!(output["access_token"], "[redacted:access_token]");
        s.assert_hidden(&run).await?;
        assert_eq!(s.sealed().await?, 0, "the run ended");
    }
    Ok(())
}

#[tokio::test]
async fn a_run_goes_on_with_the_real_values_after_a_restart() -> Result<()> {
    let s = Setup::new(true).await?;
    let check = json!({"left":"{{steps.login.output.echo}}","operator":"TEXT_STARTS_WITH","right":"got correct"});
    let each = core(
        "each",
        "loop",
        json!({"items":"{{steps.login.output.sessions}}"}),
    );
    let body = step(
        "item",
        "send",
        json!({"token":"{{steps.each.output.item.token}}"}),
    );
    let mut flow = flow(
        "flow",
        Value::Null,
        vec![login(), pause(), core("check", "branch", check), uses()],
    )?;
    flow.definition
        .steps
        .extend([serde_json::from_value(each)?, serde_json::from_value(body)?]);
    flow.definition.edges[3].port = "true".into();
    for (from, port, to) in [("send", "next", "each"), ("each", "each", "item")] {
        let edge = json!({"id":format!("{from}-{to}"),"from":from,"port":port,"to":to});
        flow.definition.edges.push(serde_json::from_value(edge)?);
    }
    let payload = json!({"apiKey":KEY});
    let run = s.engine(&flow)?.run("flow", "1", payload.clone()).await?;
    assert_eq!(run.status, Status::Waiting, "{run:?}");
    assert_eq!(run.trigger["apiKey"], "[redacted:apikey]");
    s.assert_hidden(&run).await?;
    assert!(s.sealed().await? > 0);

    let engine = s.engine(&flow)?;
    // The same delivery is still the same run.
    assert_eq!(engine.fire("flow", "1", payload).await?.id, run.id);
    assert!(
        engine
            .fire("flow", "1", json!({"apiKey":KEY,"n":1}))
            .await
            .is_err()
    );
    let run = approve(&engine, &run).await?;
    assert_eq!(run.status, Status::Succeeded, "{run:?}");
    let items = [
        json!({"token":TOKEN}),
        json!({"token":"tok-of-another-session-1"}),
    ];
    assert_eq!(s.sent(), [vec![real()], items.to_vec()].concat());
    s.assert_hidden(&run).await?;
    assert_eq!(s.sealed().await?, 0, "the run ended");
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

#[tokio::test]
async fn a_condition_and_an_alternative_do_not_read_a_mark() -> Result<()> {
    let value = "{{steps.login.output.access_token}}";
    for config in [
        json!({"left":value,"operator":"EXISTS"}),
        json!({"left":"{{steps.login.output.access_token || 'none'}}","operator":"TEXT_CONTAINS","right":"redacted"}),
    ] {
        let s = Setup::new(false).await?;
        let steps = vec![login(), pause(), core("check", "branch", config)];
        let flow = flow("flow", Value::Null, steps)?;
        let run = s.engine(&flow)?.run("flow", "1", json!({})).await?;
        let run = approve(&s.engine(&flow)?, &run).await?;
        assert_eq!(run.status, Status::Failed, "{run:?}");
        let error = run.error.clone().context("error")?;
        assert!(error.contains("is unavailable"), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn a_rerun_does_not_repeat_with_redacted_data() -> Result<()> {
    let s = Setup::new(true).await?;
    let fails = core("fails", "assert", json!({"value":""}));
    let flow = flow("flow", Value::Null, vec![login(), fails])?;
    let engine = s.engine(&flow)?;
    let run = engine.run("flow", "1", json!({"password":KEY})).await?;
    let error = engine.rerun(&run.id, "2").await.unwrap_err().to_string();
    let refusal =
        "was redacted and cannot be replayed; fire the workflow again instead of rerunning it";
    assert_eq!(
        error,
        format!("Trigger payload of run \"{}\" {refusal}", run.id)
    );

    let run = engine.run("flow", "3", json!({})).await?;
    assert_eq!(run.status, Status::Failed);
    let rerun = engine.rerun(&run.id, "4").await?;
    let rerun = engine.drive(&rerun.id).await?;
    let error = rerun.error.clone().context("error")?;
    assert!(error.ends_with(refusal), "{error}");
    s.assert_hidden(&rerun).await
}

/// A run that an earlier version stored has its secrets in clear text, in
/// one row or in one for each step.
#[tokio::test]
async fn a_run_of_an_earlier_version_hides_what_it_stored() -> Result<()> {
    for one_row in [false, true] {
        let mut s = Setup::new(true).await?;
        let flow = flow("flow", Value::Null, vec![login(), pause(), uses()])?;
        let run = s.engine(&flow)?.run("flow", "1", json!({})).await?;
        let mut change = Commit::default();
        let mut steps = vec![];
        for row in s.store.scan("workflow.steps", "", None, 100).await? {
            let mut step = row.value;
            if step["key"] == "login" {
                step["output"] =
                    json!({"user":"service-account","access_token":TOKEN,"echo":"got [REDACTED]"});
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
        let shown = serde_json::to_string(&engine.get(&run.id).await?)?;
        assert!(!shown.contains(TOKEN), "{shown}");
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
    old["output"] = json!({"user":"[REDACTED]","access_token":"[REDACTED]","echo":"x"});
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
async fn a_loop_goes_on_with_the_real_items_after_each_restart() -> Result<()> {
    let s = Setup::new(true).await?;
    let items = json!({"items":"{{steps.login.output.sessions}}"});
    let mut flow = flow(
        "flow",
        Value::Null,
        vec![login(), core("each", "loop", items)],
    )?;
    let token = json!({"token":"{{steps.each.output.item.token}}"});
    for step in [pause(), step("item", "send", token)] {
        flow.definition.steps.push(serde_json::from_value(step)?);
    }
    for (from, port, to) in [("each", "each", "ask"), ("ask", "next", "item")] {
        let edge = json!({"id":format!("{from}-{to}"),"from":from,"port":port,"to":to});
        flow.definition.edges.push(serde_json::from_value(edge)?);
    }
    let mut run = s.engine(&flow)?.run("flow", "1", json!({})).await?;
    for token in [TOKEN, "tok-of-another-session-1"] {
        s.assert_hidden(&run).await?;
        run = approve(&s.engine(&flow)?, &run).await?;
        assert_eq!(s.sent(), [json!({"token":token})], "{run:?}");
    }
    assert_eq!(run.status, Status::Succeeded, "{run:?}");
    s.assert_hidden(&run).await?;
    assert_eq!(s.sealed().await?, 0);
    Ok(())
}
#[tokio::test]
async fn a_long_loop_on_one_server_has_the_real_values() -> Result<()> {
    const ITEMS: usize = 40;
    for sealed in [true, false] {
        let s = Setup::new(sealed).await?;
        let items = json!({"items":"{{trigger.payload.items}}"});
        let steps = vec![login(), core("each", "loop", items)];
        let mut flow = flow("flow", Value::Null, steps)?;
        let sent = json!({"token":"{{steps.login.output.access_token}}",
            "reason":"{{steps.ask.output.reason}}","note":"{{trigger.payload.note}}"});
        for step in [pause(), step("item", "send", sent)] {
            flow.definition.steps.push(serde_json::from_value(step)?);
        }
        for (from, port, to) in [("each", "each", "ask"), ("ask", "next", "item")] {
            let edge = json!({"id":format!("{from}-{to}"),"from":from,"port":port,"to":to});
            flow.definition.edges.push(serde_json::from_value(edge)?);
        }
        let engine = s.engine(&flow)?;
        let payload = json!({"items":vec![1; ITEMS],"note":format!("for {PASSWORD}")});
        let mut run = engine.run("flow", "1", payload).await?;
        for item in 0..ITEMS {
            let wait = run.waiting.as_ref();
            let wait = &wait.with_context(|| format!("{run:?}"))?.waitpoint_id;
            let reason = format!("{item} {PASSWORD}");
            let answer = json!({"approved":true,"reason":reason});
            engine.resume(&run.id, wait, answer).await?;
            run = engine.drive(&run.id).await?;
            let sent = json!({"token":TOKEN,"reason":reason,"note":format!("for {PASSWORD}")});
            assert_eq!(s.sent(), [sent], "{item}");
        }
        assert_eq!(run.status, Status::Succeeded, "{run:?}");
        s.assert_hidden(&run).await?;
    }
    Ok(())
}
#[tokio::test]
async fn a_payload_with_a_secret_of_a_later_step_stays_for_a_restart() -> Result<()> {
    let s = Setup::new(true).await?;
    let sent = json!({"note":"{{trigger.payload.note}}"});
    let steps = vec![login(), pause(), step("send", "send", sent)];
    let flow = flow("flow", Value::Null, steps)?;
    let payload = json!({"note":PASSWORD});
    let run = s.engine(&flow)?.run("flow", "1", payload.clone()).await?;
    s.assert_hidden(&run).await?;
    let run = approve(&s.engine(&flow)?, &run).await?;
    assert_eq!(run.status, Status::Succeeded, "{run:?}");
    assert_eq!(s.sent(), [payload]);
    Ok(())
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
    let run = engine.run("flow", "webhook/1", json!({"password":KEY}));
    assert_eq!(run.await?.status, Status::Failed);
    assert_eq!(s.sent()[0]["headers"]["x-key"], real()["echo"]);
    let log = log.text();
    assert!(log.contains("401 for"), "{log}");
    for secret in [PASSWORD, TOKEN, KEY] {
        assert!(!log.contains(secret), "{log}");
    }
    Ok(())
}

fn variables(flow: &mut Workflow, list: Value) -> Result<()> {
    flow.definition.variables = serde_json::from_value(list)?;
    Ok(())
}
#[tokio::test]
async fn a_step_sends_a_secret_variable_in_a_header() -> Result<()> {
    let s = Setup::new(true).await?;
    let vault = s.vault.as_ref().context("vault")?;
    let own = vault.create(Some("flow"), None, None, KEY).await?.reference;
    let other = vault.create(Some("other"), None, None, KEY).await?;
    let headers = json!({"x-key":"{{variables.key}}"});
    let mut flow = flow(
        "flow",
        Value::Null,
        vec![
            step("one", "send", json!({"headers":headers})),
            pause(),
            step("two", "send", json!({"headers":headers,"fail":true})),
        ],
    )?;
    let secret = |value: &str| json!([{"key":"key","type":"SECRET","value":value}]);
    variables(&mut flow, secret(&own))?;
    // The sender can know the secret as well.
    let payload = json!({"password":"another","note":format!("key {KEY}")});
    let engine = s.engine(&flow)?;
    let first = engine.run("flow", "1", payload.clone()).await?;
    assert_eq!(first.status, Status::Waiting, "{first:?}");
    assert_eq!(first.trigger["note"], "key [redacted:secret]");
    assert_eq!(engine.fire("flow", "1", payload).await?.id, first.id);
    s.assert_hidden(&first).await?;
    let run = approve(&s.engine(&flow)?, &first).await?;
    let sent = s.sent();
    assert_eq!(sent.len(), 2);
    assert!(sent.iter().all(|input| input["headers"]["x-key"] == KEY));
    let error = run.error.as_deref().context("error")?;
    assert!(
        error.ends_with("failed: 401 for \"[redacted:secret]\""),
        "{error}"
    );
    s.assert_hidden(&run).await?;

    // The entry of another workflow stays closed.
    variables(&mut flow, secret(&other.reference))?;
    let run = s.engine(&flow)?.run("flow", "2", json!({})).await?;
    assert_eq!(run.status, Status::Failed);
    let error = run.error.context("error")?;
    let expected = "Secret variable \"key\" could not be resolved: ";
    assert!(error.starts_with(expected), "{error}");
    assert!(s.sent().is_empty());

    // A secret in the place of its reference must not get into a definition.
    variables(&mut flow, secret(KEY))?;
    let error = s.engine(&flow).err().context("loaded")?.to_string();
    let reason = "Variable \"key\" is a SECRET, but its value is not a secret reference";
    assert!(error.ends_with(reason) && !error.contains(KEY), "{error}");
    Ok(())
}

#[tokio::test]
async fn a_condition_after_the_trigger_reads_a_secret_variable() -> Result<()> {
    let s = Setup::new(true).await?;
    let vault = s.vault.as_ref().context("vault")?;
    let own = vault.create(Some("flow"), None, None, KEY).await?.reference;
    let done = core("done", "assert", json!({"value":"yes"}));
    let mut flow = flow("flow", Value::Null, vec![done])?;
    flow.definition.edges[0].condition = Some("{{variables.key}}".into());
    for (value, status) in [
        (json!(own), StepStatus::Succeeded),
        (Value::Null, StepStatus::Skipped),
    ] {
        variables(
            &mut flow,
            json!([{"key":"key","type":"SECRET","value":value}]),
        )?;
        let delivery = format!("{status:?}");
        let run = s.engine(&flow)?.run("flow", &delivery, json!({})).await?;
        assert_eq!(run.steps[0].status, status, "{run:?}");
    }
    // The history shows why nothing happened.
    let missing = json!([{"key":"key","type":"SECRET","value":"secret://v1:none"}]);
    variables(&mut flow, missing)?;
    let run = s.engine(&flow)?.run("flow", "gone", json!({})).await?;
    assert_eq!(run.status, Status::Failed);
    let error = run.error.context("error")?;
    assert!(error.contains("could not be resolved"), "{error}");
    Ok(())
}

#[tokio::test]
async fn a_typed_variable_of_the_settings_is_checked_and_converted() -> Result<()> {
    let s = Setup::new(false).await?;
    let config = json!({"n":"{{variables.n}}","on":"{{variables.on}}","list":"{{variables.list}}"});
    let mut flow = flow("flow", Value::Null, vec![step("send", "send", config)])?;
    variables(
        &mut flow,
        json!([{"key":"n","type":"NUMBER","value":"5"},{"key":"on","type":"BOOLEAN","value":"true"},
            {"key":"list","type":"JSON","value":"[1]"}]),
    )?;
    s.engine(&flow)?.run("flow", "1", json!({})).await?;
    assert_eq!(s.sent(), [json!({"n":5,"on":true,"list":[1]})]);
    variables(&mut flow, json!([{"key":"n","type":"NUMBER","value":"x"}]))?;
    assert_eq!(
        s.engine(&flow).err().context("loaded")?.to_string(),
        "Variable \"n\" is a NUMBER, but its value \"x\" is not a number"
    );
    Ok(())
}

/// The sender waits in the same process, so it gets the answer as it is.
#[tokio::test]
async fn the_sender_of_a_webhook_gets_the_real_answer() -> Result<()> {
    let s = Setup::new(true).await?;
    let hook = json!({"id":"start","pieceName":CORE,"pieceVersion":"1","triggerName":"webhook",
        "config":{"scheme":"none","responseMode":"sync"}});
    let stop = core(
        "stop",
        "stop",
        json!({"responseType":"json","status":201,"body":{"token":"{{steps.login.output.access_token}}"}}),
    );
    let flow = flow("flow", hook, vec![login(), stop])?;
    let builder = Builder::new(s.store.clone())
        .secrets(Keys(s.vault.clone()))
        .action("test", "1", "login", Login)?
        .workflow(flow)?;
    let (engine, server) = support::serve(builder).await?;
    let address = engine.webhook_address("flow").await?.context("address")?;
    let answer = reqwest::Client::new().post(address).json(&json!({}));
    let answer = answer.send().await?;
    assert_eq!(answer.status(), 201);
    assert_eq!(answer.json::<Value>().await?, json!({"token":TOKEN}));
    let run = until("the run", async || Ok(engine.list(None, 1).await?.pop())).await?;
    let run = ended(&engine, &run.id).await?;
    let body = &run.response.as_ref().context("response")?.body;
    assert_eq!(*body, json!({"token":"[redacted:token]"}));
    s.assert_hidden(&run).await?;
    server.stop().await
}
