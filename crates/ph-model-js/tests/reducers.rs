//! Reducers that throw, return values outside JSON or never return. The rows
//! in `interop/reducer-cases.json` come from a real TypeScript Reactor.
use ph_model::{Model, ModelError, Value, json};
use ph_model_js::{Crashed, NodeOptions, Recheck};
use std::{
    fs,
    io::Write,
    path::Path,
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

const FIXTURE: &str = "../../interop/reducers.ts";

fn send(model: &Model, state: &Value, kind: &str, input: Value) -> ph_model::Result<Value> {
    let action = json!({"id":"op","scope":"global","type":kind,"input":input});
    Ok(model.reduce(state, &action, &Value::Null)?.state)
}

fn bump(model: &Model) -> ph_model::Result<Value> {
    let state = send(model, model.initial("global"), "BUMP", json!({}))?;
    assert_eq!(state["count"], 1);
    Ok(state)
}

/// `v8` is false on engines with their own words for a failed property write.
fn matches_typescript(model: &Model, v8: bool) {
    let cases: Value =
        serde_json::from_str(include_str!("../../../interop/reducer-cases.json")).unwrap();
    let rows = cases["rows"].as_array().unwrap();
    assert!(rows.len() > 20);
    let mut state = model.initial("global").clone();
    for row in rows {
        let name = &row["name"];
        let expected = &row["expect"];
        let kind = row["type"].as_str().unwrap();
        let error = match send(model, &state, kind, row["input"].clone()) {
            Ok(next) => {
                state = next;
                None
            }
            Err(ModelError::Domain(e)) => {
                assert!(kind != "REMOVE_NOTE" || e.code == "REDUCER_ERROR", "{e:?}");
                Some(e.message)
            }
            Err(ModelError::Invalid(message)) => Some(message),
            Err(error) => panic!("{name}: {error}"),
        };
        // Replay stores no error for an empty message.
        let error = error.filter(|text| !text.is_empty());
        if v8 || row["engineText"] != true {
            assert_eq!(json!(error), expected["error"], "{name}");
        } else {
            assert!(error.is_some(), "{name}");
        }
        assert_eq!(state, expected["state"], "{name}");
        let hash = ph_wire::state_hash(&state).unwrap();
        assert_eq!(hash, expected["hash"], "{name}");
    }
    let error = send(model, &state, "OVERFLOW", json!({})).unwrap_err();
    assert!(
        matches!(error, ModelError::Host(ref m) if m.contains("BigInt")),
        "{error}"
    );
    bump(model).unwrap();
}

#[test]
fn node_stores_the_rows_of_typescript() {
    let model = ph_model_js::load(FIXTURE, "Reducers").unwrap().remove(0);
    matches_typescript(&model, true);
}

/// Reduce all actions in batches. Returns the number of messages, and the state
/// and the error after each action.
fn in_batches(
    model: &Model,
    state: &Value,
    actions: &[Value],
) -> (usize, Vec<(Value, Option<ModelError>)>) {
    let mut states = json!({"auth":{},"document":{},"global":state,"local":{}});
    let (mut calls, mut results) = (0, vec![]);
    while results.len() < actions.len() {
        let rest = &actions[results.len()..];
        let answers = model.reduce_batch(&states, rest);
        assert!((1..=rest.len()).contains(&answers.len()));
        calls += 1;
        for (action, answer) in rest.iter().zip(answers) {
            let state = &mut states["global"];
            let error = model.apply(state, &mut false, action, answer).err();
            results.push((state.clone(), error));
        }
    }
    (calls, results)
}
fn action(kind: &str, input: Value) -> Value {
    json!({"id":"op","scope":"global","type":kind,"input":input})
}

#[test]
fn a_batch_stores_the_rows_of_typescript() {
    let model = ph_model_js::load(FIXTURE, "Reducers").unwrap().remove(0);
    let cases = include_str!("../../../interop/reducer-cases.json");
    let cases: Value = serde_json::from_str(cases).unwrap();
    let rows = cases["rows"].as_array().unwrap();
    let make = |row: &Value| action(row["type"].as_str().unwrap(), row["input"].clone());
    let actions: Vec<_> = rows.iter().map(make).collect();
    let (_, results) = in_batches(&model, model.initial("global"), &actions);
    for (row, (state, error)) in rows.iter().zip(results) {
        let name = &row["name"];
        let error = error.map(|error| match error {
            ModelError::Domain(e) => e.message,
            ModelError::Invalid(message) => message,
            error => panic!("{name}: {error}"),
        });
        let error = error.filter(|text| !text.is_empty());
        assert_eq!(json!(error), row["expect"]["error"], "{name}");
        assert_eq!(state, row["expect"]["state"], "{name}");
        let hash = ph_wire::state_hash(&state).unwrap();
        assert_eq!(hash, row["expect"]["hash"], "{name}");
    }
}

#[test]
fn a_thousand_actions_need_a_few_messages() {
    let options = NodeOptions {
        batch: Duration::from_secs(60),
        timeout: Duration::from_secs(60),
        ..Default::default()
    };
    let model = options.load(FIXTURE, "Reducers").unwrap().remove(0);
    let actions = vec![action("BUMP", json!({})); 1000];
    let (calls, results) = in_batches(&model, model.initial("global"), &actions);
    assert_eq!(calls, 1);
    assert_eq!(results[999].0["count"], 1000);
    assert!(results.iter().all(|(_, error)| error.is_none()));
}

/// JavaScript writes some numbers in another way, and a single call changes all
/// of them in the state.
#[test]
fn a_batch_writes_numbers_as_single_calls_do() {
    let model = ph_model_js::load(FIXTURE, "Reducers").unwrap().remove(0);
    for text in [
        r#"{"count":1,"items":[],"site":null,"title":1.0}"#,
        r#"{"count":1.0,"items":[-0.0,9007199254740993],"site":null,"title":null}"#,
    ] {
        let state: Value = serde_json::from_str(text).unwrap();
        let (_, batch) = in_batches(&model, &state, &vec![action("BUMP", json!({})); 3]);
        let mut single = state;
        for (state, _) in batch {
            single = send(&model, &single, "BUMP", json!({})).unwrap();
            assert_eq!(state.to_string(), single.to_string());
        }
    }
}

/// The answers before the end of the process count. The action that ended it
/// has the error, and the ones after it work.
#[test]
fn a_batch_that_ends_the_process_keeps_its_answers() {
    let model = ph_model_js::load(FIXTURE, "Reducers").unwrap().remove(0);
    let actions = ["BUMP", "EXIT", "BUMP"].map(|kind| action(kind, json!({})));
    let (_, results) = in_batches(&model, model.initial("global"), &actions);
    let counts: Vec<_> = results.iter().map(|(state, _)| &state["count"]).collect();
    assert_eq!(counts, [1, 1, 2]);
    let errors: Vec<_> = results.into_iter().map(|(_, error)| error).collect();
    assert!(
        matches!(&errors[..], [None, Some(ModelError::Stopped(_)), None]),
        "{errors:?}"
    );
}

/// An operator can allow only small messages. Then each action goes alone.
#[test]
fn a_batch_that_is_too_large_has_no_answer() {
    let options = NodeOptions {
        max_frame_bytes: 64 * 1024,
        ..Default::default()
    };
    let model = options.load(FIXTURE, "Reducers").unwrap().remove(0);
    let states = json!({"global":model.initial("global"),"local":{}});
    let actions = vec![action("BUMP", json!({"text":"x".repeat(1000)})); 100];
    assert!(model.reduce_batch(&states, &actions).is_empty());
    assert!(!model.reduce_batch(&states, &actions[..10]).is_empty());
}

/// The fixture with another reducer for BUMP, and messages of at most 64 KiB.
fn small(folder: &Path, bump: &str) -> Model {
    let source = fs::read_to_string(FIXTURE).unwrap();
    let changed = source.replace("state.count += 1;", bump);
    assert_ne!(source, changed);
    fs::write(folder.join("reducers.ts"), changed).unwrap();
    let options = NodeOptions {
        max_frame_bytes: 64 * 1024,
        project_root: folder.to_owned(),
        ..Default::default()
    };
    options.load("./reducers.ts", "Reducers").unwrap().remove(0)
}

/// An answer has only the change, but its state has the limit of a single call.
#[test]
fn a_batch_refuses_the_states_that_a_single_call_refuses() {
    let folder = tempfile::tempdir_in(".").unwrap();
    let bump = "state.count += 1; state.title += 'é'.repeat(state.title!.length);";
    let model = small(folder.path(), bump);
    let mut state = model.initial("global").clone();
    state["title"] = json!("x".repeat(1000));
    let short = action("SET_TITLE", json!({"title":"short"}));
    let mut actions = vec![action("BUMP", json!({})); 8];
    actions.extend([short, action("BUMP", json!({}))]);
    let (_, results) = in_batches(&model, &state, &actions);
    let mut refused = 0;
    for (action, (batch, error)) in actions.iter().zip(results) {
        match model.reduce(&state, action, &Value::Null) {
            Ok(next) => {
                assert!(error.is_none(), "{error:?}");
                state = next.state;
            }
            Err(single) => {
                refused += 1;
                let error = error.unwrap().to_string();
                for text in [single.to_string(), error] {
                    assert!(text.contains("maxMessageBytes is 65536"), "{text}");
                }
            }
        }
        assert_eq!(batch, state);
    }
    assert_eq!(refused, 3);
}

/// Each changed element of a list names its place, so a small state can have a
/// change that is larger than the limit.
#[test]
fn a_batch_takes_a_change_that_is_larger_than_its_state() {
    let folder = tempfile::tempdir_in(".").unwrap();
    let bump = "state.count += 1; state.items = state.items.map((n) => (n as never as number) + 1) as never;";
    let model = small(folder.path(), bump);
    let mut state = model.initial("global").clone();
    state["items"] = json!(vec![1; 10_000]);
    let actions = vec![action("BUMP", json!({})); 8];
    let (_, results) = in_batches(&model, &state, &actions);
    for (action, (batch, error)) in actions.iter().zip(results) {
        assert!(error.is_none(), "{error:?}");
        state = model.reduce(&state, action, &Value::Null).unwrap().state;
        assert_eq!(batch, state);
    }
    assert_eq!(state["items"][9_999], 9);
}

/// The texts of errors stay in memory, too.
#[test]
fn a_batch_ends_after_long_errors() {
    let folder = tempfile::tempdir_in(".").unwrap();
    let model = small(folder.path(), "throw new Error('é'.repeat(10_000));");
    let states = json!({"global":model.initial("global"),"local":{}});
    let actions = vec![action("BUMP", json!({})); 8];
    let answers = model.reduce_batch(&states, &actions);
    assert!((1..=3).contains(&answers.len()), "{}", answers.len());
    let (_, results) = in_batches(&model, model.initial("global"), &actions);
    assert!(
        results
            .iter()
            .all(|(_, error)| matches!(error, Some(ModelError::Domain(_))))
    );
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);
impl Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
impl Log {
    /// The lines written since the last call.
    fn take(&self) -> Vec<String> {
        let bytes = std::mem::take(&mut *self.0.lock().unwrap());
        let text = String::from_utf8(bytes).unwrap();
        text.lines().map(str::to_owned).collect()
    }
    fn capture(&self) -> tracing::subscriber::DefaultGuard {
        let log = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || log.clone())
            .finish();
        tracing::subscriber::set_default(subscriber)
    }
}

/// The fixture in a project that also records the id of its Node process.
fn traced(directory: &Path, options: NodeOptions) -> Model {
    fs::copy(FIXTURE, directory.join("reducers.ts")).unwrap();
    fs::write(
        directory.join("main.mjs"),
        r#"import { writeFileSync } from "node:fs";
        writeFileSync("pid", String(process.pid));
        export { Reducers } from "./reducers.ts";"#,
    )
    .unwrap();
    let options = NodeOptions {
        project_root: directory.to_owned(),
        ..options
    };
    options.load("./main.mjs", "Reducers").unwrap().remove(0)
}

fn kill(directory: &Path) {
    let pid = fs::read_to_string(directory.join("pid")).unwrap();
    let status = Command::new("node")
        .args(["-e", "process.kill(+process.argv[1], 'SIGKILL')", &pid])
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn a_stopped_process_restarts_on_the_next_call() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let log = Log::default();
    let _guard = log.capture();
    let approved = Arc::new(AtomicBool::new(true));
    let check = approved.clone();
    let recheck = Recheck::new(move || match check.load(Ordering::Relaxed) {
        true => Ok(()),
        false => Err(ModelError::Invalid("artifact changed".into())),
    });
    let model = traced(
        dir.path(),
        NodeOptions {
            recheck: Some(recheck),
            ..Default::default()
        },
    );
    bump(&model).unwrap();
    assert_eq!(log.take(), Vec::<String>::new());

    kill(dir.path());
    bump(&model).unwrap();
    let lines = log.take();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("restarted the model host"), "{lines:?}");
    assert!(lines[0].contains("model=lab/reducers"), "{lines:?}");
    assert!(
        lines[0].contains("cause=Node RPC: worker exited"),
        "{lines:?}"
    );

    // An action that stops the process fails. It does not stop the model.
    let error = send(&model, model.initial("global"), "EXIT", json!({})).unwrap_err();
    assert!(matches!(error, ModelError::Stopped(_)), "{error}");
    bump(&model).unwrap();
    log.take();

    // Sources that are no longer approved never run.
    approved.store(false, Ordering::Relaxed);
    kill(dir.path());
    let error = bump(&model).unwrap_err();
    // Replay would store an `Invalid` error on the operation.
    assert!(matches!(error, ModelError::Restarting(_)), "{error:?}");
    let lines = log.take();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("could not restart"), "{lines:?}");
    assert!(lines[0].contains("artifact changed"), "{lines:?}");
}

#[test]
fn an_idle_process_ends_until_the_next_call() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let log = Log::default();
    let _guard = log.capture();
    let model = traced(
        dir.path(),
        NodeOptions {
            idle: Some(Duration::from_millis(300)),
            crashed: Some(Crashed::new(|_, _| panic!("an idle end is no crash"))),
            ..Default::default()
        },
    );
    let pid = || fs::read_to_string(dir.path().join("pid")).unwrap();
    let ended = |pid: &str| {
        let script = "try{process.kill(+process.argv[1],0)}catch{process.exit(3)}";
        let mut check = Command::new("node");
        let status = check.args(["-e", script, pid]).status().unwrap();
        status.code() == Some(3)
    };
    for _ in 0..2 {
        bump(&model).unwrap();
        let first = pid();
        let late = Instant::now() + Duration::from_secs(30);
        while !ended(&first) {
            assert!(Instant::now() < late, "the idle process did not end");
            std::thread::sleep(Duration::from_millis(50));
        }
        bump(&model).unwrap();
        assert_ne!(pid(), first);
        assert_eq!(model.unavailable(), None);
    }
    assert_eq!(log.take(), Vec::<String>::new());
}

#[test]
fn a_call_after_a_timeout_succeeds() {
    let dir = tempfile::tempdir_in(".").unwrap();
    let log = Log::default();
    let _guard = log.capture();
    let model = traced(
        dir.path(),
        NodeOptions {
            timeout: Duration::from_secs(4),
            ..Default::default()
        },
    );
    let error = send(&model, model.initial("global"), "SPIN", json!({})).unwrap_err();
    assert!(
        matches!(error, ModelError::TimedOut(ref m) if m.contains("timed out. The limit node.modelLimits.callSeconds is 4 seconds")),
        "{error}"
    );
    bump(&model).unwrap();
    let lines = log.take();
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(lines[0].contains("timed out"), "{lines:?}");
}

#[cfg(feature = "quickjs")]
mod quickjs {
    use super::*;
    use ph_model_js::QuickJsOptions;

    #[test]
    fn quickjs_stores_the_rows_of_typescript_and_recovers() {
        let dir = tempfile::tempdir_in(".").unwrap();
        let path = dir.path().join("bundle.js");
        let status = Command::new("node")
            .args(["bundle.mjs", FIXTURE, "Reducers"])
            .arg(&path)
            .status()
            .unwrap();
        assert!(status.success());
        let options = QuickJsOptions {
            timeout: Duration::from_secs(1),
            ..Default::default()
        };
        let model = options
            .load(&fs::read_to_string(path).unwrap())
            .unwrap()
            .remove(0);
        matches_typescript(&model, false);
        for (kind, retries, cause) in [
            ("SPIN", 1, "callSeconds is 1 seconds"),
            ("HOARD", 0, "workerMemoryMb is 64 MB"),
        ] {
            let error = send(&model, model.initial("global"), kind, json!({})).unwrap_err();
            assert!(error.to_string().contains(cause), "{kind}: {error:?}");
            assert_eq!(error.retries(3), retries, "{kind}: {error:?}");
            bump(&model).unwrap();
        }
    }
}
