//! A model on another computer gives the results of a local one, and one
//! message is enough for many actions.
use ph_model::{Model, ModelError, Result, Value, json, run::Run};
use ph_model_js::{NODE_BOOTSTRAP, REMOTE_HOST, Remote, RemoteChain, Replies, bind_remote};
use std::{
    io::{BufRead, BufReader, Write},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};

struct Process {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Process {
    fn new() -> Self {
        let mut child = Command::new("node")
            .args(["--experimental-import-meta-resolve", "--input-type=module"])
            .args(["--eval", NODE_BOOTSTRAP, &REMOTE_HOST.len().to_string()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        input.write_all(REMOTE_HOST.as_bytes()).unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            input,
            output,
        }
    }
    fn send(&mut self, line: &str) {
        self.input.write_all(line.as_bytes()).unwrap();
        self.input.write_all(b"\n").unwrap();
    }
    fn line(&mut self) -> String {
        let mut line = String::new();
        self.output.read_line(&mut line).unwrap();
        line
    }
}

/// The other side, which can lose the answers after the first ones.
struct Far {
    process: Mutex<Process>,
    messages: AtomicUsize,
    most: AtomicUsize,
    /// The most time for the checks of a message.
    timeout: Duration,
}
impl Remote for Far {
    fn answer(&self, chain: RemoteChain) -> Replies<'_> {
        self.messages.fetch_add(1, Relaxed);
        let mut process = self.process.lock().unwrap();
        let limit = "\"milliseconds\":60000,\"limit\":1000000,\"large\":\"large\"";
        let checks = self.timeout.as_millis();
        process.send(&format!(
            "{{\"id\":7,\"checks\":{checks},{limit},{}}}",
            chain.text
        ));
        let mut replies = vec![];
        loop {
            let line = process.line();
            let value: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(value["id"], 7);
            if value["end"] == true {
                break;
            }
            replies.push(line);
        }
        assert!(replies.len() == chain.steps || self.timeout < MINUTE);
        replies.truncate(self.most.load(Relaxed));
        Box::pin(async { Ok(replies) })
    }
    fn timeout(&self) -> Duration {
        self.timeout
    }
}
const MINUTE: Duration = Duration::from_secs(60);

fn far(path: &str, export: &str) -> (Arc<Far>, Vec<Model>) {
    far_within(MINUTE, path, export)
}
fn far_within(timeout: Duration, path: &str, export: &str) -> (Arc<Far>, Vec<Model>) {
    let mut process = Process::new();
    process.send(
        &json!({"id":1,"method":"open","specifier":path,"export":export,"args":[]}).to_string(),
    );
    let mut opened: Value = serde_json::from_str(&process.line()).unwrap();
    assert!(opened["error"].is_null(), "{opened}");
    let far = Arc::new(Far {
        process: process.into(),
        messages: AtomicUsize::new(0),
        most: AtomicUsize::new(usize::MAX),
        timeout,
    });
    let models = bind_remote(opened["value"].take(), far.clone()).unwrap();
    (far, models)
}
/// None of these futures waits.
fn now<T>(future: impl Future<Output = T>) -> T {
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    match std::pin::pin!(future).poll(&mut context) {
        std::task::Poll::Ready(value) => value,
        std::task::Poll::Pending => panic!("it waits"),
    }
}

/// A job, which keeps its state after an error. The answer has each state.
fn job(model: &Model, first: &Value, rows: &[(String, Value)]) -> Result<Vec<Value>> {
    let mut state = json!({"global":first,"local":{"n":1.0},"document":{"version":1}});
    let mut results = vec![];
    for (at, (kind, input)) in rows.iter().enumerate() {
        let id = format!("op-{at}");
        let action =
            json!({"id":id,"scope":"global","type":kind,"input":input,"timestampUtcMs":"0"});
        let context = json!({"state":state});
        let error = match model.reduce(&state["global"], &action, &context) {
            Ok(next) => {
                state["global"] = next.state;
                json!(next.dispatches)
            }
            Err(ModelError::Domain(error)) => json!(error.message),
            Err(ModelError::Invalid(error)) => json!(error),
            Err(error) => return Err(error),
        };
        results.push(json!({"state":state["global"],"error":error}));
    }
    Ok(results)
}

const FIXTURE: &str = "../../interop/reducers.ts";

#[test]
fn one_message_has_the_rows_of_typescript() {
    let cases: Value =
        serde_json::from_str(include_str!("../../../interop/reducer-cases.json")).unwrap();
    let rows = cases["rows"].as_array().unwrap();
    let actions: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row["type"].as_str().unwrap().to_owned(),
                row["input"].clone(),
            )
        })
        .collect();
    let (far, models) = far(FIXTURE, "Reducers");
    let model = &models[0];
    let first = model.initial("global").clone();
    let work = || job(model, &first, &actions);
    let results = now(Run::complete(work)).unwrap();
    assert_eq!(far.messages.load(Relaxed), 1);
    for (row, result) in rows.iter().zip(&results) {
        let name = &row["name"];
        assert_eq!(result["state"], row["expect"]["state"], "{name}");
        let hash = ph_wire::state_hash(&result["state"]).unwrap();
        assert_eq!(hash, row["expect"]["hash"], "{name}");
    }
    let local = ph_model_js::load(FIXTURE, "Reducers").unwrap().remove(0);
    assert_eq!(results, job(&local, &first, &actions).unwrap());

    // An answer that did not arrive is asked for again, from there on.
    far.messages.store(0, Relaxed);
    far.most.store(rows.len() / 3, Relaxed);
    assert_eq!(now(Run::complete(work)).unwrap(), results);
    assert_eq!(
        far.messages.load(Relaxed),
        rows.len().div_ceil(rows.len() / 3)
    );
    far.most.store(usize::MAX, Relaxed);

    // The failure of a host is no answer of the reducer.
    let failed = [("OVERFLOW".into(), json!({})), ("BUMP".into(), json!({}))];
    let error = now(Run::complete(|| job(model, &first, &failed))).unwrap_err();
    assert!(
        matches!(error, ModelError::Host(ref m) if m.contains("BigInt")),
        "{error}"
    );
}

/// Each changed element of a list names its place, so a small state can have a
/// change that is larger than the limit of a message.
#[test]
fn a_change_that_is_larger_than_its_state_arrives() {
    let folder = tempfile::tempdir_in(".").unwrap();
    let source = std::fs::read_to_string(FIXTURE).unwrap();
    let bump = "state.items = state.items.map((n) => (n as never as number) + 1) as never;";
    let source = source.replace("state.count += 1;", bump);
    let path = folder.path().join("reducers.ts");
    std::fs::write(&path, source).unwrap();
    let (far, models) = far(path.to_str().unwrap(), "Reducers");
    let mut first = models[0].initial("global").clone();
    first["items"] = json!(vec![1; 100_000]);
    let actions = vec![("BUMP".to_owned(), json!({})); 3];
    let results = now(Run::complete(|| job(&models[0], &first, &actions))).unwrap();
    assert_eq!(far.messages.load(Relaxed), 1);
    assert_eq!(results[2]["error"], json!([]));
    assert_eq!(results[2]["state"]["items"], json!(vec![4; 100_000]));
}

/// The work can take another way than with the placeholders of its first run.
#[test]
fn an_answer_to_another_call_is_not_used() {
    let (far, models) = far(FIXTURE, "Reducers");
    let model = &models[0];
    let bump = |state: &Value, id: &str| {
        let action =
            json!({"id":id,"scope":"global","type":"BUMP","input":{},"timestampUtcMs":"0"});
        Ok(model.reduce(state, &action, &Value::Null)?.state)
    };
    let first = model.initial("global");
    let work = || {
        let one = bump(first, "1")?;
        let two = match one["count"] == 1 {
            true => bump(&one, "real")?,
            false => bump(&one, "guess")?,
        };
        bump(&two, "3")
    };
    let state = now(Run::complete(work)).unwrap();
    assert_eq!(state["count"], 3);
    assert_eq!(far.messages.load(Relaxed), 2);
    assert!(work().is_err(), "nobody waits for the answers");
}

/// A peer chooses its states, and one can look like a state that waits.
#[test]
fn a_state_with_the_name_of_a_placeholder_is_only_a_state() {
    let (_, models) = far(FIXTURE, "Reducers");
    let model = &models[0];
    let action = json!({"id":"1","scope":"global","type":"BUMP","input":{},"timestampUtcMs":"0"});
    for step in [0, 1, 7, u64::MAX] {
        let mut forged = model.initial("global").clone();
        forged["\0step"] = json!(step);
        let work = || {
            let one = model.reduce(&forged, &action, &Value::Null)?.state;
            let two = model.reduce(&forged, &action, &Value::Null)?.state;
            let three = model.reduce(&one, &action, &Value::Null)?.state;
            Ok([one, two, three].map(|state| state["count"].clone()))
        };
        let counts = now(Run::complete(work)).unwrap();
        assert_eq!(counts, [1, 1, 2], "{step}");
    }
}

/// The other side stops when the checks took too long, and says how long each of
/// them took.
#[test]
fn all_questions_about_a_state_share_the_time_of_one_call() {
    let time = Duration::from_millis(300);
    let (far, models) = far_within(time, "./tests/fixtures/slow.ts", "SlowModel");
    let validate = |rounds: u32, count: u32| {
        let items = (0..count).map(|n| json!({"value":format!("wrong {rounds} {n}")}));
        let state = json!({"items":items.collect::<Vec<_>>()});
        far.messages.store(0, Relaxed);
        now(Run::complete(|| models[0].validate("global", &state)))
    };
    let error = validate(20_000_000, 200).unwrap_err();
    assert!(
        matches!(&error, ModelError::TimedOut(text) if text.contains("callSeconds is 0.3 seconds")),
        "{error}"
    );
    let messages = far.messages.load(Relaxed);
    assert!(messages <= 3, "{messages}");
    validate(1, 200).unwrap();
}
