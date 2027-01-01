//! The same actions in Node and in QuickJS. Both must give the same models,
//! states and errors.
#![cfg(feature = "quickjs")]
use ph_model::{Model, ModelError, Value, json};
use ph_model_js::{
    NodeOptions, QuickJsAnswer, QuickJsInstance, QuickJsModule, QuickJsOptions, bundle, load,
};
use ph_quickjs::{Budget, Failure, Limits, Session, system_random};
use std::{
    fs,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

fn here() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}
fn bundled(module: &str, export: &str) -> ph_model::Result<String> {
    bundle(here(), &here().join("../.."), module, export)
}

/// Both hosts with the only model of a file.
fn both(module: &str, export: &str) -> [Model; 2] {
    let mut node = load(module, export).unwrap();
    let mut quickjs = ph_model_js::load_bundle(&bundled(module, export).unwrap()).unwrap();
    assert_eq!((node.len(), quickjs.len()), (1, 1), "{module}");
    let models = [node.remove(0), quickjs.remove(0)];
    assert_eq!(models[0].definition(), models[1].definition(), "{module}");
    models
}

/// Gives the states. An action that both engines refuse changes nothing.
fn compare(models: &[Model; 2], scope: &str, actions: &[(&str, Value)]) -> Vec<Value> {
    let mut state = models[0].initial(scope).clone();
    let mut states = vec![];
    for (at, (kind, input)) in actions.iter().enumerate() {
        let action = json!({
            "id": format!("action-{at}"),
            "timestampUtcMs": "2023-11-14T22:13:20.123Z",
            "scope": scope,
            "type": kind,
            "input": input,
        });
        let [node, quickjs] = models.each_ref().map(|model| {
            let result = model
                .validate_input(scope, kind, input)
                .and_then(|()| model.reduce(&state, &action, &Value::Null));
            result.map(|reduction| reduction.state)
        });
        assert_eq!(node, quickjs, "{} {kind} {input}", models[0].id());
        if let Ok(next) = node {
            let hash = |state| ph_wire::state_hash(state).unwrap();
            assert_eq!(hash(&next), hash(&quickjs.unwrap()));
            state = next;
        }
        states.push(state.clone());
    }
    states
}

#[test]
fn the_models_of_interop_agree() {
    let add = |id: &str| ("ADD_TASK", json!({"id":id,"title":"Größe • 東京 🚀"}));
    let entry = |id: &str, points: Value| {
        let input = json!({"id":id,"label":"Café","points":points});
        ("ADD_ENTRY", input)
    };
    // The file, its export, the actions, and how many of them change the state.
    type Case = (
        &'static str,
        &'static str,
        Vec<(&'static str, Value)>,
        usize,
    );
    let cases: [Case; 7] = [
        (
            "../../interop/sprint.ts",
            "Sprint",
            vec![
                ("RENAME_SPRINT", json!({"name":"Release"})),
                add("a"),
                add("b"),
                add("a"),
                ("SET_GOAL", json!({"goal":"Ship"})),
                ("ADD_TASK", json!({"id":7})),
            ],
            4,
        ),
        (
            "../../interop/drive.ts",
            "labDrive",
            vec![
                ("RENAME_DRIVE", json!({"name":"Zoë\u{2028}\""})),
                ("RENAME_DRIVE", json!({})),
            ],
            1,
        ),
        (
            "../../interop/intake.ts",
            "Intake",
            vec![
                ("MARK", json!({})),
                ("MARK", json!({"n":null,"label":"x"})),
                (
                    "ADD_TASK",
                    json!({"id":"a","detail":{},"notes":[{},{"text":"t"}]}),
                ),
                ("ADD_TASK", json!({"id":"a"})),
                ("ADD_TASK", json!({"id":"b","detail":{"priority":"NONE"}})),
                ("CLEAR", json!({})),
            ],
            3,
        ),
        (
            "../../interop/form.ts",
            "Form",
            vec![
                ("FILL", json!({"tags":["one"],"window":{"days":1}})),
                ("FILL", json!({})),
                (
                    "FILL",
                    json!({"tags":[],"window":{"days":2},"priorities":null,"note":null}),
                ),
            ],
            2,
        ),
        (
            "../../interop/reference-ledger.ts",
            "ReferenceLedger",
            vec![
                ("SET_TITLE", json!({"title":"Points"})),
                entry("a", json!(2_147_483_647)),
                entry("b", json!(1)),
                entry("c", json!(1.5)),
                entry("d", json!(-3)),
                entry(" ", json!(1)),
                ("REMOVE_ENTRY", json!({"id":"a"})),
                ("REMOVE_ENTRY", json!({"id":"a"})),
            ],
            4,
        ),
        (
            "../../interop/defaults.ts",
            "Defaults",
            vec![
                ("PLAN", json!({"tags":["z","a"],"window":{"days":4}})),
                ("PLAN", json!({})),
            ],
            1,
        ),
        (
            "./tests/fixtures/scalar.ts",
            "ReferenceModel",
            vec![
                ("SET_REFERENCE", json!({"reference":"PH-12"})),
                ("SET_REFERENCE", json!({"reference":"12"})),
            ],
            1,
        ),
    ];
    for (module, export, actions, changes) in cases {
        let models = both(module, export);
        let mut states = compare(&models, "global", &actions);
        states.insert(0, models[0].initial("global").clone());
        let changed = states.windows(2).filter(|pair| pair[0] != pair[1]);
        assert_eq!(changed.count(), changes, "{module}: {states:?}");
        if export == "ReferenceModel" {
            for model in &models {
                let accepts = |text| model.accepts_scalar("Reference", &json!(text));
                assert!(accepts("PH-0").unwrap() && !accepts("nope").unwrap());
                let wrong = model.validate("global", &json!({"reference":"wrong"}));
                assert!(matches!(wrong, Err(ModelError::Invalid(_))));
            }
        }
    }
}

/// A union with a scalar of the package takes the next member that fits, as in
/// TypeScript. `ph-model-wasm/js/model.test.mjs` has the same hashes for the
/// model in TypeScript itself, and for the same one in Rust.
#[test]
fn a_union_takes_a_value_that_the_package_refuses_for_one_member() {
    let file = "./tests/fixtures/marks.ts";
    let state = |value: Value| json!({"item":{"value":value}, "marks":[]});
    let models = both(file, "Marks");
    for model in models.iter().chain(&both(file, "Plainly")) {
        model.validate("global", &state(json!("wrong"))).unwrap();
        model.validate("global", &state(json!("right"))).unwrap();
        for refused in [
            state(json!(7)),
            json!({"item":{"value":"wrong"}, "marks":[{"value":"wrong"}]}),
            json!({"item":{"value":"right"}, "marks":[{"value":"wrong"}]}),
        ] {
            let error = model.validate("global", &refused).unwrap_err();
            assert!(matches!(error, ModelError::Invalid(_)), "{error}");
        }
    }
    let set = |value: &str| ("SET_ITEM", json!({"value":value}));
    let states = compare(&models, "global", &["wrong", "right"].map(set));
    let hashes = states
        .iter()
        .map(|state| ph_wire::state_hash(state).unwrap());
    assert_eq!(
        hashes.collect::<Vec<_>>(),
        [
            "/TGpN4BEtvpl9N9Ku1NKrMn+PF0=",
            "um92PnzvxH6oEYEkUAFJXcO2qlk="
        ]
    );
}

/// QuickJS as a Worker has it: in a module of its own, which only counts work.
struct Counting(Arc<AtomicUsize>);
struct Counted(Option<Session>, Arc<AtomicUsize>);
impl QuickJsModule for Counting {
    fn instance(&self) -> Result<Box<dyn QuickJsInstance>, String> {
        Ok(Box::new(Counted(None, self.0.clone())))
    }
}
fn answer(result: Result<String, Failure>) -> Result<QuickJsAnswer, String> {
    let (status, text) = match result {
        Ok(text) => (0, text),
        Err(Failure::OutOfMemory) => (1, String::new()),
        Err(Failure::Interrupted) => (2, String::new()),
        Err(Failure::Broken(reason)) => (3, reason),
    };
    let text = text.into_bytes();
    Ok(QuickJsAnswer { status, text })
}
impl QuickJsInstance for Counted {
    fn start(
        &mut self,
        bundle: &[u8],
        work: u64,
        heap_bytes: usize,
        stack_bytes: usize,
    ) -> Result<QuickJsAnswer, String> {
        let limits = Limits {
            budget: Budget::Work(work),
            heap_bytes,
            stack_bytes,
        };
        let bundle = std::str::from_utf8(bundle).unwrap();
        answer(
            Session::start(bundle, limits, system_random).map(|(session, models)| {
                self.0 = Some(session);
                models
            }),
        )
    }
    fn call(&mut self, line: &[u8], time: f64, left: &mut f64) -> Result<QuickJsAnswer, String> {
        self.1.fetch_add(1, Ordering::Relaxed);
        let session = self.0.as_ref().ok_or("no bundle")?;
        answer(session.call_within(std::str::from_utf8(line).unwrap(), time, left))
    }
}

/// After a refusal, a value of a union has a question of its own. All of them
/// together take no longer than one call, also in an engine without a clock.
#[test]
fn all_questions_about_a_state_share_the_limit_of_one_call() {
    let file = "./tests/fixtures/slow.ts";
    let bundle = bundled(file, "SlowModel").unwrap();
    let timeout = Duration::from_millis(500);
    let node = NodeOptions {
        project_root: here().into(),
        timeout,
        ..Default::default()
    };
    let linked = QuickJsOptions {
        timeout,
        ..Default::default()
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let counting = QuickJsOptions {
        module: Some(Arc::new(Counting(calls.clone()))),
        ..linked.clone()
    };
    let check = |model: &Model, rounds: u32| {
        let validate = |rounds: u32| {
            let items = (0..40).map(|n| json!({"value":format!("wrong {rounds} {n}")}));
            model.validate("global", &json!({"items":items.collect::<Vec<_>>()}))
        };
        validate(1).unwrap();
        calls.store(0, Ordering::Relaxed);
        let started = Instant::now();
        let error = validate(rounds).unwrap_err();
        assert!(
            matches!(&error, ModelError::TimedOut(text) if text.contains("callSeconds is 0.5 seconds")),
            "{error}"
        );
        assert!(started.elapsed() < 5 * timeout, "{:?}", started.elapsed());
        // The next state has all of the time. On a slow computer, the process
        // of Node may need more than one attempt to start again.
        while let Err(error) = validate(1) {
            assert!(matches!(error, ModelError::Restarting(_)), "{error}");
            assert!(started.elapsed() < Duration::from_secs(60), "{error}");
            std::thread::sleep(Duration::from_millis(100));
        }
    };
    check(&node.load(file, "SlowModel").unwrap()[0], 100_000_000);
    check(&linked.load(&bundle).unwrap()[0], 4_000_000);
    let model = &counting.load(&bundle).unwrap()[0];
    check(model, 2_000_000);
    let calls = calls.load(Ordering::Relaxed);
    assert!(calls < 12 + 41, "{calls}");
}

const HEADER: &str = r#"
import crypto, { createHash, hash } from "node:crypto";
import { defineDocumentModel, materialize, ph } from "document-model";
const model = defineDocumentModel({
  id: "test/bytes", name: "Bytes", version: 1, description: "Bytes",
  extension: "bytes", author: { name: "Powerhouse Rust Lab" },
  scopes: {
    global: {
      schema: ph.object("BytesState", { fields: { seen: ph.list(ph.String(), { required: true }) } }),
      initialValue: { seen: [] },
    },
    local: { schema: null, initialValue: {} },
  },
});
const text = ph.input({ fields: { text: ph.String({ required: true }) } });
const operations = model.module("operations", {
  operations: ({ global }) => ({
    write: global({ input: text, reduce(state, { text }) { state.seen = (BODY)(text); } }),
  }),
});
export const Bytes = materialize(model.version({ modules: [operations] }));
"#;

/// A model whose reducer stores what `body` gives for the text of the action.
fn written(folder: &Path, body: &str) -> String {
    let path = folder.join("bytes.mjs");
    fs::write(&path, HEADER.replace("BODY", body)).unwrap();
    dunce::simplified(&path).to_str().unwrap().to_owned()
}

#[test]
fn the_replacements_for_node_give_the_same_bytes() {
    // Node resolves `document-model` from the folder of the file.
    let folder = tempfile::tempdir_in(here().join("tests")).unwrap();
    let path = written(
        folder.path(),
        r#"(text) => {
          const seen = [];
          const attempt = (run) => {
            try { seen.push(String(run())); }
            catch (error) { seen.push(`${error.name} ${error.code}`); }
          };
          for (const name of ["utf8", "UTF-8", "latin1", "binary", "ascii", "hex", "base64", "base64url", "utf16le", "ucs2", "none"]) {
            attempt(() => Buffer.from(text).toString(name));
            attempt(() => Buffer.from(text, name).toString("hex"));
            attempt(() => Buffer.byteLength(text, name));
            attempt(() => createHash("sha256").update(text, name).digest("base64"));
          }
          for (const name of ["sha1", "sha256", "SHA256", "sha384", "sha512"]) {
            attempt(() => createHash(name).update("a").update(Buffer.from(text)).digest("hex"));
            attempt(() => hash(name, text));
            attempt(() => createHash(name).update(new TextEncoder().encode(text)).digest().toString("hex"));
          }
          const bytes = Buffer.from(text);
          attempt(() => JSON.stringify(bytes));
          attempt(() => Buffer.concat([bytes, Buffer.alloc(2, "ab"), new Uint8Array([1, 2])]).toString("hex"));
          attempt(() => Buffer.concat([bytes, bytes], 5).toString("hex"));
          attempt(() => bytes.slice(1, -1).toString("hex"));
          attempt(() => bytes.subarray(-2).toString("hex"));
          attempt(() => bytes.toString("utf8", 1, 3));
          attempt(() => bytes.toString("utf8", -3, 100));
          attempt(() => Buffer.from("x", undefined).toString(undefined));
          attempt(() => bytes.equals(Buffer.from(text)));
          attempt(() => Buffer.compare(bytes, Buffer.from("b")));
          attempt(() => Buffer.from([1, 300, -1]).toString("hex"));
          attempt(() => Buffer.from(bytes.toJSON()).toString("hex"));
          for (const part of ["", "a", "€", "\u20ac8", bytes, new Uint8Array([0xc3, 0xb1]), 0x61, 0x161, "zz"])
            for (const from of [undefined, 0, 1, -2, -99, 99])
              for (const find of ["indexOf", "lastIndexOf", "includes"])
                attempt(() => bytes[find](part, from));
          attempt(() => bytes.indexOf("61", "hex"));
          attempt(() => bytes.includes("61", 0, "hex"));
          // An odd start gives other results in earlier versions of Node.
          attempt(() => Buffer.from("aba", "utf16le").indexOf("a", 2, "utf16le"));
          for (const args of [[], [1], [1, 3], [0, 4], ["hex"], ["latin1"], [2, "utf16le"], [1, 3, "latin1"], [9, 1]])
            attempt(() => { const all = Buffer.alloc(9); return all.write(text, ...args) + all.toString("hex"); });
          for (const args of [[], [1], [1, 3], ["latin1"], [2, "utf16le"], [1, 3, "utf8"]])
            attempt(() => Buffer.alloc(9).fill(text, ...args).toString("hex"));
          attempt(() => Buffer.alloc(4).fill("ff", "hex").toString("hex"));
          attempt(() => Buffer.alloc(4).fill("zz", "hex").toString("hex"));
          attempt(() => Buffer.alloc(4).fill(new Uint8Array([1, 2, 3])).toString("hex"));
          attempt(() => Buffer.alloc(4).fill(257).toString("hex"));
          attempt(() => { const all = Buffer.alloc(4); return bytes.copy(all, 1, 1) + all.toString("hex"); });
          attempt(() => { const one = createHash("sha256").update(text); const two = one.copy().update("b"); return one.digest("hex") + two.digest("hex"); });
          attempt(() => crypto.createHash("sha1").update(text).digest("hex"));
          attempt(() => Buffer.isBuffer(bytes) && !Buffer.isBuffer(new Uint8Array(1)));
          attempt(() => new TextDecoder().decode(new Uint8Array([0xef, 0xbb, 0xbf, 0x61, 0xff])));
          attempt(() => new TextDecoder("utf-8", { fatal: true }).decode(new Uint8Array([0x61, 0xff])));
          attempt(() => new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(new TextEncoder().encode(text)));
          attempt(() => new Date(1e12).toISOString());
          attempt(() => new Date(2020, 1, 2) instanceof Date);
          attempt(() => typeof Date());
          return seen;
        }"#,
    );
    let texts = [
        "",
        "a",
        "añ€🚀",
        "\u{feff}mark",
        "48656c6c6f",
        "48656g",
        "SGVsbG8=",
        "SGVs bG8_-w",
        "a=b",
    ];
    let actions = texts.map(|text| ("WRITE", json!({"text":text})));
    let states = compare(&both(&path, "Bytes"), "global", &actions);
    let seen = states.last().unwrap()["seen"].as_array().unwrap();
    assert!(seen.len() > 70, "{seen:?}");
}

#[test]
fn a_model_that_needs_node_is_refused() {
    let folder = tempfile::tempdir_in(here().join("tests")).unwrap();
    let refusal = |import: &str, body: &str| {
        let path = written(folder.path(), body);
        let source = fs::read_to_string(&path).unwrap();
        fs::write(&path, format!("{import}\n{source}")).unwrap();
        bundled(&path, "Bytes").map_err(|error| match error {
            ModelError::Unavailable(reason) => reason,
            other => panic!("{other:?}"),
        })
    };
    let import = r#"import { readFileSync } from "node:fs";"#;
    let reason = refusal(import, "(text) => [String(readFileSync(text))]").unwrap_err();
    assert!(reason.starts_with("These models need Node"), "{reason}");
    assert!(reason.contains("bytes.mjs uses node:fs"), "{reason}");
    let import = r#"import { createHmac } from "node:crypto";"#;
    let reason = refusal(import, "(text) => [typeof createHmac]").unwrap_err();
    assert!(reason.contains("bytes.mjs uses createHmac"), "{reason}");
    let import = r#"import * as all from "node:crypto";"#;
    let reason = refusal(import, "(text) => [typeof all.createHmac]").unwrap_err();
    assert!(reason.contains("bytes.mjs uses createHmac"), "{reason}");
    // Nothing of this module runs.
    let import = r#"import { readFileSync } from "node:fs";"#;
    refusal(import, "(text) => [text]").unwrap();
    let reason = bundled("./tests/none.ts", "Bytes").unwrap_err();
    assert!(reason.to_string().contains("none.ts"), "{reason}");
}

/// The bundler cannot see these. Node would do the same action, so the history
/// must not get an error of the reducer.
#[test]
fn a_function_that_is_missing_fails_the_job() {
    let folder = tempfile::tempdir_in(here().join("tests")).unwrap();
    for (body, what) in [
        ("() => [typeof crypto.createHmac]", "createHmac"),
        ("() => [createHash('md5').digest('hex')]", "the hash md5"),
        (
            "() => [String(Buffer.alloc(4).readUInt32BE(0))]",
            "readUInt32BE",
        ),
        (
            "() => { try { crypto.createHmac('sha256', 'a') } catch {} return []; }",
            "createHmac",
        ),
    ] {
        let path = written(folder.path(), body);
        let source = bundled(&path, "Bytes").unwrap();
        let model = ph_model_js::load_bundle(&source).unwrap().remove(0);
        let action = json!({"id":"1","scope":"global","type":"WRITE","input":{"text":""}});
        let error = model.reduce(model.initial("global"), &action, &Value::Null);
        match error {
            Err(ModelError::Host(reason)) => assert!(reason.contains(what), "{reason}"),
            other => panic!("{body}: {other:?}"),
        }
    }
}

#[test]
fn a_model_has_no_clock_of_its_own() {
    let folder = tempfile::tempdir_in(here().join("tests")).unwrap();
    let path = written(
        folder.path(),
        "() => [Date.now(), new Date().getTime() + performance.now(), typeof fetch, typeof process, typeof setTimeout].map(String)",
    );
    let source = bundled(&path, "Bytes").unwrap();
    let options = QuickJsOptions {
        timeout: Duration::from_secs(20),
        ..Default::default()
    };
    let model = options.load(&source).unwrap().remove(0);
    let reduce = |time: Option<&str>| {
        let mut action = json!({"id":"1","scope":"global","type":"WRITE","input":{"text":""}});
        if let Some(time) = time {
            action["timestampUtcMs"] = time.into();
        }
        let next = model.reduce(model.initial("global"), &action, &Value::Null);
        next.unwrap().state["seen"].clone()
    };
    let none = "undefined";
    let time = "1700000000123";
    assert_eq!(
        reduce(Some("2023-11-14T22:13:20.123Z")),
        json!([time, time, none, none, none])
    );
    let midnight = "1699920000000";
    assert_eq!(
        reduce(Some("2023-11-13T24:00:00Z")),
        json!([midnight, midnight, none, none, none])
    );
    assert_eq!(reduce(None), json!(["0", "0", none, none, none]));
    // The cases of models have the time as a number.
    assert_eq!(reduce(Some(time)), json!([time, time, none, none, none]));
}

#[test]
fn the_check_of_an_input_has_the_present_time() {
    let [node, quickjs] = both("./tests/fixtures/past.ts", "Past");
    let year = |year: u32| json!({"at":format!("{year}-01-01T00:00:00.000Z")});
    for model in [node, quickjs] {
        let check = |input| model.validate_input("global", "SET_TIME", &input);
        check(year(2020)).unwrap();
        check(year(9000)).unwrap_err();
    }
}
