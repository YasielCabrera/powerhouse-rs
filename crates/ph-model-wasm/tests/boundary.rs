use ph_model::{
    DomainError, Empty, ModelBuilder, ModelError, ModelType, Representation, Scalar, Value, json,
};
use ph_model_wasm::{WasmOptions, load_embedded};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

fn fixture(response: &Value, run: &str, output: &str) -> Vec<u8> {
    let data = serde_json::to_vec(response).unwrap();
    let encoded = data
        .iter()
        .map(|b| format!("\\{b:02x}"))
        .collect::<String>();
    wat::parse_str(format!(
        r#"(module
        (memory (export "memory") 1)
        (data (i32.const 4096) "{encoded}")
        (func (export "prepare") (param i32) (result i32) i32.const 0)
        (func (export "run") (result i32) {run} i32.const {len})
        (func (export "output") (result i32) {output}))"#,
        len = data.len()
    ))
    .unwrap()
}

#[test]
fn rejects_imports_and_missing_abi() {
    let imported = wat::parse_str(r#"(module (import "host" "get" (func)))"#).unwrap();
    assert!(matches!(load_embedded(&imported),Err(ModelError::Host(m)) if m.contains("import")));
    for bad in [
        wat::parse_str("(module)").unwrap(),
        vec![0, 1, 2],
        fixture(&json!({"value":{"abi":4}}), "", "i32.const 4096"),
    ] {
        assert!(matches!(load_embedded(&bad), Err(ModelError::Host(_))));
    }
}

#[test]
fn bounds_fuel_memory_module_and_output() {
    let limits = WasmOptions {
        fuel: 5000,
        max_memory_bytes: 65536,
        max_frame_bytes: 512,
        ..Default::default()
    };
    let cases = [
        (
            fixture(&json!({}), "(loop br 0)", "i32.const 4096"),
            "node.modelLimits.callSeconds is 5000 WebAssembly instructions",
        ),
        (
            fixture(&json!({}), "i32.const 1 memory.grow drop", "i32.const 4096"),
            "node.modelLimits.workerMemoryMb",
        ),
        (
            fixture(&json!({}), "", "i32.const -1"),
            "invalid output buffer",
        ),
        (
            fixture(&json!({"value":"x".repeat(513)}), "", "i32.const 4096"),
            "node.modelLimits.maxMessageBytes is 512",
        ),
    ];
    for (bad, expected) in cases {
        let error = limits.load_embedded(&bad).err().unwrap();
        assert!(
            matches!(&error, ModelError::Host(text) if text.contains(expected)),
            "{expected}: {error}"
        );
    }
    let tiny = WasmOptions {
        max_module_bytes: 1,
        ..Default::default()
    };
    assert!(
        matches!(tiny.load_embedded(&[0;2]),Err(ModelError::Host(m)) if m.contains("module size"))
    );
}

#[test]
fn guest_protocol_and_validation_are_shared_by_both_hosts() {
    let models = [ph_sprint_example::model().unwrap()];
    let call = |request: Value| {
        let bytes = ph_model::wasm::exchange(Ok(&models), &serde_json::to_vec(&request).unwrap());
        serde_json::from_slice::<Value>(&bytes).unwrap()
    };
    let description = call(json!({"method":"describe"}));
    let guest = fixture(&description, "", "i32.const 4096");
    assert_eq!(
        description["value"]["models"][0]["definition"],
        *models[0].definition()
    );
    // A description alone cannot satisfy the executable state validator.
    assert!(
        matches!(load_embedded(&guest),Err(ModelError::Host(message)) if message.contains("invalid state response"))
    );
    let state = models[0].initial("global");
    assert_eq!(
        call(json!({"method":"validateState","scope":"global","state":state})),
        json!({"value":true})
    );
    let action = json!({"type":"COMPLETE_TASK","scope":"global","input":{"id":"missing"}});
    let packet = call(json!({"method":"reduce","state":state,"action":action}));
    assert_eq!(
        packet["error"],
        json!({"kind":"domain","code":"MISSING_TASK","message":"MissingTask"})
    );
    assert_eq!(
        models[0].reduce(state, &action, &Value::Null).unwrap_err(),
        ModelError::Domain(DomainError::new("MISSING_TASK", "MissingTask"))
    );
    let malformed_state =
        call(json!({"method":"validateState","scope":"global","state":{"name":1}}));
    assert_eq!(malformed_state["error"]["kind"], "invalid");
    let invalid = call(json!({"method":"reduce","index":7,"state":{},"action":{}}));
    assert_eq!(invalid["error"]["kind"], "invalid");
}

/// The states go to the guest once, and then only what an action changes.
#[test]
fn a_chain_sends_the_states_once() {
    let models = [ph_sprint_example::model().unwrap()];
    let tasks: Vec<_> = (0..500)
        .map(|n| json!({"id":n.to_string(),"title":"a title","done":false}))
        .collect();
    let first = json!({"name":"Sprint","goal":"","tasks":tasks});
    let mut chain = ph_model::wasm::Chain::default();
    let mut sent = 0;
    let mut ask = |request: Value| {
        let request = request.to_string();
        let answer = chain.exchange(Ok(&models), request.as_bytes());
        sent += request.len() + answer.len();
        serde_json::from_slice::<Value>(&answer).unwrap()
    };
    let wrong = json!({"method":"states","states":{"global":{"name":1}}});
    assert_eq!(ask(wrong), json!({"value":true}));
    assert_eq!(ask(json!({"method":"check"}))["error"]["kind"], "invalid");
    let states = json!({"method":"states","states":{"global":first}});
    assert_eq!(ask(states), json!({"value":true}));
    let mut state = first.clone();
    for n in 0..600 {
        let action = json!({"type":"COMPLETE_TASK","scope":"global","input":{"id":n.to_string()}});
        let answer = ask(json!({"method":"reduce","action":action}));
        match models[0].reduce(&state, &action, &Value::Null) {
            Ok(next) => {
                let change = &answer["value"]["change"];
                let own = serde_json::from_value::<ph_model::Change>(change.clone()).unwrap();
                own.apply(&mut state).unwrap();
                assert_eq!(state, next.state);
                let apply = json!({"method":"apply","scope":"global","change":change});
                assert_eq!(ask(apply), json!({"value":true}));
            }
            Err(_) => assert_eq!(answer["error"]["code"], "MISSING_TASK"),
        }
    }
    assert_eq!(state["tasks"][499]["done"], true);
    let size = first.to_string().len();
    assert!(sent < size * 2 + 600 * 500, "{sent}");
}

/// The code of a package runs in a chain as often as in a single call, and
/// never in the instance that keeps the states.
#[test]
fn a_chain_checks_the_scalars_of_the_package_for_each_action() {
    #[derive(Default, Serialize, Deserialize, ModelType)]
    struct Marks {
        #[ph(scalar = "Mark")]
        mark: String,
    }
    #[derive(Serialize, Deserialize, ModelType)]
    struct SetMark {
        mark: String,
    }
    static CHECKS: AtomicUsize = AtomicUsize::new(0);
    let model = ModelBuilder::new("lab/marks", "Marks", 1, Marks::default())
        .scalar(Scalar::new("Mark", Representation::String, |value| {
            CHECKS.fetch_add(1, SeqCst);
            value != "wrong"
        }))
        .global::<SetMark>("marks", "setMark", |state, input, _| {
            state.mark = input.mark;
            Ok(())
        })
        .build();
    let models = [model.unwrap()];
    let mut chain = ph_model::wasm::Chain::default();
    let mut ask = |request: Value| {
        CHECKS.store(0, SeqCst);
        let answer = chain.exchange(Ok(&models), request.to_string().as_bytes());
        let answer: Value = serde_json::from_slice(&answer).unwrap();
        (answer, CHECKS.load(SeqCst))
    };
    let mut state = json!({"mark":"first"});
    let done = |checks| (json!({"value":true}), checks);
    let states = json!({"method":"states","states":{"global":state}});
    assert_eq!(ask(states.clone()), done(0));
    // `reduce` checks them, and here the states go away.
    assert_eq!(ask(json!({"method":"check"})), done(0));
    assert_eq!(ask(states), done(0));
    for mark in ["second", "wrong"] {
        let action = json!({"type":"SET_MARK","scope":"global","input":{"mark":mark}});
        let (answer, checks) = ask(json!({"method":"reduce","action":action}));
        let request = json!({"method":"reduce","state":state,"action":action});
        CHECKS.store(0, SeqCst);
        let alone = ph_model::wasm::exchange(Ok(&models), request.to_string().as_bytes());
        let alone: Value = serde_json::from_slice(&alone).unwrap();
        assert_eq!(checks, CHECKS.load(SeqCst));
        assert_eq!(checks, 2);
        assert_eq!(answer["error"], alone["error"]);
        assert_eq!(answer["error"].is_null(), mark == "second");
        if mark == "second" {
            let change = &answer["value"]["change"];
            let apply = json!({"method":"apply","scope":"global","change":change});
            assert_eq!(ask(apply), done(0));
            state = alone["value"]["state"].clone();
        }
    }
}

#[derive(Serialize, Deserialize, ModelType)]
struct Steps {
    built: u8,
    global: u8,
    memory: u8,
    pages: u8,
}

/// A guest that counts in its memory how often it built its models, and in a
/// global and its memory how often it reduced. `warm` is its first function.
fn counter(warm: &str) -> (Vec<u8>, Value) {
    let first = Steps {
        built: 0,
        global: 0,
        memory: 0,
        pages: 0,
    };
    let model = ModelBuilder::new("test/steps", "Steps", 1, first)
        .global::<Empty>("Counting", "step", |_, _, _| Ok(()))
        .build()
        .unwrap();
    let request = br#"{"method":"describe"}"#;
    let description = ph_model::wasm::exchange(Ok(&[model]), request);
    let answer = br#"{"value":{"state":{"built":0,"global":0,"memory":0,"pages":0}}}"#;
    let digit = |name: &str| {
        let text = std::str::from_utf8(answer).unwrap();
        1024 + text.find(name).unwrap() + name.len() + 2
    };
    let data = |bytes: &[u8]| -> String { bytes.iter().map(|b| format!("\\{b:02x}")).collect() };
    let write = |name: &str, value: &str| {
        let place = digit(name);
        format!("(i32.store8 (i32.const {place}) (i32.add (i32.const 48) {value}))")
    };
    let wasm = wat::parse_str(format!(
        r#"(module
        (memory (export "memory") 3)
        (global $calls (mut i32) (i32.const 0))
        (global $answer (mut i32) (i32.const 0))
        (data (i32.const 1024) "{answer}")
        (data (i32.const 2048) "{{\"value\":true}}")
        (data (i32.const 4096) "{description}")
        (func $build
          (local $i i32)
          (i32.store (i32.const 0) (i32.add (i32.load (i32.const 0)) (i32.const 1)))
          (loop (br_if 0 (i32.lt_u (local.tee $i (i32.add (local.get $i) (i32.const 1)))
            (i32.const 10000))))
          (i32.store8 (i32.mul (memory.grow (i32.const 1)) (i32.const 65536)) (i32.const 7)))
        {warm}
        (func (export "prepare") (param i32) (result i32) (i32.const 131072))
        (func (export "output") (result i32) (global.get $answer))
        (func (export "run") (result i32)
          (if (i32.eqz (i32.load (i32.const 0))) (then (call $build)))
          (if (i32.eq (i32.load8_u (i32.const 131074)) (i32.const 109)) (then
            (global.set $answer (i32.const 4096))
            (return (i32.const {described}))))
          (if (i32.eq (i32.load8_u (i32.const 131074)) (i32.const 105)) (then
            (global.set $answer (i32.const 2048))
            (return (i32.const 14))))
          (global.set $calls (i32.add (global.get $calls) (i32.const 1)))
          (i32.store (i32.const 8) (i32.add (i32.load (i32.const 8)) (i32.const 1)))
          {built} {calls} {memory} {pages}
          (global.set $answer (i32.const 1024))
          (i32.const {answered})))"#,
        answer = data(answer),
        description = data(&description),
        described = description.len(),
        answered = answer.len(),
        built = write("built", "(i32.load (i32.const 0))"),
        calls = write("global", "(global.get $calls)"),
        memory = write("memory", "(i32.load (i32.const 8))"),
        pages = write("pages", "(memory.size)"),
    ))
    .unwrap();
    let state = json!({"built":1,"global":1,"memory":1,"pages":4});
    (wasm, state)
}

#[test]
fn each_call_starts_with_the_models_of_one_build() {
    let step = json!({"type":"STEP","scope":"global","input":{}});
    let run = |wasm: &[u8], fuel| -> ph_model::Result<Vec<Value>> {
        let options = WasmOptions {
            fuel,
            ..Default::default()
        };
        let model = options.load_embedded(wasm)?;
        let mut states = vec![];
        for _ in 0..100 {
            let first = model.initial("global");
            states.push(model.reduce(first, &step, &Value::Null)?.state);
        }
        Ok(states)
    };
    let (warm, state) = counter(r#"(func (export "warm") (call $build))"#);
    let states = run(&warm, WasmOptions::default().fuel).unwrap();
    assert!(states.iter().all(|own| *own == state), "{states:?}");
    // A guest of an earlier SDK has the same results, with a build in each call.
    let (early, _) = counter("");
    assert_eq!(run(&early, WasmOptions::default().fuel).unwrap(), states);
    let early_model = load_embedded(&early).unwrap();
    assert!(!early_model.takes_batch("global", "STEP"));

    // A wrong `chain` changes no result. `$answer` is the place of the output.
    for chain in [
        "(i32.const -1)",
        "(global.set $answer (i32.const -8)) (i32.const 14)",
        "(global.set $answer (i32.const 2048)) (i32.const 14)",
        "(global.set $answer (i32.const 1024)) (i32.const 64)",
        "(i32.const 0)",
        "(loop (br 0)) (unreachable)",
        "(loop (drop (memory.grow (i32.const 1))) (br 0)) (unreachable)",
        "(unreachable)",
    ] {
        let warm = format!(
            r#"(func (export "warm") (call $build)) (func (export "chain") (result i32) {chain})"#
        );
        let (wrong, _) = counter(&warm);
        let model = load_embedded(&wrong).unwrap();
        assert!(model.takes_batch("global", "STEP"));
        let first = model.initial("global");
        let answers = model.reduce_batch(&json!({"global":first}), &vec![step.clone(); 3]);
        assert!(answers.len() < 2, "{chain}");
        for answer in answers {
            let mut own = first.clone();
            model.apply(&mut own, &mut false, &step, answer).unwrap();
            assert_eq!(own, state, "{chain}");
        }
        assert_eq!(run(&wrong, WasmOptions::default().fuel).unwrap(), states);
    }

    // Another export can have the name too.
    for other in [
        r#"(func (export "warm") (result i32) unreachable)"#,
        r#"(func (export "warm") (param i32) unreachable)"#,
        r#"(global (export "warm") i32 (i32.const 0))"#,
    ] {
        let (other, _) = counter(other);
        assert_eq!(run(&other, WasmOptions::default().fuel).unwrap(), states);
    }

    // The least that each of them needs.
    let least = |wasm: &[u8]| {
        let (mut low, mut high) = (0, 1_000_000);
        while high - low > 1 {
            let middle = (low + high) / 2;
            match run(wasm, middle).is_ok() {
                true => high = middle,
                false => low = middle,
            }
        }
        high
    };
    let build = least(&warm);
    assert!(least(&early) > build, "a call has no build");
    // A build that stops with an error is an error of the package.
    let (broken, _) = counter(r#"(func (export "warm") unreachable)"#);
    assert!(
        matches!(run(&broken, 1_000_000), Err(ModelError::Host(m)) if m.contains("unreachable"))
    );
}
