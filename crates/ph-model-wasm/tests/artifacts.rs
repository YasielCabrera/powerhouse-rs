//! These tests consume real cdylib artifacts built separately for wasm32.
use crate::both_ways::both_ways;
use ph_model::{DomainError, Model, ModelError, Registry, Value, json};
use ph_model_wasm::{WasmOptions, load, load_embedded};
use ph_reactor::{Action, Reactor};
use std::{env, fs, path::PathBuf};

fn target(name: &str) -> PathBuf {
    env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target"))
}

#[test]
#[ignore = "build ph-sprint-example for wasm32-unknown-unknown --release first"]
fn native_and_wasm_dispatch_are_interchangeable() {
    let wasm = fs::read(
        target("PH_GUEST_TARGET").join("wasm32-unknown-unknown/release/ph_sprint_example.wasm"),
    )
    .unwrap();
    let native = ph_sprint_example::model().unwrap();
    let model = load_embedded(&wasm).unwrap();
    assert_eq!(model.definition(), native.definition());
    let mut state = native.initial("global").clone();
    for (kind, input) in [
        ("RENAME_SPRINT", json!({"name":"✅".repeat(3000)})),
        ("ADD_TASK", json!({"id":"x","title":"Proof"})),
        ("ADD_TASK", json!({"id":"x","title":"Duplicate"})),
        ("COMPLETE_TASK", json!({"id":"x"})),
    ] {
        let action = json!({"type":kind,"scope":"global","input":input});
        let expected = native.reduce(&state, &action, &Value::Null);
        let next = model.reduce(&state, &action, &Value::Null);
        assert_eq!(next, expected);
        if let Ok(next) = next {
            state = next.state;
        }
    }
    assert_eq!(state["tasks"][0]["done"], true);
    let mut wrong = model.definition().clone();
    wrong["model"]["description"] = json!("Different");
    assert!(load(&wasm, wrong).is_err());
}

/// `ph-sprint-example` compares the native model with the one of TypeScript.
#[test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
fn a_guest_refuses_another_text_as_the_native_model() {
    let wasm = "wasm32-unknown-unknown/release/examples/options_model.wasm";
    let guest = load_embedded(&fs::read(target("PH_GUEST_TARGET").join(wasm)).unwrap()).unwrap();
    let native = ph_sprint_example::options::model().unwrap();
    assert_eq!(guest.definition(), native.definition());
    let state = native.initial("global");
    for (format, accepted) in [("v1.0", true), ("v1x0", false)] {
        let action = json!({"type":"AGREE","scope":"global","input":{"format":format}});
        let result = guest.reduce(state, &action, &Value::Null);
        assert_eq!(result, native.reduce(state, &action, &Value::Null));
        assert_eq!(result.is_ok(), accepted, "{format}");
    }
}

/// The name of the error is in the definition of the guest.
#[tokio::test]
#[ignore = "build the examples of ph-system-models for wasm32-unknown-unknown --release first"]
async fn a_refused_operation_has_the_name_of_its_error() -> anyhow::Result<()> {
    let guest = "wasm32-unknown-unknown/release/examples/reactor_group_model.wasm";
    let guest = load_embedded(&fs::read(target("PH_GUEST_TARGET").join(guest))?)?;
    let mut registry = Registry::new();
    registry.register_all([guest])?;
    let reactor = Reactor::memory(registry)?;
    let group = reactor.create("powerhouse/reactor-group", Default::default());
    let group = group.await?.document().await?.key();
    let action = Action::new("REMOVE_MEMBER", json!({"address":"0xAb"}));
    let job = reactor.execute(&group, vec![action]).await?;
    let outcomes = job.result.expect("a result").outcomes;
    assert_eq!(
        json!(outcomes.into_values().collect::<Vec<_>>()),
        json!([{
            "kind":"reducer-error", "code":"MEMBER_NOT_FOUND", "name":"MemberNotFound",
            "message":"Address is not a member: 0xAb"
        }])
    );
    Ok(())
}

/// A replay of many actions gives the same operations as one call for each,
/// also with a reducer that keeps values outside of the state.
#[tokio::test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
async fn a_batch_gives_the_operations_of_single_calls() -> anyhow::Result<()> {
    // Enough for each action, but not for some of them together.
    let [model, ..] = statics(WasmOptions {
        fuel: 80_000_000,
        ..Default::default()
    });
    assert!(model.takes_batch("global", "LOOK"));
    let inner = model.clone();
    let single = Model::new(
        model.definition().clone(),
        model.version(),
        move |state, action, context| inner.reduce(state, action, context),
    )?
    .without_context();
    let look = |note: &str, turns: u32| json!({"note":note, "turns":turns});
    let mut actions: Vec<_> = (0..500)
        .map(|n| match n % 50 {
            10 => Action::new("LOOK", look("refuse", 0)),
            20 => Action::new("LOOK", json!({"note":7})),
            30 => Action::new("SET_NAME", json!({"name":format!("name {n}")})),
            _ => Action::new("LOOK", look(&format!("ß{n}"), 100)),
        })
        .collect();
    for at in [140, 340] {
        let undo = Action::new("RETRACT", json!({"target":actions[at - 5].id}));
        actions.insert(at, undo);
    }
    let mut results = vec![];
    for model in [&model, &single] {
        let mut registry = Registry::new();
        registry.register(model.clone())?;
        let reactor = Reactor::memory(registry)?;
        let key = reactor.create("lab/statics", Default::default()).await?;
        let key = key.document().await?.key();
        let job = reactor.submit(&key, actions.clone()).await?;
        job.written().await?.ensure_success()?;
        let replayed = reactor.replay(&key).await?;
        let rows = replayed.rows.iter().skip(2);
        let rows = rows.map(|row| (row.index, row.hash.clone(), row.error.clone()));
        let state = replayed.document.state["global"].clone();
        results.push((rows.collect::<Vec<_>>(), state));
    }
    let (batch, alone) = (&results[0], &results[1]);
    assert_eq!(batch.0.len(), alone.0.len());
    for (batch, alone) in batch.0.iter().zip(&alone.0) {
        assert_eq!(batch, alone);
    }
    assert_eq!(batch.1, alone.1);
    let (rows, state) = &results[0];
    assert_eq!(rows.iter().filter(|row| row.2.is_some()).count(), 20);
    // Each call was the first one of its instance.
    assert_eq!(state["calls"], json!([1, 1, 1, 0]));

    // An action that needs too much ends the batch, and fails alone.
    let action = |turns| json!({"type":"LOOK","scope":"global","input":look("a", turns)});
    let states = json!({"global":model.initial("global")});
    let much = action(100_000_000);
    let easy = vec![action(1); 20];
    assert_eq!(model.reduce_batch(&states, &easy).len(), 20);
    let actions = [action(1), much.clone(), action(1)];
    assert_eq!(model.reduce_batch(&states, &actions).len(), 1);
    let answers = model.reduce_batch(&states, &actions[1..]);
    let alone = model.reduce(&states["global"], &much, &Value::Null);
    let error = alone.unwrap_err();
    assert!(matches!(&error, ModelError::Host(m) if m.contains("callSeconds")));
    assert_eq!(answers, [Err(error)]);
    Ok(())
}

/// The models of `statics.rs` in `ph-sprint-example`.
fn statics(options: WasmOptions) -> [Model; 4] {
    let wasm = "wasm32-unknown-unknown/release/examples/statics_model.wasm";
    let wasm = fs::read(target("PH_GUEST_TARGET").join(wasm)).unwrap();
    options.load_all(&wasm).unwrap().try_into().unwrap()
}

fn grow(name: &str, value: Value) -> Value {
    let mut data = json!({"texts":[], "numbers":[], "parts":[], "codes":[], "links":[], "dates":[],
            "lists":[], "maps":[], "shapes":0, "wide":0, "tail":"", "drop":0});
    data[name] = value;
    json!({"type":"GROW", "scope":"global", "input":data})
}

/// A limit counts for the whole state of a call. A batch does not send it, and
/// refuses the same actions.
#[test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
fn a_batch_has_the_limits_of_single_calls() {
    let whole = WasmOptions::default();
    let bytes = WasmOptions {
        max_frame_bytes: 128 * 1024,
        ..whole.clone()
    };
    let memory = WasmOptions {
        fuel: 100 * whole.fuel,
        max_memory_bytes: 10 << 20,
        ..whole
    };
    let part = json!({"id":"a","on":true});
    let cases = [
        (&bytes, grow("texts", json!(["t".repeat(20_000)]))),
        (
            &bytes,
            grow("numbers", json!(vec![1.234_567_89e-300; 1000])),
        ),
        (&memory, grow("numbers", json!(vec![0; 5000]))),
        (&memory, grow("parts", json!(vec![part; 400]))),
    ];
    let cases = cases.map(|(options, input)| (options, vec![input; 100]));
    // And all of these in any order, with values that go away.
    let kinds = [
        grow("texts", json!(["t".repeat(900), "\"\n"])),
        grow("numbers", json!(vec![5e-324; 40])),
        grow("parts", json!(vec![json!({"id":"b","on":false}); 20])),
        grow("codes", json!(vec!["CODE_249"; 3])),
        grow("links", json!(vec!["https://a.b/c"; 20])),
        grow("shapes", json!(3)),
        grow("dates", json!(vec!["2026-01-01T00:00:00.000Z"; 20])),
        grow("lists", json!(vec![vec![1, 2]; 20])),
        grow("maps", json!(vec![json!({"":{"":{"a":null}}}); 20])),
        grow("wide", json!(4)),
        grow("tail", json!("/more")),
        grow("drop", json!(2)),
    ];
    let few = WasmOptions {
        max_frame_bytes: 48 * 1024,
        ..bytes.clone()
    };
    let mixed = [(&few, 1, 3), (&memory, 4, 150)].map(|(options, seed, times)| {
        let mut seed = seed;
        let actions = (0..400).map(|_| {
            seed = seed * 48271 % 0x7fff_ffff_usize;
            let mut action = kinds[seed % kinds.len()].clone();
            for value in action["input"].as_object_mut().unwrap().values_mut() {
                if let Value::Array(items) = value {
                    *items = (0..times).flat_map(|_| items.clone()).collect();
                }
            }
            action
        });
        (options, actions.collect())
    });
    std::thread::scope(|threads| {
        for (options, actions) in cases.into_iter().chain(mixed) {
            threads.spawn(move || {
                let [model, ..] = statics(options.clone());
                let (rows, batches) = both_ways(&model, &actions);
                assert!(matches!(rows.last(), Some(Err(ModelError::Host(_)))));
                assert!(batches[0] > 1);
            });
        }
    });
}

/// The message of a single call is too long before the reducer can refuse the
/// action.
#[test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
fn a_refused_action_of_a_batch_has_the_limits_of_a_single_call() {
    let [model, ..] = statics(WasmOptions {
        max_frame_bytes: 64 * 1024,
        ..Default::default()
    });
    let refuse = |size| {
        let note = "refuse".to_owned() + &"e".repeat(size);
        json!({"type":"LOOK", "scope":"global", "input":{"note":note, "turns":1}})
    };
    let text = grow("texts", json!(["t".repeat(15_000)]));
    let actions = [&text, &text, &refuse(24_000), &text, &refuse(24_000)].map(Value::clone);
    let (rows, _) = both_ways(&model, &actions);
    assert!(matches!(rows[2], Err(ModelError::Domain(_))));
    assert!(matches!(rows[4], Err(ModelError::Host(_))));
}

/// The guest refuses the state that a reducer made, with the error of a single
/// call.
#[test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
fn a_batch_refuses_the_states_of_single_calls() {
    let [model, ..] = statics(WasmOptions::default());
    let look =
        |note: &str| json!({"type":"LOOK", "scope":"global", "input":{"note":note, "turns":1}});
    let (rows, batches) = both_ways(&model, &["a", "b", "wrong", "c"].map(look));
    assert_eq!(rows.len(), 3);
    assert!(matches!(&rows[2], Err(ModelError::Host(error)) if error.contains("expected Code")));
    assert_eq!(batches[0], 2);
}

/// The host keeps only some of the answers.
#[test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
fn a_batch_ends_after_some_bytes() {
    let [model, ..] = statics(WasmOptions {
        fuel: 10_000_000_000,
        max_memory_bytes: 256 * 1024 * 1024,
        ..Default::default()
    });
    let actions = vec![grow("texts", json!(["t".repeat(700_000)])); 20];
    let answers = model.reduce_batch(&json!({"global":model.initial("global")}), &actions);
    assert_eq!(answers.len(), 6);
    assert!(answers.iter().all(Result::is_ok));
}

/// The package refuses a text of one member of a union, and the reducer writes
/// it into another member.
#[test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
fn a_batch_checks_the_scalars_of_the_package_as_single_calls() {
    let [_, model, ..] = statics(WasmOptions::default());
    let set = |value: &str| json!({"type":"SET_ITEM", "scope":"global", "input":{"value":value}});
    let mut actions = ["one", "two", "wrong", "three"].map(set).to_vec();
    let (rows, batches) = both_ways(&model, &actions);
    assert_eq!(rows, vec![Ok(vec![]); 4]);
    assert_eq!(batches, [4]);
    // No other member takes this one.
    let mark = json!({"type":"ADD_MARK", "scope":"global", "input":{"value":"wrong"}});
    actions.insert(3, mark);
    let (rows, batches) = both_ways(&model, &actions);
    assert_eq!(rows.len(), 4);
    let refused = "Wasm: invalid global reducer output: global.marks[0].value: expected Mark";
    assert_eq!(rows[3], Err(ModelError::Host(refused.into())));
    assert_eq!(batches, [5]);
}

/// A union with a scalar of the package takes the next member that fits. The
/// hash is the one of `js/model.test.mjs`, where TypeScript has this model too.
#[tokio::test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
async fn a_union_takes_a_value_that_the_package_refuses_for_one_member() -> anyhow::Result<()> {
    let [_, guest, ..] = statics(WasmOptions::default());
    let native = ph_sprint_example::statics::marks()?;
    for model in [native, guest] {
        let state = |value: Value| json!({"item":{"value":value}, "marks":[]});
        model.validate("global", &state(json!("wrong")))?;
        for refused in [
            state(json!(7)),
            json!({"item":{"value":"wrong"}, "marks":[{"value":"wrong"}]}),
        ] {
            let error = model.validate("global", &refused).unwrap_err();
            assert!(matches!(error, ModelError::Invalid(_)), "{error}");
        }
        let mut registry = Registry::new();
        registry.register(model)?;
        let reactor = Reactor::memory(registry)?;
        let key = reactor.create("lab/marks", Default::default()).await?;
        let key = key.document().await?.key();
        let set = |value| Action::new("SET_ITEM", json!({"value":value}));
        let job = reactor.submit(&key, vec![set("wrong"), set("right"), set("wrong")]);
        job.await?.written().await?.ensure_success()?;
        let replayed = reactor.replay(&key).await?;
        let hashes: Vec<_> = replayed.rows.iter().skip(2).map(|row| &*row.hash).collect();
        let [wrong, right] = [
            "/TGpN4BEtvpl9N9Ku1NKrMn+PF0=",
            "um92PnzvxH6oEYEkUAFJXcO2qlk=",
        ];
        assert_eq!(hashes, [wrong, right, wrong]);
    }
    Ok(())
}

/// A state of 1 MB takes an edit, also one of 300 KB with many small values, and a reducer without an end still ends.
#[test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
fn a_large_state_takes_an_edit_with_the_default_limits() {
    let part = json!({"id":"5f0c9d5e-3a41-4a7e-9d5a-1f6f1d2c3b4a", "on":true});
    let text = "A normal sentence that a person wrote in a field.";
    let [model, marks, ..] = statics(WasmOptions::default());
    let [native, native_marks, ..]: [Model; 4] = ph_sprint_example::statics::models()
        .unwrap()
        .try_into()
        .unwrap();
    let of = |bytes: usize, name: &str, one: Value| {
        let mut state = model.initial("global").clone();
        state["data"][name] = vec![one.clone(); bytes / (one.to_string().len() + 1)].into();
        state
    };
    let state = |name: &str, one: Value| of(1_000_000, name, one);
    let maps = of(300_000, "maps", json!({"a":{"b":[1, 2]}}));
    let numbers = state("numbers", json!(0.25));
    let more = grow("parts", json!([part]));
    let mark = json!({"type":"ADD_MARK", "scope":"global", "input":{"value":"right"}});
    let all_marks = json!({
        "item":{"value":"wrong"}, "marks":vec![json!({"value":text}); 1_000_000 / 65]
    });
    let cases = [
        (&model, &native, state("parts", part.clone()), &more),
        (&model, &native, state("texts", json!(text)), &more),
        (&model, &native, numbers.clone(), &more),
        (&model, &native, maps, &more),
        (&model, &native, of(300_000, "texts", json!("a")), &more),
        (&marks, &native_marks, all_marks, &mark),
    ];
    std::thread::scope(|threads| {
        for (guest, native, state, action) in cases {
            threads.spawn(move || {
                let next = guest.reduce(&state, action, &Value::Null).unwrap();
                let expected = native.reduce(&state, action, &Value::Null).unwrap();
                assert!(next == expected, "another state");
            });
        }
        threads.spawn(|| {
            let look = json!({"note":"a", "turns":u32::MAX});
            let look = json!({"type":"LOOK", "scope":"global", "input":look});
            let error = model.reduce(&numbers, &look, &Value::Null).unwrap_err();
            assert!(matches!(&error, ModelError::Host(text) if text.contains("callSeconds")));
        });
    });
}

/// The text of a change has three times as many levels as the state, and the host
/// reads at most 127 of them.
#[test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
fn a_deep_state_takes_an_edit_at_each_level() {
    let [.., guest] = statics(WasmOptions::default());
    let native = ph_sprint_example::statics::tree().unwrap();
    let plant = |levels| json!({"type":"PLANT", "scope":"global", "input":{"levels":levels}});
    let accepts = |model: &Model, levels: &u32| {
        let first = model.initial("global");
        model.reduce(first, &plant(*levels), &Value::Null).is_ok()
    };
    // The check of the schema has a limit of its own.
    let most = (1..60)
        .rev()
        .find(|levels| accepts(&native, levels))
        .unwrap();
    assert!(most > 40 && accepts(&guest, &most) && !accepts(&guest, &(most + 1)));
    for levels in [25, most] {
        let rename = |level| {
            let input = json!({"level":level, "name":format!("level {level}")});
            json!({"type":"RENAME", "scope":"global", "input":input})
        };
        let mut actions = vec![plant(levels)];
        actions.extend((0..=levels + 1).map(rename));
        actions.extend([levels, 0, levels, 1].map(rename));
        let (expected, _) = both_ways(&native, &actions);
        let (rows, batches) = both_ways(&guest, &actions);
        assert!(rows == expected && rows.len() == actions.len());
        assert!(batches[0] > 9, "{batches:?}");

        let mut states = [
            native.initial("global").clone(),
            guest.initial("global").clone(),
        ];
        for action in &actions {
            for (model, state) in [&native, &guest].into_iter().zip(&mut states) {
                if let Ok(next) = model.reduce(state, action, &Value::Null) {
                    *state = next.state;
                }
            }
            assert_eq!(states[0], states[1]);
        }
    }
}

/// Random values in two scopes give the same texts, also `null` beside a
/// missing value, `-0.0`, large integers and deep lists.
#[test]
#[ignore = "build the examples of ph-sprint-example for wasm32-unknown-unknown --release first"]
fn a_batch_gives_the_states_of_single_calls() {
    let [.., model, _] = statics(WasmOptions::default());
    let mut seed = 7_u64;
    let mut random = move |limit: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % limit as u64) as usize
    };
    let deep = (0..60).fold(json!(0), |value, n| match n % 2 {
        0 => json!([value]),
        _ => json!({"a":value}),
    });
    let values = [
        json!(null),
        json!(-0.0),
        json!(0.0),
        json!(0),
        json!(u64::MAX),
        json!(i64::MIN),
        json!(5e-324),
        json!({}),
        json!({"a":null}),
        json!({"a":"ß".repeat(200),"b":[1, 2]}),
        json!({"a":"ß".repeat(199),"b":[2, 1],"c":-0.0}),
        json!({"\"":"\u{0}✅"}),
        deep,
    ];
    let mut actions = vec![];
    for n in 0..300 {
        let items: Vec<_> = (0..random(4)).map(|_| &values[random(13)]).collect();
        let to = [json!(null), json!(random(20))];
        let (scope, kind) = [("global", "REPLACE"), ("local", "REPLACE_LOCAL")][random(2)];
        let input = json!({
            "at":random(4 + n / 30), "remove":random(3), "to":to[random(2)], "items":items
        });
        actions.push(json!({"type":kind, "scope":scope, "input":input}));
    }
    let (rows, batches) = both_ways(&model, &actions);
    assert_eq!(rows.len(), actions.len());
    let refused = rows.iter().filter(|row| row.is_err()).count();
    assert!((10..150).contains(&refused), "{refused}");
    assert!(batches.len() < 20, "{batches:?}");
}

/// Numbers whose decimal text a careless parser rounds two times.
fn decimals() -> Vec<f64> {
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut numbers = vec![0.999_999_999_999_999_9, 1.400_000_000_000_000_1];
    while numbers.len() < 5_002 {
        numbers.push((next() >> 11) as f64 / 9_007_199_254_740_992. * 1_000.);
    }
    while numbers.len() < 10_002 {
        // Of any size, but small enough for their sum.
        let number = f64::from_bits(next());
        if number.abs() < 1e300 {
            numbers.push(number);
        }
    }
    numbers
}

/// The guest gets no feature of another crate, as in `ph-rs build`.
#[test]
#[ignore = "builds a guest for wasm32-unknown-unknown"]
fn a_guest_calculates_decimals_as_the_native_model() {
    let folder = target("PH_GUEST_TARGET");
    let built = std::process::Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["build", "--quiet", "--locked", "-p", "ph-sprint-example"])
        .args(["--example", "decimals_model", "--no-default-features"])
        .args(["--features", "ph-model/guest", "--release"])
        .args(["--target", "wasm32-unknown-unknown", "--target-dir"])
        .arg(&folder)
        .status()
        .unwrap();
    assert!(built.success());
    let wasm = folder.join("wasm32-unknown-unknown/release/examples/decimals_model.wasm");
    let guest = load_embedded(&fs::read(wasm).unwrap()).unwrap();
    let native = ph_sprint_example::decimals::model().unwrap();
    let mut state = native.initial("global").clone();
    let mut inputs: Vec<_> = decimals().chunks(500).map(<[f64]>::to_vec).collect();
    let random = inputs.len();
    inputs.extend((0..50).map(|_| vec![0.1]));
    for (step, values) in inputs.into_iter().enumerate() {
        if step == random {
            state = native.initial("global").clone();
        }
        let action = json!({"type":"ADD","scope":"global","input":{"values":values}});
        let expected = native.reduce(&state, &action, &Value::Null).unwrap();
        let next = guest.reduce(&state, &action, &Value::Null).unwrap();
        // Not the complete states, because a difference would print them.
        assert!(next == expected, "step {step}");
        state = next.state;
    }
}

#[test]
#[ignore = "build the ledger guest and its materialized definition first"]
fn runs_the_existing_ledger_guest_and_approved_definition() {
    let target = target("PH_LEDGER_TARGET");
    let ledger = fs::read(target.join("wasm32-unknown-unknown/release/ledger.wasm")).unwrap();
    let definition =
        serde_json::from_slice(&fs::read(target.join("ledger.definition.json")).unwrap()).unwrap();
    let mut malformed: Value =
        serde_json::from_slice(&fs::read(target.join("ledger.definition.json")).unwrap()).unwrap();
    malformed["specifications"][0]["modules"][0]["operations"][0]["input"]["fields"][0]["type"]["name"] =
        json!("Boolean");
    assert!(
        matches!(load(&ledger,malformed),Err(ModelError::Host(message)) if message.contains("signature"))
    );
    let model = load(&ledger, definition).unwrap();
    let add =
        json!({"type":"ADD_ENTRY","scope":"global","input":{"id":"a","label":"Work","points":42}});
    let next = model
        .reduce(model.initial("global"), &add, &Value::Null)
        .unwrap();
    assert_eq!(next.state["total"], 42);
    assert_eq!(
        model.reduce(&next.state, &add, &Value::Null).unwrap_err(),
        ModelError::Domain(DomainError::new("REDUCER_ERROR", "duplicate entry id"))
    );
}

#[test]
#[ignore = "build the board_model Wasm example first"]
fn a_versioned_guest_validates_nested_types_dispatches_and_upgrades() {
    let bytes = fs::read(
        target("PH_GUEST_TARGET").join("wasm32-unknown-unknown/release/examples/board_model.wasm"),
    )
    .unwrap();
    let mut registry = ph_model::Registry::new();
    registry
        .register_all(ph_model_wasm::load_all(&bytes).unwrap())
        .unwrap();
    let old = registry.get("lab/board", 1).unwrap();
    let new = registry.get("lab/board", 2).unwrap();
    assert_eq!(old.definition(), new.definition());
    let state = json!({"global":{"title":"Preserve"},"local":{},"document":{"version":1}});
    let next = registry.migrate(old.id(), 1, 2, &state).unwrap();
    assert_eq!(
        next["global"],
        json!({"title":"Preserve","items":[],"budget":0.0,"history":[]})
    );
    assert_eq!(next["local"], json!({"selected":null,"filters":[]}));
    let mut action = json!({"id":"op-1","type":"ADD_ITEM","scope":"global","input":{"item":{
        "id":"x","title":" ","status":"PLANNED","dueAt":null
    }}});
    assert!(matches!(
        new.reduce(&next["global"], &action, &Value::Null),
        Err(ModelError::Invalid(_))
    ));
    assert!(matches!(
        new.validate_input("global", "ADD_ITEM", &action["input"]),
        Err(ModelError::Invalid(_))
    ));
    action["input"]["item"]["title"] = json!("Work");
    new.validate_input("global", "ADD_ITEM", &action["input"])
        .unwrap();
    action["input"]["item"]
        .as_object_mut()
        .unwrap()
        .remove("status");
    let transition = new.reduce(&next["global"], &action, &Value::Null).unwrap();
    assert_eq!(transition.state["items"][0]["status"], "PLANNED");
    assert_eq!(
        transition.state["history"],
        json!([{"__typename":"ItemAdded","source":"op-1","item":"x"}])
    );
    let mut invalid = transition.state.clone();
    invalid["items"][0]["title"] = json!(" ");
    assert!(!new.accepts_scalar("ItemTitle", &json!(" ")).unwrap());
    assert!(matches!(
        new.validate("global", &invalid),
        Err(ModelError::Invalid(_))
    ));
    assert_eq!(
        transition.dispatches,
        vec![
            json!({"type":"CREATE_CHILD_DOCUMENT","input":{"id":"x","documentType":"lab/sprint"}})
        ]
    );
    let select = json!({"type":"SELECT_ITEM","scope":"local","input":{"id":"x"}});
    let local = new.reduce(&next["local"], &select, &Value::Null).unwrap();
    assert_eq!(local.state["selected"], "x");
}
