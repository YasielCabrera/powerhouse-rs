//! The rows, states and errors of a real TypeScript Reactor. Record them again
//! with `node interop/drive-cases.mjs --record`.
use anyhow::{Context, Result};
use ph_drive::document_drive;
use ph_history::{Checkpoint, Creation, Evidence, History, Projection, Replay};
use ph_model::{Model, ModelError, Registry, Value, json};
use ph_signing::Identity;
use ph_wire::{AUTH, Action, GLOBAL, LOCAL, millis_iso, parse_millis};

#[test]
fn every_recorded_row_gives_the_typescript_state_and_error() -> anyhow::Result<()> {
    let cases: Value = serde_json::from_str(include_str!("../../../interop/drive-cases.json"))?;
    let cases = &cases["documentDrive"];
    let model = document_drive::model()?;
    let mut state = json!({"global":model.initial("global"),"local":model.initial("local")});
    state["global"]["name"] = cases["name"].clone();
    for row in cases["rows"].as_array().unwrap() {
        let scope = row["scope"].as_str().unwrap_or("global");
        let action = json!({"scope":scope,"type":row["type"],"input":row["input"]});
        let error = match model.reduce(&state[scope], &action, &Value::Null) {
            Ok(next) => {
                state[scope] = next.state;
                Value::Null
            }
            Err(ModelError::Domain(e)) => json!(e.message),
            Err(e @ ModelError::Invalid(_)) => json!(e.to_string()),
            Err(e) => return Err(e.into()),
        };
        let expect = &row["expect"];
        assert_eq!(error, expect["error"], "{}", row["name"]);
        assert_eq!(
            ph_wire::state_hash(&state[scope])?,
            expect["hash"].as_str().unwrap(),
            "{}: {:#} instead of {:#}",
            row["name"],
            state[scope],
            expect["state"]
        );
    }
    for scope in ["global", "local"] {
        assert_eq!(state[scope], cases[scope]);
    }
    let ids = |key: &str| serde_json::from_value::<Vec<String>>(cases["ids"][key].clone());
    let mut drive = model.initial("global").clone();
    for id in ids("added")? {
        let action = json!({"scope":"global","type":"ADD_FOLDER","input":{"id":id,"name":"n"}});
        drive = model.reduce(&drive, &action, &Value::Null)?.state;
    }
    let sorted: Vec<_> = drive["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["id"].clone())
        .collect();
    assert_eq!(json!(sorted), cases["ids"]["sorted"]);
    Ok(())
}

const ALICE: &str = "0x00000000000000000000000000000000000000aa";
const BOB: &str = "0x00000000000000000000000000000000000000bb";

/// The same model from a package. Its nodes stay in the state, so its replay
/// has no part in how the native one keeps them apart.
fn from_package() -> Result<Registry> {
    let native = document_drive::model()?;
    let definition = native.definition().clone();
    let model = Model::new(definition, 1, move |state, action, context| {
        native.reduce(state, action, context)
    })?;
    registry(model.with_raw_dispatch())
}
fn registry(model: Model) -> Result<Registry> {
    let mut registry = Registry::new();
    registry.register(model)?;
    Ok(registry)
}

struct Dice(u64);
impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) as usize % sides
    }
    fn pick<T: Clone>(&mut self, from: &[T]) -> T {
        from[self.roll(from.len())].clone()
    }
    fn action(&mut self, before: &Projection) -> Action {
        let ids = ["a", "B", "b", "c-1", "c_1", "d", "E", "\u{e9}", ""];
        let names = ["Same", "Same (copy) 1", "Other", " "];
        let mut id = || json!(self.pick(&ids));
        let (first, second, third) = (id(), id(), id());
        let parent = [Value::Null, third.clone(), second.clone()];
        let parent = self.pick(&parent);
        let name = self.pick(&names);
        let kinds = [
            "ADD_FILE",
            "ADD_FOLDER",
            "ADD_FILE",
            "ADD_FOLDER",
            "UPDATE_FILE",
            "UPDATE_NODE",
            "MOVE_NODE",
            "COPY_NODE",
            "DELETE_NODE",
            "SET_DRIVE_NAME",
            "SET_SHARING_TYPE",
            "SET_NAME",
            "RETRACT",
        ];
        let kind = self.pick(&kinds);
        let input = match kind {
            "ADD_FILE" => json!({"id":first,"name":name,"documentType":"t","parentFolder":parent}),
            "ADD_FOLDER" => {
                json!({"id":first,"name":name,"parentFolder":parent,"more":[1.0, 1e21]})
            }
            "UPDATE_FILE" => json!({"id":first,"name":name,"documentType":"u"}),
            "UPDATE_NODE" => json!({"id":first,"name":name,"parentFolder":parent}),
            "MOVE_NODE" => json!({"srcFolder":first,"targetParentFolder":parent}),
            "COPY_NODE" => json!({"srcId":first,"targetId":second,"targetParentFolder":parent}),
            "DELETE_NODE" => json!({"id":first}),
            "SET_SHARING_TYPE" => json!({"type":name}),
            "RETRACT" => {
                let rows = before.rows.iter();
                let mut rows: Vec<_> = rows.filter(|row| row.action.scope == GLOBAL).collect();
                rows.reverse();
                rows.truncate(4);
                let target = match rows.is_empty() {
                    true => "none".into(),
                    false => self.pick(&rows).action.id.clone(),
                };
                json!({"target":target})
            }
            _ => json!({"name":name}),
        };
        let scope = if kind == "SET_SHARING_TYPE" {
            LOCAL
        } else {
            GLOBAL
        };
        Action::scoped(scope, kind, input)
    }
}

/// The complete document that the links of this projection give.
fn stored(p: &Projection) -> Result<ph_history::Document> {
    let mut document = p.document.without_links();
    assert!(document.lacks_nodes());
    // As a store keeps them.
    let links = serde_json::from_value::<Vec<_>>(serde_json::to_value(&p.links)?)?;
    document.set_links(links);
    document.joined()
}

#[test]
fn nodes_apart_from_the_state_give_the_same_drive() -> Result<()> {
    let native = registry(document_drive::model()?)?;
    let package = from_package()?;
    let (mut appended, mut undone, mut errors, mut refused) = (0, 0, 0, 0);
    for seed in 0..30 {
        let mut dice = Dice(seed);
        let creator = Identity::ephemeral();
        let model = document_drive::model()?;
        let mut options = Creation::default();
        if seed % 2 == 0 {
            let mut state = Creation::shared_snapshot(&model);
            state[LOCAL] = model.initial(LOCAL).clone();
            let node = |id| json!({"id":id,"name":id,"kind":"folder","parentFolder":null});
            // A peer can send nodes in any order, and an ID twice.
            let ids = [&["d", "B", "a"][..], &["a", "a"], &["a", "b"]];
            let nodes = dice.pick(&ids).iter().map(node);
            state[GLOBAL]["nodes"] = nodes.collect();
            options.initial_state = Some(state);
        }
        let created = options.prepare(&model, &creator)?;
        let start = parse_millis(&created.actions[0].timestamp_utc_ms)?;
        let key = created.key;
        let (mut history, mut evidence) = (History::default(), Evidence::default());
        let mut actions = created.actions;
        if seed % 3 == 0 {
            // The decision about Bob reads the state. No path can go into a list.
            let grants = json!([
                {"id":"a","effect":"allow","description":"","principal":{"address":ALICE},
                    "capability":{"can":"execute"}},
                {"id":"b","effect":"allow","description":"","principal":{"address":BOB},
                    "capability":{"can":"execute","scope":GLOBAL},
                    "where":{"not":{"or":[{"eq":[{"attr":"doc.global.name"},{"lit":"Other"}]},
                        {"eq":[{"attr":"doc.global.nodes.0.id"},{"lit":"a"}]}]}}},
            ]);
            let input = json!({"version":1,"grants":grants});
            let mut policy = Action::scoped(AUTH, "INITIALIZE_AUTH", input);
            policy.timestamp_utc_ms = millis_iso(start + 1)?;
            creator.sign_for(&key.document_id, &key.branch, &mut policy, "")?;
            actions.push(policy);
        }
        let push = |history: &mut History, evidence: &mut Evidence, who: &str, action: Action| {
            let id = action.operation_id(&key);
            evidence.bindings.insert(id, who.into());
            for row in history.plan(&key, vec![action], 128)?.rows {
                history.push(row)?;
            }
            anyhow::Ok(())
        };
        for action in actions {
            push(&mut history, &mut evidence, ALICE, action)?;
        }
        let apart = Replay::new(&native);
        let mut before = apart.derive_apart(&key, &history, &evidence)?;
        for step in 1..=40 {
            let at = format!("seed {seed} step {step}");
            let now = 100 + step * 10;
            let mut action = dice.action(&before);
            let time = start + now - dice.pick(&[0, 0, 0, 0, 5, 50]);
            action.timestamp_utc_ms = millis_iso(time)?;
            let who = if dice.roll(3) == 0 { BOB } else { ALICE };
            undone += usize::from(action.kind == "RETRACT");
            let known = Checkpoint::from_projection(&before, Default::default(), evidence.marks())?;
            push(&mut history, &mut evidence, who, action.clone())?;

            let full = apart.derive_apart(&key, &history, &evidence)?;
            let plain = Replay::new(&package).derive(&key, &history, &evidence)?;
            assert!(full.document.contents().is_some() && !plain.document.is_apart());
            let complete = full.document.clone().joined()?;
            assert_eq!(complete, plain.document, "{at}: {action:?}");
            assert_eq!(full.rows, plain.rows, "{at}: {action:?}");
            assert_eq!(full.dispatches, plain.dispatches, "{at}");
            assert_eq!(full.targets, plain.targets, "{at}");
            assert_eq!(stored(&full)?, complete, "{at}: {action:?}");
            for scope in [GLOBAL, LOCAL] {
                let hash = ph_wire::state_hash(&complete.state[scope])?;
                assert_eq!(complete.hash(scope), hash, "{at} {scope}");
            }
            errors += usize::from(full.rows.last().is_some_and(|row| row.error.is_some()));
            refused += usize::from(full.rows.last().is_some_and(|r| r.denied_reason.is_some()));
            if let Some(known) = known
                && let Some(suffix) = apart.append_new(
                    &known,
                    before.document.clone(),
                    &before.targets,
                    &[action],
                    &evidence,
                )?
            {
                appended += 1;
                assert_eq!(suffix.projection.document, full.document, "{at}");
                assert_eq!(suffix.projection.rows.last(), full.rows.last(), "{at}");
                let mut links = before.links.clone();
                links.extend(suffix.projection.links);
                assert_eq!(links, full.links, "{at}");
                let next =
                    Checkpoint::from_projection(&full, Default::default(), evidence.marks())?;
                assert_eq!(Some(suffix.next), next, "{at}");
            }
            before = full;
        }
    }
    println!("{appended} appended, {undone} undone, {errors} errors, {refused} refused");
    assert!(appended > 150 && undone > 25 && errors > 100 && refused > 10);
    Ok(())
}

/// A write needs the hash of the state, which covers all nodes. Everything
/// else that it hashes is as small as in an empty drive.
#[cfg(debug_assertions)]
#[test]
fn a_write_to_a_large_drive_hashes_its_nodes_once() -> Result<()> {
    let models = registry(document_drive::model()?)?;
    let hashed = |files: usize| {
        let creator = Identity::ephemeral();
        let model = document_drive::model()?;
        let mut state = Creation::shared_snapshot(&model);
        state[LOCAL] = model.initial(LOCAL).clone();
        let file = |n| {
            let id = format!("file-{n:05}");
            json!({"id":id,"name":id,"kind":"file","documentType":"lab/sprint","parentFolder":null})
        };
        state[GLOBAL]["nodes"] = (0..files).map(file).collect();
        let options = Creation {
            initial_state: Some(state),
            ..Default::default()
        };
        let created = options.prepare(&model, &creator)?;
        let start = parse_millis(&created.actions[0].timestamp_utc_ms)?;
        let (mut history, evidence) = (History::default(), Evidence::default());
        for row in history.plan(&created.key, created.actions, 128)?.rows {
            history.push(row)?;
        }
        let replay = Replay::new(&models);
        let drive = replay.derive_apart(&created.key, &history, &evidence)?;
        let known = Checkpoint::from_projection(&drive, Default::default(), evidence.marks())?;
        let known = known.context("no checkpoint")?;
        let mut add = Action::new("ADD_FILE", file(files));
        add.timestamp_utc_ms = millis_iso(start + 1000)?;
        ph_wire::take_hashed();
        let next = replay.append_new(
            &known,
            drive.document.clone(),
            &drive.targets,
            &[add],
            &evidence,
        )?;
        let hashed = ph_wire::take_hashed();
        let document = next.context("no append")?.projection.document.joined()?;
        let state = &document.state[GLOBAL];
        assert_eq!(state["nodes"].as_array().map(Vec::len), Some(files + 1));
        anyhow::Ok((hashed, state.to_string().len()))
    };
    let ((few, small), (many, large)) = (hashed(0)?, hashed(1000)?);
    let more = (many - few).abs_diff(large - small);
    // Only the digits of a revision can differ.
    assert!(more < 100, "{few} to {many} bytes for {small} to {large}");
    Ok(())
}

#[test]
fn the_hash_of_a_state_does_not_depend_on_where_its_list_is() -> Result<()> {
    let nodes = [json!({"b":"\u{1f600}","a":1.0}), json!("x"), json!([])];
    for keys in [
        &["icon", "name"][..],
        &["z"],
        &["nodes", "\u{e000}", "\u{1f600}"],
        &[],
    ] {
        for count in 0..=nodes.len() {
            let mut state = json!({});
            for key in keys {
                state[*key] = json!({"key":key});
            }
            let rest = state.as_object().unwrap().clone();
            state["nodes"] = json!(nodes[..count]);
            let items = document_drive::Nodes::new(&nodes[..count])?;
            let items = items.iter().map(|node| node.json());
            let hash = ph_wire::state_hash_with(&rest, "nodes", items)?;
            assert_eq!(hash, ph_wire::state_hash(&state)?, "{state}");
        }
    }
    Ok(())
}

/// The local scope has no nodes. TypeScript refuses some rows before it looks
/// for them.
#[test]
fn a_row_without_nodes_has_the_typescript_error() -> Result<()> {
    let model = document_drive::model()?;
    let unreadable = "(intermediate value)(intermediate value)(intermediate value) is not iterable";
    let circular =
        "Circular Reference Error: Attempting to move a node to its current parent folder";
    let invalid = "Invalid name: ' '. Names must not be empty or contain control characters.";
    for (kind, input, expected) in [
        (
            "MOVE_NODE",
            json!({"srcFolder":"a","targetParentFolder":"a"}),
            circular,
        ),
        (
            "MOVE_NODE",
            json!({"srcFolder":"a","targetParentFolder":"b"}),
            unreadable,
        ),
        ("UPDATE_NODE", json!({"id":"a","name":" "}), invalid),
        ("UPDATE_FILE", json!({"id":"a","name":" "}), invalid),
        ("UPDATE_NODE", json!({"id":"a","name":"b"}), unreadable),
        ("ADD_FOLDER", json!({"id":"a","name":" "}), unreadable),
    ] {
        let action = json!(Action::new(kind, input));
        match model.reduce(model.initial(LOCAL), &action, &Value::Null) {
            Err(ModelError::Domain(error)) => assert_eq!(error.message, expected, "{action}"),
            other => panic!("{action}: {other:?}"),
        }
    }
    Ok(())
}
