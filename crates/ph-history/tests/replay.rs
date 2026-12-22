use ph_history::{Creation, Evidence, History, Replay};
use ph_model::{DomainError, Model, Registry, Transition};
use ph_signing::{Identity, verify_for};
use ph_wire::{Action, DOCUMENT, GLOBAL, Operation, Page};
use serde_json::json;

#[test]
fn replay_signed_typescript_trace() -> anyhow::Result<()> {
    let page: Page = serde_json::from_str(include_str!("../../../tests/fixtures/typescript.json"))?;
    let rows: Vec<_> = page.envelopes.iter().flat_map(|e| e.rows()).collect();
    let key = rows[0].context.key();
    for row in &rows {
        row.check()?;
        verify_for(&key.document_id, &key.branch, &row.operation.action)?;
    }
    let history = History::from_rows(rows.iter().map(|r| r.operation.clone()))?;
    let registry = ph_examples::registry()?;
    let p = Replay::new(&registry).derive(&key, &history, &Evidence::default())?;
    assert_eq!(
        p.document.state[GLOBAL],
        json!({"entries":[{"id":"a","label":"x","points":2}],"title":"","total":2})
    );
    assert_eq!(p.document.hash(GLOBAL), "0PmBwcnnumzfx6NTM2y1Qvnd3Us=");
    assert_eq!(p.rows.len(), 3);
    for (expected, actual) in rows.iter().zip(p.rows) {
        assert_eq!(expected.operation, actual);
    }
    Ok(())
}

#[test]
fn typed_error_undo_redo_and_readiness() -> anyhow::Result<()> {
    let registry = ph_examples::registry()?;
    let creator = Identity::ephemeral();
    let created = Creation {
        branch: "work".into(),
        ..Default::default()
    }
    .prepare(&ph_examples::sprint()?, &creator)?;
    let key = created.key;
    let replay = Replay::new(&registry);
    let mut history = History::default();
    let append = |h: &mut History, mut a: Action| -> anyhow::Result<_> {
        if a.signer_key().is_none() {
            creator.sign_for(&key.document_id, &key.branch, &mut a, "")?;
        }
        let delta = h.plan(&key, vec![a], 128)?;
        for r in delta.rows {
            h.push(r)?;
        }
        replay.derive(&key, h, &Evidence::default())
    };
    let first = append(&mut history, created.actions[0].clone())?;
    assert!(!first.document.ready());
    let seeded = append(&mut history, created.actions[1].clone())?;
    assert!(seeded.document.ready());
    assert_eq!(seeded.document.revision(DOCUMENT), 2);
    let add = Action::new("ADD_TASK", json!({"id":"t","title":"one"}));
    let task = append(&mut history, add.clone())?;
    assert_eq!(task.targets[GLOBAL].undo_target.as_ref(), Some(&add.id));
    let missing = append(
        &mut history,
        Action::new("COMPLETE_TASK", json!({"id":"other"})),
    )?;
    assert_eq!(
        missing.rows.last().unwrap().error.as_deref(),
        Some("MissingTask")
    );
    assert_eq!(task.document.state, missing.document.state);
    let retract = Action::new("RETRACT", json!({"target":add.id}));
    let undo = append(&mut history, retract.clone())?;
    assert_eq!(undo.targets[GLOBAL].redo_target.as_ref(), Some(&retract.id));
    assert_eq!(undo.document.state, seeded.document.state);
    let redo = append(
        &mut history,
        Action::new("RETRACT", json!({"target":retract.id})),
    )?;
    assert_eq!(redo.document.state, task.document.state);
    Ok(())
}

#[test]
fn creation_checks_entrypoint_version_and_initial_state() -> anyhow::Result<()> {
    let registry = ph_examples::registry()?;
    let creator = Identity::ephemeral();
    let mut bad = Creation::default().prepare(&ph_examples::ledger()?, &creator)?;
    bad.actions[1].input["initialState"]["global"]["total"] = "none".into();
    let mut h = History::default();
    for (i, a) in bad.actions.into_iter().enumerate() {
        let mut op = Operation::new(&bad.key, a);
        op.index = i as u32;
        h.push(op)?;
    }
    assert!(
        Replay::new(&registry)
            .derive(&bad.key, &h, &Evidence::default())
            .is_err()
    );
    Ok(())
}

#[test]
fn a_javascript_history_keeps_untyped_states_and_messageless_errors() -> anyhow::Result<()> {
    let native = ph_examples::sprint()?;
    let odd = json!({"goal":7,"tasks":null});
    let result = odd.clone();
    let model = Model::new(native.definition().clone(), 1, move |_, action, _| {
        if action["type"] == "SET_GOAL" {
            return Ok(Transition::new(result.clone()));
        }
        Err(DomainError::new("REDUCER_ERROR", "").into())
    })?;
    let creator = Identity::ephemeral();
    let created = Creation::default().prepare(&native, &creator)?;
    let key = created.key;
    let goal = Action::new("SET_GOAL", json!({"goal":"x"}));
    let task = Action::new("COMPLETE_TASK", json!({"id":"x"}));
    let mut history = History::default();
    for mut action in created.actions.into_iter().chain([goal.clone(), task]) {
        if action.signer_key().is_none() {
            creator.sign_for(&key.document_id, &key.branch, &mut action, "")?;
        }
        for row in history.plan(&key, vec![action], 128)?.rows {
            history.push(row)?;
        }
    }
    let derive = |model: Model| {
        let mut registry = Registry::new();
        registry.register(model)?;
        Replay::new(&registry).derive(&key, &history, &Evidence::default())
    };
    // A model written in Rust still refuses a state outside its schema.
    assert!(derive(model.clone()).is_err());
    let p = derive(model.without_replay_state_checks())?;
    assert_eq!(p.document.state[GLOBAL], odd);
    // TypeScript stores no error for an empty message, and the row has no effect.
    let last = p.rows.last().unwrap();
    assert_eq!((&last.error, &last.error_code), (&None, &None));
    assert_eq!(p.targets[GLOBAL].undo_target.as_ref(), Some(&goal.id));
    Ok(())
}
