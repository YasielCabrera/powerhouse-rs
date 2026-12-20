use anyhow::Result;
use powerhouse_rs::{Action, Model, Replica, Store, signing::Identity};
use serde_json::json;
use tempfile::tempdir;

fn ledger_model() -> Model {
    Model::new(
        ledger::ID,
        ledger::VERSION,
        json!(ledger::Ledger::default()),
        |state, a| ledger::reduce(state, &a.kind, &a.input).map_err(anyhow::Error::msg),
    )
}

fn title(id: &str, text: &str) -> Action {
    let mut action = Action::new("SET_TITLE", json!({"title":text}));
    action.id = id.into();
    action.timestamp_utc_ms = "2026-12-20T14:00:01.500Z".into();
    action
}

#[test]
fn equal_timestamp_replay_is_canonical_and_retracts_can_be_undone() -> Result<()> {
    let mut model = ledger_model();
    let signer = Identity::ephemeral();
    let mut a = Replica::create("test", &model, &signer)?;
    let mut b = a.clone();
    for (r, order) in [(&mut a, ["b", "a"]), (&mut b, ["a", "b"])] {
        for id in order {
            r.edit(&mut model, title(id, id), &signer)?;
        }
        assert_eq!(r.state(&mut model)?["title"], "b");
        let mut undo = Action::new("RETRACT", json!({"target":"b"}));
        undo.id = "c".into();
        undo.timestamp_utc_ms = title("a", "a").timestamp_utc_ms;
        r.edit(&mut model, undo, &signer)?;
        assert_eq!(r.state(&mut model)?["title"], "a");
        let mut redo = Action::new("RETRACT", json!({"target":"c"}));
        redo.id = "d".into();
        redo.timestamp_utc_ms = title("a", "a").timestamp_utc_ms;
        r.edit(&mut model, redo, &signer)?;
        assert_eq!(r.state(&mut model)?["title"], "b");
    }
    assert_eq!(a.state(&mut model)?, b.state(&mut model)?);
    Ok(())
}

#[test]
fn invalid_edits_never_enter_the_outbox() -> Result<()> {
    let mut model = ledger_model();
    let signer = Identity::ephemeral();
    let mut replica = Replica::create("test", &model, &signer)?;
    let first = title("id", "old");
    replica.edit(&mut model, first.clone(), &signer)?;
    let before = serde_json::to_value(&replica)?;
    let mut wrong_scope = title("two", "local");
    wrong_scope.scope = "local".into();
    for invalid in [
        first,
        wrong_scope,
        Action::new("RETRACT", json!({"target":"unknown"})),
        Action::new("SET_TITLE", json!({"title":42})),
        Action::new("DELETE_DOCUMENT", json!({})),
        Action::new("UNDO", json!({"count":1})),
    ] {
        assert!(replica.edit(&mut model, invalid, &signer).is_err());
        assert_eq!(before, serde_json::to_value(&replica)?);
    }
    Ok(())
}

#[test]
fn checkpoint_survives_restart_excludes_concurrent_writers_and_refuses_overwrite() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("checkpoint.json");
    let mut model = ledger_model();
    let signer = Identity::ephemeral();
    let mut r = Replica::create("test", &model, &signer)?;
    {
        let store = Store::open(&path)?;
        store.create(&r)?;
        assert!(Store::open(&path).is_err());
        r.edit(&mut model, title("one", "offline"), &signer)?;
        store.save(&r)?;
        assert!(
            store
                .create(&Replica::create("other", &model, &signer)?)
                .is_err()
        );
    }
    let store = Store::open(&path)?;
    let recovered = store.load()?;
    recovered.validate(&mut model)?;
    assert_eq!(recovered.document_id(), r.document_id());
    assert_eq!(recovered.pending(), 3);
    assert_eq!(recovered.state(&mut model)?["title"], "offline");
    Ok(())
}

#[test]
fn corrupt_or_incompatible_checkpoints_are_rejected() -> Result<()> {
    let mut model = ledger_model();
    let signer = Identity::ephemeral();
    let r = Replica::create("test", &model, &signer)?;
    for (field, replacement) in [
        ("/version", json!(2)),
        ("/acknowledged", json!(9)),
        ("/journal/1/localOrdinal", json!(1)),
        (
            "/journal/1/operation/action/input/initialState/global/title",
            json!("tampered"),
        ),
    ] {
        let mut data = serde_json::to_value(&r)?;
        *data.pointer_mut(field).unwrap() = replacement;
        let corrupt: Replica = serde_json::from_value(data)?;
        assert!(corrupt.validate(&mut model).is_err());
    }
    let mut no_state = Replica::follow("test", r.document_id(), &model)?;
    assert!(
        no_state
            .edit(&mut model, Action::new("NOOP", json!({})), &signer)
            .is_err()
    );
    assert!(Replica::follow("bad.drive", "doc", &model).is_err());
    Ok(())
}
