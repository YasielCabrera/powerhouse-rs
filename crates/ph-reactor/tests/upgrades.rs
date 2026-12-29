use crate::idle;
use anyhow::Result;
use ph_model::{Model, ModelBuilder, ModelType, Registry};
use ph_reactor::{Action, Creation, Document, Operation, Reactor, may_send};
use ph_wire::{AUTH, DOCUMENT, GLOBAL, LOCAL};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Note {
    title: String,
}
#[derive(Default, Serialize, Deserialize, ModelType)]
struct Preferences {
    mode: String,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Rename {
    title: String,
}
pub(crate) const KIND: &str = "lab/upgrades";
pub(crate) fn model(version: u32) -> Result<Model> {
    Ok(ModelBuilder::new(KIND, "Notes", version, Note::default())
        .local_state(Preferences::default())
        .global::<Rename>("editing", "rename", |s, i, _| {
            s.title = i.title;
            Ok(())
        })
        .build()?)
}
async fn setup(transition: bool) -> Result<(Reactor, Document)> {
    let mut registry = Registry::new();
    let one = model(1)?;
    let mut two = model(2)?;
    if transition {
        two = two.with_upgrade(1, |doc, _| {
            let mut next = doc.clone();
            for bag in ["state", "initialState"] {
                next[bag][GLOBAL]["title"] = json!(format!(
                    "v2 {}",
                    doc[bag][GLOBAL]["title"].as_str().unwrap()
                ));
                next[bag][LOCAL]["mode"] = json!("migrated");
            }
            Ok(next)
        });
    }
    registry.register_all([one.clone(), two])?;
    let r = Reactor::memory(registry)?;
    let created = Creation::default().prepare(&one, r.identity())?;
    let doc = r
        .submit(&created.key, created.actions)
        .await?
        .document()
        .await?;
    Ok((r, doc))
}
pub(crate) fn upgrade(doc: &Document, to: u32) -> Action {
    Action::scoped(
        DOCUMENT,
        "UPGRADE_DOCUMENT",
        json!({
            "fromVersion":doc.version(),"toVersion":to,"revision":doc.revisions,
            "documentId":doc.header.id,"model":KIND
        }),
    )
}
#[tokio::test]
async fn preconditions_migration_then_partial_snapshot_and_same_version_noop() -> Result<()> {
    let (r, original) = setup(true).await?;
    let key = original.key();
    let changed = r
        .submit(&key, vec![Action::new("RENAME", json!({"title":"edited"}))])
        .await?
        .document()
        .await?;
    let failure = r
        .execute(&key, vec![upgrade(&original, 2)])
        .await
        .unwrap_err();
    assert!(format!("{failure:#}").contains("UpgradePreconditionFailedError"));
    assert_eq!(r.local().require(&key).await?.state, changed.state);
    let mut action = upgrade(&changed, 2);
    action.input["state"] = json!({"local":{"mode":"chosen"}});
    let doc = r.submit(&key, vec![action]).await?.document().await?;
    assert_eq!(doc.version(), 2);
    assert_eq!(doc.state[GLOBAL]["title"], "v2 edited");
    assert_eq!(doc.state[LOCAL]["mode"], "chosen");
    assert_eq!(doc.initial_state, doc.state);
    assert_eq!(doc.state[AUTH], changed.state[AUTH]);
    assert_eq!(r.rebuild(&key).await?.state, doc.state);
    let noop = r.execute(&key, vec![upgrade(&doc, 2)]).await?;
    assert!(noop.result.unwrap().operations.is_empty());
    assert_eq!(r.history(&key).await?.revisions(), doc.revisions);
    let downgrade = r.execute(&key, vec![upgrade(&doc, 1)]).await.unwrap_err();
    assert!(format!("{downgrade:#}").contains("DowngradeNotSupportedError"));
    Ok(())
}
#[tokio::test]
async fn local_snapshot_cannot_hide_a_missing_path_and_both_spellings_are_scope_protected()
-> Result<()> {
    let (r, doc) = setup(false).await?;
    let mut action = upgrade(&doc, 2);
    action.input["initialState"] = json!({"global":{"title":"snapshot"}});
    let key = doc.key();
    let e = r.execute(&key, vec![action.clone()]).await.unwrap_err();
    assert!(format!("{e:#}").contains("missing upgrade path"));
    let mut allowed = BTreeSet::from([DOCUMENT.to_owned(), GLOBAL.to_owned()]);
    assert!(may_send(&allowed, &Operation::new(&key, action.clone())));
    action.input["state"] = json!({"local":{"mode":"private"}});
    assert!(!may_send(&allowed, &Operation::new(&key, action.clone())));
    allowed.insert(LOCAL.into());
    assert!(may_send(&allowed, &Operation::new(&key, action.clone())));
    action.input["state"] = Value::String("unexpected".into());
    assert!(!may_send(&allowed, &Operation::new(&key, action)));
    Ok(())
}

#[tokio::test]
async fn pending_typed_command_does_not_run_under_a_different_model_version() -> Result<()> {
    let (r, old) = setup(true).await?;
    idle::idle(&r).await;
    let key = old.key();
    let version = ph_model::ModelVersion::of(r.registry().get(KIND, 1).unwrap())?;
    let first = r
        .accept(&key, vec![upgrade(&old, 2)], ph_reactor::Admission::Local)
        .await?;
    let rename = || Action::new("RENAME", json!({"title":"would also be valid against v2"}));
    let second = r
        .accept_bound(&key, version.clone(), vec![rename()])
        .await?;
    r.recover().await?;
    assert_eq!(first.document().await?.version(), 2);
    let error = second.document().await.unwrap_err();
    assert!(
        format!("{error:#}").contains("ModelVersionMismatchError"),
        "{error:#}"
    );
    assert_eq!(r.local().require(&key).await?.state[GLOBAL]["title"], "v2 ");
    let mut changed = version;
    changed.specification_sha256 = "00".repeat(32);
    assert!(r.accept_bound(&key, changed, vec![rename()]).await.is_err());
    Ok(())
}
