//! A relationship that is added again keeps its first metadata, as in
//! TypeScript. `fixtures/records-6.json` was written by the version that
//! replaced it.
use crate::watched::Watched;
use anyhow::Result;
use ph_reactor::{Config, Creation, DocumentKey, MemoryStore, Reactor, Store};
use ph_store::Snapshot;
use ph_wire::Relationship;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering::SeqCst},
};

const REPLACED: &str = include_str!("fixtures/records-6.json");

fn open(store: Arc<dyn Store>) -> Result<Reactor> {
    let config = Config {
        keyframes: serde_json::from_value(json!({"default":{"interval":2}}))?,
        ..Config::default()
    };
    Reactor::builder(ph_examples::registry()?)
        .config(config)
        .store(store)
        .build()
}
/// Two parents of one child, whose relationships got new metadata in each way.
async fn write(r: &Reactor) -> Result<Vec<DocumentKey>> {
    let mut keys = vec![];
    for _ in 0..3 {
        let job = r.create(ph_examples::SPRINT, Creation::default()).await?;
        keys.push(job.document().await?.key());
    }
    let steps = [
        (0, "again", "ADD", json!({"order":1})),
        (0, "again", "ADD", json!({"order":99})),
        (0, "none", "ADD", Value::Null),
        (0, "none", "ADD", json!({"order":99})),
        (0, "updated", "ADD", json!({"order":1})),
        (0, "updated", "UPDATE", json!({"order":2})),
        (0, "updated", "ADD", json!({"order":99})),
        (0, "removed", "ADD", json!({"order":1})),
        (0, "removed", "REMOVE", Value::Null),
        (0, "removed", "UPDATE", json!({"order":99})),
        (0, "removed", "ADD", json!({"order":3})),
        (1, "once", "ADD", json!({"order":1})),
        (1, "once", "UPDATE", json!({"order":2})),
    ];
    for (parent, kind, action, metadata) in steps {
        let edge = Relationship::new(&keys[parent], &keys[2].document_id, kind);
        let edge = edge.metadata(metadata);
        let action = edge.action(&format!("{action}_RELATIONSHIP"));
        r.execute(&keys[parent], vec![action])
            .await?
            .ensure_applied()?;
    }
    Ok(keys)
}
/// The order in the metadata of each relationship, as the parent, the child and
/// the replay have it.
async fn orders(r: &Reactor, keys: &[DocumentKey]) -> Result<Vec<BTreeMap<String, Value>>> {
    let mut found = vec![BTreeMap::new(); 3];
    let mut note = |place: usize, edges: Vec<ph_reactor::Edge>| {
        for edge in edges {
            found[place].insert(edge.relationship_type, edge.metadata["order"].clone());
        }
    };
    for parent in &keys[..2] {
        note(0, r.local().edges(parent, false, None).await?);
        note(1, r.replay(parent).await?.document.relationships);
    }
    note(2, r.local().edges(&keys[2], true, None).await?);
    Ok(found)
}
fn expected() -> Vec<BTreeMap<String, Value>> {
    let orders = [
        ("again", json!(1)),
        ("none", Value::Null),
        ("once", json!(2)),
        ("removed", json!(3)),
        ("updated", json!(2)),
    ];
    let orders = orders.map(|(kind, order)| (kind.to_owned(), order));
    vec![orders.into_iter().collect(); 3]
}

#[derive(Serialize, Deserialize)]
struct Earlier {
    keys: Vec<DocumentKey>,
    store: Snapshot,
}
#[tokio::test]
#[ignore = "writes a fixture"]
async fn write_fixture() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let keys = write(&open(store.clone())?).await?;
    let store = store.export().await?;
    let fixture = serde_json::to_vec(&Earlier { keys, store })?;
    std::fs::write(std::env::var("PH_FIXTURE")?, fixture)?;
    Ok(())
}

#[tokio::test]
async fn a_repeated_relationship_keeps_its_first_metadata() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let keys = write(&r).await?;
    assert_eq!(orders(&r, &keys).await?, expected());
    Ok(())
}

#[tokio::test]
async fn a_store_of_an_earlier_version_gets_the_first_metadata_too() -> Result<()> {
    let mut stops = 0;
    loop {
        let earlier: Earlier = serde_json::from_str(REPLACED)?;
        let store = Watched::new(Arc::new(MemoryStore::resume(earlier.store)?));
        // The first start ends after some commits, and the next one goes on.
        store.commits.store(stops, SeqCst);
        let finished = open(store.clone())?.verify_profile().await.is_ok();
        store.commits.store(usize::MAX, SeqCst);
        let r = open(store.clone())?;
        assert_eq!(orders(&r, &earlier.keys).await?, expected(), "{stops}");
        r.verify_projections().await?;
        if finished {
            break;
        }
        stops += 1;
    }
    assert!(stops > 1, "{stops}");
    Ok(())
}
