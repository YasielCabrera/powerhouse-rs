//! A page in the browser reads the nodes that it shows, and not the documents
//! of the drive.
use anyhow::{Context, Result};
use ph_connect_worker::Service;
use ph_sdk::{Client, Reactor, Relationship, system_models};
use ph_store::MemoryStore;
use serde_json::{Value, json};
use std::sync::Arc;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
use watched::Watched;

/// The reads of one node, of the second page of a drive and of a search.
async fn reads(files: usize) -> Result<Vec<usize>> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let reactor = Reactor::builder(registry).store(store.clone()).build()?;
    let c = Client::new(reactor);
    let drive = c.create_named(system_models::DRIVE, "Home").await?.key();
    let (mut ids, mut links) = (vec![], vec![]);
    for n in 0..files {
        let name = format!("File {n:03}");
        let file = c.create_named(ph_examples::SPRINT, &name).await?;
        let id = file.header.id;
        let link = Relationship::new(&drive, &id, ph_drive::CHILD);
        let link = link.metadata(ph_drive::metadata(ph_examples::SPRINT, None));
        links.push(link.action("ADD_RELATIONSHIP"));
        ids.push(id);
    }
    let links = c.execute(&drive, links).await?;
    links.readable().await?.ensure_applied()?;
    let s = Service::new(c);
    let id = &drive.document_id;
    let list = |cursor: Value| {
        let args = json!([id, null, {"limit":20,"cursor":cursor}]);
        s.call("tab", "read.drives.listNodes", args)
    };
    let first = list(json!("")).await?;
    let mut work = vec![];
    store.take();
    store.take_documents();

    let args = json!([id, ids[files / 2]]);
    let node = s.call("tab", "read.drives.getNode", args).await?;
    assert_eq!(node["name"], format!("File {:03}", files / 2));
    work.push(store.take().read);
    let second = list(first["nextCursor"].clone()).await?;
    work.push(store.take().read);
    let shown = first["results"].as_array().context("nodes")?.iter();
    let shown = shown.chain(second["results"].as_array().context("nodes")?);
    let shown: Vec<_> = shown.filter_map(|node| node["id"].as_str()).collect();
    assert_eq!(shown, ids[..40]);
    // The token of the browser client continues at the same place.
    let token = first["nextToken"].as_str().context("no token")?;
    assert_eq!(s.next("tab", token).await?["results"], second["results"]);
    let read = store.take_documents();
    let own = drive.storage_key();
    assert!(read.iter().all(|key| *key == own), "{read:?}");
    store.take();

    let search = json!([{"type":ph_examples::SPRINT}, null, {"limit":10,"cursor":""}]);
    let found = s.call("tab", "read.find", search).await?;
    assert_eq!(found["results"].as_array().map(Vec::len), Some(10));
    work.push(store.take().read);
    assert!(list(json!("40")).await.is_err());
    Ok(work)
}

#[tokio::test]
async fn a_page_reads_the_same_in_a_small_and_in_a_large_drive() -> Result<()> {
    let (small, large) = tokio::try_join!(reads(60), reads(600))?;
    assert_eq!(small, large);
    Ok(())
}
