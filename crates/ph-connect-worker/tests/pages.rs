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

async fn shelf(documents: usize) -> Result<(Service, Arc<Watched>, Vec<String>)> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let s = Service::new(Client::new(reactor.build()?));
    let mut ids = vec![];
    for n in 0..documents {
        let made = s
            .client
            .create_named(ph_examples::SPRINT, &format!("{n}"))
            .await?;
        ids.push(made.header.id);
    }
    store.take();
    store.take_documents();
    Ok((s, store, ids))
}
fn listed(page: &Value) -> Vec<String> {
    let rows = page["results"].as_array().into_iter().flatten();
    let ids = rows.filter_map(|row| row["header"]["id"].as_str());
    ids.map(str::to_owned).collect()
}

#[tokio::test]
async fn a_search_for_one_document_reads_only_that_one() -> Result<()> {
    let mut work = vec![];
    for documents in [10, 300] {
        let (s, store, ids) = shelf(documents).await?;
        let wanted = &ids[documents / 2];
        let key = ph_sdk::DocumentKey::new(wanted, "main").storage_key();
        for search in [json!({"ids":[wanted]}), json!({"slugs":[wanted]})] {
            let found = s.call("tab", "read.find", json!([search])).await?;
            assert_eq!(listed(&found), std::slice::from_ref(wanted), "{search}");
            assert_eq!(store.take_documents(), std::slice::from_ref(&key));
            work.push(store.take().read);
        }
        // As in TypeScript, an empty list of slugs asks for nothing more.
        let both = json!([{"ids":[wanted], "slugs":[]}]);
        let found = s.call("tab", "read.find", both).await?;
        assert_eq!(listed(&found), std::slice::from_ref(wanted));
        let both = json!([{"ids":[wanted], "slugs":[wanted]}]);
        let refused = s.call("tab", "read.find", both).await;
        let refused = refused.err().context("both were taken")?.to_string();
        let expected = "Cannot use both ids and slugs in the same search";
        assert!(refused.contains(expected), "{refused}");
        // The answer for the list of a tab has no content of a document.
        let args = json!([{}, {"ids":[wanted, "missing"]}]);
        let found = s.call("tab", "internal.summaries", args).await?;
        let rows = found["results"].as_array().context("no results")?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], json!(wanted));
        assert!(rows[0].get("state").is_none(), "{}", rows[0]);
        store.take();
        store.take_documents();
    }
    assert_eq!(work[..2], work[2..]);
    assert!(work.iter().all(|reads| *reads <= 8), "{work:?}");
    Ok(())
}

#[tokio::test]
async fn the_pages_of_all_documents_load_each_one_once() -> Result<()> {
    let (s, store, mut ids) = shelf(2500).await?;
    let (mut found, mut cursor) = (vec![], json!(""));
    while !cursor.is_null() {
        let args = json!([{"type":ph_examples::SPRINT}, null, {"limit":1000,"cursor":cursor}]);
        let page = s.call("tab", "read.find", args).await?;
        assert!(listed(&page).len() <= 1000);
        found.extend(listed(&page));
        cursor = page["nextCursor"].clone();
    }
    found.sort();
    ids.sort();
    assert_eq!(found, ids);
    let mut loaded = store.take_documents();
    assert_eq!(loaded.len(), 2500);
    loaded.sort();
    loaded.dedup();
    assert_eq!(loaded.len(), 2500);

    // The list of a tab loads none of them.
    let (mut count, mut after) = (0, Value::Null);
    loop {
        let args = json!([{}, {"after":after}]);
        let page = s.call("tab", "internal.summaries", args).await?;
        count += page["results"].as_array().map_or(0, Vec::len);
        after = page["after"].clone();
        if after.is_null() {
            break;
        }
    }
    assert_eq!(count, 2500);
    assert_eq!(store.take_documents(), Vec::<String>::new());
    Ok(())
}

#[tokio::test]
async fn a_search_answers_in_the_order_of_typescript() -> Result<()> {
    let (s, _, ids) = shelf(3).await?;
    let find = async |search: Value| s.call("tab", "read.find", json!([search])).await;
    let goal = ph_sdk::Action::new("SET_GOAL", json!({"goal":"edited"}));
    let oldest = ph_sdk::DocumentKey::main(&ids[0]);
    s.client.apply(&oldest, goal).await?;
    let found = find(json!({"type":ph_examples::SPRINT})).await?;
    assert_eq!(listed(&found)[0], ids[0]);

    let asked = [2, 0, 1].map(|n| ids[n].clone());
    for name in ["ids", "slugs"] {
        assert_eq!(listed(&find(json!({name:asked})).await?), asked, "{name}");
    }
    for nothing in [json!({}), json!({"type":"", "parentId":""})] {
        let refused = find(nothing).await.err().context("it was taken")?;
        assert_eq!(refused.to_string(), "No search criteria provided");
    }
    Ok(())
}
