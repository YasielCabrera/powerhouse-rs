//! Calls of a page that have the answers of the TypeScript client.
use anyhow::Result;
use ph_connect_worker::Service;
use ph_sdk::{Action, Client, Creation, Reactor, system_models};
use ph_store::MemoryStore;
use serde_json::{Value, json};
use std::sync::Arc;

fn service() -> Result<Service> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let store = Arc::new(MemoryStore::default());
    let reactor = Reactor::builder(registry).store(store).build()?;
    Ok(Service::new(Client::new(reactor)))
}
fn draft(s: &Service, name: &str) -> Result<Value> {
    let creation = Creation {
        name: name.into(),
        ..Default::default()
    };
    s.client.new_document(ph_examples::SPRINT, None, creation)
}
/// A write whose jobs are done, as for a page that waits for its handle.
async fn write(s: &Service, method: &str, args: Value) -> Result<Value> {
    let handle = s.call("tab", method, args).await?;
    for id in handle["jobIds"].as_array().into_iter().flatten() {
        let job = s.call("tab", "read.waitForJob", json!([id])).await?;
        assert_eq!(job["result"]["allApplied"], true, "{job}");
    }
    Ok(handle)
}
fn names(page: &Value) -> Vec<&str> {
    let nodes = page["results"].as_array().into_iter().flatten();
    nodes.filter_map(|node| node["name"].as_str()).collect()
}

#[tokio::test]
async fn a_list_of_the_root_has_no_nodes_of_folders() -> Result<()> {
    let s = service()?;
    let drive = s.client.create_named(system_models::DRIVE, "Home").await?;
    let id = &drive.header.id;
    let args = json!([id, "Folder"]);
    let folder = write(&s, "write.drives.addFolder", args).await?["nodeId"].clone();
    for (name, parent) in [("Same", &folder), ("Same", &Value::Null)] {
        let args = json!([id, draft(&s, name)?, parent]);
        write(&s, "write.drives.addFile", args).await?;
    }
    let list = |args| s.call("tab", "read.drives.listNodes", args);
    let all = json!({"cursor":"","limit":u64::MAX});
    assert_eq!(names(&list(json!([id, null, all])).await?).len(), 3);
    let root = json!({"root":true});
    assert_eq!(names(&list(json!([id])).await?), ["Folder", "Same", "Same"]);
    assert_eq!(names(&list(json!([id, root])).await?), ["Folder", "Same"]);
    assert_eq!(names(&list(json!([id, folder])).await?), ["Same"]);
    // The next page stays at the same level.
    let paging = json!({"cursor":"","limit":1});
    let first = list(json!([id, root, paging])).await?;
    assert_eq!(names(&first), ["Folder"]);
    let token = first["nextToken"].as_str().unwrap_or_default();
    let next = s.next("tab", token).await?;
    assert_eq!(names(&next), ["Same"]);
    assert_eq!(next["nextToken"], Value::Null);
    Ok(())
}

#[tokio::test]
async fn an_id_that_exists_is_not_added_as_a_new_file() -> Result<()> {
    let s = service()?;
    let drive = s.client.create_named(system_models::DRIVE, "Home").await?;
    let id = &drive.header.id;
    let mut file = draft(&s, "First")?;
    let add = |file: &Value| write(&s, "write.drives.addFile", json!([id, file]));
    add(&file).await?;
    file["header"]["name"] = json!("Second");
    let error = add(&file).await.err().map(|error| error.to_string());
    let error = error.unwrap_or_default();
    assert!(error.starts_with("DocumentAlreadyExistsError"), "{error}");
    let list = s.call("tab", "read.drives.listNodes", json!([id])).await?;
    assert_eq!(names(&list), ["First"]);
    Ok(())
}

#[tokio::test]
async fn a_list_of_ids_and_a_large_page_get_every_document() -> Result<()> {
    let s = service()?;
    let mut ids = vec![];
    for n in 0..150 {
        let name = n.to_string();
        let made = s.client.create_named(ph_examples::SPRINT, &name).await?;
        ids.push(made.header.id);
    }
    let find = |args| s.call("tab", "read.find", args);
    let count = |page: &Value| page["results"].as_array().map(Vec::len);
    let page = find(json!([{"ids":ids}])).await?;
    assert_eq!(count(&page), Some(150));
    assert_eq!(page["nextCursor"], Value::Null);
    let some = json!({"cursor":"","limit":20});
    let page = find(json!([{"ids":ids}, null, some])).await?;
    assert_eq!(count(&page), Some(20));
    assert_eq!(page["nextCursor"], "20");
    let kind = json!({"type":ph_examples::SPRINT});
    let page = find(json!([kind])).await?;
    assert_eq!(count(&page), Some(100));
    for limit in [20_000, u64::MAX] {
        let paging = json!({"cursor":"","limit":limit});
        let page = find(json!([kind, null, paging])).await?;
        assert_eq!(count(&page), Some(150));
    }
    Ok(())
}

/// The page does not wait for one call before it sends the next one.
#[tokio::test]
async fn undo_and_redo_take_turns() -> Result<()> {
    let s = service()?;
    let key = s.client.create_named(ph_examples::SPRINT, "Board").await?;
    let key = key.key();
    for goal in ["one", "two", "three"] {
        let action = Action::new("SET_GOAL", json!({"goal":goal}));
        s.client.apply(&key, action).await?;
    }
    let goal = async || {
        let document = s.client.read().require(&key).await?;
        anyhow::Ok(document.state["global"]["goal"].clone())
    };
    let args = json!([key.document_id, "global"]);
    let undo = || write(&s, "write.undo", args.clone());
    let (first, second) = tokio::join!(undo(), undo());
    assert_ne!(first?["jobIds"], second?["jobIds"]);
    assert_eq!(goal().await?, "one");
    let (undone, redone) = tokio::join!(undo(), write(&s, "write.redo", args.clone()));
    undone?;
    redone?;
    assert_eq!(goal().await?, "one");
    Ok(())
}
