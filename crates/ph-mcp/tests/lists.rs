//! A list for an agent has a fixed largest size, and says when it is cut.
use crate::{schemas::fits, watched::Watched};
use anyhow::Result;
use ph_api::{Host, Identity};
use ph_mcp::{Options, Tools};
use ph_sdk::{Action, Client, Reactor, system_models};
use ph_store::MemoryStore;
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn a_long_list_stops_at_500_rows_and_says_so() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let reactor = Reactor::builder(registry).store(store.clone()).build()?;
    let client = Client::new(reactor.clone());
    let identity = Identity::default();
    let tools = Tools::local(Host::open(reactor), identity.clone(), Options::default());
    let team = client.create_named(system_models::DRIVE, "Team").await?;
    let folder = client.drive(&team.key());
    for n in 1..500 {
        let name = format!("Drive {n}");
        let drive = client.create_named(system_models::DRIVE, &name).await?;
        folder.put(&drive, None).await?;
    }
    let all = tools.call(identity.clone(), "getDrives", json!({})).await?;
    assert_eq!(all["drives"].as_array().map(Vec::len), Some(500));
    assert!(all["note"].is_null(), "{}", all["note"]);

    let last = client.create_named(system_models::DRIVE, "Last").await?;
    folder.put(&last, None).await?;
    store.take_documents();
    let cut = tools.call(identity.clone(), "getDrives", json!({})).await?;
    assert_eq!(cut["drives"].as_array().map(Vec::len), Some(500));
    assert_eq!(cut["note"], "Only the first 500 drives are listed.");
    fits(&json!(tools.tools()), "getDrives", &cut)?;
    assert!(store.take_documents().len() <= 500);

    let args = json!({"documentId":team.header.id});
    let below = tools.call(identity.clone(), "getDocuments", args.clone());
    let below = below.await?;
    assert_eq!(below["documents"].as_array().map(Vec::len), Some(500));
    assert!(below["note"].is_null(), "{}", below["note"]);
    let more = client.create_named(ph_examples::SPRINT, "Plan").await?;
    folder.put(&more, None).await?;
    let below = tools.call(identity, "getDocuments", args).await?;
    fits(&json!(tools.tools()), "getDocuments", &below)?;
    assert_eq!(below["documents"].as_array().map(Vec::len), Some(500));
    assert_eq!(below["note"], "Only the first 500 documents are listed.");
    Ok(())
}

/// A host with little memory reads short pages, and the list has all.
#[tokio::test]
async fn a_list_of_large_documents_is_complete() -> Result<()> {
    let config = ph_reactor::Config {
        page_weight: Some(20_000),
        ..Default::default()
    };
    let reactor = Reactor::builder(ph_examples::registry()?).config(config);
    let client = Client::new(reactor.build()?);
    let drive = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let hub = client.drive(&drive);
    for n in 0..9 {
        let name = format!("Sprint {n}");
        let sprint = hub.create(ph_examples::SPRINT, &name, None).await?;
        let goal = Action::new("SET_GOAL", json!({ "goal": "g".repeat(9_000) }));
        client.apply(&sprint.key(), goal).await?;
    }
    let host = Host::open(client.reactor().clone());
    let tools = Tools::local(host, Identity::default(), Options::default());
    let args = json!({"documentId":drive.document_id});
    let list = tools
        .call(Identity::default(), "getDocuments", args)
        .await?;
    assert_eq!(list["documents"].as_array().map(Vec::len), Some(9));
    assert!(list["note"].is_null(), "{}", list["note"]);
    Ok(())
}

#[tokio::test]
async fn a_document_without_a_name_can_be_a_file_of_a_drive() -> Result<()> {
    use system_models::document_drive;
    let mut registry = ph_sdk::Registry::new();
    registry.register(document_drive::model()?)?;
    registry.register(ph_examples::sprint()?)?;
    let client: Client = Reactor::memory(registry)?.into();
    let host = Host::open(client.reactor().clone());
    let identity = Identity::default();
    let options = Options {
        allow_writes: Some(true),
        ..Options::default()
    };
    let tools = Tools::local(host, identity.clone(), options);
    let drive = client.create_named(document_drive::ID, "Files").await?;
    let args = json!({"documentType":ph_examples::SPRINT,"driveId":drive.header.id});
    let made = tools.call(identity, "createDocument", args).await?;
    assert_eq!(made["name"], "");
    let id = made["documentId"].as_str().unwrap_or_default();
    let node = client.drive(&drive.key()).node(id).await?;
    assert_eq!(node.name, id);
    Ok(())
}
