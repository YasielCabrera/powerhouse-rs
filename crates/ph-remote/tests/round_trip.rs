use anyhow::Result;
use futures::StreamExt;
use ph_remote::{Action, Client, DocumentKey, Filter, Plan};
use serde_json::json;
use std::time::Duration;

#[tokio::test]
async fn folder_queries_distinguish_root_from_all_and_return_typed_nodes() -> Result<()> {
    use ph_remote::{DriveNode, Kind, Parent, Relationship, drive};
    let r = ph_reactor::Reactor::memory(ph_examples::registry()?)?;
    let svc = ph_api::serve(
        ph_api::Api::new(ph_api::Host::open(r))?,
        "127.0.0.1:0".parse()?,
    )
    .await?;
    let c = Client::new(&format!("http://{}/graphql/r", svc.address))?;
    let drive = c.create_empty(ph_examples::DRIVE, None).await?.id;
    let key = DocumentKey::main(&drive);
    let file = c.create_empty(ph_examples::SPRINT, None).await?;
    c.execute(&key, &[drive::add_folder("q1", "January", None)])
        .await?;
    c.link(
        &Relationship::new(&key, &file.id, drive::CHILD)
            .metadata(drive::metadata(&file.document_type, Some("q1"))),
    )
    .await?;
    let all = c.drive_nodes(&drive, Parent::Any, None, "", 1).await?;
    assert!(all.has_more);
    let next = c
        .drive_nodes(
            &drive,
            Parent::Any,
            None,
            all.next_cursor.as_deref().unwrap(),
            1,
        )
        .await?;
    assert_ne!(next.results[0].id(), all.results[0].id());
    let top = c.drive_nodes(&drive, Parent::Root, None, "", 10).await?;
    assert_eq!(top.results.len(), 1);
    assert_eq!(top.results[0].name(), "January");
    let files = c
        .drive_nodes(&drive, Parent::Folder("q1"), Some(Kind::File), "", 10)
        .await?;
    assert!(matches!(&files.results[..],[DriveNode::File{id,..}] if id==&file.id));
    let tree = c.descendants(&drive, "q1").await?;
    assert_eq!(tree, [top.results[0].clone(), files.results[0].clone()]);
    assert_eq!(
        c.drive_node(&drive, &file.id).await?,
        Some(files.results[0].clone())
    );
    assert_eq!(c.drive_node(&drive, "missing").await?, None);
    assert_eq!(c.drive_node("missing", &file.id).await?, None);
    assert!(c.descendants("missing", "q1").await?.is_empty());
    assert!(
        c.drive_nodes("missing", Parent::Any, None, "", 10)
            .await?
            .results
            .is_empty()
    );
    svc.stop().await
}

#[tokio::test]
async fn signed_remote_calls_retain_receipts_scopes_events_and_cursor_order() -> Result<()> {
    let mut models = ph_examples::registry()?;
    ph_system_models::register(&mut models)?;
    let r = ph_reactor::Reactor::memory(models)?;
    let svc = ph_api::serve(
        ph_api::Api::new(ph_api::Host::open(r.clone()))?,
        "127.0.0.1:0".parse()?,
    )
    .await?;
    let peer = Client::new(&format!("http://{}/graphql/r", svc.address))?;
    let hub = peer.create_empty(ph_system_models::DRIVE, None).await?;
    let peer = peer.for_drive(&hub.id)?;
    let file = peer
        .create_empty(ph_examples::SPRINT, Some(&hub.id))
        .await?;
    let key = DocumentKey::main(&file.id);
    assert_eq!(
        peer.find(Some(ph_examples::SPRINT), Some(&hub.id), "main", "", 1)
            .await?
            .items[0]
            .id,
        key.document_id
    );
    assert_eq!(
        peer.edges(&key, true, None, "", 5).await?.items[0].source_id,
        hub.id
    );
    let mut changes = peer.changes(Some(ph_examples::SPRINT), None).await?;
    let user = ph_signing::Identity::ephemeral();
    let sign = |goal: &str| -> Result<Action> {
        let mut a = Action::new("SET_GOAL", json!({"goal":goal}));
        user.sign(&file.id, &mut a, "")?;
        Ok(a)
    };
    let edited = peer.execute(&key, &[sign("Start")?]).await?;
    assert_eq!(edited.state["global"]["goal"], "Start");
    let job = peer.submit(&key, &[sign("Ship")?]).await?;
    let ready = peer.wait(&job.id, Duration::from_secs(5)).await?;
    let after = peer
        .read(
            &key,
            Some(&["global".to_string()]),
            Some(&ready.consistency_token),
        )
        .await?;
    assert_eq!(after.document.state["global"]["goal"], "Ship");
    assert!(after.document.state.get("local").is_none());
    assert!(after.document.state["document"]["version"].is_number());
    let jobs = peer
        .batch(&[
            Plan {
                key: "one".into(),
                document_id_or_slug: file.id.clone(),
                branch: "main".into(),
                scope: "global".into(),
                actions: vec![sign("First")?],
                depends_on: vec![],
            },
            Plan {
                key: "two".into(),
                document_id_or_slug: file.id.clone(),
                branch: "main".into(),
                scope: "global".into(),
                actions: vec![sign("Second")?],
                depends_on: vec!["one".into()],
            },
        ])
        .await?;
    assert_eq!(jobs.len(), 2);
    assert_eq!(peer.get(&key).await?.state["global"]["goal"], "Second");
    let mut cursor = String::new();
    let mut count = 0;
    loop {
        let page = peer
            .operations(&key, &Filter::default(), &cursor, 1)
            .await?;
        assert_eq!(page.has_previous_page, !cursor.is_empty());
        if cursor.is_empty() {
            assert_eq!(page.items.len(), 2)
        }
        for op in &page.items {
            op.validate(&key)?;
            ph_signing::verify_for(&file.id, "main", &op.action)?;
            count += 1;
        }
        let Some(next) = page.next(&cursor)? else {
            break;
        };
        cursor = next.to_owned();
    }
    assert_eq!(count, 6);
    let event = tokio::time::timeout(Duration::from_secs(4), changes.next())
        .await?
        .unwrap()?;
    assert_eq!(event["documents"][0]["id"], file.id);
    drop(changes);
    svc.stop().await
}

#[tokio::test]
async fn signed_document_drive_keeps_relationships_and_explicit_file_records_together() -> Result<()>
{
    use ph_remote::{Creation, Identity};
    use ph_system_models::document_drive;
    let mut registry = ph_model::Registry::new();
    registry.register(ph_examples::sprint()?)?;
    registry.register(document_drive::model()?)?;
    let r = ph_reactor::Reactor::memory(registry)?;
    let svc = ph_api::serve(
        ph_api::Api::new(ph_api::Host::open(r.clone()))?,
        "127.0.0.1:0".parse()?,
    )
    .await?;
    let c = Client::new(&format!("http://{}/graphql/r", svc.address))?;
    let w = c.writer().signed_by(Identity::ephemeral());
    let hub = c.create_empty(document_drive::ID, None).await?;
    let key = DocumentKey::main(&hub.id);
    let drive = w.drive(&hub.id);
    let top = drive.mkdir("Current", None).await?;
    let sub = drive.mkdir("Meetings", Some(&top.id)).await?;
    let draft = w
        .new_document(
            &ph_examples::sprint()?,
            Creation {
                name: "Q1".to_owned(),
                ..Default::default()
            },
            None,
        )
        .await?;
    let file = w.create(&draft, None).await?;
    let placed = drive.add(&file.id, Some(&top.id)).await?;
    assert_eq!(placed.name, "Q1");
    assert_eq!(placed.parent_folder, Some(top.id.clone()));
    let moved = drive.move_node(&file.id, Some(&sub.id)).await?;
    assert_eq!(moved.parent_folder, Some(sub.id.clone()));
    assert_eq!(drive.rename(&file.id, "Planning").await?.name, "Planning");
    let draft = w
        .new_document(
            &ph_examples::sprint()?,
            Creation {
                name: "Q2".to_owned(),
                ..Default::default()
            },
            Some(&hub.id),
        )
        .await?;
    let second = drive.add_draft(&draft, Some(&sub.id)).await?;
    // A document without a name gets a node with its ID.
    let unnamed = drive.create(ph_examples::SPRINT, "", Some(&sub.id)).await?;
    assert_eq!(unnamed.name, "");
    let current = r.local().require(&key).await?;
    assert_eq!(current.relationships.len(), 3);
    let nodes = current.state["global"]["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 5);
    let node = nodes.iter().find(|node| node["id"] == json!(unnamed.id));
    assert_eq!(node.unwrap()["name"], json!(unnamed.id));
    assert_eq!(r.replay(&key).await?.document, current);
    assert_eq!(drive.detach(&top.id).await?, 5);
    let cleared = r.local().require(&key).await?;
    assert!(cleared.relationships.is_empty());
    assert_eq!(cleared.state["global"]["nodes"], json!([]));
    assert_eq!(r.replay(&key).await?.document, cleared);
    assert_eq!(c.get(&DocumentKey::main(&file.id)).await?.name, "Planning");
    assert_eq!(c.get(&DocumentKey::main(&second.id)).await?.name, "Q2");
    svc.stop().await
}
