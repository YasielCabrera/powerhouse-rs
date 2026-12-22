use anyhow::Result;
use ph_sdk::{
    Action, Client, Creation, Filter, GLOBAL, Grant, Principal, Propagation, Reactor, Registry,
    Subject,
    system_models::{self, document_drive},
};
use serde_json::json;

fn client() -> Result<Client> {
    let mut registry = Registry::new();
    system_models::register(&mut registry)?;
    registry.register(document_drive::model()?)?;
    registry.register(ph_examples::sprint()?)?;
    Ok(Reactor::memory(registry)?.into())
}

#[tokio::test]
async fn structured_and_relationship_drives_share_one_child_and_keep_independent_locations()
-> Result<()> {
    let c = client()?;
    let key = c.create_named(document_drive::ID, "Library").await?.key();
    let root = c.drive(&key);
    let team = c.drive(&c.create_named(system_models::DRIVE, "Team").await?.key());
    let folder = root.mkdir("Drafts", None).await?;
    let nested = root.mkdir("March", Some(&folder.id)).await?;
    let file = root
        .create(ph_examples::SPRINT, "Plan", Some(&nested.id))
        .await?;
    let id = &file.header.id;
    let external = team.mkdir("Pinned", None).await?;
    team.add(&file, Some(&external.id)).await?;
    root.rename(&folder.id, "Review").await?;
    root.rename(id, "Launch").await?;
    assert_eq!(team.node(id).await?.name, "Launch");
    root.move_node(id, None).await?;
    assert!(root.node(id).await?.parent_folder.is_none());
    assert_eq!(team.node(id).await?.parent_folder, Some(external.id));
    let doc = c.read().require(&key).await?;
    assert_eq!(doc.state[GLOBAL]["nodes"][0]["name"], "Review");
    assert_eq!(doc.state[GLOBAL]["nodes"][2]["name"], "Launch");
    assert_eq!(doc.state[GLOBAL]["nodes"][2]["parentFolder"], json!(null));
    assert_eq!(doc.relationships.len(), 1);
    assert!(root.move_node(&folder.id, Some(&nested.id)).await.is_err());
    root.move_node(id, Some(&nested.id)).await?;
    let copy = root.copy(&folder.id, None, Some("Archive")).await?;
    assert_eq!(root.listing().await?.descendants(&copy.id).len(), 3);
    assert_eq!(root.remove(&folder.id, false).await?, 3);
    assert!(root.node(id).await.is_err());
    assert_eq!(team.node(id).await?.name, "Launch");
    root.add(&file, None).await?;
    assert_eq!(root.node(id).await?.name, "Launch");
    c.delete(&file.key(), Propagation::Orphan).await?;
    assert!(team.node(id).await.is_err());
    assert!(root.node(id).await.is_err());
    assert_eq!(root.remove(&copy.id, true).await?, 3);
    let replay = c.reactor().replay(&key).await?.document;
    assert_eq!(replay.state[GLOBAL]["nodes"], json!([]));
    assert!(replay.relationships.is_empty());
    Ok(())
}

#[tokio::test]
async fn placement_alone_never_authorizes_visibility_or_child_deletion() -> Result<()> {
    let c = client()?;
    let key = c.create_named(document_drive::ID, "Team").await?.key();
    let root = c.drive(&key);
    let file = c.create_named(ph_examples::SPRINT, "Unrelated").await?;
    let id = &file.header.id;
    c.apply(
        &key,
        Action::new(
            "ADD_FILE",
            json!({"id":id,"name":"Detached","documentType":ph_examples::SPRINT}),
        ),
    )
    .await?;
    assert!(root.node(id).await.is_err());
    assert!(root.remove(id, true).await.is_err());
    root.add(&file, None).await?;
    assert_eq!(root.node(id).await?.name, "Unrelated");
    let private = root
        .create_protected(ph_examples::SPRINT, "Private", None)
        .await?;
    let reader = c.as_subject(Subject::default());
    assert!(
        ph_sdk::listing(&reader, &key)
            .await?
            .get(&private.header.id)
            .is_none()
    );
    assert!(root.node(&private.header.id).await.is_ok());
    Ok(())
}

#[tokio::test]
async fn denied_placement_is_checked_before_publishing_a_file() -> Result<()> {
    let c = client()?;
    let key = c
        .create_with_policy(
            document_drive::ID,
            None,
            Creation::default(),
            vec![
                c.owner_grant(),
                Grant::execute("read-only-files", Principal::Anyone, GLOBAL)
                    .operations(&["ADD_FILE"])
                    .deny(),
            ],
        )
        .await?
        .document()
        .await?
        .key();
    let root = c.drive(&key);
    let failed = root.create(ph_examples::SPRINT, "Blocked", None).await;
    assert!(failed.unwrap_err().to_string().contains("ActionDenied"));
    assert_eq!(c.read().find(&Filter::default()).await?.len(), 1);
    assert!(c.read().require(&key).await?.relationships.is_empty());
    Ok(())
}

#[tokio::test]
async fn connect_can_start_from_a_partial_state_and_assign_a_display_name() -> Result<()> {
    let c = client()?;
    let mut draft = c.new_document(document_drive::ID, None, Creation {
        initial_state: Some(json!({"global":{"name":"Research"},"local":{"availableOffline":true},"document":{"version":297}})),
        ..Default::default()
    })?;
    assert_eq!(draft["state"], draft["initialState"]);
    assert_eq!(draft["state"]["document"]["version"], 1);
    assert_eq!(draft["state"]["local"]["sharingType"], "private");
    assert_eq!(draft["state"]["local"]["availableOffline"], true);
    assert_eq!(draft["state"]["global"]["nodes"], json!([]));
    draft["header"]["name"] = json!("Research");
    let drive = c.create_document(&draft).await?.document().await?;
    assert_eq!(drive.header.name, "Research");
    assert_eq!(drive.state["global"]["name"], "Research");
    assert_eq!(drive.state["local"]["availableOffline"], true);
    assert!(
        c.new_document(
            document_drive::ID,
            None,
            Creation {
                initial_state: Some(json!({"bad":{"key":1}})),
                ..Default::default()
            }
        )
        .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn disabled_policy_evaluation_does_not_block_moves_or_cascades() -> Result<()> {
    use ph_sdk::{DOCUMENT, FeatureFlags, Protocol, Relationship};
    let replay = Protocol {
        feature_flags: Some(FeatureFlags {
            undo_v3: Some(true),
            ..Default::default()
        }),
        ..Default::default()
    }
    .resolve()?;
    let r = Reactor::builder(ph_examples::registry()?)
        .config(ph_reactor::Config {
            replay,
            ..Default::default()
        })
        .build()?;
    let c = Client::from(r);
    let src = c.create_named(ph_examples::DRIVE, "source").await?.key();
    let dst = c.create_named(ph_examples::DRIVE, "dest").await?.key();
    let file = c.create_named(ph_examples::SPRINT, "linked").await?.key();
    let edge = Relationship::new(&src, &file.document_id, "child");
    c.link(&edge).await?;
    let err = c
        .read()
        .evaluate(&src, DOCUMENT, "DELETE_DOCUMENT", None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("AUTH_EVALUATION_UNSUPPORTED"));
    c.move_link(&edge, &dst).await?;
    assert_eq!(c.delete(&src, Propagation::Cascade).await?, 1);
    assert!(c.read().get(&file).await?.is_some());
    assert_eq!(c.delete(&dst, Propagation::Cascade).await?, 2);
    assert!(c.read().get(&file).await?.is_none());
    Ok(())
}
