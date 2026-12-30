use crate::watched;
use anyhow::Result;
use ph_sdk::{
    Action, CancellationToken, Client, Creation, DocumentKey, Filter, GLOBAL, Grant, Principal,
    Propagation, Reactor, Registry, Relationship, Subject,
    rebuild::EarlierDrive,
    system_models::{self, document_drive},
};
use ph_store::MemoryStore;
use serde_json::json;
use std::{collections::BTreeSet, sync::Arc};
use watched::{Pause, Watched};

fn client() -> Result<Client> {
    client_of(Arc::new(MemoryStore::default()))
}
fn client_of(store: Arc<dyn ph_store::Store>) -> Result<Client> {
    let mut registry = Registry::new();
    system_models::register(&mut registry)?;
    registry.register(document_drive::model()?)?;
    registry.register(ph_examples::sprint()?)?;
    Ok(Reactor::builder(registry).store(store).build()?.into())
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
    let nodes = doc.state[GLOBAL]["nodes"].as_array().unwrap();
    let node = |id: &str| nodes.iter().find(|n| n["id"] == id).unwrap();
    assert_eq!(node(&folder.id)["name"], "Review");
    assert_eq!(node(id)["name"], "Launch");
    assert_eq!(node(id)["parentFolder"], json!(null));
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

/// A peer can make one, and TypeScript copies it as it is.
#[tokio::test]
async fn a_folder_with_unnamed_nodes_can_be_copied() -> Result<()> {
    let c = client()?;
    let key = c.create_named(system_models::DRIVE, "Team").await?.key();
    let root = c.drive(&key);
    let folder = root.mkdir("Drafts", None).await?;
    let nested = json!({"folderId":"nested","name":"","parentFolderId":folder.id});
    c.apply(&key, Action::scoped("document", "ADD_FOLDER", nested))
        .await?;
    root.create(ph_examples::SPRINT, "", Some("nested")).await?;
    let copy = root.copy(&folder.id, None, None).await?;
    assert_eq!(root.listing().await?.descendants(&copy.id).len(), 3);
    let copy = root.copy("nested", None, None).await?;
    assert_eq!(root.listing().await?.descendants(&copy.id).len(), 2);
    let refused = root.copy(&folder.id, None, Some(" ")).await.unwrap_err();
    assert_eq!(refused.to_string(), "missing node name");
    Ok(())
}

/// The person cancels it, or a source goes away after the check of all of them.
#[tokio::test]
async fn a_copy_that_stops_leaves_no_document_without_a_place() -> Result<()> {
    for (cancelled, branch) in [(true, "main"), (false, "main"), (true, "draft")] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let c = client_of(store.clone())?;
        let team = Creation {
            name: "Team".into(),
            branch: branch.into(),
            ..Default::default()
        };
        let made = c.create(system_models::DRIVE, team).await?;
        let key = made.document().await?.key();
        let root = c.drive(&key);
        let folder = root.mkdir("Plans", None).await?;
        for name in ["One", "Two", "Three"] {
            let place = Some(folder.id.as_str());
            root.create(ph_examples::SPRINT, name, place).await?;
        }
        let documents = async || {
            let filter = Filter {
                branch: Some(branch.into()),
                ..Default::default()
            };
            let found = c.read().find(&filter).await?;
            let ids = found.into_iter().map(|doc| doc.header.id);
            anyhow::Ok(ids.collect::<BTreeSet<_>>())
        };
        let mut expected = documents().await?;
        let listing = root.listing().await?;
        let last = listing.descendants(&folder.id).last().unwrap().id.clone();

        let pause = Pause {
            namespace: "reactor.view",
            read: Default::default(),
            resume: Default::default(),
        };
        *store.gate.lock().unwrap() = Some(pause.clone());
        let stop = CancellationToken::new();
        let copy = {
            let (root, stop, id) = (c.drive(&key), stop.clone(), folder.id.clone());
            tokio::spawn(async move { root.put_copy(&id, None, "Copy", &stop).await })
        };
        // The first document is about to get into the store.
        pause.read.notified().await;
        if cancelled {
            stop.cancel();
        } else {
            let last = DocumentKey::new(&last, branch);
            c.delete(&last, Propagation::Orphan).await?;
            expected.remove(&last.document_id);
        }
        pause.resume.notify_one();
        let error = copy.await?.err().expect("the copy stopped").to_string();
        assert_eq!(error.contains("cancelled"), cancelled, "{error}");
        assert!(!error.contains("without a place"), "{error}");
        assert_eq!(documents().await?, expected);
        let left = root.listing().await?;
        assert!(left.list(None, None).iter().all(|node| node.name != "Copy"));
    }
    Ok(())
}

/// A document can belong to a drive without a node, when the drive refused its
/// name. A file can also be named by its slug.
#[tokio::test]
async fn a_child_without_a_node_can_be_removed() -> Result<()> {
    for model in [document_drive::ID, system_models::DRIVE] {
        let c = client()?;
        let key = c.create_named(model, "Team").await?.key();
        let root = c.drive(&key);
        let slugged = async |slug: &str| {
            let options = Creation {
                slug: slug.into(),
                ..Creation::default()
            };
            anyhow::Ok(
                c.create(ph_examples::SPRINT, options)
                    .await?
                    .document()
                    .await?,
            )
        };
        let is_child = async |id: &str| {
            let sources = c.read().sources(&DocumentKey::main(id), None).await?;
            anyhow::Ok(sources.iter().any(|edge| edge.source_id == key.document_id))
        };
        for (slug, delete, by_slug) in [("a", true, false), ("b", true, true), ("c", false, false)]
        {
            let doc = slugged(slug).await?;
            let id = &doc.header.id;
            c.link(&Relationship::new(&key, id, "child")).await?;
            let name = if by_slug { slug } else { id };
            assert_eq!(root.remove(name, delete).await?, 1);
            assert_eq!(c.read().get(&doc.key()).await?.is_none(), delete);
            assert!(!is_child(id).await?);
        }
        let file = slugged("file").await?;
        root.add(&file, None).await?;
        assert_eq!(root.remove("file", true).await?, 1);
        assert!(root.listing().await?.list(None, None).is_empty());

        // This one belongs to something else.
        let other = slugged("other").await?;
        c.link(&Relationship::new(&key, &other.header.id, "reference"))
            .await?;
        for name in ["other", other.header.id.as_str(), "nobody"] {
            for delete in [true, false] {
                let refused = root.remove(name, delete).await.unwrap_err();
                assert_eq!(refused.to_string(), "NodeNotFoundError");
            }
        }
        assert!(c.read().get(&other.key()).await?.is_some());
    }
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

#[tokio::test]
async fn a_relationship_keeps_its_metadata_and_moves_more_than_once() -> Result<()> {
    use ph_sdk::{DOCUMENT, Fault, Relationship};
    let c = client()?;
    let mut keys = vec![];
    for name in ["From", "To", "Item"] {
        keys.push(c.create_named(ph_examples::SPRINT, name).await?.key());
    }
    let [from, to, item] = keys.try_into().unwrap();
    let edge = |source, order: u32| {
        Relationship::new(source, &item.document_id, "ref").metadata(json!({"order": order}))
    };
    let metadata = async |source| {
        let edges = c.read().edges(source, false, None).await?;
        anyhow::Ok(
            edges
                .into_iter()
                .map(|edge| edge.metadata)
                .collect::<Vec<_>>(),
        )
    };
    let revision = async || {
        let document = c.read().require(&from).await?;
        anyhow::Ok(document.revisions[DOCUMENT])
    };

    let before = revision().await?;
    let error = c.update_link(&edge(&from, 1)).await.unwrap_err();
    assert!(Fault::RELATIONSHIP_NOT_FOUND.caused(&error));
    assert_eq!(revision().await?, before);

    c.link(&edge(&from, 1)).await?;
    c.link(&edge(&from, 99)).await?;
    assert_eq!(metadata(&from).await?, [json!({"order": 1})]);
    c.update_link(&edge(&from, 2)).await?;
    assert_eq!(metadata(&from).await?, [json!({"order": 2})]);

    // To the same parent, to another one, and once more.
    let plain = Relationship::new(&from, &item.document_id, "ref");
    c.move_link(&plain, &from).await?;
    assert_eq!(metadata(&from).await?, [json!({"order": 2})]);
    for _ in 0..2 {
        c.move_link(&plain, &to).await?;
        assert!(metadata(&from).await?.is_empty());
        assert_eq!(metadata(&to).await?, [json!({"order": 2})]);
    }
    let error = c.update_link(&edge(&from, 3)).await.unwrap_err();
    assert!(Fault::RELATIONSHIP_NOT_FOUND.caused(&error));
    Ok(())
}

#[tokio::test]
async fn equal_names_get_the_numbers_and_the_order_of_typescript() -> Result<()> {
    let c = client()?;
    let key = c.create_named(system_models::DRIVE, "Team").await?.key();
    let drive = c.drive(&key);
    let first = drive.mkdir("Docs", None).await?;
    assert_eq!(drive.mkdir("Docs", None).await?.name, "Docs (2)");
    let file = drive.create(ph_examples::SPRINT, "Docs", None).await?;
    let names = async || {
        let listing = drive.listing().await?;
        let nodes = listing.list(Some(None), None).into_iter();
        anyhow::Ok(nodes.map(|node| node.name.clone()).collect::<Vec<_>>())
    };
    assert_eq!(names().await?, ["Docs", "Docs (2)", "Docs (3)"]);
    drive.rename(&first.id, "Other").await?;
    assert_eq!(names().await?, ["Other", "Docs (2)", "Docs (3)"]);
    // A rename to the same name takes the number that is free now.
    drive.rename(&file.header.id, "Docs").await?;
    assert_eq!(names().await?, ["Other", "Docs (2)", "Docs"]);
    assert!(drive.move_node(&first.id, Some(&first.id)).await.is_err());

    // Rows of a peer are never refused: a cycle, a second add and no parent.
    let row = |kind: &str, id: &str, parent: &str| {
        let input = json!({"folderId":id,"name":"Loop","parentFolderId":parent});
        Action::scoped("document", kind, input)
    };
    let rows = vec![
        row("ADD_FOLDER", "a", "b"),
        row("ADD_FOLDER", "b", "a"),
        row("ADD_FOLDER", "b", "a"),
        row("UPDATE_FOLDER", "missing", "a"),
    ];
    let handle = c.execute(&key, rows).await?;
    handle.readable().await?.ensure_applied()?;
    assert_eq!(names().await?.len(), 3);
    assert_eq!(drive.listing().await?.list(None, None).len(), 5);
    assert_eq!(drive.remove("a", false).await?, 2);

    // Earlier versions stored folders by id and files only as relationships.
    let doc = c.read().require(&key).await?;
    let mut stored = json!(doc);
    let folder = json!({"id":"old","name":"Old","driveId":key.document_id,"kind":"folder",
        "parentFolder":null});
    stored["folders"] = json!({"old":folder});
    let stored: ph_sdk::Document = serde_json::from_value(stored)?;
    let layout = ph_sdk::DriveLayout::read(&stored)?;
    let id = file.header.id.clone();
    let documents = [(id.clone(), file.clone())].into();
    let listing = layout.listing(&documents)?;
    assert_eq!(listing.get("old").unwrap().name, "Old");
    assert_eq!(listing.get(&id).unwrap().name, "Docs");
    Ok(())
}

/// The reads of a copy of an earlier drive with this number of files.
async fn copied(files: usize) -> Result<usize> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let c = client_of(store.clone())?;
    let mut nodes = vec![json!({"id":"folder","name":"Folder","kind":"folder"})];
    for n in 0..files {
        let name = format!("File {n}");
        let file = c.create_named(ph_examples::SPRINT, &name).await?;
        nodes.push(json!({"id":file.header.id,"name":name,
            "kind":"file","parentFolder":(n % 2 == 0).then_some("folder")}));
    }
    let earlier: EarlierDrive = serde_json::from_value(json!({
        "id":"earlier","slug":"earlier","name":"Earlier","nodes":nodes,
        "type":system_models::DRIVE}))?;
    store.take();
    let id = earlier.rebuild(&c).await?;
    let read = store.take().read;
    let drive = c.drive(&ph_sdk::DocumentKey::main(&id));
    let listing = drive.listing().await?;
    assert_eq!(listing.list(None, None).len(), files + 1);
    assert_eq!(listing.descendants("folder").len(), files.div_ceil(2) + 1);
    Ok(read)
}

#[tokio::test]
async fn the_copy_of_an_earlier_drive_grows_with_its_files_only() -> Result<()> {
    let (small, large) = tokio::try_join!(copied(40), copied(80))?;
    assert!(large * 10 <= small * 21, "{small} reads and then {large}");
    Ok(())
}

#[tokio::test]
async fn a_document_without_a_name_gets_a_node_with_its_id() -> Result<()> {
    let c = client()?;
    let key = c.create_named(document_drive::ID, "Files").await?.key();
    let drive = c.drive(&key);
    let file = drive.create(ph_examples::SPRINT, "", None).await?;
    assert_eq!(file.header.name, "");
    let id = &file.header.id;
    assert_eq!(&drive.node(id).await?.name, id);
    // To add it again does not take the name of its node away.
    let named = Action::new("UPDATE_NODE", json!({"id":id,"name":"Plan"}));
    c.apply(&key, named).await?;
    drive.add(&file, None).await?;
    assert_eq!(drive.node(id).await?.name, "Plan");
    let other = c.create_named(ph_examples::SPRINT, "").await?;
    let other = drive.add(&other, None).await?;
    assert_eq!(other.name, other.id);
    Ok(())
}
