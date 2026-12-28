use anyhow::Result;
use futures::StreamExt;
use ph_sdk::{
    AUTH, Action, Archive, CancellationToken, Client, DocumentKey, Fault, GLOBAL, Reactor, Subject,
    Update, system_models,
};
use serde_json::json;

fn client() -> Result<Client> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    Ok(Reactor::memory(registry)?.into())
}
#[tokio::test]
async fn native_models_watches_cancellation_and_zip() -> Result<()> {
    let c = client()?;
    let sprint = c
        .create_typed::<ph_examples::Sprint>(ph_examples::SPRINT, "Sprint")
        .await?;
    let cancel = CancellationToken::new();
    let mut changes = c.watch(Some(sprint.key.clone()), cancel.clone());
    assert!(matches!(
        changes.next().await.transpose()?,
        Some(Update::Changed { .. })
    ));
    let value = sprint
        .send("ADD_TASK", json!({"id":"todo","title":"Portable"}))
        .await?;
    assert_eq!(value.tasks[0].title, "Portable");
    let event = changes.next().await.transpose()?.unwrap();
    assert!(
        matches!(event,Update::Changed{document,..} if document.state[GLOBAL]["tasks"][0]["title"]=="Portable")
    );
    cancel.cancel();
    assert!(changes.next().await.is_none());
    c.editor(&sprint.key, Some("lab/editor")).await?;
    c.slug(&sprint.key, "checklist").await?;
    let archive = c.export(&sprint.key).await?;
    assert_eq!(archive.operations[ph_sdk::HEADER].len(), 2);
    let read = c.read().require(&sprint.key).await?.as_ph_document();
    assert_eq!(read["operations"][GLOBAL], json!([]));
    assert_eq!(read["initialState"], read["state"]);
    assert_eq!(read["initialState"][GLOBAL], json!(value));
    assert_eq!(archive.initial_state[GLOBAL]["tasks"], json!([]));
    assert_eq!(archive.operations[GLOBAL].len(), 1);
    let mut imported = Archive::decode(&archive.encode()?)?;
    imported.state = Some(json!({"global":{"tasks":[]}}));
    let other = client()?;
    let doc = other.import(imported).await?.document().await?;
    assert_eq!(doc.state[GLOBAL], json!(value));
    assert_eq!(doc.header.meta["preferredEditor"], "lab/editor");
    assert_eq!(doc.header.slug, "checklist");
    let mut bad = Archive::decode(&archive.encode()?)?;
    bad.operations.get_mut(GLOBAL).unwrap()[0].action.input["title"] = "tampered".into();
    assert!(other.import(bad).await.is_err());
    let mut differs = Archive::decode(&archive.encode()?)?;
    let last = differs.operations.get_mut(GLOBAL).unwrap().last_mut();
    last.unwrap().hash = "another state".into();
    let fresh = client()?;
    let error = fresh.import(differs).await.err().unwrap();
    assert!(error.to_string().starts_with("HashMismatchError"));
    assert!(fresh.read().get(&sprint.key).await?.is_none());
    let bare: Client = Reactor::memory(ph_sdk::Registry::default())?.into();
    let error = bare.import(archive).await.err().unwrap();
    assert!(error.to_string().starts_with("ModelUnavailable"));
    assert!(bare.read().get(&sprint.key).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn drive_files_and_folders_remain_independent_of_state_hash() -> Result<()> {
    let c = client()?;
    let root = c.create_named(system_models::DRIVE, "Work").await?;
    let drive = c.drive(&root.key());
    let folder = drive.mkdir("Projects", None).await?;
    let child = drive
        .create(ph_examples::SPRINT, "First", Some(&folder.id))
        .await?;
    let key = child.key();
    let id = &key.document_id;
    assert_eq!(
        drive.node(id).await?.parent_folder.as_ref(),
        Some(&folder.id)
    );
    let sub = drive.mkdir("Sub", Some(&folder.id)).await?;
    drive.move_node(id, Some(&sub.id)).await?;
    assert!(drive.move_node(&folder.id, Some(&sub.id)).await.is_err());
    let copy = drive.copy(&folder.id, None, Some("Second")).await?;
    assert_eq!(drive.listing().await?.descendants(&copy.id).len(), 3);
    drive.rename(id, "Updated").await?;
    assert_eq!(c.read().require(&key).await?.header.name, "Updated");
    assert_eq!(drive.remove(&folder.id, true).await?, 3);
    assert!(c.read().get(&key).await?.is_none());
    assert_eq!(drive.listing().await?.list(None, None).len(), 3);
    assert_eq!(
        c.read().require(&root.key()).await?.hash(GLOBAL),
        root.hash(GLOBAL)
    );
    Ok(())
}

#[tokio::test]
async fn alias_grouped_undo_redo_and_copy() -> Result<()> {
    let c = client()?;
    let doc = c.create_named(ph_examples::SPRINT, "Title").await?;
    let k = doc.key();
    c.slug(&k, "sprint").await?;
    assert_eq!(
        c.read().require(&DocumentKey::main("sprint")).await?.key(),
        k
    );
    let actions = vec![
        Action::new("SET_GOAL", json!({"goal":"x"})),
        Action::new("RENAME_SPRINT", json!({"name":"y"})),
    ];
    let changed = c.group(&k, actions).await?.document().await?;
    assert_eq!(c.undo(&k, GLOBAL).await?.state, doc.state);
    assert_eq!(c.redo(&k, GLOBAL).await?.state, changed.state);
    let copy = c.duplicate(&k, "Copy").await?;
    assert_eq!(copy.state, changed.state);
    assert_ne!(copy.key(), k);
    assert!(c.slug(&copy.key(), "sprint").await.is_err());
    Ok(())
}

#[tokio::test]
async fn membership_revocation_removes_current_access_without_rewriting_the_past() -> Result<()> {
    let c = client()?;
    let group = c.create_named(system_models::GROUP, "Team").await?;
    let doc = c.create_named(ph_examples::SPRINT, "Plan").await?;
    let key = doc.key();
    let member = c.reactor().identity().user().address.clone();
    c.apply(
        &group.key(),
        Action::new("ADD_MEMBER", json!({"address":member})),
    )
    .await?;
    let guest = c.as_subject(Subject {
        address: Some(member.clone()),
        key: None,
    });
    let grant = |op: &str| json!({"id":op,"effect":"allow","description":"Team access","principal":{"group":group.header.id},"capability":{"can":op,"scope":"global"}});
    let init = Action::scoped(
        AUTH,
        "INITIALIZE_AUTH",
        json!({"version":1,"grants":[grant("read"),grant("execute")]}),
    );
    c.execute(&key, vec![init])
        .await?
        .readable()
        .await?
        .ensure_applied()?;
    let first = c
        .apply(&key, Action::new("SET_GOAL", json!({"goal":"visible"})))
        .await?;
    assert_eq!(guest.require(&key).await?.state[GLOBAL]["goal"], "visible");
    assert!(guest.require(&key).await?.state.get("local").is_none());
    assert!(!guest.can_export(&guest.require(&key).await?).await?);
    assert!(c.export(&key).await.is_err());
    c.apply(
        &group.key(),
        Action::new("REMOVE_MEMBER", json!({"address":member})),
    )
    .await?;
    assert!(guest.get(&key).await?.is_none());
    let denied = c
        .execute(
            &key,
            vec![Action::new("SET_GOAL", json!({"goal":"invisible"}))],
        )
        .await?
        .readable()
        .await;
    assert!(Fault::ACTION_DENIED.caused(&denied.unwrap_err()));
    assert_eq!(
        c.reactor().rebuild(&key).await?.state[GLOBAL],
        first.state[GLOBAL]
    );
    Ok(())
}

#[tokio::test]
async fn a_rejected_operation_does_not_fail_the_import_of_its_document() -> Result<()> {
    let c = client()?;
    let doc = c.create_named(ph_examples::SPRINT, "Sprint").await?;
    let key = doc.key();
    let missing = Action::new("COMPLETE_TASK", json!({"id":"missing"}));
    c.execute(&key, vec![missing]).await?.readable().await?;
    let goal = Action::new("SET_GOAL", json!({"goal":"Ship"}));
    c.execute(&key, vec![goal]).await?.readable().await?;
    let recorded = c.export(&key).await?;
    // Another program can leave the error out of the file.
    let mut silent = c.export(&key).await?;
    silent.operations.get_mut(GLOBAL).unwrap()[0].error = None;
    for archive in [recorded, silent] {
        let target = client()?;
        // The second import adds nothing and reports the same.
        for _ in 0..2 {
            let imported = target.import_bytes(&archive.encode()?).await?;
            assert_eq!(imported.rejected, 1);
            assert_eq!(imported.document.state[GLOBAL]["goal"], "Ship");
        }
        let history = target.reactor().history(&key).await?;
        let stored = history.stream(GLOBAL);
        assert_eq!(stored.len(), 2);
        let error = stored[0].error.as_deref().unwrap_or_default();
        assert!(error.contains("MissingTask"), "{error}");
    }
    Ok(())
}
