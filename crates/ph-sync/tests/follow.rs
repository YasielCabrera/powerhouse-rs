//! An app of a person takes the erasures of its servers.
use anyhow::Result;
use ph_identity::IdentityError;
use ph_reactor::{Admission, Config, PURGE_ACTION, Reactor, Subject};
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Propagation};
use ph_sync::{Access, Envelope, Remote, Role, Row, SyncManager};
use ph_wire::{Coordinates, DOCUMENT, MAIN};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const LIMIT: Duration = Duration::from_secs(6);

fn node() -> Result<(Client, SyncManager)> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    Ok((Client::new(r.clone()), SyncManager::new(r)))
}
async fn sprint(server: &Client, drive: &DocumentKey, name: &str) -> Result<DocumentKey> {
    let drive = server.drive(drive);
    let sprint = drive.create(ph_examples::SPRINT, name, None).await?;
    Ok(sprint.key())
}
async fn erase(server: &Client, key: &DocumentKey) -> Result<()> {
    server.delete(key, Propagation::Orphan).await?;
    server.reactor().purge(&key.document_id).await
}
fn goal(text: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":text}))
}
async fn is_erased(client: &Client, key: &DocumentKey) -> Result<bool> {
    let store = client.reactor().store();
    Ok(store.is_purged(&key.document_id).await?)
}
/// How many operations of the document the store has.
async fn rows(client: &Client, key: &DocumentKey) -> Result<usize> {
    let store = client.reactor().store();
    let rows = store.document(&key.document_id, &key.branch, 0, 256);
    Ok(rows.await?.len())
}

#[tokio::test]
async fn an_erasure_during_an_absence_removes_the_history_and_an_unsent_edit() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let gone = sprint(&server, &drive, "Gone").await?;
    let kept = sprint(&server, &drive, "Kept").await?;
    server.apply(&gone, goal("first text")).await?;
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;
    assert!(rows(&client, &gone).await? > 0);

    client.apply(&gone, goal("unsent text")).await?;
    client.apply(&kept, goal("other text")).await?;
    erase(&server, &gone).await?;
    // The app starts again.
    let sync = SyncManager::new(client.reactor().clone()).follow_erasures();
    sync.recover().await?;
    sync.sync(&remote, &peer, LIMIT).await?;

    assert!(is_erased(&client, &gone).await?);
    assert_eq!(rows(&client, &gone).await?, 0);
    assert!(client.read().get(&gone).await?.is_none());
    let stored = serde_json::to_string(&client.reactor().store().export().await?)?;
    assert!(!stored.contains("first text") && !stored.contains("unsent text"));
    assert!(client.apply(&gone, goal("late text")).await.is_err());
    // The edit of the other document arrived.
    let doc = server.read().require(&kept).await?;
    assert_eq!(doc.state[GLOBAL]["goal"], "other text");
    assert!(hub.marker_pending(&gone.document_id).await?.is_empty());
    assert_eq!(sync.sync(&remote, &peer, LIMIT).await?.received, 0);
    Ok(())
}

#[tokio::test]
async fn an_erasure_waits_for_an_edit_in_the_queue() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let gone = sprint(&server, &drive, "Gone").await?;
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;

    // Nobody runs this edit yet.
    let edit = vec![goal("queued text")];
    let edit = client.reactor().accept(&gone, edit, Admission::Local);
    drop(edit.await?);
    erase(&server, &gone).await?;
    let error = sync.sync(&remote, &peer, LIMIT).await.unwrap_err();
    assert!(format!("{error:#}").contains("PurgeBusyError"), "{error:#}");
    let state = sync.load(Role::Request, "team").await?;
    assert!(state.dead_letters.is_empty());

    assert_eq!(client.reactor().run(&gone).await?, 1);
    sync.sync(&remote, &peer, LIMIT).await?;
    assert!(is_erased(&client, &gone).await?);
    assert_eq!(rows(&client, &gone).await?, 0);
    Ok(())
}

#[tokio::test]
async fn a_document_that_left_the_drive_goes_after_the_drive_too() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;
    let left = sprint(&client, &drive, "Left").await?;
    sync.sync(&remote, &peer, LIMIT).await?;
    let edges = server.read().sources(&left, None).await?;
    assert!(!edges.is_empty());
    for edge in edges {
        let input = json!({"sourceId":edge.source_id,"targetId":edge.target_id,
            "relationshipType":edge.relationship_type});
        let remove = Action::scoped(DOCUMENT, "REMOVE_RELATIONSHIP", input);
        server.apply(&drive, remove).await?;
    }
    sync.sync(&remote, &peer, LIMIT).await?;
    assert!(rows(&client, &left).await? > 0);

    // The erasure of the drive arrives first.
    for key in [&drive, &left] {
        let page = page(&client, &sync, key).await?;
        let receipt = sync.receive(Role::Request, "team", &[page]).await?;
        assert_eq!((receipt.applied, receipt.rejected), (1, 0));
        assert!(is_erased(&client, key).await?);
    }
    Ok(())
}

#[tokio::test]
async fn a_drive_and_its_documents_go_in_any_order() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    // Each marker has a page of its own.
    let peer = hub.with_page_size(1).peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let mut all = vec![];
    for i in 0..6 {
        all.push(sprint(&server, &drive, &format!("Sprint {i}")).await?);
    }
    all.push(drive.clone());
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;
    for key in &all {
        assert!(rows(&client, key).await? > 0);
    }
    for key in &all {
        erase(&server, key).await?;
    }
    let result = sync.sync(&remote, &peer, LIMIT).await?;
    assert_eq!(result.rejected, 0);
    for key in &all {
        assert!(is_erased(&client, key).await?);
        assert_eq!(rows(&client, key).await?, 0);
    }
    Ok(())
}

/// The page of a server with the marker of a document that `client` has.
async fn page(client: &Client, sync: &SyncManager, key: &DocumentKey) -> Result<Envelope> {
    let history = client.read().operations(key, &Default::default()).await?;
    let model = history[0].context.document_type.clone();
    let (other, _) = node()?;
    other.reactor().ingest("copy", &history).await?;
    erase(&other, key).await?;
    let record = other.reactor().marker(&key.document_id).await?.unwrap();
    let row = Row {
        context: Coordinates {
            document_id: key.document_id.clone(),
            document_type: model,
            scope: DOCUMENT.into(),
            branch: MAIN.into(),
            ordinal: 1000,
        },
        operation: record.marker,
    };
    let state = sync.load(Role::Request, "team").await?;
    let channel = state.transport_id();
    Ok(Envelope::operations(
        channel,
        "page".into(),
        vec![],
        vec![row],
    ))
}

#[tokio::test]
async fn a_server_erases_only_what_it_shares() -> Result<()> {
    let (server, hub) = node()?;
    let (second, other_hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?;
    let shared = sprint(&server, &drive.key(), "Shared").await?;
    let other = second.create_named(ph_examples::DRIVE, "Other").await?;
    let theirs = sprint(&second, &other.key(), "Theirs").await?;
    let own = client.create_named(ph_examples::SPRINT, "Own").await?.key();
    let team = Remote::drive("team", &drive.header.id);
    let remote = Remote::drive("other", &other.header.id);
    let peer = other_hub.peer(Subject::default());
    sync.sync(&team, &hub.peer(Subject::default()), LIMIT)
        .await?;
    sync.sync(&remote, &peer, LIMIT).await?;

    for key in [&theirs, &own] {
        let page = page(&client, &sync, key).await?;
        let receipt = sync.receive(Role::Request, "team", &[page]).await?;
        assert_eq!((receipt.applied, receipt.rejected), (0, 1));
        assert!(!is_erased(&client, key).await?);
        assert!(rows(&client, key).await? > 0);
        let state = sync.load(Role::Request, "team").await?;
        let letters = state.dead_letters.into_iter();
        let letters: Vec<_> = letters.map(|l| (l.document_id, l.error_type)).collect();
        assert!(letters.contains(&(key.document_id.clone(), "MARKER_REFUSED".into())));
    }
    let page = page(&client, &sync, &shared).await?;
    let receipt = sync.receive(Role::Request, "team", &[page]).await?;
    assert_eq!((receipt.applied, receipt.rejected), (1, 0));
    assert!(is_erased(&client, &shared).await?);
    // The server of the other document can erase it.
    erase(&second, &theirs).await?;
    sync.sync(&remote, &peer, LIMIT).await?;
    assert!(is_erased(&client, &theirs).await?);
    Ok(())
}

#[tokio::test]
async fn a_host_that_asks_for_accounts_refuses_a_key_without_one() -> Result<()> {
    let (server, hub) = node()?;
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let gone = sprint(&server, &drive, "Gone").await?;
    let away = Arc::new(AtomicBool::new(true));
    let is_away = away.clone();
    let trust = move |action: &Action| {
        if action.kind != PURGE_ACTION {
            return Ok(None::<String>);
        }
        Err(match is_away.load(Ordering::SeqCst) {
            true => IdentityError::Unavailable.into(),
            false => IdentityError::NotAdmitted.into(),
        })
    };
    let config = Config {
        trust_retry: Duration::ZERO,
        ..Default::default()
    };
    let reactor = Reactor::builder(ph_examples::registry()?)
        .trust(Arc::new(trust))
        .config(config)
        .build()?;
    let client = Client::new(reactor.clone());
    let sync = SyncManager::new(reactor).follow_erasures();
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;
    erase(&server, &gone).await?;
    // Without an answer about the key, the same erasure comes again.
    let error = sync.sync(&remote, &peer, LIMIT).await.unwrap_err();
    assert!(
        format!("{error:#}").contains("TRUST_UNAVAILABLE"),
        "{error:#}"
    );
    let state = sync.load(Role::Request, "team").await?;
    assert_eq!(state.dead_letters, []);
    away.store(false, Ordering::SeqCst);
    // The page is here already, so this exchange receives nothing.
    sync.sync(&remote, &peer, LIMIT).await?;
    assert_eq!(sync.sync(&remote, &peer, LIMIT).await?.received, 0);
    let state = sync.load(Role::Request, "team").await?;
    assert_eq!(state.dead_letters[0].error_type, "MARKER_REFUSED");
    assert!(!is_erased(&client, &gone).await?);
    assert!(rows(&client, &gone).await? > 0);
    Ok(())
}

/// Another client of this app sends an erasure to it, as to a server.
#[tokio::test]
async fn a_client_of_the_app_erases_nothing() -> Result<()> {
    let (app, sync) = node()?;
    let (guest, other) = node()?;
    let peer = sync.follow_erasures().peer(Subject::default());
    let other = other.follow_erasures();
    let drive = app.create_named(ph_examples::DRIVE, "Team").await?.key();
    let kept = sprint(&app, &drive, "Kept").await?;
    let remote = Remote::drive("app", &drive.document_id);
    other.sync(&remote, &peer, LIMIT).await?;
    erase(&guest, &kept).await?;
    other.sync(&remote, &peer, LIMIT).await?;
    assert!(is_erased(&guest, &kept).await?);
    assert!(!is_erased(&app, &kept).await?);
    assert!(app.read().get(&kept).await?.is_some());
    Ok(())
}

/// Nothing waits for the server of this channel, and it refused nothing.
async fn is_settled(sync: &SyncManager, id: &str) -> Result<()> {
    let state = sync.load(Role::Request, id).await?;
    assert_eq!(state.held(), 0, "{id}");
    assert_eq!(sync.holds_of(&state).await?, []);
    assert_eq!(state.dead_letters, []);
    Ok(())
}

#[tokio::test]
async fn a_document_in_two_drives_of_a_server_leaves_no_hold() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    // The second server trusts only a key that signs nothing here.
    let strict = hub.clone();
    let strict = strict.with_purge_authorities([client.reactor().identity().did().into()])?;
    for (name, hub) in [("plain", hub), ("strict", strict)] {
        let peer = hub.peer(Subject::default());
        let first = server.create_named(ph_examples::DRIVE, "First").await?;
        let second = server.create_named(ph_examples::DRIVE, "Second").await?;
        let gone = sprint(&server, &first.key(), "Gone").await?;
        let doc = server.read().require(&gone).await?;
        server.drive(&second.key()).add(&doc, None).await?;
        let remotes = [("first", first), ("second", second)];
        let remotes = remotes.map(|(id, drive)| {
            let id = format!("{name}-{id}");
            Remote::drive(&id, &drive.header.id)
        });
        for remote in &remotes {
            sync.sync(remote, &peer, LIMIT).await?;
        }

        erase(&server, &gone).await?;
        for _ in 0..2 {
            for remote in &remotes {
                let result = sync.sync(remote, &peer, LIMIT).await?;
                assert_eq!((result.pushed, result.rejected), (0, 0));
                is_settled(&sync, &remote.id).await?;
            }
        }
        assert!(is_erased(&client, &gone).await?);
        assert!(hub.marker_pending(&gone.document_id).await?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn a_hold_ends_when_its_server_erases_the_document_too() -> Result<()> {
    let (server, hub) = node()?;
    let (second, other) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let gone = sprint(&server, &drive, "Gone").await?;
    let late = sprint(&server, &drive, "Late").await?;
    let copy = Remote::drive("copy", &drive.document_id);
    other.sync(&copy, &peer, LIMIT).await?;
    let others = other.peer(Subject::default());
    let [one, two] = ["one", "two"].map(|id| Remote::drive(id, &drive.document_id));
    sync.sync(&one, &peer, LIMIT).await?;
    sync.sync(&two, &others, LIMIT).await?;

    for key in [&gone, &late] {
        erase(&server, key).await?;
    }
    sync.sync(&one, &peer, LIMIT).await?;
    sync.sync(&two, &others, LIMIT).await?;
    assert!(is_erased(&client, &gone).await?);
    // The second server still has both, and does not take erasures.
    let held = async || Ok::<_, anyhow::Error>(sync.load(Role::Request, "two").await?.held());
    assert_eq!(held().await?, 2);
    is_settled(&sync, "one").await?;
    // The later one arrives first.
    for (key, left) in [(&late, 1), (&gone, 0)] {
        erase(&second, key).await?;
        for _ in 0..2 {
            sync.sync(&two, &others, LIMIT).await?;
            assert_eq!(held().await?, left);
        }
    }
    is_settled(&sync, "two").await
}

#[tokio::test]
async fn a_refusal_ends_when_that_server_erases_the_document_too() -> Result<()> {
    let (server, hub) = node()?;
    let (second, other) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    // It takes erasures, but not those of the first server.
    let key = second.reactor().identity().did().to_owned();
    let other = other.with_purge_authorities([key])?;
    let (peer, others) = (hub.peer(Subject::default()), other.peer(Subject::default()));
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let gone = sprint(&server, &drive, "Gone").await?;
    let copy = Remote::drive("copy", &drive.document_id);
    other.sync(&copy, &peer, LIMIT).await?;
    let [one, two] = ["one", "two"].map(|id| Remote::drive(id, &drive.document_id));
    sync.sync(&one, &peer, LIMIT).await?;
    sync.sync(&two, &others, LIMIT).await?;

    erase(&server, &gone).await?;
    sync.sync(&one, &peer, LIMIT).await?;
    for _ in 0..2 {
        sync.sync(&two, &others, LIMIT).await?;
        let state = sync.load(Role::Request, "two").await?;
        assert_eq!(state.held(), 1);
        assert_eq!(state.dead_letters[0].error_type, "MARKER_REFUSED");
    }
    assert!(!is_erased(&second, &gone).await?);

    erase(&second, &gone).await?;
    for _ in 0..3 {
        sync.sync(&two, &others, LIMIT).await?;
        is_settled(&sync, "two").await?;
    }
    let state = other.load(Role::Serve, "two").await?;
    assert_eq!(state.dead_letters, []);
    assert!(is_erased(&client, &gone).await?);
    Ok(())
}

#[tokio::test]
async fn a_server_that_gets_an_erased_document_later_hears_of_the_erasure() -> Result<()> {
    let (server, hub) = node()?;
    let (second, other) = node()?;
    let (_, sync) = node()?;
    let sync = sync.follow_erasures();
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let copy = Remote::drive("copy", &drive.document_id);
    other.sync(&copy, &peer, LIMIT).await?;
    let [one, two] = ["one", "two"].map(|id| Remote::drive(id, &drive.document_id));
    sync.sync(&two, &other.peer(Subject::default()), LIMIT)
        .await?;
    let gone = sprint(&server, &drive, "Gone").await?;
    let history = server.read().operations(&gone, &Default::default()).await?;
    sync.sync(&one, &peer, LIMIT).await?;
    erase(&server, &gone).await?;
    sync.sync(&one, &peer, LIMIT).await?;

    // The second server never had the document, so nothing waits for it.
    sync.sync(&two, &other.peer(Subject::default()), LIMIT)
        .await?;
    is_settled(&sync, "two").await?;
    // Then it gets the document from somebody else, and later a list of keys.
    let job = second.reactor().ingest("backup", &history).await?;
    job.ensure_success()?;
    let doc = second.read().require(&gone).await?;
    second.drive(&drive).add(&doc, None).await?;
    for _ in 0..2 {
        sync.sync(&two, &other.peer(Subject::default()), LIMIT)
            .await?;
        assert_eq!(sync.load(Role::Request, "two").await?.held(), 1);
    }
    let key = server.reactor().identity().did().to_owned();
    let other = other.with_purge_authorities([key])?;
    for _ in 0..2 {
        sync.sync(&two, &other.peer(Subject::default()), LIMIT)
            .await?;
    }
    assert!(is_erased(&second, &gone).await?);
    is_settled(&sync, "two").await
}

#[tokio::test]
async fn a_server_refuses_nothing_about_documents_that_it_never_had() -> Result<()> {
    let (server, hub) = node()?;
    let (second, other) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let copy = Remote::drive("copy", &drive.document_id);
    other.sync(&copy, &peer, LIMIT).await?;
    let remotes = ["one", "two", "three"].map(|id| Remote::drive(id, &drive.document_id));
    let [one, two, _] = &remotes;
    sync.sync(two, &other.peer(Subject::default()), LIMIT)
        .await?;
    let mut gone = vec![];
    for name in ["One", "Two", "Three"] {
        gone.push(sprint(&server, &drive, name).await?);
    }
    sync.sync(one, &peer, LIMIT).await?;
    for key in &gone {
        erase(&server, key).await?;
    }
    sync.sync(one, &peer, LIMIT).await?;
    for key in &gone {
        assert!(is_erased(&client, key).await?);
    }

    // It begins to take erasures, but not those of the first server. The last
    // channel meets it only now.
    let key = second.reactor().identity().did().to_owned();
    let other = other.with_purge_authorities([key])?;
    let others = other.peer(Subject::default());
    for remote in &remotes[1..] {
        for _ in 0..2 {
            sync.sync(remote, &others, LIMIT).await?;
            is_settled(&sync, &remote.id).await?;
            let state = other.load(Role::Serve, &remote.id).await?;
            assert_eq!(state.dead_letters, []);
        }
    }
    Ok(())
}

/// The permissions of the erased documents are gone.
struct Only(String);
impl Access for Only {
    fn read(&self, _: &Subject, id: &str) -> Result<bool> {
        Ok(id == self.0)
    }
    fn write(&self, actor: &Subject, id: &str, _: &str) -> Result<bool> {
        self.read(actor, id)
    }
    fn can_link(&self, _: &Subject, _: &str, _: bool) -> Result<bool> {
        Ok(true)
    }
}

#[tokio::test]
async fn a_drive_that_is_added_again_holds_no_earlier_erasure() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let mut gone = vec![];
    for name in ["One", "Two", "Three"] {
        gone.push(sprint(&server, &drive, name).await?);
    }
    let first = Remote::drive("first", &drive.document_id);
    let peer = hub.peer(Subject::default());
    sync.sync(&first, &peer, LIMIT).await?;
    for key in &gone {
        erase(&server, key).await?;
    }
    sync.sync(&first, &peer, LIMIT).await?;
    sync.remove(Role::Request, "first").await?;

    let key = client.reactor().identity().did().to_owned();
    let strict = hub.clone().with_purge_authorities([key])?;
    let only = Arc::new(Only(drive.document_id.clone()));
    let closed = hub.clone().with_access(only.clone());
    let both = strict.clone().with_access(only);
    let hubs = [
        ("plain", hub),
        ("strict", strict),
        ("closed", closed),
        ("both", both),
    ];
    for (id, hub) in hubs {
        let remote = Remote::drive(id, &drive.document_id);
        let peer = hub.peer(Subject::default());
        for _ in 0..2 {
            let result = sync.sync(&remote, &peer, LIMIT).await?;
            assert_eq!(result.rejected, 0);
            is_settled(&sync, id).await?;
        }
        // The app starts again.
        let sync = SyncManager::new(client.reactor().clone()).follow_erasures();
        sync.sync(&remote, &peer, LIMIT).await?;
        is_settled(&sync, id).await?;
    }
    for key in &gone {
        assert!(is_erased(&client, key).await?);
    }
    Ok(())
}

#[tokio::test]
async fn a_drive_shares_only_the_documents_in_it() -> Result<()> {
    let (server, hub) = node()?;
    let (client, sync) = node()?;
    let sync = sync.follow_erasures();
    let peer = hub.peer(Subject::default());
    let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
    let remote = Remote::drive("team", &drive.document_id);
    sync.sync(&remote, &peer, LIMIT).await?;
    let own = client.create_named(ph_examples::SPRINT, "Own").await?.key();
    let input = json!({"sourceId":drive.document_id,"targetId":own.document_id,
        "relationshipType":"related"});
    let link = Action::scoped(DOCUMENT, "ADD_RELATIONSHIP", input);
    client.apply(&drive, link).await?;

    for (key, applied) in [(&drive, 1), (&own, 0)] {
        let page = page(&client, &sync, key).await?;
        let receipt = sync.receive(Role::Request, "team", &[page]).await?;
        assert_eq!((receipt.applied, receipt.rejected), (applied, 1 - applied));
    }
    assert!(client.read().get(&own).await?.is_some());
    Ok(())
}
