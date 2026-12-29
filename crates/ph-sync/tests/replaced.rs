//! A server restarts with other features, an older copy of its data or a new
//! store. Its clients continue without help.
use anyhow::Result;
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Reactor, Registry, Subject};
use ph_store::{MemoryStore, Store};
use ph_sync::{LocalPeer, Manifest, Remote, Repair, Role, SyncManager, Touch, Transport};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};

const TIME: Duration = Duration::from_secs(10);

fn app() -> Result<(Client, SyncManager)> {
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
fn peer(server: &SyncManager) -> LocalPeer {
    server.peer(Subject::default())
}
async fn wait_for_next_start() {
    tokio::time::sleep(Duration::from_millis(3)).await;
}
async fn goal(client: &Client, key: &DocumentKey, goal: &str) -> Result<()> {
    let action = Action::new("SET_GOAL", json!({ "goal": goal }));
    client.apply(key, action).await?;
    Ok(())
}
async fn current(client: &Client, key: &DocumentKey) -> Result<String> {
    let doc = client.read().require(key).await?;
    Ok(doc.state[GLOBAL]["goal"].as_str().unwrap_or("").into())
}
async fn sprint(host: &Client) -> Result<(DocumentKey, DocumentKey)> {
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let hub = host.drive(&drive);
    let sprint = hub.create(ph_examples::SPRINT, "Sprint", None).await?.key();
    Ok((drive, sprint))
}

#[tokio::test]
async fn a_restart_without_a_feature_keeps_its_peers() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let authority = host.reactor().identity().did().to_owned();
    let server = server.with_purge_authorities([authority])?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;

    wait_for_next_start().await;
    let restarted = SyncManager::new(host.reactor().clone());
    goal(&host, &key, "after the restart").await?;
    let exchange = sync.sync(&remote, &peer(&restarted), TIME).await?;
    assert_eq!(exchange.applied, 1);
    assert_eq!(current(&client, &key).await?, "after the restart");
    goal(&client, &key, "answered").await?;
    sync.sync(&remote, &peer(&restarted), TIME).await?;
    assert_eq!(current(&host, &key).await?, "answered");
    let held = sync.load(Role::Request, "laptop").await?.peer.unwrap();
    assert!(!held.supports("document-purge", 1));
    Ok(())
}

#[tokio::test]
async fn an_older_manifest_is_ignored_and_the_peers_still_sync() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let held = sync.load(Role::Request, "laptop").await?.peer;

    // The clock of the next server is behind.
    let older = Manifest::new(5, held.as_ref().unwrap().app_key.clone());
    sync.set_peer_manifest(Role::Request, "laptop", Some(older.clone()))
        .await?;
    assert_eq!(sync.load(Role::Request, "laptop").await?.peer, held);
    let behind = SyncManager::new(host.reactor().clone()).with_manifest(older)?;
    goal(&host, &key, "from the server").await?;
    sync.sync(&remote, &peer(&behind), TIME).await?;
    assert_eq!(current(&client, &key).await?, "from the server");
    goal(&client, &key, "from the client").await?;
    sync.sync(&remote, &peer(&behind), TIME).await?;
    assert_eq!(current(&host, &key).await?, "from the client");
    Ok(())
}

#[tokio::test]
async fn a_push_that_crosses_a_restart_is_accepted() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    goal(&client, &key, "sent early").await?;
    let rows = client.read().operations(&key, &Default::default()).await?;
    let mut row = rows.last().unwrap().clone();
    row.context.ordinal = 1;
    let page = ph_sync::Envelope::operations("laptop", "a".into(), vec![], vec![row]);

    wait_for_next_start().await;
    let restarted = SyncManager::new(host.reactor().clone());
    let revision = server.manifest().revision.clone();
    assert_ne!(revision, restarted.manifest().revision);
    // A TypeScript client gives up such operations if they are refused.
    assert!(peer(&restarted).push(&[page], Some(revision)).await?);
    assert_eq!(current(&host, &key).await?, "sent early");
    Ok(())
}

#[tokio::test]
async fn clients_continue_after_the_data_of_a_server_is_replaced() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let backup = host.reactor().store().export().await?;
    for n in 0..4 {
        goal(&host, &key, &format!("lost {n}")).await?;
    }
    sync.sync(&remote, &peer(&server), TIME).await?;

    // An older copy of the data, then a new server that got it from a peer.
    let (older, first) = app()?;
    older.reactor().store().restore(backup).await?;
    let (fresh, second) = app()?;
    second
        .sync(
            &Remote::drive("copy", &drive.document_id),
            &peer(&first),
            TIME,
        )
        .await?;
    for (n, (host, server)) in [(older, first), (fresh, second)].iter().enumerate() {
        let edit = format!("server {n}");
        goal(host, &key, &edit).await?;
        let exchange = sync.sync(&remote, &peer(server), TIME).await?;
        assert_eq!(exchange.applied, 1, "only the new edit is new");
        assert_eq!(current(&client, &key).await?, edit);
        let answer = format!("client {n}");
        goal(&client, &key, &answer).await?;
        sync.sync(&remote, &peer(server), TIME).await?;
        assert_eq!(current(host, &key).await?, answer);
        let idle = sync.sync(&remote, &peer(server), TIME).await?;
        assert_eq!((idle.received, idle.pushed, idle.dead_letters), (0, 0, 0));
        // Nobody knows what a new server lacks.
        assert_eq!(notices(server, &sync).await?, [n == 0; 2]);
        let restarted = SyncManager::new(client.reactor().clone());
        restarted.sync(&remote, &peer(server), TIME).await?;
        assert_eq!(notices(server, &restarted).await?, [n == 0; 2]);
    }
    let rows = client.read().operations(&key, &Default::default()).await?;
    let unique: std::collections::BTreeSet<_> = rows.iter().map(|r| &r.operation.id).collect();
    assert_eq!(unique.len(), rows.len());
    Ok(())
}

/// A server with this copy of the data. Without news it announces the same
/// manifest, as after a snapshot of the disk came back.
async fn copy_of(server: &SyncManager, news: bool) -> Result<(Client, SyncManager)> {
    let backup = server.reactor().store().export().await?;
    let (client, copy) = app()?;
    client.reactor().store().restore(backup).await?;
    let copy = match news {
        true => copy,
        false => copy.with_manifest(server.manifest().clone())?,
    };
    Ok((client, copy))
}
async fn notices(server: &SyncManager, client: &SyncManager) -> Result<[bool; 2]> {
    let served = server.load(Role::Serve, "laptop").await?.notice();
    let own = client.load(Role::Request, "laptop").await?.notice();
    let health = client.health("laptop").unwrap();
    // The exchanges themselves succeed.
    assert_eq!(health.failures, 0);
    assert_eq!(health.last_error.as_deref(), own);
    let state = ph_sync::connection(Role::Request, true, Some(&health));
    assert_eq!(state == "error", own.is_some());
    let all = [served, own];
    for notice in all.into_iter().flatten() {
        assert!(notice.contains("ph-rs sync --channel"), "{notice}");
    }
    Ok(all.map(|notice| notice.is_some()))
}

#[tokio::test]
async fn both_sides_say_that_a_server_went_on_with_an_older_copy() -> Result<()> {
    for (sends, news) in [(true, true), (true, false), (false, true), (false, false)] {
        let case = format!("the client sent the lost edits: {sends}, a new manifest: {news}");
        let (host, server) = app()?;
        let (drive, key) = sprint(&host).await?;
        let (client, sync) = app()?;
        let remote = Remote::drive("laptop", &drive.document_id);
        sync.sync(&remote, &peer(&server), TIME).await?;
        goal(&client, &key, "before").await?;
        sync.sync(&remote, &peer(&server), TIME).await?;
        let (older, copy) = copy_of(&server, news).await?;

        // A copy without a loss is no problem.
        let (_, same) = copy_of(&server, news).await?;
        sync.sync(&remote, &peer(&same), TIME).await?;
        assert_eq!(notices(&same, &sync).await?, [false; 2], "{case}");

        goal(if sends { &client } else { &host }, &key, "lost").await?;
        sync.sync(&remote, &peer(&server), TIME).await?;
        assert_eq!(notices(&server, &sync).await?, [false; 2], "{case}");
        // One exchange is enough, also in a session that goes on.
        for _ in 0..2 {
            let exchange = sync.sync(&remote, &peer(&copy), TIME).await?;
            assert_eq!(notices(&copy, &sync).await?, [true; 2], "{case}");
            assert!(exchange.notice.is_some());
        }
        assert_eq!(current(&older, &key).await?, "before");

        // Another start does not forget it.
        let sync = SyncManager::new(client.reactor().clone());
        sync.sync(&remote, &peer(&copy), TIME).await?;
        assert_eq!(notices(&copy, &sync).await?, [true; 2], "{case}");

        // The repair by hand, as the notice says.
        let again = Remote::drive("again", &drive.document_id);
        sync.sync(&again, &peer(&copy), TIME).await?;
        assert_eq!(current(&older, &key).await?, "lost", "{case}");
        assert_eq!(copy.totals().await?.notices, 1);
        assert_eq!(copy.settle_older_copies(Some("other")).await?, 0);
        let drives = [None, Some(&*drive.document_id)];
        assert_eq!(
            copy.settle_older_copies(drives[usize::from(news)]).await?,
            1
        );
        assert_eq!(copy.settle_older_copies(None).await?, 0);
        assert_eq!(copy.totals().await?.notices, 0);
        for answer in ["one", "two"] {
            goal(&client, &key, answer).await?;
            sync.sync(&remote, &peer(&copy), TIME).await?;
            assert_eq!(notices(&copy, &sync).await?, [false; 2], "{case}");
            assert_eq!(current(&older, &key).await?, answer);
        }
    }
    Ok(())
}

/// The copy never sent anything to the client, which brought the drive itself.
#[tokio::test]
async fn both_sides_say_that_the_answers_of_a_server_are_gone() -> Result<()> {
    for news in [true, false] {
        let (host, server) = app()?;
        let (client, sync) = app()?;
        let (drive, key) = sprint(&client).await?;
        let remote = Remote::drive("laptop", &drive.document_id);
        sync.sync(&remote, &peer(&server), TIME).await?;
        let sent = server.load(Role::Serve, "laptop").await?.progress.emitted;
        assert_eq!(sent, 0);
        let (_, copy) = copy_of(&server, news).await?;
        goal(&host, &key, "lost").await?;
        sync.sync(&remote, &peer(&server), TIME).await?;
        assert_eq!(current(&client, &key).await?, "lost");
        for _ in 0..2 {
            sync.sync(&remote, &peer(&copy), TIME).await?;
            assert_eq!(notices(&copy, &sync).await?, [true; 2], "{news}");
        }
        copy.repair(Role::Serve, "laptop", Repair::Rebuild).await?;
        for _ in 0..2 {
            sync.sync(&remote, &peer(&copy), TIME).await?;
            assert_eq!(notices(&copy, &sync).await?, [false; 2], "{news}");
        }
    }
    Ok(())
}

/// The edits that another peer brings back arrive without a reset.
#[tokio::test]
async fn a_client_gets_what_a_repair_brings_back() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let ((_, sync), (behind, other)) = (app()?, app()?);
    let remote = Remote::drive("laptop", &drive.document_id);
    let phone = Remote::drive("phone", &drive.document_id);
    for (sync, remote) in [(&sync, &remote), (&other, &phone)] {
        sync.sync(remote, &peer(&server), TIME).await?;
    }
    let (_, copy) = copy_of(&server, true).await?;
    goal(&host, &key, "lost").await?;
    sync.sync(&remote, &peer(&server), TIME).await?;

    other.sync(&phone, &peer(&copy), TIME).await?;
    let again = Remote::drive("again", &drive.document_id);
    sync.sync(&again, &peer(&copy), TIME).await?;
    other.sync(&phone, &peer(&copy), TIME).await?;
    assert_eq!(current(&behind, &key).await?, "lost");
    Ok(())
}

/// The server goes back to the copy when it has confirmed an edit.
struct Swaps {
    server: SyncManager,
    copy: SyncManager,
    pushed: AtomicBool,
    swapped: AtomicBool,
}
impl Swaps {
    fn now(&self) -> LocalPeer {
        let is_over = self.swapped.load(SeqCst);
        peer(if is_over { &self.copy } else { &self.server })
    }
}
#[async_trait::async_trait]
impl Transport for Swaps {
    async fn touch(&self, input: Touch) -> Result<ph_sync::Touched> {
        self.now().touch(input).await
    }
    async fn poll(&self, input: ph_sync::Poll) -> Result<ph_sync::Page> {
        let mut page = self.now().poll(input).await?;
        if self.pushed.load(SeqCst) && !self.swapped.swap(true, SeqCst) {
            // The client asks once more in this exchange.
            page.has_more = true;
        }
        Ok(page)
    }
    async fn push(&self, page: &[ph_sync::Envelope], revision: Option<String>) -> Result<bool> {
        let done = self.now().push(page, revision).await;
        self.pushed.store(true, SeqCst);
        done
    }
}
#[tokio::test]
async fn a_server_that_goes_back_during_an_exchange_says_so_too() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let (_, copy) = copy_of(&server, false).await?;
    goal(&client, &key, "lost").await?;
    let transport = Swaps {
        server,
        copy,
        pushed: false.into(),
        swapped: false.into(),
    };
    sync.sync(&remote, &transport, TIME).await?;
    assert_eq!(notices(&transport.copy, &sync).await?, [true; 2]);
    Ok(())
}

/// The server removed the channel of a client that did not come for long.
#[tokio::test]
async fn a_channel_that_begins_again_is_no_older_copy() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    goal(&client, &key, "mine").await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    server.remove(Role::Serve, "laptop").await?;
    assert!(server.load(Role::Serve, "laptop").await.is_err());
    for _ in 0..3 {
        sync.sync(&remote, &peer(&server), TIME).await?;
        assert_eq!(notices(&server, &sync).await?, [false; 2]);
    }

    // An earlier version keeps nothing about the first channel.
    server.remove(Role::Serve, "laptop").await?;
    sync.greet(&remote, &peer(&server)).await?;
    let store = host.reactor().store();
    let record = store.get("sync.channel", "serve:laptop").await?;
    let mut value = record.value.unwrap();
    assert!(value.as_object_mut().unwrap().remove("olderCopy").is_some());
    let mut batch = ph_store::Commit::default();
    batch.put("sync.channel", "serve:laptop", value);
    store.commit(batch).await?;
    let sync = SyncManager::new(client.reactor().clone());
    for _ in 0..2 {
        sync.sync(&remote, &peer(&server), TIME).await?;
        assert_eq!(notices(&server, &sync).await?, [false; 2]);
    }
    Ok(())
}

/// It only tells the server its positions.
#[tokio::test]
async fn a_server_sees_its_older_copy_without_the_help_of_a_typescript_client() -> Result<()> {
    let (host, server) = app()?;
    let (drive, _) = sprint(&host).await?;
    let (_, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let sent = server.load(Role::Serve, "laptop").await?.progress.emitted;
    for (received, noticed) in [(sent, false), (sent + 5, true)] {
        let poll = ph_sync::Poll {
            channel_id: "laptop".into(),
            outbox_ack: sent,
            outbox_latest: received,
            manifest_revision: Some(sync.manifest().revision.clone()),
            refusals: None,
        };
        peer(&server).poll(poll).await?;
        let notice = server.load(Role::Serve, "laptop").await?.notice();
        assert_eq!(notice.is_some(), noticed);
    }
    Ok(())
}

#[tokio::test]
async fn a_client_whose_clock_went_back_still_syncs_both_ways() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let app_key = sync.manifest().app_key.clone();
    let later = sync.manifest().sequence + 7_200_000;
    let ahead = sync
        .clone()
        .with_manifest(Manifest::new(later, app_key.clone()))?;
    let remote = Remote::drive("laptop", &drive.document_id);
    ahead.sync(&remote, &peer(&server), TIME).await?;

    goal(&host, &key, "from the server").await?;
    // A TypeScript client polls once, with the revision that it announced.
    let input = Touch {
        id: "laptop".into(),
        name: "laptop".into(),
        collection_id: remote.collection_id.clone(),
        filter: remote.filter.clone(),
        since_timestamp_utc_ms: "0".into(),
        manifest: Some(sync.manifest().clone()),
    };
    peer(&server).touch(input).await?;
    let known = server.load(Role::Serve, "laptop").await?.peer.unwrap();
    assert_eq!(known.sequence, later);
    let held = sync.load(Role::Request, "laptop").await?.progress;
    let poll = ph_sync::Poll {
        channel_id: "laptop".into(),
        outbox_ack: held.processed,
        outbox_latest: held.seen,
        manifest_revision: Some(sync.manifest().revision.clone()),
        refusals: None,
    };
    assert_eq!(peer(&server).poll(poll).await?.envelopes.len(), 1);

    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(current(&client, &key).await?, "from the server");
    goal(&client, &key, "from the client").await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(current(&host, &key).await?, "from the client");
    Ok(())
}

#[tokio::test]
async fn a_restored_server_still_sends_a_deletion() -> Result<()> {
    let (host, server) = app()?;
    let (drive, key) = sprint(&host).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("laptop", &drive.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    // The backup holds the deletion, which the client has not received.
    host.drive(&drive).remove(&key.document_id, true).await?;
    let backup = host.reactor().store().export().await?;
    let (_, restored) = app()?;
    restored.reactor().store().restore(backup).await?;
    let position = 1_000;
    let page = peer(&restored)
        .poll(ph_sync::Poll {
            channel_id: "laptop".into(),
            outbox_ack: position,
            outbox_latest: position,
            manifest_revision: Some(sync.manifest().revision.clone()),
            refusals: None,
        })
        .await?;
    let kinds: Vec<_> = page
        .envelopes
        .iter()
        .flat_map(|e| e.rows())
        .filter(|r| r.context.document_id == key.document_id)
        .map(|r| r.operation.action.kind.as_str())
        .collect();
    assert!(kinds.contains(&"DELETE_DOCUMENT"), "{kinds:?}");
    assert!(client.read().get(&key).await?.is_some());
    Ok(())
}

/// The next start of a server with this store, the key of `same` and these
/// models.
async fn start(store: &Arc<dyn Store>, same: &Reactor, models: Registry) -> Result<Manifest> {
    wait_for_next_start().await;
    let reactor = Reactor::builder(models).store(store.clone());
    let reactor = reactor.identity(same.identity().clone()).build()?;
    let sync = SyncManager::new(reactor);
    sync.join().await?;
    Ok(sync.manifest().clone())
}

#[tokio::test]
async fn a_server_announces_a_new_manifest_only_after_a_change() -> Result<()> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let same = Reactor::memory(Registry::new())?;
    let first = start(&store, &same, ph_examples::registry()?).await?;
    assert_eq!(start(&store, &same, ph_examples::registry()?).await?, first);

    // Peers offer again what the server refused for want of a model.
    let fewer = start(&store, &same, Registry::new()).await?;
    assert!(fewer.sequence > first.sequence);
    assert_ne!(fewer.revision, first.revision);
    let back = start(&store, &same, ph_examples::registry()?).await?;
    assert!(back.sequence > fewer.sequence);

    // Peers can know a later one than an older copy of the store has.
    let mut restore = ph_store::Commit::default();
    restore.delete("sync.manifest", "sync.manifest");
    store.commit(restore).await?;
    let restored = start(&store, &same, ph_examples::registry()?).await?;
    assert!(restored.sequence > back.sequence);
    Ok(())
}
