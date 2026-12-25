//! A document is synced only when each peer confirmed each edit.
use SyncStatus::{Error, Outgoing, Synced};
use anyhow::{Result, bail};
use async_trait::async_trait;
use ph_reactor::MemoryStore;
use ph_sdk::{Action, Client, DocumentKey, Reactor, Subject};
use ph_sync::{
    Access, Envelope, LocalPeer, Page, Poll, Remote, Role, SyncManager, SyncStatus, Touch, Touched,
    Transport,
};
use serde_json::json;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::Duration,
};

#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;
use watched::Watched;

const TIME: Duration = Duration::from_secs(10);
const NAME: &str = "laptop";

fn app() -> Result<(Client, SyncManager)> {
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
async fn drive(host: &Client) -> Result<(DocumentKey, DocumentKey)> {
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let hub = host.drive(&drive);
    let sprint = hub.create(ph_examples::SPRINT, "Sprint", None).await?.key();
    Ok((drive, sprint))
}
async fn goal(client: &Client, key: &DocumentKey, goal: &str) -> Result<()> {
    let action = Action::new("SET_GOAL", json!({ "goal": goal }));
    client.apply(key, action).await?;
    Ok(())
}
async fn status(sync: &SyncManager, key: &DocumentKey) -> Result<Option<SyncStatus>> {
    let all = sync.statuses(&[NAME.into()]).await?;
    Ok(all.get(&key.document_id).copied())
}

/// The peer receives a push, and the connection ends before it confirms.
struct Unconfirmed(LocalPeer, AtomicBool);
#[async_trait]
impl Transport for Unconfirmed {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.0.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        if self.1.load(SeqCst) {
            bail!("connection lost");
        }
        self.0.poll(input).await
    }
    async fn push(&self, envelopes: Vec<Envelope>, revision: Option<String>) -> Result<bool> {
        self.1.store(true, SeqCst);
        self.0.push(envelopes, revision).await
    }
}

#[tokio::test]
async fn an_edit_is_outgoing_until_the_peer_confirmed_it() -> Result<()> {
    let (_host, server) = app()?;
    let peer = server.peer(Subject::default());
    let (client, sync) = app()?;
    let (drive, sprint) = drive(&client).await?;
    let remote = Remote::drive(NAME, &drive.document_id);
    assert_eq!(status(&sync, &sprint).await?, None);

    // The client never reached the peer.
    sync.register(&remote, None).await?;
    assert_eq!(status(&sync, &sprint).await?, Some(Outgoing));
    sync.sync(&remote, &peer, TIME).await?;
    assert_eq!(status(&sync, &sprint).await?, Some(Synced));
    assert_eq!(status(&sync, &drive).await?, Some(Synced));

    goal(&client, &sprint, "Offline").await?;
    let before = json!(sync.load(Role::Request, NAME).await?);
    assert_eq!(status(&sync, &sprint).await?, Some(Outgoing));
    assert_eq!(status(&sync, &drive).await?, Some(Synced));
    assert_eq!(json!(sync.load(Role::Request, NAME).await?), before);
    let added = client.drive(&drive);
    let added = added.create(ph_examples::SPRINT, "New", None).await?.key();
    // As after a restart of the process.
    let restarted = SyncManager::new(client.reactor().clone());
    assert_eq!(status(&restarted, &sprint).await?, Some(Outgoing));
    assert_eq!(status(&restarted, &added).await?, Some(Outgoing));

    let lossy = Unconfirmed(peer.clone(), AtomicBool::new(false));
    assert!(restarted.sync(&remote, &lossy, TIME).await.is_err());
    assert_eq!(status(&restarted, &sprint).await?, Some(Outgoing));
    restarted.sync(&remote, &peer, TIME).await?;
    for key in [&drive, &sprint, &added] {
        assert_eq!(status(&restarted, key).await?, Some(Synced));
    }

    // Edits of the peer that arrived are not outgoing.
    let host: Client = server.reactor().clone().into();
    goal(&host, &sprint, "From the peer").await?;
    restarted.sync(&remote, &peer, TIME).await?;
    assert_eq!(status(&restarted, &sprint).await?, Some(Synced));
    Ok(())
}

struct Writable(AtomicBool, String);
impl Access for Writable {
    fn read(&self, _: &Subject, _: &str) -> bool {
        true
    }
    fn write(&self, _: &Subject, id: &str, _: &str) -> bool {
        id != self.1 || self.0.load(SeqCst)
    }
}
#[tokio::test]
async fn a_refused_edit_is_an_error_until_the_peer_accepts_it() -> Result<()> {
    let (host, server) = app()?;
    let (drive, sprint) = drive(&host).await?;
    let access = Arc::new(Writable(AtomicBool::new(false), sprint.document_id.clone()));
    let server = server.with_access(access.clone());
    let peer = server.peer(Subject::default());
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &drive.document_id);
    sync.sync(&remote, &peer, TIME).await?;
    assert_eq!(status(&sync, &sprint).await?, Some(Synced));

    goal(&client, &sprint, "Refused").await?;
    sync.sync(&remote, &peer, TIME).await?;
    assert_eq!(status(&sync, &sprint).await?, Some(Error));
    assert_eq!(status(&sync, &drive).await?, Some(Synced));

    access.0.store(true, SeqCst);
    let job = sync.load(Role::Request, NAME).await?.dead_letters[0]
        .job_id
        .clone();
    let retry = ph_sync::Repair::Retry(&job);
    sync.repair(Role::Request, NAME, retry).await?;
    sync.sync(&remote, &peer, TIME).await?;
    assert_eq!(status(&sync, &sprint).await?, Some(Synced));
    Ok(())
}

/// A window shows some documents of a large drive, and asks again after each
/// edit.
#[tokio::test]
async fn the_status_of_some_documents_reads_the_same_in_a_large_drive() -> Result<()> {
    let mut work = vec![];
    for size in [10, 60] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let builder = Reactor::builder(ph_examples::registry()?);
        let reactor = builder.store(store.clone()).build()?;
        let (client, sync) = (Client::new(reactor.clone()), SyncManager::new(reactor));
        let (_host, server) = app()?;
        let (drive, sprint) = drive(&client).await?;
        let space = client.drive(&drive);
        for n in 0..size {
            let name = format!("Sprint {n}");
            space.create(ph_examples::SPRINT, &name, None).await?;
        }
        let remote = Remote::drive(NAME, &drive.document_id);
        sync.sync(&remote, &server.peer(Subject::default()), TIME)
            .await?;
        // Both change the drive after the last exchange.
        goal(&client, &sprint, "Next").await?;
        let new = space.create(ph_examples::SPRINT, "New", None).await?.key();
        let gone = "missing".to_owned();
        let documents = [&sprint.document_id, &new.document_id, &gone];
        store.take();
        let ids = documents.map(Clone::clone).into();
        let found = sync.statuses_of(&[NAME.into()], &ids).await?;
        work.push(store.take().read);
        let status = documents.map(|id| found.get(id).copied());
        assert_eq!(status, [Some(Outgoing), Some(Outgoing), None]);
        let all = sync.statuses(&[NAME.into()]).await?;
        assert!(found.iter().all(|(id, status)| all[id] == *status));
    }
    assert_eq!(work[0], work[1]);
    Ok(())
}

/// The store returns the channels in pages, and a selection crosses them.
#[tokio::test]
async fn a_selection_of_channels_covers_every_page() -> Result<()> {
    let (host, server) = app()?;
    let (drive, _) = drive(&host).await?;
    let template = host.reactor().store().clone();
    let (_, client) = app()?;
    let remote = Remote::drive(NAME, &drive.document_id);
    let peer = server.clone().peer(Subject::default());
    client.sync(&remote, &peer, TIME).await?;
    let stored = template.scan("sync.channel", "", None, 2).await?.remove(0);
    let mut batch = ph_store::Commit::default();
    for n in 0..1100 {
        let id = format!("copy-{n:04}");
        let mut value = stored.value.clone();
        value["id"] = json!(id);
        batch.put("sync.channel", format!("serve:{id}"), value);
    }
    template.commit(batch).await?;
    assert_eq!(server.states().await?.len(), 1101);
    let hundreds = server.states_where(|ch| ch.id.ends_with("00")).await?;
    let ids: Vec<_> = hundreds.iter().map(|ch| ch.id.as_str()).collect();
    assert_eq!(ids.len(), 11);
    assert_eq!((ids[0], ids[10]), ("copy-0000", "copy-1000"));
    // Nothing waits for these clients.
    assert_eq!(server.recover_channels().await?, 0);
    Ok(())
}
