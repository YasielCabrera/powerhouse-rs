//! An edit that arrives after many later ones, and the limit for it.
use anyhow::Result;
use async_trait::async_trait;
use ph_reactor::Config;
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Reactor, Subject};
use ph_store::Store;
use ph_sync::{
    Envelope, LocalPeer, Page, Poll, Remote, Repair, Role, SyncManager, SyncStatus, Touch, Touched,
    Transport,
};
use serde_json::json;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const TIME: Duration = Duration::from_secs(20);
const NAME: &str = "laptop";
const LIMIT: usize = 20;

fn app(store: Option<Arc<dyn Store>>, max_rewind: usize) -> Result<(Client, SyncManager)> {
    let mut builder = Reactor::builder(ph_examples::registry()?).config(Config {
        max_rewind,
        ..Config::default()
    });
    if let Some(store) = store {
        builder = builder.store(store);
    }
    let reactor = builder.build()?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
async fn exchange(sync: &SyncManager, remote: &Remote, server: &SyncManager) -> Result<()> {
    let peer = server.peer(Subject::default());
    sync.sync(remote, &peer, TIME).await?;
    Ok(())
}
async fn add(client: &Client, key: &DocumentKey, count: usize, name: &str) -> Result<()> {
    for n in 0..count {
        let id = format!("{name}-{n}");
        let task = Action::new("ADD_TASK", json!({"id":id,"title":id}));
        client.apply(key, task).await?;
    }
    Ok(())
}
async fn tasks(client: &Client, key: &DocumentKey) -> Result<Vec<String>> {
    let doc = client.read().require(key).await?;
    let tasks = doc.state[GLOBAL]["tasks"].as_array().unwrap();
    let id = |task: &serde_json::Value| task["id"].as_str().unwrap().to_owned();
    Ok(tasks.iter().map(id).collect())
}

/// A client edits offline, and then the server gets more edits than the limit.
struct Bench {
    host: Client,
    server: SyncManager,
    client: Client,
    sync: SyncManager,
    remote: Remote,
    hub: String,
    sprint: DocumentKey,
}
async fn bench(limit: usize) -> Result<Bench> {
    let (host, server) = app(None, limit)?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let drive = host.drive(&hub);
    let sprint = drive
        .create(ph_examples::SPRINT, "Sprint", None)
        .await?
        .key();
    let (client, sync) = app(None, limit)?;
    let remote = Remote::drive(NAME, &hub.document_id);
    exchange(&sync, &remote, &server).await?;
    add(&client, &sprint, 1, "offline").await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    add(&host, &sprint, LIMIT + 5, "online").await?;
    Ok(Bench {
        host,
        server,
        client,
        sync,
        remote,
        hub: hub.document_id,
        sprint,
    })
}

#[tokio::test]
async fn a_refused_late_edit_is_reported_and_kept_until_the_limit_is_raised() -> Result<()> {
    let b = bench(LIMIT).await?;
    exchange(&b.sync, &b.remote, &b.server).await?;
    exchange(&b.sync, &b.remote, &b.server).await?;
    assert_eq!(tasks(&b.host, &b.sprint).await?.len(), LIMIT + 5);

    // Both sides name the reason, and the user sees that the edit did not
    // arrive. The edit is still in the document of the user.
    for (sync, role) in [(&b.server, Role::Serve), (&b.sync, Role::Request)] {
        let letters = sync.load(role, NAME).await?.dead_letters;
        let letter = letters.first().expect("a dead letter");
        assert_eq!(letter.error_type, "EXCESSIVE_SHUFFLE", "{role:?}");
        assert!(letter.error.contains("node.maxRewind"), "{}", letter.error);
    }
    let statuses = b.sync.statuses(&[NAME.into()]).await?;
    assert_eq!(statuses[&b.sprint.document_id], SyncStatus::Error);
    let mine = tasks(&b.client, &b.sprint).await?;
    assert!(mine.contains(&"offline-0".to_owned()), "{mine:?}");

    // The server starts again with a higher limit.
    let store = b.host.reactor().store().clone();
    let (host, server) = app(Some(store), LIMIT + 5)?;
    server.recover().await?;
    let expected = tasks(&host, &b.sprint).await?;
    assert_eq!(expected.len(), LIMIT + 6);
    assert_eq!(expected[0], "offline-0");
    exchange(&b.sync, &b.remote, &server).await?;
    Ok(())
}

#[tokio::test]
async fn only_the_operations_that_the_peer_had_are_free() -> Result<()> {
    let b = bench(LIMIT + 5).await?;
    exchange(&b.sync, &b.remote, &b.server).await?;

    // This replica has the history from the first server, and its own edits.
    let (fresh, sync) = app(None, LIMIT)?;
    let remote = Remote::drive("fresh", &b.hub);
    exchange(&sync, &remote, &b.server).await?;
    let mut late = Action::new("ADD_TASK", json!({"id":"late","title":"late"}));
    late.timestamp_utc_ms = ph_wire::timestamp();
    tokio::time::sleep(Duration::from_millis(5)).await;
    add(&fresh, &b.sprint, LIMIT + 1, "own").await?;
    // The first server puts another edit at the start, so its row skips more
    // rows than the limit. That says nothing about the edits of the replica.
    let first = b.host.read().require(&b.sprint).await?;
    late.timestamp_utc_ms = first.header.created_at_utc_iso.clone();
    b.host.apply(&b.sprint, late).await?;
    let history = b.host.reactor().history(&b.sprint).await?;
    let skipped = history.stream(GLOBAL).iter().map(|op| op.skip).max();
    assert!(skipped > Some(LIMIT as u32));
    exchange(&sync, &remote, &b.server).await?;
    let letters = sync.load(Role::Request, "fresh").await?.dead_letters;
    assert_eq!(letters[0].error_type, "EXCESSIVE_SHUFFLE");
    Ok(())
}

#[tokio::test]
async fn a_new_peer_takes_an_order_that_is_above_its_own_limit() -> Result<()> {
    let b = bench(LIMIT + 5).await?;
    exchange(&b.sync, &b.remote, &b.server).await?;
    let expected = tasks(&b.host, &b.sprint).await?;
    assert_eq!(expected[0], "offline-0");
    assert_eq!(expected.len(), LIMIT + 6);

    let (fresh, sync) = app(None, LIMIT)?;
    let remote = Remote::drive("fresh", &b.hub);
    exchange(&sync, &remote, &b.server).await?;
    assert_eq!(tasks(&fresh, &b.sprint).await?, expected);
    let letters = sync.load(Role::Request, "fresh").await?.dead_letters;
    assert_eq!(letters.len(), 0);

    // A new edit still has the limit of this peer.
    let mut late = Action::new("ADD_TASK", json!({"id":"new","title":"new"}));
    late.timestamp_utc_ms = "2025-01-01T00:00:00.000Z".into();
    // Every row moved once there, so more new ones make the edit too late.
    add(&fresh, &b.sprint, LIMIT + 1, "later").await?;
    let error = fresh.apply(&b.sprint, late).await.unwrap_err();
    assert!(
        format!("{error:#}").contains("ExcessiveReshuffleError"),
        "{error:#}"
    );
    Ok(())
}

/// A TypeScript server reports an operation that it cannot apply and never
/// confirms it.
struct Silent(LocalPeer, String, Mutex<bool>);
#[async_trait]
impl Transport for Silent {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.0.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        let mut page = self.0.poll(input).await?;
        if *self.2.lock().unwrap() {
            page.dead_letters.push(json!({
                "documentId": self.1,
                "error": "ChannelError[inbox]: Excessive reshuffle detected",
                "errorType": "EXCESSIVE_SHUFFLE", "jobId": "e1", "branch": "main",
                "scopes": [GLOBAL], "operationCount": 1,
            }));
        }
        Ok(page)
    }
    async fn push(&self, envelopes: Vec<Envelope>, revision: Option<String>) -> Result<bool> {
        let id = |e: &Envelope| e.rows()[0].context.document_id.clone();
        let (stopped, rest): (Vec<_>, Vec<_>) =
            envelopes.into_iter().partition(|e| id(e) == self.1);
        if !stopped.is_empty() {
            let mut reported = self.2.lock().unwrap();
            assert!(!*reported, "sent again while the peer holds the document");
            *reported = true;
        }
        match rest.is_empty() {
            true => Ok(true),
            false => self.0.push(rest, revision).await,
        }
    }
}

#[tokio::test]
async fn a_report_without_a_confirmation_ends_the_wait() -> Result<()> {
    let b = bench(LIMIT).await?;
    let id = b.sprint.document_id.clone();
    let peer = Silent(b.server.peer(Subject::default()), id.clone(), false.into());
    // The peer confirms the edit of the hub, and so also the position before it.
    let hub = DocumentKey::main(&b.hub);
    b.client.rename(&hub, "First").await?;
    for n in 0..3 {
        add(&b.client, &b.sprint, 1, &format!("again-{n}")).await?;
        let done = b.sync.sync(&b.remote, &peer, TIME).await?;
        assert_eq!(done.dead_letters, 1);
    }
    let statuses = b.sync.statuses(&[NAME.into()]).await?;
    assert_eq!(statuses[&id], SyncStatus::Error);
    let retry = b.sync.repair(Role::Request, NAME, Repair::Retry("e1"));
    let error = retry.await.unwrap_err();
    assert!(error.to_string().contains("RemoteRepairRequired"));

    // Another document still gets there.
    b.client.rename(&hub, "Renamed").await?;
    b.sync.sync(&b.remote, &peer, TIME).await?;
    let name = b.host.read().require(&hub).await?.header.name;
    assert_eq!(name, "Renamed");

    // The peer released the document, so it goes again.
    *peer.2.lock().unwrap() = false;
    b.sync.sync(&b.remote, &peer, TIME).await?;
    assert!(!*peer.2.lock().unwrap());
    b.sync.sync(&b.remote, &peer, TIME).await?;
    assert!(*peer.2.lock().unwrap());
    Ok(())
}

/// Reports a failure that later operations can repair.
struct Reports(LocalPeer, String);
#[async_trait]
impl Transport for Reports {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.0.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        let mut page = self.0.poll(input).await?;
        page.dead_letters.push(json!({
            "documentId": self.1, "error": "ChannelError[inbox]: an older policy",
            "errorType": "AUTH_TIMESTAMP_NOT_MONOTONIC", "jobId": "e1",
            "branch": "main", "scopes": ["auth"], "operationCount": 1,
        }));
        Ok(page)
    }
    async fn push(&self, envelopes: Vec<Envelope>, revision: Option<String>) -> Result<bool> {
        self.0.push(envelopes, revision).await
    }
}

#[tokio::test]
async fn a_failure_that_later_edits_repair_does_not_stop_the_document() -> Result<()> {
    let b = bench(LIMIT + 5).await?;
    let id = b.sprint.document_id.clone();
    let peer = Reports(b.server.peer(Subject::default()), id);
    b.sync.sync(&b.remote, &peer, TIME).await?;
    add(&b.client, &b.sprint, 1, "after").await?;
    b.sync.sync(&b.remote, &peer, TIME).await?;
    let there = tasks(&b.host, &b.sprint).await?;
    assert!(there.contains(&"after-0".to_owned()), "{there:?}");
    Ok(())
}
