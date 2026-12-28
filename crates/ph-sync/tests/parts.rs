//! What a server stored of a push before it stopped.
use anyhow::Result;
use ph_sdk::{Action, Client, DocumentKey, Reactor, Subject};
use ph_store::{Commit, MemoryStore, Store};
use ph_sync::{Channel, Envelope, Remote, Role, Row, SyncManager};
use serde_json::{Value, json};
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

use crate::watched::Watched;

const TIME: Duration = Duration::from_secs(10);
const CHANNEL: &str = "offline";
const INBOX: &str = "sync.inbox";

fn node(store: Arc<dyn Store>) -> Result<(Client, SyncManager)> {
    let reactor = Reactor::builder(ph_examples::registry()?).store(store);
    let reactor = reactor.build()?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}

/// A server that stopped after it stored a push of three parts, and before it
/// applied one of them.
struct Stopped {
    store: Arc<Watched>,
    key: DocumentKey,
    rows: u64,
}
async fn stopped(extra: Value) -> Result<Stopped> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let (host, server) = node(store.clone())?;
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let (client, sync) = node(Arc::new(MemoryStore::default()))?;
    let remote = Remote::drive(CHANNEL, &drive.header.id);
    let user = Subject::default();
    sync.sync(&remote, &server.peer(user.clone()), TIME).await?;

    let key = client.create_named(ph_examples::SPRINT, "S").await?.key();
    for part in 0..5 {
        let goal = |n: usize| {
            let input = json!({"goal":format!("Goal {part}-{n}"),"extra":extra});
            Action::new("SET_GOAL", input)
        };
        let goals = (0..250).map(goal).collect();
        client.execute(&key, goals).await?.written().await?;
    }
    let mut rows = client.read().operations(&key, &Default::default()).await?;
    for (n, row) in rows.iter_mut().enumerate() {
        row.context.ordinal = n as u64 + 1;
    }
    let count = rows.len() as u64;
    let push = vec![Envelope::operations(CHANNEL, "a".into(), vec![], rows)];
    let before = server.reactor().signature_checks();
    store.commits.store(3, SeqCst);
    server.push(&user, push, None).await.ok();
    store.commits.store(usize::MAX, SeqCst);
    assert_eq!(server.reactor().signature_checks() - before, count);
    assert_eq!(store.scan(INBOX, "", None, 9).await?.len(), 3);
    Ok(Stopped {
        store,
        key,
        rows: count,
    })
}
async fn next(stopped: &Stopped) -> Result<(Client, SyncManager, Channel)> {
    let (host, server) = node(stopped.store.clone())?;
    server.recover_channels().await?;
    let channel = server.load(Role::Serve, CHANNEL).await?;
    Ok((host, server, channel))
}

async fn log(host: &Client, stopped: &Stopped) -> Result<Vec<Row>> {
    let read = host.read();
    read.operations(&stopped.key, &Default::default()).await
}

#[tokio::test]
async fn the_next_start_checks_each_stored_signature_once() -> Result<()> {
    let stopped = stopped(json!(null)).await?;
    let (host, server, channel) = next(&stopped).await?;
    assert_eq!(server.reactor().signature_checks(), stopped.rows);
    assert_eq!(channel.progress.processed, stopped.rows);
    assert_eq!(log(&host, &stopped).await?.len() as u64, stopped.rows);
    Ok(())
}

/// Nothing in the store tells that somebody checked the operations.
#[tokio::test]
async fn a_changed_operation_of_a_stored_part_is_refused() -> Result<()> {
    let stopped = stopped(json!(null)).await?;
    let mut parts = stopped.store.scan(INBOX, "", None, 9).await?;
    let mut part = parts.remove(1);
    let row = &mut part.value["envelopes"][0]["operations"][7];
    row["operation"]["action"]["input"]["goal"] = json!("changed");
    let mut batch = Commit::default();
    batch.put(INBOX, part.key, part.value);
    stopped.store.commit(batch).await?;

    let (host, _, channel) = next(&stopped).await?;
    let letters = channel.dead_letters.iter().map(|d| &d.error_type);
    let letters: Vec<_> = letters.collect();
    assert_eq!(letters, ["SIGNATURE_INVALID"]);
    let stored = serde_json::to_string(&log(&host, &stopped).await?)?;
    assert!(!stored.contains("\"changed\""));
    Ok(())
}

/// A part with many levels is stored as a text.
#[tokio::test]
async fn an_erasure_reaches_the_parts_that_wait() -> Result<()> {
    let deep = (0..114).fold(json!("deep"), |value, _| json!([value]));
    let stopped = stopped(deep).await?;
    let parts = stopped.store.scan(INBOX, "", None, 9).await?;
    assert!(parts.iter().all(|part| part.value.is_string()));
    let (_, server) = node(stopped.store.clone())?;
    let id = &stopped.key.document_id;
    let mut erasure = Commit::default();
    erasure.purge(id);
    stopped.store.commit(erasure).await?;
    server.scrub_purged(id).await?;
    for part in stopped.store.scan(INBOX, "", None, 9).await? {
        assert!(!part.value.to_string().contains(id.as_str()));
    }
    Ok(())
}
