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

use crate::watched::{Pause, Watched};

const TIME: Duration = Duration::from_secs(10);
const CHANNEL: &str = "offline";
const INBOX: &str = "sync.inbox";
const STATE: &str = "sync.channel";
const KEY: &str = "serve:offline";

fn node(store: Arc<dyn Store>) -> Result<(Client, SyncManager)> {
    let reactor = Reactor::builder(ph_examples::registry()?).store(store);
    let reactor = reactor.build()?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}

/// The push of a client that wrote five times this number of operations in a new
/// document. Another client can use the same channel, as after a copy of it.
async fn edits(count: usize, extra: &Value) -> Result<(DocumentKey, Vec<Envelope>)> {
    let (client, _) = node(Arc::new(MemoryStore::default()))?;
    let key = client.create_named(ph_examples::SPRINT, "S").await?.key();
    for part in 0..5 {
        let goal = |n: usize| {
            let input = json!({"goal":format!("Goal {part}-{n}"),"extra":extra});
            Action::new("SET_GOAL", input)
        };
        let goals = (0..count).map(goal).collect();
        client.execute(&key, goals).await?.written().await?;
    }
    let mut rows = client.read().operations(&key, &Default::default()).await?;
    for (n, row) in rows.iter_mut().enumerate() {
        row.context.ordinal = n as u64 + 1;
    }
    let push = vec![Envelope::operations(CHANNEL, "a".into(), vec![], rows)];
    Ok((key, push))
}
async fn connect(host: &Client, server: &SyncManager) -> Result<()> {
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let (_, sync) = node(Arc::new(MemoryStore::default()))?;
    let remote = Remote::drive(CHANNEL, &drive.header.id);
    let peer = server.peer(Subject::default());
    sync.sync(&remote, &peer, TIME).await?;
    Ok(())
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
    connect(&host, &server).await?;
    let (key, push) = edits(250, &extra).await?;
    let count = push[0].rows().len() as u64;
    let before = server.reactor().signature_checks();
    store.commits.store(3, SeqCst);
    server.push(&Subject::default(), push, None).await.ok();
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
    rows(host, &stopped.key).await
}
async fn rows(host: &Client, key: &DocumentKey) -> Result<Vec<Row>> {
    let read = host.read();
    read.operations(key, &Default::default()).await
}

/// Two servers with one store.
struct Two {
    stores: [Arc<Watched>; 2],
    hosts: [Client; 2],
    servers: [SyncManager; 2],
}
async fn two() -> Result<Two> {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let stores = [Watched::new(store.clone()), Watched::new(store)];
    stores.iter().for_each(|s| s.shares.store(true, SeqCst));
    let (host, server) = node(stores[0].clone())?;
    connect(&host, &server).await?;
    let (other, second) = node(stores[1].clone())?;
    // The clean-up of a push has something to do.
    let mut batch = Commit::default();
    batch.put(INBOX, format!("{KEY}\nleft"), json!(true));
    stores[0].commit(batch).await?;
    Ok(Two {
        stores,
        hosts: [host, other],
        servers: [server, second],
    })
}
impl Two {
    /// The next search of this server for the parts of old pushes waits.
    fn pause(&self, server: usize) -> Pause {
        let pause = Pause {
            namespace: INBOX,
            read: Default::default(),
            resume: Default::default(),
        };
        *self.stores[server].pause.lock().unwrap() = Some(pause.clone());
        pause
    }
    fn push(&self, server: usize, push: &[Envelope]) -> tokio::task::JoinHandle<Result<bool>> {
        let (server, push) = (self.servers[server].clone(), push.to_vec());
        tokio::spawn(async move { server.push(&Subject::default(), push, None).await })
    }
    async fn parts(&self) -> Result<Vec<String>> {
        let parts = self.stores[0].scan(INBOX, "", None, 99).await?;
        Ok(parts.into_iter().map(|part| part.key).collect())
    }
}

/// One server knows the channel from before the push that the other stored.
#[tokio::test]
async fn a_push_at_another_server_keeps_the_parts_that_wait() -> Result<()> {
    let two = two().await?;
    let (small, first) = edits(1, &json!(null)).await?;
    let (large, second) = edits(250, &json!(null)).await?;
    let pause = two.pause(0);
    let first_push = two.push(0, &first);
    pause.read.notified().await;
    two.stores[1].held.store(true, SeqCst);
    let second_push = two.push(1, &second);
    two.stores[1].waiting.notified().await;
    assert!(two.parts().await?.len() >= 3);
    pause.resume.notify_one();
    assert!(first_push.await??);
    two.stores[1].held.store(false, SeqCst);
    assert!(second_push.await??);
    for (key, push) in [(small, first), (large, second)] {
        let stored = rows(&two.hosts[1], &key).await?;
        assert_eq!(stored.len(), push[0].rows().len());
    }
    assert!(two.parts().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn two_large_pushes_at_two_servers_do_not_mix() -> Result<()> {
    let two = two().await?;
    let given = [
        edits(250, &json!(null)).await?,
        edits(250, &json!(null)).await?,
    ];
    let pauses = [two.pause(0), two.pause(1)];
    let pushes = [two.push(0, &given[0].1), two.push(1, &given[1].1)];
    for pause in &pauses {
        pause.read.notified().await;
    }
    pauses.iter().for_each(|pause| pause.resume.notify_one());
    for push in pushes {
        assert!(push.await??);
    }
    for (key, push) in &given {
        let stored = rows(&two.hosts[0], key).await?;
        assert_eq!(stored.len(), push[0].rows().len());
    }
    // The next push removes what the slower one had to store again.
    let (_, last) = edits(1, &json!(null)).await?;
    assert!(two.push(0, &last).await??);
    assert!(two.parts().await?.is_empty());
    Ok(())
}

/// The peer keeps the operations and sends them again after this error.
#[tokio::test]
async fn a_push_without_one_of_its_parts_fails() -> Result<()> {
    for at_another in [false, true] {
        let two = two().await?;
        let (key, push) = edits(250, &json!(null)).await?;
        two.stores[1].held.store(true, SeqCst);
        let first = two.push(1, &push);
        two.stores[1].waiting.notified().await;
        let mut batch = Commit::default();
        batch.delete(INBOX, two.parts().await?.pop().unwrap());
        two.stores[0].commit(batch).await?;
        if at_another {
            two.servers[0].recover_channels().await?;
        }
        two.stores[1].held.store(false, SeqCst);
        let error = first.await?.unwrap_err().to_string();
        assert!(error.starts_with("SERVER_BUSY: "), "{error}");
        assert!(rows(&two.hosts[0], &key).await?.len() < push[0].rows().len());

        assert!(two.push(1, &push).await??);
        let stored = rows(&two.hosts[0], &key).await?;
        assert_eq!(stored.len(), push[0].rows().len());
        assert!(two.parts().await?.is_empty());
    }
    Ok(())
}

/// An earlier version stored the parts without a name for their page.
#[tokio::test]
async fn the_parts_of_an_earlier_version_are_applied() -> Result<()> {
    let stopped = stopped(json!(null)).await?;
    let mut batch = Commit::default();
    let parts = stopped.store.scan(INBOX, "", None, 9).await?;
    for (n, part) in parts.into_iter().enumerate() {
        batch.delete(INBOX, part.key);
        batch.put(INBOX, format!("{KEY}\n{n:020}"), part.value);
    }
    let mut state = stopped.store.get(STATE, KEY).await?.value.unwrap();
    assert!(state.as_object_mut().unwrap().remove("inbox").is_some());
    batch.put(STATE, KEY, state);
    stopped.store.commit(batch).await?;
    let (host, _, channel) = next(&stopped).await?;
    assert_eq!(channel.staged, 0);
    assert_eq!(log(&host, &stopped).await?.len() as u64, stopped.rows);
    assert!(stopped.store.scan(INBOX, "", None, 9).await?.is_empty());
    Ok(())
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
    // Another server changes a part just before.
    let rival = (INBOX.to_owned(), parts[1].key.clone());
    *stopped.store.rival.lock().unwrap() = Some(rival);
    server.scrub_purged(id).await?;
    assert!(stopped.store.rival.lock().unwrap().is_none());
    for part in stopped.store.scan(INBOX, "", None, 9).await? {
        assert!(!part.value.to_string().contains(id.as_str()));
    }
    Ok(())
}
