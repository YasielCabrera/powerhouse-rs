//! A remote with a start time does not send older operations.
use anyhow::Result;
use async_trait::async_trait;
use ph_sdk::{Action, Client, DocumentKey, Reactor, Subject};
use ph_sync::{
    Envelope, Page, Poll, Remote, Role, SyncManager, SyncStatus, Touch, Touched, Transport,
};
use serde_json::json;
use std::{collections::BTreeSet, sync::Mutex, time::Duration};

const TIME: Duration = Duration::from_secs(10);

fn app() -> Result<(Client, SyncManager)> {
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
async fn goal(client: &Client, key: &DocumentKey, goal: &str) -> Result<i64> {
    let action = Action::new("SET_GOAL", json!({ "goal": goal }));
    let at = ph_wire::parse_millis(&action.timestamp_utc_ms)?;
    client.apply(key, action).await?;
    // The next operation must have another time.
    tokio::time::sleep(Duration::from_millis(5)).await;
    Ok(at)
}
async fn goals(client: &Client, key: &DocumentKey) -> Result<BTreeSet<String>> {
    let history = client.reactor().history(key).await?;
    Ok(history.streams["global"]
        .iter()
        .filter_map(|op| op.action.input["goal"].as_str())
        .map(str::to_owned)
        .collect())
}

#[tokio::test]
async fn only_edits_from_the_start_time_are_sent_and_all_edits_arrive() -> Result<()> {
    let (host, server) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let hub = host.drive(&drive);
    let sprint = hub.create(ph_examples::SPRINT, "Sprint", None).await?.key();
    let peer = server.peer(Subject::default());
    let (client, sync) = app()?;
    let whole = Remote::drive("whole", &drive.document_id);
    sync.sync(&whole, &peer, TIME).await?;
    sync.remove(Role::Request, "whole").await?;

    goal(&client, &sprint, "Too old").await?;
    goal(&host, &sprint, "Old, of the server").await?;
    let start = goal(&client, &sprint, "At the start").await?;
    goal(&client, &sprint, "Later").await?;
    let remote = Remote::drive("recent", &drive.document_id).since(start);
    sync.sync(&remote, &peer, TIME).await?;
    sync.sync(&remote, &peer, TIME).await?;
    assert_eq!(
        goals(&host, &sprint).await?,
        ["Old, of the server", "At the start", "Later"]
            .map(str::to_owned)
            .into()
    );
    assert_eq!(goals(&client, &sprint).await?.len(), 4);
    // Nothing waits for an operation that is never sent.
    let status = sync.statuses(&["recent".into()]).await?;
    assert_eq!(status[&sprint.document_id], SyncStatus::Synced);
    Ok(())
}

/// Counts the operations of each page.
struct Pages<T> {
    peer: T,
    operations: Mutex<Vec<usize>>,
}
#[async_trait]
impl<T: Transport> Transport for Pages<T> {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.peer.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        let page = self.peer.poll(input).await?;
        let count = page
            .envelopes
            .iter()
            .map(|e| e.operations.iter().flatten().count());
        self.operations.lock().unwrap().push(count.sum());
        Ok(page)
    }
    async fn push(&self, envelopes: Vec<Envelope>, revision: Option<String>) -> Result<bool> {
        self.peer.push(envelopes, revision).await
    }
}

/// A server with little memory sends short pages, and the client gets all.
#[tokio::test]
async fn a_peer_gets_a_large_history_in_short_pages() -> Result<()> {
    let config = ph_reactor::Config {
        page_weight: Some(30_000),
        ..Default::default()
    };
    let reactor = Reactor::builder(ph_examples::registry()?).config(config);
    let reactor = reactor.build()?;
    let (host, server) = (Client::from(reactor.clone()), SyncManager::new(reactor));
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let hub = host.drive(&drive);
    let sprint = hub.create(ph_examples::SPRINT, "Sprint", None).await?.key();
    for n in 0..20 {
        goal(&host, &sprint, &format!("{n} {}", "g".repeat(9_000))).await?;
    }
    // Larger than a page.
    goal(&host, &sprint, &"l".repeat(40_000)).await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("whole", &drive.document_id);
    let peer = Pages {
        peer: server.peer(Subject::default()),
        operations: Mutex::default(),
    };
    sync.sync(&remote, &peer, TIME).await?;
    let pages = std::mem::take(&mut *peer.operations.lock().unwrap());
    // 180 KB of small operations, with at most 30 KB in one page.
    assert!(pages.len() >= 7, "{pages:?}");
    assert!(pages.iter().all(|operations| *operations <= 4), "{pages:?}");
    let read =
        async |client: &Client| anyhow::Ok(json!(client.reactor().history(&sprint).await?.streams));
    assert_eq!(read(&client).await?, read(&host).await?);
    Ok(())
}
