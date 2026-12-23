//! A remote with a start time does not send older operations.
use anyhow::Result;
use ph_sdk::{Action, Client, DocumentKey, Reactor, Subject};
use ph_sync::{Remote, Role, SyncManager, SyncStatus};
use serde_json::json;
use std::{collections::BTreeSet, time::Duration};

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
