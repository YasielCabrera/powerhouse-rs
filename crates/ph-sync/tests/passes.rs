//! An exchange in parts, for a host that gives each part a limit.
use anyhow::{Result, ensure};
use async_trait::async_trait;
use ph_examples::{DRIVE, SPRINT};
use ph_rt::duty::{Budget, CancellationToken};
use ph_sdk::{Action, Client, DocumentKey, Reactor, Subject};
use ph_sync::{Envelope, Page, Poll, Remote, SyncManager, Touch, Touched, Transport};
use serde_json::json;
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(20);

fn client() -> Result<Client> {
    Ok(Reactor::builder(ph_examples::registry()?).build()?.into())
}
async fn edited(client: &Client, drive: &DocumentKey, name: &str) -> Result<DocumentKey> {
    let drive = client.drive(drive);
    let key = drive.create(SPRINT, name, None).await?.key();
    for n in 0..3 {
        let goal = json!({"goal":format!("{name} {n}")});
        client.apply(&key, Action::new("SET_GOAL", goal)).await?;
    }
    Ok(key)
}

#[tokio::test]
async fn passes_of_one_page_end_with_the_same_documents() -> Result<()> {
    let (hub, whole, parts) = (client()?, client()?, client()?);
    let drive = hub.create_named(DRIVE, "Hub").await?.key();
    let server = SyncManager::new(hub.reactor().clone());
    let peer = server.peer(Subject::default());
    let mut documents = vec![drive.clone()];
    for n in 0..4 {
        documents.push(edited(&hub, &drive, &format!("Hub {n}")).await?);
    }
    let sync = SyncManager::new(whole.reactor().clone());
    sync.sync(&Remote::drive("whole", &drive.document_id), &peer, LIMIT)
        .await?;

    let remote = Remote::drive("parts", &drive.document_id);
    let mut passes = 0;
    for round in 0..2 {
        if round == 1 {
            documents.push(edited(&parts, &drive, "Mine").await?);
        }
        loop {
            // Each pass can be in a new process.
            let sync = SyncManager::new(parts.reactor().clone());
            let budget = Budget::new(1, 1);
            let report = sync.sync_within(&remote, &peer, LIMIT, &budget).await?;
            passes += 1;
            ensure!(passes < 200, "it does not end");
            if !report.paused {
                assert_eq!(report.pending, 0);
                break;
            }
        }
    }
    assert!(passes > 2, "{passes} passes are no parts");
    sync.sync(&Remote::drive("whole", &drive.document_id), &peer, LIMIT)
        .await?;
    for key in documents {
        let expected = json!(hub.read().get(&key).await?.unwrap().state);
        assert_eq!(
            json!(whole.read().get(&key).await?.unwrap().state),
            expected
        );
        assert_eq!(
            json!(parts.read().get(&key).await?.unwrap().state),
            expected
        );
    }
    Ok(())
}

/// A server that takes a request and never answers.
struct Silent;
#[async_trait]
impl Transport for Silent {
    async fn touch(&self, _: Touch) -> Result<Touched> {
        std::future::pending().await
    }
    async fn poll(&self, _: Poll) -> Result<Page> {
        std::future::pending().await
    }
    async fn push(&self, _: Vec<Envelope>, _: Option<String>) -> Result<bool> {
        std::future::pending().await
    }
}

#[tokio::test]
async fn a_stop_ends_the_wait_for_a_peer_and_counts_as_no_failure() -> Result<()> {
    let sync = SyncManager::new(client()?.reactor().clone());
    let remote = Remote::drive("silent", "drive");
    let stop = CancellationToken::new();
    let budget = Budget::unlimited().stopped_by(stop.clone());
    let exchange = sync.sync_within(&remote, &Silent, LIMIT, &budget);
    let (ended, ()) = tokio::join!(exchange, async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        stop.cancel();
    });
    assert!(ended.is_err());
    let health = sync.health("silent").unwrap();
    assert_eq!((health.failures, health.last_error), (0, None));
    Ok(())
}

/// A server that names another manifest than it gives, in each answer.
struct Restless;
#[async_trait]
impl Transport for Restless {
    async fn touch(&self, touch: Touch) -> Result<Touched> {
        Ok(Touched {
            success: true,
            ack_ordinal: 0,
            manifest: touch.manifest,
        })
    }
    async fn poll(&self, poll: Poll) -> Result<Page> {
        Ok(Page {
            envelopes: vec![],
            ack_ordinal: 0,
            has_more: false,
            manifest_revision: Some("another".into()),
            peer_manifest_revision: poll.manifest_revision,
            dead_letters: vec![],
        })
    }
    async fn push(&self, _: Vec<Envelope>, _: Option<String>) -> Result<bool> {
        Ok(true)
    }
}
#[tokio::test]
async fn a_part_does_not_end_before_the_peers_agree() -> Result<()> {
    let sync = SyncManager::new(client()?.reactor().clone());
    let remote = Remote::drive("restless", "drive");
    let budget = Budget::new(1, 1);
    let ended = sync.sync_within(&remote, &Restless, LIMIT, &budget).await;
    let error = ended.unwrap_err().to_string();
    assert!(error.contains("did not stabilize"), "{error}");
    Ok(())
}
