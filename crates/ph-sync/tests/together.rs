//! The documents of a page run together when the store can put their commits in
//! one write. A browser needs many milliseconds for each write.
use anyhow::{Context, Result};
use async_trait::async_trait;
use ph_reactor::Reactor;
use ph_sdk::{Client, Subject};
use ph_store::journal::{Delta, Journal, JournalStore, Loaded};
use ph_sync::{Remote, Role, SyncManager};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

/// Counts the writes. Nobody opens this journal again.
#[derive(Default)]
struct Counter(AtomicUsize);
#[async_trait]
impl Journal for Counter {
    fn groups(&self) -> bool {
        true
    }
    async fn load(&self) -> ph_store::Result<Loaded> {
        Ok(Loaded {
            version: 1,
            position: "0".into(),
            data: Delta {
                head: "0".into(),
                ..Default::default()
            },
        })
    }
    async fn persist(&self, _: &str, _: Delta) -> ph_store::Result<String> {
        // As long as a write takes, other work goes on.
        tokio::time::sleep(Duration::from_millis(2)).await;
        Ok((self.0.fetch_add(1, SeqCst) + 1).to_string())
    }
}

#[tokio::test]
async fn a_download_needs_few_writes() -> Result<()> {
    const DOCUMENTS: usize = 96;
    let reactor = Reactor::builder(ph_examples::registry()?).build()?;
    let host: Client = reactor.clone().into();
    let server = SyncManager::new(reactor);
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let mut expected = vec![];
    for n in 0..DOCUMENTS {
        if n == DOCUMENTS / 2 {
            // The client has no model for this one.
            let drive = host.drive(&hub);
            drive.create(ph_examples::LEDGER, "Accounts", None).await?;
        }
        let name = format!("Day {n}");
        let drive = host.drive(&hub);
        let sprint = drive.create(ph_examples::SPRINT, &name, None).await?;
        expected.push(sprint.key());
    }

    let journal = Arc::new(Counter::default());
    let store = Arc::new(JournalStore::open(journal.clone()).await?);
    let mut registry = ph_reactor::Registry::new();
    registry.register(ph_examples::drive()?)?;
    let sprint = ph_examples::registry()?
        .latest(ph_examples::SPRINT)
        .cloned();
    registry.register(sprint.context("no model")?)?;
    let reactor = Reactor::builder(registry).store(store).build()?;
    let client: Client = reactor.clone().into();
    let sync = SyncManager::new(reactor);
    let peer = server.peer(Subject::default());
    let remote = Remote::drive("laptop", &hub.document_id);
    let before = journal.0.load(SeqCst);
    let done = sync.sync(&remote, &peer, Duration::from_secs(20)).await?;
    let writes = journal.0.load(SeqCst) - before;
    let letters = sync.load(Role::Request, "laptop").await?.dead_letters;
    let errors: Vec<_> = letters.iter().map(|d| d.error_type.as_str()).collect();
    assert_eq!(errors, ["MODEL_UNAVAILABLE"]);
    assert!(done.rejected > 0);
    for key in expected {
        let here = client.read().require(&key).await?;
        assert_eq!(here.state, host.read().require(&key).await?.state);
    }
    // One document after the other needs more than three for each of them. How
    // many fit into one write depends on the speed of the computer.
    assert!(writes < 2 * DOCUMENTS, "{writes} writes");
    Ok(())
}
