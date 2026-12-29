//! The documents of a page run together when the store can put their commits in
//! one write. A browser needs many milliseconds for each write. On a server they
//! run together too, and a search still has them in the order of the page.
use anyhow::{Context, Result};
use async_trait::async_trait;
use ph_reactor::{Action, Config, DocumentKey, Filter, Reactor};
use ph_sdk::{Client, Subject};
use ph_store::journal::{Contents, Delta, Journal, JournalStore, Loaded};
use ph_sync::{Remote, Role, SyncManager};
use serde_json::json;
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
            data: Contents::new("0", Vec::new())?,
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

/// All sprints as a search gives them.
async fn order(reactor: &Reactor) -> Result<Vec<DocumentKey>> {
    let filter = Filter {
        document_type: Some(ph_examples::SPRINT.into()),
        ..Filter::default()
    };
    let view = reactor.local();
    let (found, _) = view.find_after(&filter, None, 100, &|_| true).await?;
    Ok(found.iter().map(|document| document.key()).collect())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_search_has_the_documents_of_a_page_in_their_order() -> Result<()> {
    let reactor = Reactor::builder(ph_examples::registry()?).build()?;
    let host: Client = reactor.clone().into();
    let server = SyncManager::new(reactor.clone());
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let drive = host.drive(&hub);
    let mut made = vec![];
    for n in 0..40 {
        let name = format!("Day {n}");
        let sprint = drive.create(ph_examples::SPRINT, &name, None).await?;
        made.push(sprint.key());
    }
    // The first one changes again, so it comes last in the page.
    let first = made.remove(0);
    host.rename(&first, "Day 0, again").await?;
    made.push(first);
    made.reverse();

    let copy = Reactor::builder(ph_examples::registry()?).build()?;
    let sync = SyncManager::new(copy.clone());
    let remote = Remote::drive("laptop", &hub.document_id);
    let peer = server.peer(Subject::default());
    sync.sync(&remote, &peer, Duration::from_secs(20)).await?;
    assert_eq!(order(&reactor).await?, made);
    assert_eq!(order(&copy).await?, made);
    Ok(())
}

/// The operations of a document can need several jobs.
#[tokio::test(flavor = "multi_thread")]
async fn a_document_with_several_jobs_keeps_its_place() -> Result<()> {
    let reactor = Reactor::builder(ph_examples::registry()?).build()?;
    let host: Client = reactor.clone().into();
    let server = SyncManager::new(reactor.clone());
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let drive = host.drive(&hub);
    let mut made = vec![];
    for n in 0..4 {
        let name = format!("Day {n}");
        let key = drive.create(ph_examples::SPRINT, &name, None).await?.key();
        if n % 2 == 0 {
            let goal = |n| Action::new("SET_GOAL", json!({"goal": format!("Goal {n}")}));
            let job = reactor.submit(&key, (0..20).map(goal).collect()).await?;
            job.readable().await?.ensure_applied()?;
        }
        made.push(key);
    }
    made.reverse();

    let config = Config {
        max_actions: 8,
        ..Config::default()
    };
    let copy = Reactor::builder(ph_examples::registry()?).config(config);
    let copy = copy.build()?;
    let sync = SyncManager::new(copy.clone());
    let remote = Remote::drive("laptop", &hub.document_id);
    let peer = server.peer(Subject::default());
    sync.sync(&remote, &peer, Duration::from_secs(20)).await?;
    assert_eq!(order(&reactor).await?, made);
    assert_eq!(order(&copy).await?, made);
    copy.check().await?.passed()
}
