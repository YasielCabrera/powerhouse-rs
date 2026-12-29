//! Two people upgrade the same document before their peers sync.
//! `fixtures/two-upgrades.json` was written by the version that stopped such a
//! document.
use crate::watched::Watched;
use anyhow::Result;
use ph_sdk::{
    Action, Client, DOCUMENT, DocumentKey, GLOBAL, Reactor, Registry, Subject,
    model::{Model, Transition},
};
use ph_store::{MemoryStore, Snapshot, Store};
use ph_sync::{Envelope, Remote, Role, SyncManager};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Duration};

const TIME: Duration = Duration::from_secs(10);
const NAME: &str = "laptop";

/// The second version of a sprint. Each run of its migration adds to the goal.
fn sprint() -> Result<Model> {
    let first = ph_examples::sprint()?;
    let mut definition = first.definition().clone();
    let specifications = definition["specifications"].as_array_mut().unwrap();
    let mut specification = specifications[0].clone();
    specification["version"] = json!(2);
    specifications.push(specification);
    let second = Model::new(definition, 2, move |state, action, context| {
        let next = first.reduce(state, action, context)?;
        Ok(Transition::new(next.state))
    })?;
    Ok(second.with_upgrade(1, |doc, _| {
        let mut next = doc.clone();
        let goal = &mut next["state"][GLOBAL]["goal"];
        *goal = json!(format!("{}!", goal.as_str().unwrap_or_default()));
        Ok(next)
    }))
}
fn open(store: MemoryStore) -> Result<(Client, SyncManager)> {
    let mut registry: Registry = ph_examples::registry()?;
    registry.register(sprint()?)?;
    let store: Arc<dyn Store> = Arc::new(store);
    let reactor = Reactor::builder(registry).store(store).build()?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}

struct Peers {
    host: Client,
    server: SyncManager,
    client: Client,
    sync: SyncManager,
    remote: Remote,
    key: DocumentKey,
}
impl Peers {
    async fn exchange(&self) -> Result<()> {
        // A second time, because the peer answers before it knows the result.
        for _ in 0..2 {
            let peer = self.server.peer(Subject::default());
            self.sync.sync(&self.remote, &peer, TIME).await?;
        }
        Ok(())
    }
    async fn dead_letters(&self) -> Result<usize> {
        let served = self.server.load(Role::Serve, NAME).await?.dead_letters;
        let own = self.sync.load(Role::Request, NAME).await?.dead_letters;
        Ok(served.len() + own.len())
    }
    async fn task(&self, client: &Client, id: &str) -> Result<()> {
        let task = Action::new("ADD_TASK", json!({"id":id,"title":id}));
        client.apply(&self.key, task).await?;
        Ok(())
    }
    /// The goal and the tasks of both peers, which must be equal.
    async fn state(&self) -> Result<(String, Vec<String>)> {
        let ours = self.host.read().require(&self.key).await?;
        let theirs = self.client.read().require(&self.key).await?;
        assert_eq!((ours.version(), theirs.version()), (2, 2));
        assert_eq!(ours.state, theirs.state);
        assert_eq!(ours.hash(GLOBAL), theirs.hash(GLOBAL));
        let state = &ours.state[GLOBAL];
        let tasks = state["tasks"].as_array().unwrap().iter();
        let tasks = tasks.map(|task| task["id"].as_str().unwrap().to_owned());
        let goal = state["goal"].as_str().unwrap().to_owned();
        Ok((goal, tasks.collect()))
    }
}

/// Both peers have a sprint, and each of them upgrades and edits it.
async fn both_upgrade() -> Result<Peers> {
    let (host, server) = open(MemoryStore::default())?;
    let (client, sync) = open(MemoryStore::default())?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let first = ph_sdk::Creation {
        name: "Sprint".into(),
        ..Default::default()
    };
    let sprint = host
        .reactor()
        .create_at(ph_examples::SPRINT, Some(1), first);
    let sprint = sprint.await?.document().await?;
    host.drive(&hub.key()).add(&sprint, None).await?;
    let peers = Peers {
        remote: Remote::drive(NAME, &hub.header.id),
        key: sprint.key(),
        host,
        server,
        client,
        sync,
    };
    let goal = Action::new("SET_GOAL", json!({"goal":"ship"}));
    peers.host.apply(&peers.key, goal).await?;
    peers.exchange().await?;
    peers.host.upgrade(&peers.key, 2).await?;
    peers.client.upgrade(&peers.key, 2).await?;
    peers.task(&peers.host, "host").await?;
    peers.task(&peers.client, "client").await?;
    Ok(peers)
}

#[tokio::test]
async fn two_upgrades_of_one_document_do_not_stop_its_sync() -> Result<()> {
    let peers = both_upgrade().await?;
    peers.exchange().await?;
    assert_eq!(peers.dead_letters().await?, 0);
    // The migration ran twice, as in TypeScript.
    let expected = |tasks: &[&str]| {
        let tasks = tasks.iter().map(|id| (*id).to_owned()).collect();
        ("ship!!".to_owned(), tasks)
    };
    assert_eq!(peers.state().await?, expected(&["host", "client"]));
    peers.task(&peers.client, "later").await?;
    peers.exchange().await?;
    peers.task(&peers.host, "last").await?;
    peers.exchange().await?;
    let all = ["host", "client", "later", "last"];
    assert_eq!(peers.state().await?, expected(&all));

    // Each peer has the same operations in the same order. A later peer gets
    // them at the same positions as the server.
    let (late, sync) = open(MemoryStore::default())?;
    let mut remote = peers.remote.clone();
    remote.id = "late".into();
    let server = peers.server.peer(Subject::default());
    sync.sync(&remote, &server, TIME).await?;
    let ids = async |client: &Client| -> Result<Vec<String>> {
        let history = client.reactor().history(&peers.key).await?;
        let rows = history.effective().into_iter();
        Ok(rows.map(|row| row.action.id.clone()).collect())
    };
    assert_eq!(ids(&peers.host).await?, ids(&peers.client).await?);
    assert_eq!(ids(&peers.host).await?, ids(&late).await?);
    let (ours, theirs) = (
        peers.host.read().require(&peers.key).await?,
        late.read().require(&peers.key).await?,
    );
    assert_eq!(ours.revision(DOCUMENT), 4);
    assert_eq!(
        (ours.state, ours.revisions),
        (theirs.state, theirs.revisions)
    );
    Ok(())
}

/// The stores of both peers after `both_upgrade` and one exchange, exported by
/// the version that stopped the document.
#[derive(Deserialize)]
struct Stopped {
    host: Snapshot,
    client: Snapshot,
    remote: Remote,
    key: DocumentKey,
}

#[tokio::test]
async fn a_document_that_waits_for_a_second_upgrade_recovers_at_the_start() -> Result<()> {
    let text = include_str!("fixtures/two-upgrades.json");
    let stopped: Stopped = serde_json::from_str(text)?;
    let (host, server) = open(MemoryStore::resume(stopped.host)?)?;
    let (client, sync) = open(MemoryStore::resume(stopped.client)?)?;
    let peers = Peers {
        host,
        server,
        client,
        sync,
        remote: stopped.remote,
        key: stopped.key,
    };
    assert!(peers.dead_letters().await? > 0);
    // What every host does at its start.
    assert_eq!(peers.server.recover().await?, 1);
    peers.sync.recover().await?;
    peers.exchange().await?;
    assert_eq!(peers.dead_letters().await?, 0);
    let tasks = vec!["host".to_owned(), "client".to_owned()];
    assert_eq!(peers.state().await?, ("ship!!".to_owned(), tasks));
    Ok(())
}

/// The operations of a sprint that one person deletes and that another one
/// upgrades to the second version later.
async fn upgraded_after_deletion() -> Result<(DocumentKey, Vec<ph_sync::Row>)> {
    let (host, server) = open(MemoryStore::default())?;
    let first = Default::default();
    let sprint = host
        .reactor()
        .create_at(ph_examples::SPRINT, Some(1), first);
    let key = sprint.await?.document().await?.key();
    let filter = Default::default();
    let rows = host.read().operations(&key, &filter).await?;
    let (other, sync) = open(MemoryStore::default())?;
    arrive(&sync, &key, rows).await?;
    host.delete(&key, ph_sdk::Propagation::Orphan).await?;
    tokio::time::sleep(Duration::from_millis(2)).await;
    other.upgrade(&key, 2).await?;
    let rows = other.read().operations(&key, &filter).await?;
    arrive(&server, &key, rows).await?;
    Ok((key.clone(), host.read().operations(&key, &filter).await?))
}
async fn arrive(sync: &SyncManager, key: &DocumentKey, rows: Vec<ph_sync::Row>) -> Result<()> {
    let id = key.document_id.clone();
    let remote = Remote::drive(NAME, "hub").only(vec![id.clone()]);
    sync.register(&remote, None).await?;
    let page = Envelope::operations(NAME, id, vec![], rows);
    sync.receive(Role::Request, NAME, &[page]).await?;
    Ok(())
}
/// An app with this model, or with none.
fn app(store: &Arc<dyn Store>, sprint: Option<Model>) -> Result<(Client, SyncManager)> {
    let mut registry = Registry::new();
    registry.register(ph_examples::drive()?)?;
    if let Some(sprint) = sprint {
        registry.register(sprint)?;
    }
    let reactor = Reactor::builder(registry).store(store.clone()).build()?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}

/// The history keeps a refused upgrade, but nobody needs its version.
#[tokio::test]
async fn a_refused_upgrade_does_not_hold_a_document_at_a_start() -> Result<()> {
    let (key, rows) = upgraded_after_deletion().await?;
    let last = rows.last().unwrap();
    assert_eq!(last.operation.action.kind, "UPGRADE_DOCUMENT");
    assert!(last.operation.denied_reason.is_some());
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (_, none) = app(&store, None)?;
    arrive(&none, &key, rows).await?;
    assert_eq!(none.recover().await?, 0);
    let (client, first) = app(&store, Some(ph_examples::sprint()?))?;
    assert_eq!(first.recover().await?, 1);
    assert_eq!(first.load(Role::Request, NAME).await?.dead_letters, []);
    assert_eq!(client.reactor().history(&key).await?.effective().len(), 4);
    Ok(())
}

/// Somebody else writes to the document before each commit for a while.
#[tokio::test]
async fn the_retry_of_an_app_goes_on_after_a_busy_time() -> Result<()> {
    let watched = Watched::new(Arc::new(MemoryStore::default()));
    let store: Arc<dyn Store> = watched.clone();
    // The app has the document, and its upgrade waits for the new version.
    let (client, first) = app(&store, Some(ph_examples::sprint()?))?;
    let made = client.create_named(ph_examples::SPRINT, "Sprint").await?;
    let key = made.key();
    let filter = Default::default();
    let rows = client.read().operations(&key, &filter).await?;
    let (other, sync) = open(MemoryStore::default())?;
    arrive(&sync, &key, rows).await?;
    other.upgrade(&key, 2).await?;
    let rows = other.read().operations(&key, &filter).await?;
    arrive(&first, &key, rows).await?;
    let letters = first.load(Role::Request, NAME).await?.dead_letters;
    assert_eq!(letters[0].error_type, "MODEL_UNAVAILABLE");

    let mut registry = Registry::new();
    registry.register_all([ph_examples::drive()?, ph_examples::sprint()?, sprint()?])?;
    let config = ph_reactor::Config {
        read_timeout: Duration::from_millis(200),
        ..Default::default()
    };
    let reactor = Reactor::builder(registry).store(store).config(config);
    let reactor = reactor.build()?;
    let (client, sync) = (Client::from(reactor.clone()), SyncManager::new(reactor));
    let head = ("reactor.head".to_owned(), key.storage_key());
    // The first attempt reaches the time limit of its job.
    let rival = async {
        let start = std::time::Instant::now();
        while start.elapsed() < Duration::from_millis(500) {
            *watched.rival.lock().unwrap() = Some(head.clone());
            tokio::task::yield_now().await;
        }
        *watched.rival.lock().unwrap() = None;
    };
    let stop = Default::default();
    tokio::join!(sync.resume_channels(&stop), rival).0?;
    assert_eq!(client.read().require(&key).await?.version(), 2);
    let letters = sync.load(Role::Request, NAME).await?.dead_letters;
    assert_eq!(letters, []);
    Ok(())
}
