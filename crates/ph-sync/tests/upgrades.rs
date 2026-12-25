//! Two people upgrade the same document before their peers sync.
//! `fixtures/two-upgrades.json` was written by the version that stopped such a
//! document.
use anyhow::Result;
use ph_sdk::{
    Action, Client, DOCUMENT, DocumentKey, GLOBAL, Reactor, Registry, Subject,
    model::{Model, Transition},
};
use ph_store::{MemoryStore, Snapshot, Store};
use ph_sync::{Remote, Role, SyncManager};
use serde::{Deserialize, Serialize};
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

#[derive(Serialize, Deserialize)]
struct Stopped {
    host: Snapshot,
    client: Snapshot,
    remote: Remote,
    key: DocumentKey,
}

/// Run on the version that stopped the document, with the path of the new
/// fixture in `PH_FIXTURE`.
#[tokio::test]
#[ignore = "writes a fixture"]
async fn write_fixture() -> Result<()> {
    let peers = both_upgrade().await?;
    peers.exchange().await?;
    assert!(peers.dead_letters().await? > 0);
    let stopped = Stopped {
        host: peers.host.reactor().store().export().await?,
        client: peers.client.reactor().store().export().await?,
        remote: peers.remote,
        key: peers.key,
    };
    std::fs::write(std::env::var("PH_FIXTURE")?, serde_json::to_vec(&stopped)?)?;
    Ok(())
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
