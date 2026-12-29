//! What the server of a shared drive can do with the other documents of the
//! side that connects. The threat model has the rule, and TypeScript has the
//! same one.
use anyhow::Result;
use ph_sdk::{AUTH, Action, Client, DOCUMENT, DocumentKey, GLOBAL, Reactor, Subject};
use ph_sync::{Envelope, LocalPeer, Remote, Role, SyncManager};
use serde_json::json;
use std::time::Duration;

const TIME: Duration = Duration::from_secs(10);

struct Shared {
    server: Client,
    peer: LocalPeer,
    client: Client,
    sync: SyncManager,
    drive: DocumentKey,
    remote: Remote,
}
impl Shared {
    async fn open() -> Result<Self> {
        let node = || {
            let reactor = Reactor::memory(ph_examples::registry()?)?;
            anyhow::Ok((Client::from(reactor.clone()), SyncManager::new(reactor)))
        };
        let ((server, hub), (client, sync)) = (node()?, node()?);
        let drive = server.create_named(ph_examples::DRIVE, "Team").await?.key();
        let shared = Self {
            peer: hub.peer(Subject::default()),
            remote: Remote::drive("team", &drive.document_id),
            server,
            client,
            sync,
            drive,
        };
        shared.exchange().await?;
        Ok(shared)
    }
    async fn exchange(&self) -> Result<()> {
        self.sync.sync(&self.remote, &self.peer, TIME).await?;
        Ok(())
    }
    /// A document of the client that is in no drive.
    async fn own(&self) -> Result<DocumentKey> {
        let own = self.client.create_named(ph_examples::SPRINT, "Own").await?;
        let own = own.key();
        self.client.apply(&own, goal("mine")).await?;
        Ok(own)
    }
    async fn goal(&self, client: &Client, key: &DocumentKey) -> Result<String> {
        let state = client.read().require(key).await?.state;
        Ok(state[GLOBAL]["goal"].as_str().unwrap_or_default().into())
    }
}
fn goal(goal: &str) -> Action {
    Action::new("SET_GOAL", json!({ "goal": goal }))
}

#[tokio::test]
async fn the_grants_decide_about_an_operation_for_a_document_outside_the_drive() -> Result<()> {
    let shared = Shared::open().await?;
    for (guarded, expected) in [(false, "theirs"), (true, "mine")] {
        let own = shared.own().await?;
        // The server has a copy from elsewhere.
        let (server, all) = (&shared.server, Default::default());
        let history = shared.client.read().operations(&own, &all).await?;
        server.reactor().ingest("elsewhere", &history).await?;
        if guarded {
            let read = json!({"id":"read","effect":"allow","description":"",
                "principal":{"anyone":true},"capability":{"can":"read"}});
            let grants = json!({"version":1,"grants":[read]});
            let grants = Action::scoped(AUTH, "INITIALIZE_AUTH", grants);
            shared.client.apply(&own, grants).await?;
        }
        server.apply(&own, goal("theirs")).await?;
        let mut rows = server.read().operations(&own, &all).await?;
        let mut rows = rows.split_off(history.len());
        assert_eq!(rows.len(), 1);
        rows[0].context.ordinal = 1000;
        let state = shared.sync.load(Role::Request, "team").await?;
        let channel = state.transport_id();
        let page = [Envelope::operations(channel, "page".into(), vec![], rows)];
        shared.sync.receive(Role::Request, "team", &page).await?;
        assert_eq!(shared.goal(&shared.client, &own).await?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn a_document_that_the_server_links_belongs_to_the_drive() -> Result<()> {
    let shared = Shared::open().await?;
    let (linked, other) = (shared.own().await?, shared.own().await?);
    shared.exchange().await?;
    let has = async |key: &DocumentKey| {
        let found = shared.server.read().get(key).await?;
        anyhow::Ok(found.is_some())
    };
    assert!(!has(&linked).await? && !has(&other).await?);

    let input = json!({"sourceId":shared.drive.document_id,"targetId":linked.document_id,
        "relationshipType":"drive/child"});
    let link = Action::scoped(DOCUMENT, "ADD_RELATIONSHIP", input);
    shared.server.apply(&shared.drive, link).await?;
    shared.exchange().await?;
    shared.exchange().await?;
    assert_eq!(shared.goal(&shared.server, &linked).await?, "mine");
    assert!(!has(&other).await?);
    Ok(())
}
