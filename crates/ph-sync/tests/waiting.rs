//! Many documents of one channel that cannot be applied yet.
use crate::watched::Watched;
use anyhow::Result;
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Reactor, Registry, Subject};
use ph_store::{Commit, Store};
use ph_sync::{Envelope, Poll, Remote, Repair, Role, Row, SyncManager, Touch};
use ph_wire::Fault;
use serde_json::json;
use std::{
    collections::BTreeSet,
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

const NAME: &str = "laptop";

/// The operations that create a document, and two edits.
struct Edited {
    key: DocumentKey,
    beginning: Vec<Row>,
    edits: Vec<Row>,
}
async fn documents(count: usize) -> Result<Vec<Edited>> {
    let source: Client = Reactor::memory(ph_examples::registry()?)?.into();
    let mut documents = vec![];
    for _ in 0..count {
        let sprint = source.create_named(ph_examples::SPRINT, "Sprint").await?;
        let key = sprint.key();
        let task = |id| Action::new("ADD_TASK", json!({"id": id, "title": id}));
        let tasks = vec![task("a"), task("b")];
        source.execute(&key, tasks).await?.written().await?;
        let mut rows = source.read().operations(&key, &Default::default()).await?;
        let edits = rows.split_off(rows.len() - 2);
        let beginning = rows;
        documents.push(Edited {
            key,
            beginning,
            edits,
        });
    }
    Ok(documents)
}
/// The edit with this number of each document.
fn edits(documents: &[Edited], n: usize) -> Vec<Vec<Row>> {
    documents.iter().map(|d| vec![d.edits[n].clone()]).collect()
}
fn beginnings(documents: &[Edited]) -> Vec<Vec<Row>> {
    documents.iter().map(|d| d.beginning.clone()).collect()
}

struct Server {
    store: Arc<Watched>,
    sync: SyncManager,
    /// The last position that a client used.
    position: u64,
    stopped: bool,
}
impl Server {
    fn new(registry: Registry) -> Result<Self> {
        let store = Watched::new(Arc::new(ph_reactor::MemoryStore::default()));
        Ok(Self {
            sync: Self::start(&store, registry)?,
            store,
            position: 0,
            stopped: false,
        })
    }
    fn start(store: &Arc<Watched>, registry: Registry) -> Result<SyncManager> {
        let reactor = Reactor::builder(registry).store(store.clone()).build()?;
        Ok(SyncManager::new(reactor))
    }
    /// The process ended when its store refused a commit.
    async fn restart(&mut self) -> Result<()> {
        self.stopped = true;
        self.store.commits.store(usize::MAX, SeqCst);
        self.sync = Self::start(&self.store, ph_examples::registry()?)?;
        self.sync.recover().await?;
        Ok(())
    }
    fn touch(&self, channel: &str) -> Touch {
        Remote::drive(channel, "hub").touch(&self.sync)
    }
    async fn push(&mut self, channel: &str, documents: Vec<Vec<Row>>) -> Result<bool> {
        let mut envelopes = vec![];
        for (n, mut rows) in documents.into_iter().enumerate() {
            for row in &mut rows {
                self.position += 1;
                row.context.ordinal = self.position;
            }
            let key = n.to_string();
            envelopes.push(Envelope::operations(channel, key, vec![], rows));
        }
        self.sync.push(&Subject::default(), envelopes, None).await
    }
    /// Up to which position the server is done with the operations.
    async fn processed(&self, channel: &str) -> Result<u64> {
        let poll = Poll {
            channel_id: channel.into(),
            outbox_ack: 0,
            outbox_latest: 0,
            manifest_revision: Some(self.sync.manifest().revision.clone()),
            refusals: None,
        };
        let page = self.sync.poll(&Subject::default(), poll).await?;
        Ok(page.ack_ordinal)
    }
    /// How often the store got the record of the channel.
    async fn saves(&self) -> Result<u64> {
        let channel = self.sync.load(Role::Serve, NAME).await?.storage_key();
        let store = self.sync.reactor().store();
        Ok(store.get("sync.channel", &channel).await?.revision)
    }
    async fn parts(&self) -> Result<usize> {
        let store = self.sync.reactor().store();
        let parts = store.scan("sync.quarantine", "", None, 9999).await?;
        Ok(parts.len())
    }
    /// The number of waiting documents that the record of the channel names.
    async fn waiting(&self) -> Result<usize> {
        let channel = self.sync.load(Role::Serve, NAME).await?;
        let letters = channel.dead_letters.iter().map(|d| &d.document_id);
        Ok(letters.collect::<BTreeSet<_>>().len())
    }
    async fn tasks(&self, document: &Edited) -> Result<Option<usize>> {
        let client: Client = self.sync.reactor().clone().into();
        let found = client.read().get(&document.key).await?;
        Ok(found.map(|doc| doc.state[GLOBAL]["tasks"].as_array().unwrap().len()))
    }
}

#[tokio::test]
async fn many_waiting_documents_share_the_saves_of_their_channel() -> Result<()> {
    // Two parts of a push.
    let documents = documents(600).await?;
    let mut server = Server::new(ph_examples::registry()?)?;
    server
        .sync
        .touch(&Subject::default(), server.touch(NAME))
        .await?;
    server.store.take();
    for n in 0..2 {
        let before = usize::MAX - server.store.commits.swap(usize::MAX, SeqCst);
        assert!(n == 0 || before <= 5, "{before}");
        assert!(server.push(NAME, edits(&documents, n)).await?);
        assert_eq!(server.parts().await?, 600 * (n + 1));
    }
    let commits = usize::MAX - server.store.commits.swap(usize::MAX, SeqCst);
    assert!(commits <= 5, "{commits}");

    // Nothing changes at a start.
    server.sync = Server::start(&server.store, ph_examples::registry()?)?;
    server.store.take();
    assert_eq!(server.sync.recover().await?, 0);
    assert_eq!(server.store.take().written, 0);

    let before = server.saves().await?;
    server.push(NAME, beginnings(&documents)).await?;
    let saves = server.saves().await? - before;
    assert!(saves < 20, "{saves}");
    assert_eq!(server.parts().await?, 0);
    for document in &documents {
        assert_eq!(server.tasks(document).await?, Some(2));
    }
    Ok(())
}

#[tokio::test]
async fn a_start_saves_the_channel_once_for_each_group_of_documents() -> Result<()> {
    let documents = documents(100).await?;
    let mut server = Server::new(Registry::new())?;
    server
        .sync
        .touch(&Subject::default(), server.touch(NAME))
        .await?;
    server.push(NAME, beginnings(&documents)).await?;
    server.push(NAME, edits(&documents, 0)).await?;
    assert_eq!(server.parts().await?, 200);
    let before = server.saves().await?;
    server.sync = Server::start(&server.store, ph_examples::registry()?)?;
    assert_eq!(server.sync.recover().await?, 100);
    let saves = server.saves().await? - before;
    assert!(saves < 20, "{saves}");
    assert_eq!(server.parts().await?, 0);
    Ok(())
}

// The reactor makes pauses while the store refuses its commits.
#[tokio::test(start_paused = true)]
async fn a_stop_at_any_commit_loses_no_waiting_operation() -> Result<()> {
    let documents = documents(3).await?;
    let (mut stop, mut ended) = (0, false);
    while !ended {
        let mut server = Server::new(ph_examples::registry()?)?;
        server
            .sync
            .touch(&Subject::default(), server.touch(NAME))
            .await?;
        server.push(NAME, edits(&documents, 0)).await?;
        let pushes = [
            edits(&documents, 1),
            beginnings(&documents[..2]),
            beginnings(&documents),
        ];
        server.store.commits.store(stop, SeqCst);
        for push in pushes {
            if !matches!(server.push(NAME, push.clone()).await, Ok(true)) {
                server.restart().await?;
                // The client sends again what it has no answer for.
                assert!(server.push(NAME, push).await?);
            }
        }
        ended = server.store.commits.load(SeqCst) > 0 && !server.stopped;
        // The answer can be there before everything is applied.
        server.restart().await?;
        for document in &documents {
            assert_eq!(server.tasks(document).await?, Some(2), "after {stop}");
        }
        assert_eq!(server.parts().await?, 0, "after {stop}");
        let channel = server.sync.load(Role::Serve, NAME).await?;
        assert_eq!(channel.dead_letters, []);
        stop += 1;
    }
    assert!(stop > 10, "{stop}");
    Ok(())
}

#[tokio::test]
async fn a_channel_without_room_refuses_more_and_loses_nothing() -> Result<()> {
    let documents = documents(5).await?;
    let mut server = Server::new(ph_examples::registry()?)?;
    let user = Subject::default();
    let limited = |sync: SyncManager| sync.with_max_waiting(2);
    server.sync = limited(server.sync);
    for channel in [NAME, "other"] {
        let touch = server.touch(channel);
        server.sync.touch(&user, touch).await?;
    }
    assert!(server.push(NAME, edits(&documents[..2], 0)).await?);
    let known = server.position;
    // These are stored, but the server is not done with them.
    assert!(server.push(NAME, edits(&documents[2..4], 0)).await?);
    let refused = async |server: &mut Server| {
        let more = server.push(NAME, edits(&documents[4..], 0)).await;
        let error = more.unwrap_err();
        // A client sends the operations again after this one.
        assert!(Fault::SERVER_BUSY.caused(&error), "{error:#}");
        assert_eq!(server.processed(NAME).await?, known);
        assert_eq!(server.waiting().await?, 2);
        anyhow::Ok(())
    };
    refused(&mut server).await?;
    // The channel tries it again, and still has no room.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(61)).await;
    tokio::time::resume();
    refused(&mut server).await?;
    server.sync = limited(Server::start(&server.store, ph_examples::registry()?)?);
    server.sync.recover().await?;
    refused(&mut server).await?;
    // The client can connect again.
    let touch = server.touch(NAME);
    assert_eq!(server.sync.touch(&user, touch).await?.ack_ordinal, known);

    // The other channels go on, and one of them brings what is missing.
    assert!(server.push("other", beginnings(&documents)).await?);
    assert_eq!(server.processed("other").await?, server.position);
    server
        .sync
        .repair(Role::Serve, NAME, Repair::Rebuild)
        .await?;
    assert_eq!(server.processed(NAME).await?, known + 2);
    assert!(server.push(NAME, edits(&documents[4..], 0)).await?);
    assert_eq!(server.processed(NAME).await?, server.position);
    for document in &documents {
        assert_eq!(server.tasks(document).await?, Some(1));
    }
    assert_eq!(server.parts().await?, 0);
    Ok(())
}

/// Bring what the documents miss, and try the waiting ones again.
async fn bring(server: &mut Server, documents: &[Edited]) -> Result<()> {
    let touch = server.touch("other");
    server.sync.touch(&Subject::default(), touch).await?;
    assert!(server.push("other", beginnings(documents)).await?);
    Ok(())
}

#[tokio::test]
async fn a_failed_save_in_the_middle_of_a_repair_loses_nothing() -> Result<()> {
    // A repair saves after 1024 parts.
    let documents = documents(515).await?;
    let mut server = Server::new(ph_examples::registry()?)?;
    let touch = server.touch(NAME);
    server.sync.touch(&Subject::default(), touch).await?;
    for n in 0..2 {
        assert!(server.push(NAME, edits(&documents, n)).await?);
    }
    bring(&mut server, &documents).await?;
    *server.store.refused.lock().unwrap() = Some("sync.quarantine");
    let repair = || server.sync.repair(Role::Serve, NAME, Repair::Rebuild);
    assert!(repair().await.is_err());
    assert_eq!(server.parts().await?, 2 * documents.len());
    repair().await?;
    assert_eq!(server.parts().await?, 0);
    let channel = server.sync.load(Role::Serve, NAME).await?;
    assert_eq!(channel.dead_letters, []);
    Ok(())
}

#[tokio::test]
async fn a_failed_save_of_a_channel_without_room_loses_nothing() -> Result<()> {
    let documents = documents(5).await?;
    let mut server = Server::new(ph_examples::registry()?)?;
    server.sync = server.sync.with_max_waiting(2);
    let touch = server.touch(NAME);
    server.sync.touch(&Subject::default(), touch).await?;
    // The last part before the limit can go over it.
    assert!(server.push(NAME, edits(&documents[..3], 0)).await?);
    assert_eq!(server.waiting().await?, 3);

    // One document can go on, and two others have no room.
    let mut page = beginnings(&documents[..1]);
    page.extend(edits(&documents[3..], 0));
    let refuse = |server: &Server| {
        *server.store.refused.lock().unwrap() = Some("sync.quarantine");
    };
    refuse(&server);
    assert!(server.push(NAME, page).await?);
    let sync = Server::start(&server.store, ph_examples::registry()?)?;
    server.sync = sync.with_max_waiting(2);
    refuse(&server);
    server.processed(NAME).await?;
    assert_eq!(server.store.refused.lock().unwrap().take(), None);
    assert_eq!((server.waiting().await?, server.parts().await?), (3, 3));
    server.processed(NAME).await?;
    assert_eq!((server.waiting().await?, server.parts().await?), (2, 2));

    bring(&mut server, &documents[1..]).await?;
    server
        .sync
        .repair(Role::Serve, NAME, Repair::Rebuild)
        .await?;
    server.processed(NAME).await?;
    assert_eq!((server.waiting().await?, server.parts().await?), (0, 0));
    for document in &documents {
        assert_eq!(server.tasks(document).await?, Some(1));
    }
    Ok(())
}

#[tokio::test]
async fn a_start_goes_on_after_another_server_changed_the_channel() -> Result<()> {
    let documents = documents(20).await?;
    let mut server = Server::new(Registry::new())?;
    let touch = server.touch(NAME);
    server.sync.touch(&Subject::default(), touch).await?;
    server.push(NAME, beginnings(&documents)).await?;
    assert_eq!(server.parts().await?, documents.len());
    server.store.shares.store(true, SeqCst);
    let key = server.sync.load(Role::Serve, NAME).await?.storage_key();
    // The start loses the changes of its first group.
    *server.store.rival.lock().unwrap() = Some(("sync.channel".into(), key));
    server.sync = Server::start(&server.store, ph_examples::registry()?)?;
    server.sync.recover().await?;
    assert_eq!(*server.store.rival.lock().unwrap(), None);
    assert_eq!((server.waiting().await?, server.parts().await?), (0, 0));
    for document in &documents {
        assert_eq!(server.tasks(document).await?, Some(0));
    }
    Ok(())
}

#[tokio::test]
async fn a_damaged_document_stops_only_itself() -> Result<()> {
    // The store can read the first head, but it is no head.
    for unreadable in [
        &[][..],
        &["reactor.head"],
        &["reactor.head", "reactor.access"],
    ] {
        stops_only_itself(unreadable).await?;
    }
    Ok(())
}
async fn stops_only_itself(unreadable: &[&str]) -> Result<()> {
    let documents = documents(3).await?;
    let mut server = Server::new(ph_examples::registry()?)?;
    let touch = server.touch(NAME);
    server.sync.touch(&Subject::default(), touch).await?;
    server.push(NAME, beginnings(&documents[..2])).await?;
    let key = documents[0].key.storage_key();
    let mut damage = Commit::default();
    if unreadable.is_empty() {
        damage.put("reactor.head", &key, json!("damaged"));
    }
    if !unreadable.contains(&"reactor.access") {
        // An earlier version did not write it.
        damage.delete("reactor.access", &key);
    }
    server.store.commit(damage).await?;
    for namespace in unreadable {
        server.store.damage(namespace, &key);
    }
    server.sync = Server::start(&server.store, ph_examples::registry()?)?;
    assert!(server.push(NAME, edits(&documents, 0)).await?);
    assert_eq!(server.processed(NAME).await?, server.position);
    let channel = server.sync.load(Role::Serve, NAME).await?;
    let letters: Vec<_> = channel
        .dead_letters
        .iter()
        .map(|d| (&d.document_id, d.error.as_str()))
        .collect();
    assert_eq!(letters.len(), 2, "{letters:?}");
    for (id, error) in letters {
        let is_missing = error.contains("missing genesis");
        assert_eq!(is_missing, *id == documents[2].key.document_id, "{error}");
    }
    assert_eq!(server.tasks(&documents[1]).await?, Some(1));
    Ok(())
}
