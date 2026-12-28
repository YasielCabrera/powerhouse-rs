//! A client whose server stops documents as a TypeScript server does: it keeps
//! later rows of a stopped document in its memory, and confirms no position
//! after them until somebody repairs the document.
use anyhow::Result;
use ph_sdk::{Action, Client, DocumentKey, Reactor};
use ph_sync::{
    Envelope, Exchange, Manifest, Page, Poll, Remote, Repair, Role, SyncManager, SyncStatus, Touch,
    Touched, Transport,
};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Mutex, MutexGuard},
    time::Duration,
};
use tokio::time::Instant;

const NAME: &str = "laptop";
/// The channel looks for a document that is held back after a third of this.
/// The channel reads the clock of tokio, so the paused clock skips each wait.
const TIME: Duration = Duration::from_secs(24);

struct Item {
    job: String,
    rows: Vec<ph_sync::Row>,
}
impl Item {
    fn document(&self) -> &str {
        &self.rows[0].context.document_id
    }
}
#[derive(Default)]
struct State {
    start: i64,
    /// Fail the next rows of a document with this type.
    refuses: BTreeMap<String, &'static str>,
    stopped: BTreeSet<String>,
    parked: Vec<Item>,
    failed: Vec<(Item, &'static str)>,
    applied: Vec<String>,
    /// Every operation that arrived, also a repeated one.
    received: Vec<String>,
    ack: u64,
    pushes: usize,
    /// Documents whose push the server refuses.
    forbidden: BTreeSet<String>,
    /// Another start of the server takes the next push.
    replaced: bool,
    /// Purge markers that the server still tries to apply.
    markers: Vec<u64>,
}
impl State {
    fn take(&mut self, item: Item) {
        let id = item.document().to_owned();
        if self.stopped.contains(&id) {
            self.parked.push(item);
        } else if let Some(kind) = self.refuses.get(&id).copied() {
            if kind != "MISSING_OPERATIONS" {
                self.stopped.insert(id);
            }
            self.failed.push((item, kind));
        } else {
            self.apply(item);
        }
    }
    fn apply(&mut self, item: Item) {
        for row in item.rows {
            self.ack = self.ack.max(row.context.ordinal);
            if !self.applied.contains(&row.operation.id) {
                self.applied.push(row.operation.id);
            }
        }
    }
    fn confirmed(&self) -> u64 {
        let first = self.parked.iter().map(|i| i.rows[0].context.ordinal);
        first
            .chain(self.markers.iter().copied())
            .min()
            .map_or(self.ack, |first| self.ack.min(first - 1))
    }
    /// An administrator tries one dead letter again. While the document has
    /// another one, the rows only move to the parked ones.
    fn requeue(&mut self, position: usize) {
        let (item, _) = self.failed.remove(position);
        let id = item.document().to_owned();
        self.parked.push(item);
        if self.failed.iter().all(|(item, _)| item.document() != id) {
            self.accept(&id);
        }
    }
    fn accept(&mut self, id: &str) {
        self.stopped.remove(id);
        self.refuses.remove(id);
        let parked = std::mem::take(&mut self.parked);
        for item in parked {
            if item.document() == id {
                self.apply(item);
            } else {
                self.parked.push(item);
            }
        }
    }
    /// The parked rows are only in the memory.
    fn restart(&mut self) {
        self.ack = self.confirmed();
        self.parked.clear();
        self.start += 1;
    }
    fn manifest(&self) -> Manifest {
        let mut manifest = Manifest::new(self.start, Some("server".into()));
        let purge = ("document-purge".into(), vec![1]);
        manifest.protocols.extend([purge]);
        manifest.refresh();
        manifest
    }
}
struct Server(Mutex<State>);
impl Server {
    fn new() -> Self {
        let start = 1;
        Self(Mutex::new(State {
            start,
            ..Default::default()
        }))
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }
}
#[async_trait::async_trait]
impl Transport for Server {
    async fn touch(&self, _: Touch) -> Result<Touched> {
        let state = self.state();
        Ok(Touched {
            success: true,
            ack_ordinal: state.confirmed(),
            manifest: Some(state.manifest()),
        })
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        let state = self.state();
        let letter = |(item, kind): &(Item, &str)| {
            let first = &item.rows[0].context;
            json!({"documentId":first.document_id,"branch":"main","scopes":[first.scope],
                "error":"ChannelError[inbox]: refused","errorType":kind,"jobId":item.job,
                "operationCount":item.rows.len()})
        };
        Ok(Page {
            envelopes: vec![],
            ack_ordinal: state.confirmed(),
            has_more: false,
            manifest_revision: Some(state.manifest().revision),
            peer_manifest_revision: input.manifest_revision,
            dead_letters: state.failed.iter().map(letter).collect(),
        })
    }
    async fn push(&self, envelopes: Vec<Envelope>, _: Option<String>) -> Result<bool> {
        let mut state = self.state();
        state.pushes += 1;
        let mut ids = envelopes.iter().map(|e| &e.rows()[0].context.document_id);
        anyhow::ensure!(!ids.any(|id| state.forbidden.contains(id)), "Forbidden");
        if std::mem::take(&mut state.replaced) {
            state.restart();
            state.stopped.clear();
        }
        // The server starts all jobs of a push before the first one ends.
        let stopped = state.stopped.clone();
        let mut failed = BTreeSet::new();
        for envelope in envelopes {
            let rows = envelope.rows().to_vec();
            if rows[0].operation.action.kind == "PURGE_DOCUMENT" {
                let position = rows[0].context.ordinal;
                state.ack = state.ack.max(position);
                state.markers.push(position);
                continue;
            }
            state
                .received
                .extend(rows.iter().map(|row| row.operation.id.clone()));
            let job = envelope.key.clone().unwrap_or_default();
            let item = Item { job, rows };
            let id = item.document().to_owned();
            if !stopped.contains(&id) {
                state.stopped.remove(&id);
            }
            state.take(item);
            if state.stopped.contains(&id) {
                failed.insert(id);
            }
        }
        state.stopped.extend(failed);
        Ok(true)
    }
}

struct App {
    client: Client,
    sync: SyncManager,
    remote: Remote,
    /// Two documents, and the first one is the one that the server stops.
    sprints: Vec<DocumentKey>,
}
impl App {
    async fn new(server: &Server) -> Result<Self> {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let (client, sync) = (Client::from(reactor.clone()), SyncManager::new(reactor));
        let hub = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let mut sprints = vec![];
        for name in ["Stopped", "Other"] {
            let drive = client.drive(&hub);
            sprints.push(drive.create(ph_examples::SPRINT, name, None).await?.key());
        }
        let remote = Remote::drive(NAME, &hub.document_id);
        let app = Self {
            client,
            sync,
            remote,
            sprints,
        };
        assert_eq!(app.exchange(server).await?.pending, 0);
        server.state().received.clear();
        Ok(app)
    }
    fn id(&self, n: usize) -> &str {
        &self.sprints[n].document_id
    }
    async fn exchange(&self, server: &Server) -> Result<Exchange> {
        self.sync.sync(&self.remote, server, TIME).await
    }
    async fn edit(&self, n: usize, task: &str) -> Result<String> {
        let action = Action::new("ADD_TASK", json!({"id":task,"title":task}));
        self.client.apply(&self.sprints[n], action).await?;
        self.last(n).await
    }
    async fn last(&self, n: usize) -> Result<String> {
        let all = Default::default();
        let rows = self
            .client
            .read()
            .operations(&self.sprints[n], &all)
            .await?;
        let newest = rows.into_iter().max_by_key(|r| r.context.ordinal);
        Ok(newest.unwrap().operation.id)
    }
    async fn letters(&self) -> Result<Vec<(String, String)>> {
        let letters = self.sync.load(Role::Request, NAME).await?.dead_letters;
        Ok(letters
            .into_iter()
            .map(|d| (d.document_id, d.error_type))
            .collect())
    }
    async fn status(&self, n: usize) -> Result<SyncStatus> {
        Ok(self.sync.statuses(&[NAME.into()]).await?[self.id(n)])
    }
}
fn count(ids: &[String], id: &String) -> usize {
    ids.iter().filter(|known| *known == id).count()
}

#[tokio::test(start_paused = true)]
async fn a_document_that_the_server_holds_back_for_another_client_waits_alone() -> Result<()> {
    let server = Server::new();
    let app = App::new(&server).await?;
    let stopped = app.id(0).to_owned();
    server.state().stopped.insert(stopped.clone());
    let held = app.edit(0, "held").await?;
    let first = app.edit(1, "first").await?;
    app.exchange(&server).await?;
    assert_eq!(
        app.letters().await?,
        [(stopped.clone(), "UNCONFIRMED".into())]
    );
    assert_eq!(app.status(0).await?, SyncStatus::Error);

    // The channel does not wait again, and sends each edit once.
    let started = Instant::now();
    let later = app.edit(0, "later").await?;
    let mut others = vec![first];
    for n in 0..5 {
        others.push(app.edit(1, &format!("other {n}")).await?);
        app.exchange(&server).await?;
    }
    assert!(started.elapsed() < TIME / 3);
    {
        let state = server.state();
        for id in others.iter().chain([&held]) {
            assert_eq!(count(&state.received, id), 1);
        }
        assert!(others.iter().all(|id| state.applied.contains(id)));
        assert!(!state.received.contains(&later));
    }
    // This is true: the server did not confirm the edits.
    assert_eq!(app.status(1).await?, SyncStatus::Outgoing);

    server.state().accept(&stopped);
    let result = app.exchange(&server).await?;
    assert_eq!((result.pending, result.dead_letters), (0, 0));
    assert_eq!(app.letters().await?, []);
    assert_eq!(app.status(0).await?, SyncStatus::Synced);
    assert_eq!(app.status(1).await?, SyncStatus::Synced);
    let state = server.state();
    for id in others.iter().chain([&held, &later]) {
        assert_eq!(count(&state.received, id), 1);
        assert_eq!(count(&state.applied, id), 1);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_repair_of_one_of_two_scopes_does_not_block_the_channel() -> Result<()> {
    let server = Server::new();
    let app = App::new(&server).await?;
    let stopped = app.id(0).to_owned();
    let refuse = |state: &mut State| state.refuses.insert(stopped.clone(), "EXCESSIVE_SHUFFLE");
    refuse(&mut server.state());
    app.edit(0, "global").await?;
    let child = app
        .client
        .create_named(ph_examples::SPRINT, "Child")
        .await?;
    let link = ph_sdk::Relationship::new(&app.sprints[0], &child.header.id, "child");
    app.client.link(&link).await?;
    app.exchange(&server).await?;
    let failed = server.state().failed.len();
    assert_eq!(failed, 2, "one failure for each scope");

    // One is tried again while the other one still stops the document.
    app.edit(1, "between").await?;
    app.exchange(&server).await?;
    server.state().requeue(0);
    let started = Instant::now();
    for n in 0..3 {
        let edit = app.edit(1, &format!("after {n}")).await?;
        app.exchange(&server).await?;
        assert_eq!(count(&server.state().applied, &edit), 1);
        assert_eq!(count(&server.state().received, &edit), 1);
    }
    assert!(started.elapsed() < TIME / 3);
    let letters = app.letters().await?;
    assert!(letters.iter().all(|(id, _)| *id == stopped), "{letters:?}");
    assert_eq!(letters.len(), 1);

    server.state().requeue(0);
    let last = app.edit(0, "last").await?;
    app.exchange(&server).await?;
    let result = app.exchange(&server).await?;
    assert_eq!((result.pending, result.dead_letters), (0, 0));
    assert_eq!(count(&server.state().applied, &last), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_failure_that_can_be_repaired_does_not_end_in_a_timeout() -> Result<()> {
    let server = Server::new();
    let app = App::new(&server).await?;
    let id = app.id(0).to_owned();
    let missing = "MISSING_OPERATIONS";
    server.state().refuses.insert(id.clone(), missing);
    let edit = app.edit(0, "early").await?;
    let started = Instant::now();
    let result = app.exchange(&server).await?;
    assert!(started.elapsed() < TIME / 3);
    assert_eq!((result.pending, result.dead_letters), (0, 1));
    // The operations that are missing can still follow, so it sends more.
    let second = app.edit(0, "second").await?;
    let other = app.edit(1, "other").await?;
    app.exchange(&server).await?;
    app.exchange(&server).await?;
    assert_eq!(count(&server.state().received, &edit), 1);
    assert_eq!(count(&server.state().received, &second), 1);
    assert_eq!(count(&server.state().applied, &other), 1);
    assert_eq!(app.status(0).await?, SyncStatus::Error);

    // The server gives up its copies, for example with a clear. Nothing is lost.
    server.state().refuses.clear();
    server.state().failed.clear();
    app.exchange(&server).await?;
    app.exchange(&server).await?;
    assert_eq!(app.letters().await?, []);
    let state = server.state();
    assert_eq!(count(&state.applied, &edit), 1);
    assert_eq!(count(&state.applied, &second), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_new_start_of_the_server_gets_the_unconfirmed_edits_again() -> Result<()> {
    let server = Server::new();
    let app = App::new(&server).await?;
    let stopped = app.id(0).to_owned();
    server.state().stopped.insert(stopped.clone());
    let held = app.edit(0, "held").await?;
    app.exchange(&server).await?;
    let other = app.edit(1, "other").await?;
    app.exchange(&server).await?;
    server.state().restart();
    server.state().accept(&stopped);
    // The client starts again as well.
    let app = App {
        sync: SyncManager::new(app.client.reactor().clone()),
        ..app
    };
    app.exchange(&server).await?;
    let result = app.exchange(&server).await?;
    assert_eq!((result.pending, result.dead_letters), (0, 0));
    let state = server.state();
    assert_eq!(count(&state.applied, &held), 1);
    assert_eq!(count(&state.applied, &other), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_operator_can_wait_for_the_server_again() -> Result<()> {
    let server = Server::new();
    let app = App::new(&server).await?;
    server.state().stopped.insert(app.id(0).to_owned());
    let held = app.edit(0, "held").await?;
    app.exchange(&server).await?;
    let letter = app
        .sync
        .load(Role::Request, NAME)
        .await?
        .dead_letters
        .remove(0);
    let retry = Repair::Retry(&letter.job_id);
    app.sync.repair(Role::Request, NAME, retry).await?;
    assert_eq!(app.letters().await?, []);
    // Nothing changed on the server, so the reason returns.
    app.exchange(&server).await?;
    assert_eq!(app.letters().await?.len(), 1);
    assert_eq!(count(&server.state().received, &held), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_refused_push_of_a_document_with_a_failure_waits() -> Result<()> {
    let server = Server::new();
    let app = App::new(&server).await?;
    let id = app.id(0).to_owned();
    let refuses = [(id.clone(), "MISSING_OPERATIONS")];
    server.state().refuses.extend(refuses);
    app.edit(0, "early").await?;
    app.exchange(&server).await?;
    // The user can still read the document, so the server lists its failure.
    server.state().forbidden.insert(id);
    app.edit(0, "refused").await?;
    let before = server.state().pushes;
    app.exchange(&server).await?;
    let pushes = server.state().pushes - before;
    assert!(pushes < 6, "{pushes} pushes");
    let other = app.edit(1, "other").await?;
    app.exchange(&server).await?;
    assert_eq!(count(&server.state().applied, &other), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_document_continues_when_only_a_repairable_failure_is_left() -> Result<()> {
    let server = Server::new();
    let app = App::new(&server).await?;
    let id = app.id(0).to_owned();
    server
        .state()
        .refuses
        .insert(id.clone(), "MISSING_OPERATIONS");
    app.edit(0, "early").await?;
    app.exchange(&server).await?;
    server
        .state()
        .refuses
        .insert(id.clone(), "EXCESSIVE_SHUFFLE");
    app.edit(0, "late").await?;
    app.exchange(&server).await?;
    let waiting = app.edit(0, "waiting").await?;
    app.exchange(&server).await?;
    assert_eq!(count(&server.state().received, &waiting), 0);
    {
        let mut state = server.state();
        state
            .failed
            .retain(|(_, kind)| *kind == "MISSING_OPERATIONS");
        assert_eq!(state.failed.len(), 1);
        state.accept(&id);
    }
    app.exchange(&server).await?;
    app.exchange(&server).await?;
    assert_eq!(count(&server.state().applied, &waiting), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_server_that_is_replaced_before_a_push_gets_the_unconfirmed_edits() -> Result<()> {
    let server = Server::new();
    let app = App::new(&server).await?;
    server.state().stopped.insert(app.id(0).to_owned());
    let held = app.edit(0, "held").await?;
    app.exchange(&server).await?;
    // The new start applies this edit and confirms its position, which is
    // after the one of the edit that it does not know.
    let other = app.edit(1, "other").await?;
    server.state().replaced = true;
    app.exchange(&server).await?;
    app.exchange(&server).await?;
    let state = server.state();
    assert_eq!(count(&state.applied, &other), 1);
    assert_eq!(count(&state.applied, &held), 1);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_purge_that_takes_long_stops_no_document() -> Result<()> {
    let server = Server::new();
    let app = App::new(&server).await?;
    let id = app.id(0).to_owned();
    app.client
        .delete(&app.sprints[0], ph_sdk::Propagation::Orphan)
        .await?;
    app.client.reactor().purge(&id).await?;
    let other = app.edit(1, "other").await?;
    app.exchange(&server).await?;
    assert_eq!(server.state().markers.len(), 1);
    assert_eq!(app.letters().await?, []);
    let started = Instant::now();
    let later = app.edit(1, "later").await?;
    app.exchange(&server).await?;
    assert!(started.elapsed() < TIME / 3, "the channel waited again");
    server.state().markers.clear();
    assert_eq!(app.exchange(&server).await?.pending, 0);
    let state = server.state();
    for edit in [&other, &later] {
        assert_eq!(count(&state.received, edit), 1);
    }
    Ok(())
}

/// The store can have lost its last commits, so the channel looks at the log
/// again. It does so in the exchange that confirms a document that was held.
#[tokio::test(start_paused = true)]
async fn a_look_at_the_log_again_keeps_the_place_of_a_confirmed_document() -> Result<()> {
    let server = Server::new();
    let app = App::new(&server).await?;
    let stopped = app.id(0).to_owned();
    server.state().stopped.insert(stopped.clone());
    let mut sent = vec![app.edit(0, "held").await?];
    app.exchange(&server).await?;
    sent.push(app.edit(0, "later").await?);
    sent.push(app.edit(1, "other").await?);
    app.exchange(&server).await?;

    sent.push(app.edit(0, "last").await?);
    server.state().accept(&stopped);
    app.client.reactor().look_again();
    let result = app.exchange(&server).await?;
    assert_eq!((result.pending, result.dead_letters), (0, 0));
    let state = server.state();
    for id in &sent {
        assert_eq!(count(&state.applied, id), 1);
    }
    Ok(())
}
