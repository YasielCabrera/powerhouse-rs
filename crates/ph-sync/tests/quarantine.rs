//! One document that a peer cannot accept never stops the other documents.
use crate::{closed::close, watched::Watched};
use anyhow::Result;
use ph_sdk::{Action, Client, Document, DocumentKey, GLOBAL, Propagation, Reactor, Subject};
use ph_sync::{
    Access, Envelope, LocalPeer, Page, Poll, Remedy, Remote, Repair, Role, SyncManager, SyncStatus,
    Touch, Touched, Transport,
};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

const TIME: Duration = Duration::from_secs(10);
const NAME: &str = "laptop";
/// Less than the shortest pause between two questions about a signer.
const PAUSE: Duration = Duration::from_millis(500);

fn app() -> Result<(Client, SyncManager)> {
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
/// Another process on the same store, with only the drive model.
fn reduced(host: &Client) -> Result<(Client, SyncManager)> {
    let mut registry = ph_sdk::Registry::new();
    registry.register(ph_examples::drive()?)?;
    let store = host.reactor().store().clone();
    let reactor = Reactor::builder(registry).store(store).build()?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
fn peer(server: &SyncManager) -> LocalPeer {
    server.peer(Subject::default())
}
fn task(id: &str) -> Action {
    Action::new("ADD_TASK", json!({"id":id,"title":id}))
}
async fn add(client: &Client, drive: &DocumentKey, kind: &str, name: &str) -> Result<DocumentKey> {
    Ok(client.drive(drive).create(kind, name, None).await?.key())
}
async fn named(client: &Client, key: &DocumentKey) -> Result<String> {
    Ok(client.read().require(key).await?.header.name)
}
fn tasks(doc: &Document) -> Vec<&str> {
    let tasks = doc.state[GLOBAL]["tasks"].as_array().unwrap();
    tasks.iter().map(|t| t["id"].as_str().unwrap()).collect()
}
async fn errors(sync: &SyncManager, role: Role) -> Result<Vec<String>> {
    let letters = sync.load(role, NAME).await?.dead_letters;
    Ok(letters.into_iter().map(|d| d.error_type).collect())
}

/// A client whose drive holds a sprint that `server` cannot open, and an
/// ordinary child drive.
struct Drive {
    host: Client,
    server: SyncManager,
    client: Client,
    sync: SyncManager,
    remote: Remote,
    hub: DocumentKey,
    child: DocumentKey,
    sprint: DocumentKey,
}
async fn drive() -> Result<Drive> {
    let (host, _) = app()?;
    let (host_reduced, server) = reduced(&host)?;
    let hub = host_reduced
        .create_named(ph_examples::DRIVE, "Hub")
        .await?
        .key();
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    // One page holds the unknown sprint, the known child and both links.
    let sprint = add(&client, &hub, ph_examples::SPRINT, "Sprint").await?;
    let child = add(&client, &hub, ph_examples::DRIVE, "Child").await?;
    let pushed = sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(pushed.pending, 0);
    Ok(Drive {
        host,
        server,
        client,
        sync,
        remote,
        hub,
        child,
        sprint,
    })
}

#[tokio::test]
async fn an_unknown_model_leaves_the_other_documents_in_sync() -> Result<()> {
    let Drive {
        host,
        server,
        client,
        sync,
        remote,
        hub,
        child,
        sprint,
    } = drive().await?;
    assert_eq!(named(&host, &child).await?, "Child");
    assert!(host.read().get(&sprint).await?.is_none());
    assert_eq!(errors(&server, Role::Serve).await?, ["MODEL_UNAVAILABLE"]);
    let letter = server.load(Role::Serve, NAME).await?.dead_letters.remove(0);
    assert_eq!(letter.document_id, sprint.document_id);
    assert!(letter.error.contains("lab/sprint"), "{}", letter.error);

    // Later edits arrive in both directions, also next to the waiting one.
    client.apply(&sprint, task("later")).await?;
    client.rename(&child, "From the client").await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(named(&host, &child).await?, "From the client");
    let (operator, _) = reduced(&host)?;
    operator.rename(&hub, "From the server").await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(named(&client, &hub).await?, "From the server");
    assert_eq!(errors(&server, Role::Serve).await?.len(), 1);
    // The client sees the report once, although each poll repeats it.
    assert_eq!(errors(&sync, Role::Request).await?.len(), 1);

    // A new peer reads the server without the waiting document.
    let (reader, joined) = app()?;
    let join = Remote::drive("reader", &hub.document_id);
    joined.sync(&join, &peer(&server), TIME).await?;
    assert_eq!(named(&reader, &child).await?, "From the client");
    Ok(())
}

#[tokio::test]
async fn the_receiving_client_also_continues() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let sprint = add(&host, &hub, ph_examples::SPRINT, "Sprint").await?;
    let (complete, _) = app()?;
    let (client, sync) = reduced(&complete)?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(errors(&sync, Role::Request).await?, ["MODEL_UNAVAILABLE"]);
    host.apply(&sprint, task("one")).await?;
    host.rename(&hub, "Renamed").await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(named(&client, &hub).await?, "Renamed");
    client.rename(&hub, "Answered").await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(named(&host, &hub).await?, "Answered");

    let restarted = SyncManager::new(complete.reactor().clone());
    assert_eq!(restarted.recover().await?, 1);
    assert_eq!(tasks(&complete.read().require(&sprint).await?), ["one"]);
    assert_eq!(errors(&restarted, Role::Request).await?, [""; 0]);
    Ok(())
}

#[tokio::test]
async fn a_retry_applies_the_waiting_rows_in_order_before_later_ones() -> Result<()> {
    let Drive {
        host,
        server,
        client,
        sync,
        remote,
        sprint,
        ..
    } = drive().await?;
    for id in ["one", "two", "three"] {
        client.apply(&sprint, task(id)).await?;
        sync.sync(&remote, &peer(&server), TIME).await?;
    }
    // A client sends its rows again after a lost reply.
    let waiting = async || {
        let parts = host
            .reactor()
            .store()
            .scan("sync.quarantine", "", None, 100);
        let parts = parts
            .await?
            .into_iter()
            .map(|p| serde_json::from_value(p.value));
        anyhow::Ok(
            parts
                .collect::<Result<Vec<Vec<ph_sync::Row>>, _>>()?
                .concat(),
        )
    };
    let rows = waiting().await?;
    let again = ph_sync::Envelope::operations(NAME, "a".into(), vec![], rows.clone());
    server.receive(Role::Serve, NAME, &[again]).await?;
    assert_eq!(waiting().await?, rows, "a repeated row waits once");
    let ids: Vec<_> = rows.iter().map(|r| r.operation.id.clone()).collect();

    let job = server.load(Role::Serve, NAME).await?.dead_letters[0]
        .job_id
        .clone();
    let refused = server.repair(Role::Serve, NAME, Repair::Retry(&job)).await;
    assert!(
        refused
            .unwrap_err()
            .to_string()
            .contains("ModelUnavailable")
    );
    assert_eq!(errors(&server, Role::Serve).await?, ["MODEL_UNAVAILABLE"]);

    // The same store, once the model is installed.
    let complete = SyncManager::new(host.reactor().clone());
    complete
        .repair(Role::Serve, NAME, Repair::Retry(&job))
        .await?;
    assert_eq!(
        tasks(&host.read().require(&sprint).await?),
        ["one", "two", "three"]
    );
    let stored = host.read().operations(&sprint, &Default::default()).await?;
    let mut stored: Vec<_> = stored.iter().map(|r| r.context.ordinal).collect();
    let applied = stored.clone();
    stored.sort_unstable();
    assert_eq!(applied, stored);
    assert_eq!(stored.len(), ids.len());
    assert_eq!(errors(&complete, Role::Serve).await?, [""; 0]);
    let left = host
        .reactor()
        .store()
        .scan("sync.quarantine", "", None, 1)
        .await?;
    assert!(left.is_empty());

    client.apply(&sprint, task("four")).await?;
    sync.sync(&remote, &peer(&complete), TIME).await?;
    assert_eq!(tasks(&host.read().require(&sprint).await?).len(), 4);
    Ok(())
}

#[tokio::test]
async fn a_cleared_dead_letter_drops_its_rows_and_continues_after_them() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let sprint = add(&host, &hub, ph_examples::SPRINT, "Sprint").await?;
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let (_, closed) = reduced(&host)?;
    for id in ["dropped", "kept"] {
        client.apply(&sprint, task(id)).await?;
        sync.sync(&remote, &peer(&closed), TIME).await?;
    }
    let letter = closed.load(Role::Serve, NAME).await?.dead_letters.remove(0);
    assert_eq!(letter.operation_count, 1);
    let clear = Repair::ClearDiagnostic(&letter.job_id);
    server.repair(Role::Serve, NAME, clear).await?;
    assert_eq!(tasks(&host.read().require(&sprint).await?), ["kept"]);
    assert_eq!(errors(&server, Role::Serve).await?, [""; 0]);
    Ok(())
}

/// Everybody reads. One document is read only until `open` is set.
struct Protected {
    id: String,
    open: AtomicBool,
}
impl Access for Protected {
    fn read(&self, _: &Subject, _: &str) -> Result<bool> {
        Ok(true)
    }
    fn write(&self, _: &Subject, id: &str, _: &str) -> Result<bool> {
        Ok(id != self.id || self.open.load(Ordering::Relaxed))
    }
}

#[tokio::test]
async fn a_forbidden_document_does_not_hold_back_the_others() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let locked = add(&host, &hub, ph_examples::SPRINT, "Locked").await?;
    let open = add(&host, &hub, ph_examples::SPRINT, "Open").await?;
    let access = Arc::new(Protected {
        id: locked.document_id.clone(),
        open: AtomicBool::new(false),
    });
    let server = server.with_access(access.clone());
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;

    client.apply(&locked, task("refused")).await?;
    client.apply(&open, task("one")).await?;
    client.apply(&locked, task("also refused")).await?;
    let exchange = sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!((exchange.pushed, exchange.pending), (1, 0));
    client.apply(&open, task("two")).await?;
    client.apply(&locked, task("third")).await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(tasks(&host.read().require(&open).await?), ["one", "two"]);
    host.apply(&locked, task("by the owner")).await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(tasks(&client.read().require(&locked).await?).len(), 4);
    assert_eq!(errors(&sync, Role::Request).await?, ["FORBIDDEN"]);
    assert_eq!(
        tasks(&host.read().require(&locked).await?),
        ["by the owner"]
    );
    let statuses = sync.statuses(&[NAME.into()]).await?;
    assert_eq!(statuses[&locked.document_id], SyncStatus::Error);
    assert_eq!(statuses[&open.document_id], SyncStatus::Synced);

    // Nothing is lost. The whole document follows once the peer accepts it.
    let channel = sync.load(Role::Request, NAME).await?;
    let letter = channel.dead_letters[0].clone();
    assert_eq!(channel.remedy(&letter), Remedy::Send);
    access.open.store(true, Ordering::Relaxed);
    let retry = Repair::Retry(&letter.job_id);
    sync.repair(Role::Request, NAME, retry).await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(tasks(&host.read().require(&locked).await?).len(), 4);
    assert_eq!(errors(&sync, Role::Request).await?, [""; 0]);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let statuses = sync.statuses(&[NAME.into()]).await?;
    assert_eq!(statuses[&locked.document_id], SyncStatus::Synced);
    Ok(())
}

#[tokio::test]
async fn an_erased_document_leaves_no_waiting_rows() -> Result<()> {
    let Drive {
        host,
        client,
        sync,
        server,
        remote,
        sprint,
        ..
    } = drive().await?;
    client.apply(&sprint, task("do not retain")).await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    let waiting = async || {
        let parts = host
            .reactor()
            .store()
            .scan("sync.quarantine", "", None, 100);
        anyhow::Ok(parts.await?.len())
    };
    assert!(waiting().await? > 0);
    client.delete(&sprint, ph_sdk::Propagation::Orphan).await?;
    client.reactor().purge(&sprint.document_id).await?;
    let authority = client.reactor().identity().did().to_owned();
    let server = server.with_purge_authorities([authority])?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert!(
        host.reactor()
            .store()
            .is_purged(&sprint.document_id)
            .await?
    );
    assert_eq!(waiting().await?, 0);
    let everything = serde_json::to_string(&host.reactor().store().export().await?)?;
    assert!(!everything.contains("do not retain"));
    Ok(())
}

#[tokio::test]
async fn a_refused_document_is_sent_again_after_its_position_was_acknowledged() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let locked = add(&host, &hub, ph_examples::SPRINT, "Locked").await?;
    let open = add(&host, &hub, ph_examples::SPRINT, "Open").await?;
    let access = Arc::new(Protected {
        id: locked.document_id.clone(),
        open: AtomicBool::new(false),
    });
    let server = server.with_access(access.clone());
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    client.apply(&locked, task("refused")).await?;
    client.apply(&open, task("later position")).await?;
    // The connection ends right after the refusal.
    let stop = Stop(peer(&server), AtomicBool::new(false));
    assert!(sync.sync(&remote, &stop, TIME).await.is_err());
    assert_eq!(errors(&sync, Role::Request).await?, ["FORBIDDEN"]);

    access.open.store(true, Ordering::Relaxed);
    sync.recover_channels().await?;
    let exchange = sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(exchange.dead_letters, 0);
    assert_eq!(tasks(&host.read().require(&locked).await?), ["refused"]);
    Ok(())
}

/// A connection that breaks at the first poll after a refused push.
struct Stop(LocalPeer, AtomicBool);
#[async_trait::async_trait]
impl ph_sync::Transport for Stop {
    async fn touch(&self, input: ph_sync::Touch) -> Result<ph_sync::Touched> {
        self.0.touch(input).await
    }
    async fn push(&self, page: &[ph_sync::Envelope], revision: Option<String>) -> Result<bool> {
        let result = self.0.push(page, revision).await;
        self.1.fetch_or(result.is_err(), Ordering::Relaxed);
        result
    }
    async fn poll(&self, input: ph_sync::Poll) -> Result<ph_sync::Page> {
        anyhow::ensure!(!self.1.load(Ordering::Relaxed), "connection lost");
        self.0.poll(input).await
    }
}

#[tokio::test]
async fn many_waiting_documents_have_a_bounded_report() -> Result<()> {
    let (host, _) = app()?;
    let (_, server) = reduced(&host)?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let mut sprints = vec![];
    for n in 0..120 {
        let name = format!("Sprint {n}");
        sprints.push(add(&client, &hub, ph_examples::SPRINT, &name).await?);
    }
    let child = add(&client, &hub, ph_examples::DRIVE, "Child").await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(named(&host, &child).await?, "Child");
    assert_eq!(errors(&server, Role::Serve).await?.len(), 100);

    // A report about a different state takes no place, so a start without the
    // model reports one more document.
    let store = host.reactor().store();
    let slot = server.load(Role::Serve, NAME).await?.storage_key();
    let mut channel = store.get("sync.channel", &slot).await?.value.unwrap();
    channel["deadLetters"][0]["documentId"] = "other".into();
    channel["deadLetters"][0]["errorType"] = ph_sync::HASH_MISMATCH.into();
    let mut batch = ph_store::Commit::default();
    batch.put("sync.channel", &slot, channel);
    store.commit(batch).await?;
    let (_, restarted) = reduced(&host)?;
    assert_eq!(restarted.recover().await?, 0);
    let found = errors(&restarted, Role::Serve).await?;
    let missing = found.iter().filter(|kind| *kind == "MODEL_UNAVAILABLE");
    assert_eq!((found.len(), missing.count()), (101, 100));

    let complete = SyncManager::new(host.reactor().clone());
    complete.recover_channels().await?;
    for sprint in &sprints {
        assert!(host.read().get(sprint).await?.is_some());
    }
    let kept = errors(&complete, Role::Serve).await?;
    assert_eq!(kept, [ph_sync::HASH_MISMATCH]);
    Ok(())
}

#[tokio::test]
async fn a_start_without_the_model_writes_nothing() -> Result<()> {
    let Drive {
        host, sprint: one, ..
    } = {
        let drive = drive().await?;
        add(&drive.client, &drive.hub, ph_examples::SPRINT, "Two").await?;
        let to = peer(&drive.server);
        drive.sync.sync(&drive.remote, &to, TIME).await?;
        drive
    };
    let store = host.reactor().store();
    let last = async || anyhow::Ok(store.export().await?);
    let before = last().await?;
    let (_, restarted) = reduced(&host)?;
    assert_eq!(restarted.recover().await?, 0);
    assert_eq!(last().await?, before);
    assert_eq!(
        errors(&restarted, Role::Serve).await?,
        ["MODEL_UNAVAILABLE"; 2]
    );

    // Nothing else begins after a stop, and the next start goes on.
    let complete = SyncManager::new(host.reactor().clone());
    let asked = AtomicUsize::new(0);
    // The questions are before the page, the channel and each document.
    let after_one = || asked.fetch_add(1, Ordering::SeqCst) > 2;
    assert_eq!(complete.recover_channels_until(after_one).await?.count, 1);
    assert_eq!(errors(&complete, Role::Serve).await?.len(), 1);
    assert_eq!(complete.recover().await?, 1);
    assert_eq!(errors(&complete, Role::Serve).await?, [""; 0]);
    assert_eq!(named(&host, &one).await?, "Sprint");
    Ok(())
}

/// Ten documents wait in the channel `a`, and one in each of `b` and `c`.
async fn three_channels(host: &Client) -> Result<()> {
    let (_, server) = reduced(host)?;
    for (name, count) in [("a", 10), ("b", 1), ("c", 1)] {
        let (source, _) = app()?;
        let mut rows = vec![];
        for _ in 0..count {
            let sprint = source.create_named(ph_examples::SPRINT, "Sprint").await?;
            let key = sprint.key();
            rows.push(source.read().operations(&key, &Default::default()).await?);
        }
        let id = |rows: &Vec<ph_sync::Row>| rows[0].context.document_id.clone();
        let remote = Remote::drive(name, "hub").only(rows.iter().map(id).collect());
        server.register(&remote, None).await?;
        for rows in rows {
            let page = Envelope::operations(name, id(&rows), vec![], rows);
            server.receive(Role::Request, name, &[page]).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_channel_can_be_removed_during_the_retry_of_a_start() -> Result<()> {
    let (host, _) = app()?;
    three_channels(&host).await?;
    let sync = SyncManager::new(host.reactor().clone());
    let removal = std::sync::Mutex::new(None);
    let retry = sync.recover_channels_until(|| {
        removal.lock().unwrap().get_or_insert_with(|| {
            let sync = sync.clone();
            tokio::spawn(async move {
                sync.remove(Role::Request, "b").await?;
                sync.remove(Role::Request, "a").await
            })
        });
        false
    });
    // The removal gets the channel after the first eight documents, and the
    // retry goes on with the last channel.
    assert_eq!(retry.await?.count, 9);
    let removal = removal.lock().unwrap().take();
    removal.unwrap().await??;
    let left = sync.load(Role::Request, "c").await?.dead_letters;
    assert_eq!(left.len(), 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_retry_of_an_app_goes_on_after_an_outage_of_the_store() -> Result<()> {
    let store = Watched::new(Arc::new(ph_reactor::MemoryStore::default()));
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    let (host, sync) = (Client::from(reactor.clone()), SyncManager::new(reactor));
    three_channels(&host).await?;
    let waiting = async || {
        let mut count = 0;
        for channel in ["a", "b", "c"] {
            count += sync.load(Role::Request, channel).await?.dead_letters.len();
        }
        anyhow::Ok(count)
    };
    assert_eq!(waiting().await?, 12);
    // The disk fails after some documents, and for longer than one pause.
    store.commits.store(12, Ordering::SeqCst);
    let stop = Default::default();
    let outage = async {
        tokio::time::sleep(Duration::from_secs(20)).await;
        let left = waiting().await?;
        assert!((1..12).contains(&left), "{left}");
        store.commits.store(usize::MAX, Ordering::SeqCst);
        anyhow::Ok(())
    };
    tokio::try_join!(sync.resume_channels(&stop), outage)?;
    assert_eq!(waiting().await?, 0);
    Ok(())
}

#[tokio::test]
async fn a_report_about_another_problem_never_drops_waiting_rows() -> Result<()> {
    let (source, _) = app()?;
    let hub = source.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let sprint = add(&source, &hub, ph_examples::SPRINT, "Sprint").await?;
    source.apply(&sprint, task("outside")).await?;
    let rows = source
        .read()
        .operations(&sprint, &Default::default())
        .await?;
    let (host, _) = app()?;
    let (_, closed) = reduced(&host)?;
    let mut remote = Remote::drive(NAME, "hub").only(vec![sprint.document_id.clone()]);
    remote.filter.scope = vec!["document".into()];
    closed.register(&remote, None).await?;
    let page = ph_sync::Envelope::operations(NAME, "a".into(), vec![], rows);
    closed.receive(Role::Request, NAME, &[page]).await?;
    let channel = closed.load(Role::Request, NAME).await?;
    let letters = &channel.dead_letters;
    let other = letters.iter().find(|d| d.error_type == "OUTSIDE_FILTER");
    assert_eq!(channel.remedy(other.unwrap()), Remedy::Report);
    let waits = letters.iter().find(|d| d.error_type == "MODEL_UNAVAILABLE");
    assert_eq!(channel.remedy(waits.unwrap()), Remedy::Apply);
    let clear = Repair::ClearDiagnostic(&other.unwrap().job_id);
    closed.repair(Role::Request, NAME, clear).await?;
    assert_eq!(errors(&closed, Role::Request).await?, ["MODEL_UNAVAILABLE"]);

    let complete = SyncManager::new(host.reactor().clone());
    complete.recover_channels().await?;
    assert_eq!(named(&host, &sprint).await?, "Sprint");
    Ok(())
}

#[tokio::test]
async fn rows_without_a_beginning_take_one_attempt_each() -> Result<()> {
    let (client, _) = app()?;
    let sprint = client
        .create_named(ph_examples::SPRINT, "Sprint")
        .await?
        .key();
    for n in 0..40 {
        client.apply(&sprint, task(&format!("t{n}"))).await?;
    }
    let rows = client
        .read()
        .operations(&sprint, &Default::default())
        .await?;
    let first = rows
        .iter()
        .position(|r| r.operation.action.kind == "ADD_TASK");
    let (genesis, tasks_only) = rows.split_at(first.unwrap());
    let (host, server) = app()?;
    let remote = Remote::drive(NAME, "hub").only(vec![sprint.document_id.clone()]);
    server.register(&remote, None).await?;
    let receive = async |rows: &[ph_sync::Row]| {
        let page = ph_sync::Envelope::operations(NAME, "a".into(), vec![], rows.to_vec());
        server.receive(Role::Request, NAME, &[page]).await
    };
    for row in tasks_only {
        receive(std::slice::from_ref(row)).await?;
    }
    let store = host.reactor().store().clone();
    let parts = store.scan("sync.quarantine", "", None, 100).await?;
    assert_eq!(parts.len(), 2, "newer rows share a part");
    // TypeScript keeps such a document in sync, so it needs this exact type.
    let types = errors(&server, Role::Request).await?;
    assert!(!types.is_empty());
    assert!(types.iter().all(|t| t == "MISSING_OPERATIONS"), "{types:?}");
    receive(genesis).await?;
    assert_eq!(tasks(&host.read().require(&sprint).await?).len(), 40);
    assert_eq!(errors(&server, Role::Request).await?, [""; 0]);
    Ok(())
}

/// A connection that changes operations and not their signatures.
struct Tamper(LocalPeer, fn(&mut ph_sdk::Operation));
impl Tamper {
    fn change(&self, page: &mut [ph_sync::Envelope]) {
        let rows = page.iter_mut().flat_map(|e| e.operations.iter_mut());
        for row in rows.flatten() {
            (self.1)(&mut row.operation);
        }
    }
}
#[async_trait::async_trait]
impl ph_sync::Transport for Tamper {
    async fn touch(&self, input: ph_sync::Touch) -> Result<ph_sync::Touched> {
        self.0.touch(input).await
    }
    async fn push(&self, page: &[ph_sync::Envelope], revision: Option<String>) -> Result<bool> {
        let mut page = page.to_vec();
        self.change(&mut page);
        self.0.push(&page, revision).await
    }
    async fn poll(&self, input: ph_sync::Poll) -> Result<ph_sync::Page> {
        let mut page = self.0.poll(input).await?;
        self.change(&mut page.envelopes);
        Ok(page)
    }
}

#[tokio::test]
async fn the_receiver_reports_an_operation_with_a_bad_signature() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let damaged = add(&host, &hub, ph_examples::SPRINT, "Damaged").await?;
    let intact = add(&host, &hub, ph_examples::SPRINT, "Intact").await?;
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;

    client.apply(&damaged, task("bad")).await?;
    client.apply(&damaged, task("good")).await?;
    client.apply(&intact, task("other")).await?;
    let network = Tamper(peer(&server), |o| {
        if o.action.input["id"] == "bad" {
            o.action.input["title"] = "changed".into();
        }
    });
    sync.sync(&remote, &network, TIME).await?;
    assert_eq!(tasks(&host.read().require(&intact).await?), ["other"]);
    assert_eq!(tasks(&host.read().require(&damaged).await?), ["good"]);
    let rows = client
        .read()
        .operations(&damaged, &Default::default())
        .await?;
    let bad = rows
        .iter()
        .find(|r| r.operation.action.input["id"] == "bad")
        .unwrap();
    let letters = server.load(Role::Serve, NAME).await?.dead_letters;
    assert_eq!(letters.len(), 1, "{letters:?}");
    let letter = &letters[0];
    assert_eq!(letter.error_type, "SIGNATURE_INVALID");
    assert_eq!(letter.document_id, damaged.document_id);
    assert_eq!(letter.scopes, [GLOBAL]);
    assert_eq!(letter.job_id, bad.operation.id);
    assert!(letter.error.contains(&bad.operation.id), "{}", letter.error);
    // It would stop the document at a TypeScript client.
    assert_eq!(errors(&sync, Role::Request).await?, [""; 0]);
    // Later edits do not hide the report. The valid operation removes it.
    client.apply(&damaged, task("later")).await?;
    sync.sync(&remote, &network, TIME).await?;
    assert_eq!(
        errors(&server, Role::Serve).await?,
        ["SIGNATURE_INVALID"],
        "one report for each operation"
    );
    let mut row = bad.clone();
    row.context.ordinal = 1;
    let page = ph_sync::Envelope::operations(NAME, "a".into(), vec![], vec![row]);
    server.receive(Role::Serve, NAME, &[page]).await?;
    assert_eq!(errors(&server, Role::Serve).await?, [""; 0]);
    assert_eq!(tasks(&host.read().require(&damaged).await?).len(), 3);

    // The receiving client reports one as well.
    host.apply(&damaged, task("from the server")).await?;
    host.apply(&intact, task("next")).await?;
    let network = Tamper(peer(&server), |o| {
        if o.action.input["id"] == "from the server" {
            o.action.input["title"] = "changed".into();
        }
    });
    sync.sync(&remote, &network, TIME).await?;
    assert_eq!(tasks(&client.read().require(&intact).await?).len(), 2);
    let letters = sync.load(Role::Request, NAME).await?.dead_letters;
    assert!(
        letters
            .iter()
            .any(|d| d.error_type == "SIGNATURE_INVALID" && d.job_id != bad.operation.id)
    );
    Ok(())
}

/// The peer cannot send another time, so without this the channel would ask for
/// the same page for ever.
#[tokio::test]
async fn an_operation_without_a_readable_time_stops_only_its_document() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let damaged = add(&host, &hub, ph_examples::SPRINT, "Damaged").await?;
    let intact = add(&host, &hub, ph_examples::SPRINT, "Intact").await?;
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let before = sync.load(Role::Request, NAME).await?.progress.processed;

    host.apply(&damaged, task("good")).await?;
    host.apply(&damaged, task("bad")).await?;
    host.apply(&intact, task("other")).await?;
    let network = Tamper(peer(&server), |o| {
        if o.action.input["id"] == "bad" {
            o.timestamp_utc_ms = "2026-01-01T25:00:00Z".into();
        }
    });
    sync.sync(&remote, &network, TIME).await?;
    assert_eq!(tasks(&client.read().require(&intact).await?), ["other"]);
    let state = sync.load(Role::Request, NAME).await?;
    assert!(state.progress.processed >= before + 3);
    let letters = state.dead_letters;
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].error_type, "INVALID_TIMESTAMP");
    assert_eq!(letters[0].document_id, damaged.document_id);
    // The operations before it are applied, and later ones wait behind it.
    host.apply(&damaged, task("later")).await?;
    host.apply(&intact, task("next")).await?;
    sync.sync(&remote, &network, TIME).await?;
    assert_eq!(tasks(&client.read().require(&damaged).await?), ["good"]);
    assert_eq!(tasks(&client.read().require(&intact).await?).len(), 2);
    assert_eq!(errors(&sync, Role::Request).await?, ["INVALID_TIMESTAMP"]);

    // A server refuses the page, and its sender gets the error.
    client.apply(&intact, task("bad")).await?;
    let taken = server.load(Role::Serve, NAME).await?.progress.processed;
    let refused = sync.sync(&remote, &network, TIME).await;
    let state = server.load(Role::Serve, NAME).await?;
    assert_eq!(state.progress.processed, taken, "{refused:?}");
    assert!(state.dead_letters.is_empty());
    assert_eq!(tasks(&host.read().require(&intact).await?).len(), 2);
    Ok(())
}

fn earlier(o: &mut ph_sdk::Operation) {
    let input = &mut o.action.input;
    if o.action.kind == "CREATE_DOCUMENT" && input["model"] == ph_examples::SPRINT {
        input["protocolVersions"] = json!({"base-reducer":2,"signature":2});
    }
}
async fn held(sync: &SyncManager, role: Role) -> Result<Vec<String>> {
    Ok(sync.load(role, NAME).await?.holds.into_keys().collect())
}

/// As in TypeScript, the sender holds the document until the receiver announces
/// something new. That is no failure for the sender.
#[tokio::test]
async fn a_document_of_an_unsupported_protocol_is_held_by_its_sender() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let network = Tamper(peer(&server), earlier);

    // The client cannot run the document of the server.
    let theirs = add(&host, &hub, ph_examples::SPRINT, "Theirs").await?;
    host.apply(&theirs, task("first")).await?;
    sync.sync(&remote, &network, TIME).await?;
    assert_eq!(
        errors(&sync, Role::Request).await?,
        ["UNSUPPORTED_PROTOCOL"]
    );
    host.apply(&theirs, task("second")).await?;
    let result = sync.sync(&remote, &network, TIME).await?;
    assert_eq!(result.received, 0, "the server sends nothing more of it");
    assert_eq!(held(&server, Role::Serve).await?, [&*theirs.document_id]);
    assert_eq!(errors(&server, Role::Serve).await?, [""; 0]);

    // The server cannot run the document of the client.
    let ours = add(&client, &hub, ph_examples::SPRINT, "Ours").await?;
    client.apply(&ours, task("first")).await?;
    sync.sync(&remote, &network, TIME).await?;
    assert_eq!(
        errors(&server, Role::Serve).await?,
        ["UNSUPPORTED_PROTOCOL"]
    );
    client.apply(&ours, task("second")).await?;
    let result = sync.sync(&remote, &network, TIME).await?;
    assert_eq!(result.pushed, 0, "the client sends nothing more of it");
    assert_eq!(held(&sync, Role::Request).await?, [&*ours.document_id]);
    assert_eq!(
        errors(&sync, Role::Request).await?,
        ["UNSUPPORTED_PROTOCOL"]
    );

    // Everything else goes on. After a new manifest the server sends the
    // document once more, and the client still cannot run it.
    let other = add(&host, &hub, ph_examples::SPRINT, "Other").await?;
    let usual = peer(&server);
    sync.sync(&remote, &usual, TIME).await?;
    assert_eq!(named(&client, &other).await?, "Other");
    let mut manifest = sync.manifest().clone();
    manifest.features.insert("example".into(), [1].into());
    manifest.sequence += 1;
    manifest.refresh();
    let next = SyncManager::new(client.reactor().clone()).with_manifest(manifest)?;
    let result = next.sync(&remote, &usual, TIME).await?;
    assert!(result.received > 0);
    next.sync(&remote, &usual, TIME).await?;
    assert_eq!(held(&server, Role::Serve).await?, [&*theirs.document_id]);
    host.apply(&theirs, task("third")).await?;
    let result = next.sync(&remote, &usual, TIME).await?;
    assert_eq!(result.received, 0);
    Ok(())
}

/// A server announces its new manifest before it tries the waiting documents
/// again. Its earlier refusal must not hold them back once more.
#[tokio::test]
async fn an_upgrade_that_adds_a_protocol_ends_the_hold() -> Result<()> {
    /// The waiting document has protocols that this version supports. The
    /// request to hold it was not sent yet.
    async fn upgraded(client: &Client, sync: &SyncManager) -> Result<SyncManager> {
        let store = client.reactor().store();
        for entry in store.scan("sync.channel", "", None, 10).await? {
            let mut channel = entry.value;
            let waiting = channel["quarantined"].as_object_mut().unwrap();
            let refusal = |id| json!({"documentId":id,"branch":"main"});
            let refusals: Vec<_> = waiting.keys().map(refusal).collect();
            for entry in waiting.values_mut() {
                assert!(entry["protocols"].is_object());
                entry["protocols"] = ph_wire::protocols();
            }
            if channel["role"] == "request" {
                channel["refusals"] = json!(refusals);
            }
            let mut batch = ph_store::Commit::default();
            batch.put("sync.channel", entry.key, channel);
            store.commit(batch).await?;
        }
        for part in store.scan("sync.quarantine", "", None, 10).await? {
            let rows = part.value.to_string();
            let rows = rows.replace("\"base-reducer\":2", "\"base-reducer\":3");
            let mut batch = ph_store::Commit::default();
            batch.put("sync.quarantine", part.key, serde_json::from_str(&rows)?);
            store.commit(batch).await?;
        }
        let mut manifest = sync.manifest().clone();
        manifest.features.insert("example".into(), [1].into());
        manifest.sequence += 1;
        manifest.refresh();
        SyncManager::new(client.reactor().clone()).with_manifest(manifest)
    }
    let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let (host, server) = (Client::from(reactor.clone()), SyncManager::new(reactor));
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let network = Tamper(peer(&server), earlier);
    let theirs = add(&host, &hub, ph_examples::SPRINT, "Theirs").await?;
    let ours = add(&client, &hub, ph_examples::SPRINT, "Ours").await?;
    for _ in 0..2 {
        sync.sync(&remote, &network, TIME).await?;
    }
    assert_eq!(held(&server, Role::Serve).await?, [&*theirs.document_id]);
    assert_eq!(held(&sync, Role::Request).await?, [&*ours.document_id]);
    store.take_namespaces();
    sync.sync(&remote, &network, TIME).await?;
    let read = store.take_namespaces();
    assert_eq!(read.get("sync.quarantine"), None, "no rows of the letter");

    let (mut server, mut sync) = (server, sync);
    // The second time the server sends the document when it hears the request.
    for _ in 0..2 {
        server = upgraded(&host, &server).await?;
        sync = upgraded(&client, &sync).await?;
        for _ in 0..2 {
            sync.sync(&remote, &peer(&server), TIME).await?;
        }
        assert_eq!(held(&server, Role::Serve).await?, [""; 0]);
        assert_eq!(held(&sync, Role::Request).await?, [""; 0]);
    }
    server.recover().await?;
    sync.recover().await?;
    host.apply(&theirs, task("theirs")).await?;
    client.apply(&ours, task("ours")).await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    let read = client.read().require(&theirs).await?;
    assert_eq!(tasks(&read), ["theirs"]);
    assert_eq!(tasks(&host.read().require(&ours).await?), ["ours"]);
    assert_eq!(errors(&server, Role::Serve).await?, [""; 0]);
    assert_eq!(errors(&sync, Role::Request).await?, [""; 0]);
    Ok(())
}

#[tokio::test]
async fn an_untrusted_signer_stops_only_its_document() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let (author, writer) = app()?;
    let remote = Remote::drive("author", &hub.document_id);
    writer.sync(&remote, &peer(&server), TIME).await?;
    let theirs = add(&host, &hub, ph_examples::SPRINT, "Theirs").await?;
    let ours = add(&host, &hub, ph_examples::SPRINT, "Ours").await?;
    writer.sync(&remote, &peer(&server), TIME).await?;
    // The id is in the message of the refusal. It must not look like an error
    // that passes, because the channel would wait for it.
    let mut edit = task("untrusted");
    edit.id = "ReactorBusyError".into();
    author.apply(&theirs, edit).await?;
    writer.sync(&remote, &peer(&server), TIME).await?;
    host.apply(&theirs, task("trusted")).await?;
    host.apply(&ours, task("other")).await?;

    let unknown = author.reactor().identity().did().to_owned();
    let active = Arc::new(AtomicBool::new(false));
    let known = active.clone();
    let trust = move |action: &Action| {
        if action.signer_key() == Some(&unknown) && !known.load(Ordering::SeqCst) {
            return Err(ph_identity::IdentityError::NotAdmitted.into());
        }
        Ok(None)
    };
    let reactor = Reactor::builder(ph_examples::registry()?)
        .trust(Arc::new(trust))
        .build()?;
    let (client, sync) = (Client::from(reactor.clone()), SyncManager::new(reactor));
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(tasks(&client.read().require(&ours).await?), ["other"]);
    let letters = sync.load(Role::Request, NAME).await?.dead_letters;
    assert_eq!(letters.len(), 1, "{letters:?}");
    let letter = &letters[0];
    assert_eq!(letter.error_type, "SIGNATURE_INVALID");
    assert_eq!(letter.document_id, theirs.document_id);
    assert!(letter.error.contains("[SIGNER_UNAUTHORIZED]"));

    // Later edits of other documents arrive. The document itself waits.
    host.apply(&ours, task("later")).await?;
    host.apply(&theirs, task("waits")).await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(tasks(&client.read().require(&ours).await?).len(), 2);
    let waiting = client.read().get(&theirs).await?;
    assert!(waiting.is_none_or(|doc| tasks(&doc).is_empty()));

    // With the credential, a retry applies everything in order.
    active.store(true, Ordering::SeqCst);
    let retry = Repair::Retry(&letter.job_id);
    sync.repair(Role::Request, NAME, retry).await?;
    let expected = ["untrusted", "trusted", "waits"];
    assert_eq!(tasks(&client.read().require(&theirs).await?), expected);
    assert_eq!(errors(&sync, Role::Request).await?, [""; 0]);
    Ok(())
}

/// A connection that replaces the edits of a server with ones that a store
/// cannot keep. Its host signed them, so only the store refuses them.
struct Unstorable {
    peer: LocalPeer,
    host: Client,
}
fn deep(levels: usize) -> serde_json::Value {
    (0..levels).fold(json!("deep"), |value, _| json!([value]))
}
impl Unstorable {
    fn change(&self, page: &mut [ph_sync::Envelope]) -> Result<()> {
        let rows = page.iter_mut().flat_map(|e| e.operations.iter_mut());
        for row in rows.flatten() {
            let action = &mut row.operation.action;
            let Some(id) = action.input["id"].as_str().map(str::to_owned) else {
                continue;
            };
            if let Some(levels) = id.strip_prefix("deep ") {
                action.input["extra"] = deep(levels.parse()?);
            } else if id == "group" {
                // The scope selects the stream, so the row gets a new id.
                let grant = json!({
                    "id":"g", "description":"", "effect":"allow",
                    "principal":{"group":"a\0b"}, "capability":{"can":"read"}
                });
                action.kind = "SET_GRANT".into();
                action.scope = ph_sdk::AUTH.into();
                action.input = json!({ "grant": grant });
                row.context.scope = ph_sdk::AUTH.into();
            } else {
                continue;
            }
            let key = row.context.key();
            action.context = None;
            let identity = self.host.reactor().identity();
            identity.sign_for(&key.document_id, &key.branch, action, "")?;
            row.operation.id = row.operation.action.operation_id(&key);
        }
        Ok(())
    }
}
#[async_trait::async_trait]
impl ph_sync::Transport for Unstorable {
    async fn touch(&self, input: ph_sync::Touch) -> Result<ph_sync::Touched> {
        self.peer.touch(input).await
    }
    async fn push(&self, page: &[ph_sync::Envelope], revision: Option<String>) -> Result<bool> {
        self.peer.push(page, revision).await
    }
    async fn poll(&self, input: ph_sync::Poll) -> Result<ph_sync::Page> {
        let mut page = self.peer.poll(input).await?;
        self.change(&mut page.envelopes)?;
        Ok(page)
    }
}

#[tokio::test]
async fn an_operation_that_the_store_refuses_stops_only_its_document() -> Result<()> {
    // The input has one level more. The last ones fit in no record of a
    // received page, of a waiting job or of a finished job.
    for (edit, stored) in [
        ("group", false),
        ("deep 113", true),
        ("deep 115", false),
        ("deep 117", false),
        ("deep 119", false),
    ] {
        let (host, server) = app()?;
        let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let refused = add(&host, &hub, ph_examples::SPRINT, "Refused").await?;
        let intact = add(&host, &hub, ph_examples::SPRINT, "Intact").await?;
        let (client, sync) = app()?;
        let remote = Remote::drive(NAME, &hub.document_id);
        sync.sync(&remote, &peer(&server), TIME).await?;

        host.apply(&refused, task(edit)).await?;
        host.apply(&refused, task("follows")).await?;
        host.apply(&intact, task("other")).await?;
        let network = Unstorable {
            peer: peer(&server),
            host: host.clone(),
        };
        sync.sync(&remote, &network, TIME).await?;
        assert_eq!(tasks(&client.read().require(&intact).await?), ["other"]);
        let letters = sync.load(Role::Request, NAME).await?.dead_letters;
        if stored {
            assert!(letters.is_empty(), "{edit}: {letters:?}");
            continue;
        }
        assert_eq!(letters.len(), 1, "{edit}: {letters:?}");
        assert_eq!(letters[0].document_id, refused.document_id);
        assert_eq!(letters[0].error_type, "UNCLASSIFIED");
        assert!(!letters[0].error.contains('\0'));
        assert!(tasks(&client.read().require(&refused).await?).is_empty());

        // A restart and later edits keep the others in sync as well.
        host.apply(&refused, task("later")).await?;
        host.apply(&intact, task("next")).await?;
        sync.sync(&remote, &network, TIME).await?;
        let restarted = SyncManager::new(client.reactor().clone());
        restarted.recover().await?;
        assert_eq!(tasks(&client.read().require(&intact).await?).len(), 2);
        assert_eq!(errors(&restarted, Role::Request).await?.len(), 1);
        // The document itself takes local edits.
        client.apply(&refused, task("local")).await?;
        assert_eq!(tasks(&client.read().require(&refused).await?), ["local"]);

        // An operator drops the operations that cannot be stored.
        let letters = restarted.load(Role::Request, NAME).await?.dead_letters;
        let clear = Repair::ClearDiagnostic(&letters[0].job_id);
        restarted.repair(Role::Request, NAME, clear).await?;
        assert_eq!(errors(&restarted, Role::Request).await?, [""; 0], "{edit}");
    }
    Ok(())
}

#[tokio::test]
async fn a_page_that_waited_for_a_refused_operation_continues() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let refused = add(&host, &hub, ph_examples::SPRINT, "Refused").await?;
    let intact = add(&host, &hub, ph_examples::SPRINT, "Intact").await?;
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    host.apply(&refused, task("group")).await?;
    host.apply(&intact, task("other")).await?;
    let mut rows = vec![];
    for key in [&refused, &intact] {
        let all = host.read().operations(key, &Default::default()).await?;
        rows.extend(all.last().cloned());
    }
    let mut page = [ph_sync::Envelope::operations(
        NAME,
        "a".into(),
        vec![],
        rows,
    )];
    let network = Unstorable {
        peer: peer(&server),
        host: host.clone(),
    };
    network.change(&mut page)?;
    // An earlier version stored the page and could not go on.
    let store = client.reactor().store();
    let mut batch = ph_store::Commit::default();
    batch.put("sync.inbox", Role::Request.key(NAME), json!(page));
    store.commit(batch).await?;

    let restarted = SyncManager::new(client.reactor().clone());
    restarted.recover().await?;
    assert_eq!(tasks(&client.read().require(&intact).await?), ["other"]);
    let letters = restarted.load(Role::Request, NAME).await?.dead_letters;
    assert_eq!(letters.len(), 1, "{letters:?}");
    assert_eq!(letters[0].document_id, refused.document_id);
    assert!(store.scan("sync.inbox", "", None, 1).await?.is_empty());
    Ok(())
}

/// A drive with a document that names a group, and a member of the group that
/// follows the drive.
struct Team {
    host: Client,
    server: SyncManager,
    client: Client,
    sync: SyncManager,
    remote: Remote,
    member: Subject,
    free: DocumentKey,
    guarded: DocumentKey,
    group: DocumentKey,
}
impl Team {
    async fn new() -> Result<Self> {
        let app = || {
            let mut registry = ph_examples::registry()?;
            registry.register(ph_sdk::system_models::group()?)?;
            let reactor = Reactor::memory(registry)?;
            anyhow::Ok((Client::new(reactor.clone()), SyncManager::new(reactor)))
        };
        let ((host, server), (client, sync)) = (app()?, app()?);
        let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let guarded = add(&host, &hub, ph_examples::SPRINT, "Guarded").await?;
        let free = add(&host, &hub, ph_examples::SPRINT, "Free").await?;
        let group = host.create_named(ph_sdk::system_models::GROUP, "Team");
        let group = group.await?.key();
        let member = Action::new("ADD_MEMBER", json!({"address":"0xmember"}));
        host.apply(&group, member).await?;
        let grant = |id: &str, principal: serde_json::Value, can: &str| {
            json!({"id":id,"effect":"allow","description":"","principal":principal,
                "capability":{"can":can}})
        };
        let grants = [
            grant("team", json!({"group":group.document_id}), "read"),
            grant("read", json!({"anyone":true}), "read"),
            grant("write", json!({"anyone":true}), "execute"),
        ];
        let init = json!({"version":1,"grants":grants});
        host.apply(
            &guarded,
            Action::scoped(ph_sdk::AUTH, "INITIALIZE_AUTH", init),
        )
        .await?;
        host.reactor().refresh_groups().await?;
        Ok(Self {
            remote: Remote::drive(NAME, &hub.document_id),
            member: Subject {
                address: Some("0xmember".into()),
                key: None,
            },
            host,
            server,
            client,
            sync,
            free,
            guarded,
            group,
        })
    }
    async fn close(&self) -> Result<()> {
        let (reactor, group) = (self.host.reactor(), &self.group);
        let store = reactor.store().as_ref();
        close(store, &group.document_id, &group.storage_key()).await?;
        assert!(reactor.is_closed_group(&group.document_id).await?);
        Ok(())
    }
    async fn open(&self) -> Result<()> {
        let reactor = self.host.reactor();
        let mut batch = ph_store::Commit::default();
        batch.put("reactor.group-dirty", &self.group.document_id, json!({}));
        reactor.store().commit(batch).await?;
        reactor.refresh_groups().await?;
        assert!(!reactor.is_closed_group(&self.group.document_id).await?);
        Ok(())
    }
    async fn exchange(&self) -> Result<()> {
        let peer = self.server.peer(self.member.clone());
        self.sync.sync(&self.remote, &peer, TIME).await?;
        assert_eq!(errors(&self.sync, Role::Request).await?, [""; 0]);
        Ok(())
    }
}

/// Only the damaged document tells that it names the group. A group that falls
/// out of the channel never hears of its erasure.
#[tokio::test]
async fn a_group_of_a_damaged_document_is_erased_at_the_peer() -> Result<()> {
    let team = Team::new().await?;
    let sync = team.sync.clone().follow_erasures();
    let server = team.host.reactor().identity().did().into();
    let sync = sync.with_purge_authorities([server])?;
    let peer = team.server.peer(team.member.clone());
    sync.sync(&team.remote, &peer, TIME).await?;
    team.client.read().require(&team.group).await?;

    let (reactor, group) = (team.host.reactor(), &team.group);
    let mut batch = ph_store::Commit::default();
    batch.put("reactor.head", team.guarded.storage_key(), json!({}));
    reactor.store().commit(batch).await?;
    // A new start has to look for the documents of the channel again.
    let peer = SyncManager::new(reactor.clone()).peer(team.member.clone());
    sync.sync(&team.remote, &peer, TIME).await?;

    // Before the next exchange.
    reactor.rebuild(&team.guarded).await?;
    for key in [&team.guarded, group] {
        team.host.delete(key, Propagation::Orphan).await?;
        reactor.purge(&key.document_id).await?;
    }
    for _ in 0..2 {
        sync.sync(&team.remote, &peer, TIME).await?;
    }
    let left = team.client.reactor().store();
    assert!(left.is_purged(&group.document_id).await?);
    Ok(())
}

#[tokio::test]
async fn a_closed_group_holds_back_only_the_documents_that_name_it() -> Result<()> {
    let team = Team::new().await?;
    team.close().await?;
    team.host.apply(&team.free, task("one")).await?;
    team.exchange().await?;
    let read = team.client.read();
    assert_eq!(tasks(&read.require(&team.free).await?), ["one"]);
    assert!(read.get(&team.guarded).await?.is_none());
    team.host.apply(&team.free, task("two")).await?;
    team.exchange().await?;
    assert_eq!(tasks(&read.require(&team.free).await?), ["one", "two"]);

    // Everything of the other document arrives after the group opens again.
    team.open().await?;
    team.exchange().await?;
    assert_eq!(named(&team.client, &team.guarded).await?, "Guarded");
    Ok(())
}

/// Nothing leads to a deleted document any more, except that the peer had it.
#[tokio::test]
async fn a_closed_group_does_not_lose_a_deletion() -> Result<()> {
    for restarts in [false, true] {
        let mut team = Team::new().await?;
        team.exchange().await?;
        assert_eq!(named(&team.client, &team.guarded).await?, "Guarded");
        let id = team.guarded.document_id.clone();
        team.host
            .delete(&team.guarded, ph_sdk::Propagation::Orphan)
            .await?;
        team.close().await?;
        for _ in 0..2 {
            team.exchange().await?;
            assert!(team.client.read().get(&team.guarded).await?.is_some());
            // An erasure waits for this peer.
            assert_eq!(team.server.delete_pending(&id).await?.len(), 1);
            if restarts {
                team.server = SyncManager::new(team.host.reactor().clone());
            }
        }
        team.open().await?;
        team.exchange().await?;
        assert!(team.client.read().get(&team.guarded).await?.is_none());
        team.exchange().await?;
        assert!(team.server.delete_pending(&id).await?.is_empty());
    }
    Ok(())
}

/// The service that knows the accounts of the authors.
struct Accounts {
    authors: std::sync::Mutex<Vec<String>>,
    away: AtomicBool,
    /// It never answers about this author.
    unclear: std::sync::Mutex<Option<String>>,
    /// While true, each question waits for a permit.
    hangs: AtomicBool,
    permits: tokio::sync::Semaphore,
    /// The number of questions about an author.
    asked: AtomicUsize,
}
impl Accounts {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            authors: Default::default(),
            away: true.into(),
            unclear: Default::default(),
            hangs: false.into(),
            permits: tokio::sync::Semaphore::new(0),
            asked: 0.into(),
        })
    }
    /// Ends when so many questions have no answer yet, and then gives them one.
    async fn answer_together(
        &self,
        questions: usize,
        before: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        while self.asked.load(Ordering::SeqCst) < questions {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        before.await?;
        assert_eq!(self.asked.load(Ordering::SeqCst), questions);
        self.hangs.store(false, Ordering::SeqCst);
        self.permits.add_permits(questions);
        Ok(())
    }
}
#[async_trait::async_trait]
impl ph_reactor::SignerTrust for Accounts {
    async fn authorize(&self, action: &Action) -> Result<Option<String>> {
        let signer = action.signer_key().unwrap_or_default();
        if !self
            .authors
            .lock()
            .unwrap()
            .iter()
            .any(|author| author == signer)
        {
            return Ok(None);
        }
        self.asked.fetch_add(1, Ordering::SeqCst);
        if self.hangs.load(Ordering::SeqCst) {
            self.permits.acquire().await?.forget();
        }
        let unclear = self.unclear.lock().unwrap().as_deref() == Some(signer);
        if unclear || self.away.load(Ordering::SeqCst) {
            return Err(ph_identity::IdentityError::Unavailable.into());
        }
        Ok(None)
    }
}

/// A laptop with a drive that another server has, and documents in it with
/// edits of authors whom only the sign-in service knows.
struct Outage {
    laptop: (Client, SyncManager),
    hub: DocumentKey,
    ours: DocumentKey,
    theirs: Vec<DocumentKey>,
    accounts: Arc<Accounts>,
    store: Arc<Watched>,
    trust: Reactor,
}
impl Outage {
    /// Each author has a document. The first one also edited the last one.
    async fn new(authors: usize) -> Result<Self> {
        let edits = |n| ((n..=authors).step_by(authors).collect(), "one".into());
        Self::with(authors + 1, (0..authors).map(edits).collect()).await
    }
    /// Each author adds the task to the documents with these numbers.
    async fn with(documents: usize, edits: Vec<(Vec<usize>, String)>) -> Result<Self> {
        let laptop = app()?;
        let (client, sync) = &laptop;
        let hub = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let ours = add(client, &hub, ph_examples::SPRINT, "Ours").await?;
        let mut theirs = vec![];
        for n in 0..documents {
            theirs.push(add(client, &hub, ph_examples::SPRINT, &format!("{n}")).await?);
        }
        let accounts = Accounts::new();
        for (n, (documents, id)) in edits.into_iter().enumerate() {
            let (author, writer) = app()?;
            let remote = Remote::drive(&format!("author {n}"), &hub.document_id);
            writer.sync(&remote, &peer(sync), TIME).await?;
            for document in documents {
                author.apply(&theirs[document], task(&id)).await?;
            }
            writer.sync(&remote, &peer(sync), TIME).await?;
            let did = author.reactor().identity().did().to_owned();
            accounts.authors.lock().unwrap().push(did);
        }
        let config = ph_reactor::Config {
            // The next document asks at once.
            trust_retry: Duration::ZERO,
            ..Default::default()
        };
        let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
        let trust = Reactor::builder(ph_examples::registry()?)
            .store(store.clone())
            .trust(accounts.clone())
            .config(config)
            .build()?;
        Ok(Self {
            laptop,
            hub,
            ours,
            theirs,
            accounts,
            store,
            trust,
        })
    }
    /// A server that has only the drive of the laptop.
    async fn server(&self) -> Result<(Client, SyncManager)> {
        let read = self.laptop.0.read();
        let drive = read.operations(&self.hub, &Default::default()).await?;
        self.trust.ingest("test", &drive).await?;
        Ok((
            self.trust.clone().into(),
            SyncManager::new(self.trust.clone()),
        ))
    }
    /// The tasks in the documents of the author here, or nothing if they wait.
    async fn arrived(&self) -> Result<Vec<Vec<String>>> {
        let mut found = vec![];
        for key in &self.theirs {
            if let Some(doc) = self.trust.local().get(key).await? {
                found.push(tasks(&doc).into_iter().map(str::to_owned).collect());
            }
        }
        Ok(found)
    }
}

#[tokio::test]
async fn an_outage_of_the_sign_in_service_holds_back_only_its_documents() -> Result<()> {
    let outage = Outage::new(1).await?;
    let (client, sync) = &outage.laptop;
    let (host, server) = outage.server().await?;
    let remote = Remote::drive(NAME, &outage.hub.document_id);
    client.apply(&outage.ours, task("other")).await?;
    let pushed = sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(pushed.pending, 0);
    let ours = host.read().require(&outage.ours).await?;
    assert_eq!(tasks(&ours), ["other"]);
    assert_eq!(outage.arrived().await?.len(), 0);
    // Only the operator of the server hears of it. A client would stop them.
    assert_eq!(errors(sync, Role::Request).await?, [""; 0]);
    let letters = server.load(Role::Serve, NAME).await?.dead_letters;
    assert_eq!(letters.len(), 2, "{letters:?}");
    let about_it = |letter: &ph_sync::DeadLetter| letter.error.contains("TRUST_UNAVAILABLE");
    assert!(letters.iter().all(about_it), "{letters:?}");

    // The same client goes on. Its edit of a waiting document waits as well.
    client.apply(&outage.ours, task("later")).await?;
    client.apply(&outage.theirs[0], task("two")).await?;
    sync.sync(&remote, &peer(&server), TIME).await?;
    let ours = host.read().require(&outage.ours).await?;
    assert_eq!(tasks(&ours), ["other", "later"]);
    assert_eq!(outage.arrived().await?.len(), 0);

    // The server stops after it stored the next edit, and before its turn.
    client.apply(&outage.theirs[0], task("three")).await?;
    let read = client.read();
    let rows = read
        .operations(&outage.theirs[0], &Default::default())
        .await?;
    let push = vec![Envelope::operations(NAME, "a".into(), vec![], rows)];
    outage.store.commits.store(1, Ordering::SeqCst);
    server.push(&Subject::default(), push, None).await?;
    outage.store.commits.store(usize::MAX, Ordering::SeqCst);
    assert_eq!(server.load(Role::Serve, NAME).await?.staged, 1);

    // The next one asks once for both documents, and they still wait.
    outage.accounts.asked.store(0, Ordering::SeqCst);
    let server = SyncManager::new(outage.trust.clone());
    assert_eq!(server.recover_channels().await?, 1);
    assert_eq!(server.load(Role::Serve, NAME).await?.staged, 0);
    assert_eq!(outage.accounts.asked.load(Ordering::SeqCst), 0);
    assert_eq!(server.retry_step().await?, Some(2));
    assert_eq!(outage.accounts.asked.load(Ordering::SeqCst), 1);
    assert_eq!(outage.arrived().await?.len(), 0);
    assert_eq!(errors(&server, Role::Serve).await?.len(), 2);

    outage.accounts.away.store(false, Ordering::SeqCst);
    while server.next_retry().is_some() {
        server.retry_step().await?;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let all = [vec!["one", "two", "three"], vec!["one"]];
    assert_eq!(outage.arrived().await?, all);
    assert_eq!(errors(&server, Role::Serve).await?, [""; 0]);
    Ok(())
}

#[tokio::test]
async fn a_follower_goes_on_in_both_directions_during_an_outage() -> Result<()> {
    let outage = Outage::new(1).await?;
    let (host, server) = &outage.laptop;
    let client = Client::from(outage.trust.clone());
    let sync = SyncManager::new(outage.trust.clone());
    let remote = Remote::drive(NAME, &outage.hub.document_id);
    sync.sync(&remote, &peer(server), TIME).await?;
    assert_eq!(outage.arrived().await?.len(), 0);

    host.apply(&outage.ours, task("theirs")).await?;
    sync.sync(&remote, &peer(server), TIME).await?;
    client.apply(&outage.ours, task("mine")).await?;
    sync.sync(&remote, &peer(server), TIME).await?;
    for side in [host, &client] {
        let ours = side.read().require(&outage.ours).await?;
        assert_eq!(tasks(&ours), ["theirs", "mine"]);
    }

    // Its next exchanges ask again.
    outage.accounts.away.store(false, Ordering::SeqCst);
    while sync.next_retry().is_some() {
        tokio::time::sleep(Duration::from_millis(20)).await;
        sync.sync(&remote, &peer(server), TIME).await?;
    }
    assert_eq!(outage.arrived().await?, [["one"], ["one"]]);
    assert_eq!(errors(&sync, Role::Request).await?, [""; 0]);
    Ok(())
}

/// The limit only ends a test that waits for ever.
async fn within<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(Duration::from_secs(60), work).await?
}

#[tokio::test]
async fn a_service_that_hangs_does_not_hold_up_the_peer() -> Result<()> {
    let outage = Outage::new(4).await?;
    let (client, sync) = &outage.laptop;
    let (host, server) = outage.server().await?;
    let remote = Remote::drive(NAME, &outage.hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(outage.arrived().await?.len(), 0);

    // All of them are due now.
    server.recover_channels().await?;
    let accounts = &outage.accounts;
    accounts.asked.store(0, Ordering::SeqCst);
    accounts.hangs.store(true, Ordering::SeqCst);
    let meanwhile = async {
        client.apply(&outage.ours, task("ours")).await?;
        host.rename(&outage.hub, "Renamed").await?;
        sync.sync(&remote, &peer(&server), TIME).await?;
        let ours = host.read().require(&outage.ours).await?;
        assert_eq!(tasks(&ours), ["ours"]);
        assert_eq!(named(client, &outage.hub).await?, "Renamed");
        anyhow::Ok(())
    };
    let answered = accounts.answer_together(4, meanwhile);
    let (tried, ()) = within(async { tokio::try_join!(server.retry_step(), answered) }).await?;
    assert_eq!(tried, Some(5));
    assert_eq!(outage.arrived().await?.len(), 0);

    accounts.away.store(false, Ordering::SeqCst);
    server.recover_channels().await?;
    assert_eq!(server.retry_step().await?, Some(5));
    assert_eq!(outage.arrived().await?, vec![["one"]; 5]);
    assert_eq!(server.next_retry(), None);
    Ok(())
}

#[tokio::test]
async fn a_follower_asks_about_all_signers_at_the_same_time() -> Result<()> {
    let outage = Outage::new(12).await?;
    let (host, server) = &outage.laptop;
    let client = Client::from(outage.trust.clone());
    let sync = SyncManager::new(outage.trust.clone());
    let remote = Remote::drive(NAME, &outage.hub.document_id);
    sync.sync(&remote, &peer(server), TIME).await?;
    host.apply(&outage.ours, task("ours")).await?;

    sync.recover_channels().await?;
    let accounts = &outage.accounts;
    accounts.asked.store(0, Ordering::SeqCst);
    accounts.hangs.store(true, Ordering::SeqCst);
    let answered = accounts.answer_together(12, async { anyhow::Ok(()) });
    let peer = peer(server);
    let exchange = sync.sync(&remote, &peer, TIME);
    within(async { tokio::try_join!(exchange, answered) }).await?;
    let ours = client.read().require(&outage.ours).await?;
    assert_eq!(tasks(&ours), ["ours"]);
    assert_eq!(outage.arrived().await?.len(), 0);
    Ok(())
}

#[tokio::test]
async fn a_document_of_many_authors_goes_on() -> Result<()> {
    // Another document has the only edit of the last author.
    let mut names: Vec<_> = (0..18).map(|n| n.to_string()).collect();
    let mut edits: Vec<_> = names.iter().map(|name| (vec![0], name.clone())).collect();
    edits.push((vec![1], "last".into()));
    let outage = Outage::with(2, edits).await?;
    let (_, sync) = &outage.laptop;
    let (_, server) = outage.server().await?;
    let remote = Remote::drive(NAME, &outage.hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    assert_eq!(outage.arrived().await?.len(), 0);

    // One question for each document is enough to see that nobody answers.
    server.recover_channels().await?;
    let accounts = &outage.accounts;
    accounts.asked.store(0, Ordering::SeqCst);
    let before = SystemTime::now();
    assert_eq!(server.retry_step().await?, Some(2));
    assert_eq!(accounts.asked.load(Ordering::SeqCst), 2);
    let next = server.next_retry();
    assert!(next.is_some_and(|next| next >= before + PAUSE));

    let last = accounts.authors.lock().unwrap().last().cloned();
    *accounts.unclear.lock().unwrap() = last;
    accounts.away.store(false, Ordering::SeqCst);
    within(async {
        while outage.arrived().await?.is_empty() {
            server.retry_step().await?;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::Ok(())
    })
    .await?;
    let mut arrived = outage.arrived().await?.concat();
    names.sort();
    arrived.sort();
    assert_eq!(arrived, names);
    assert_eq!(errors(&server, Role::Serve).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn an_outage_with_many_signers_has_pauses() -> Result<()> {
    let outage = Outage::new(20).await?;
    let (_, sync) = &outage.laptop;
    let (_, server) = outage.server().await?;
    let remote = Remote::drive(NAME, &outage.hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;

    server.recover_channels().await?;
    let accounts = &outage.accounts;
    accounts.asked.store(0, Ordering::SeqCst);
    let before = SystemTime::now();
    assert_eq!(server.retry_step().await?, Some(21));
    // The others wait too, although nobody asked about them.
    assert_eq!(accounts.asked.load(Ordering::SeqCst), 16);
    let next = server.next_retry();
    assert!(next.is_some_and(|next| next >= before + PAUSE));

    accounts.away.store(false, Ordering::SeqCst);
    within(async {
        while server.next_retry().is_some() {
            server.retry_step().await?;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::Ok(())
    })
    .await?;
    assert_eq!(outage.arrived().await?, vec![["one"]; 21]);
    Ok(())
}

/// A server that also reports these dead letters.
struct Reports(LocalPeer, Vec<Value>);
#[async_trait::async_trait]
impl Transport for Reports {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.0.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        let mut page = self.0.poll(input).await?;
        page.dead_letters.extend(self.1.iter().cloned());
        Ok(page)
    }
    async fn push(&self, page: &[Envelope], revision: Option<String>) -> Result<bool> {
        self.0.push(page, revision).await
    }
}

#[tokio::test]
async fn no_refused_erasure_counts_as_confirmed() -> Result<()> {
    let (host, server) = app()?;
    let (client, sync) = app()?;
    // Any key but the one of the client.
    let server = server.with_purge_authorities([host.reactor().identity().did().into()])?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let mut files = vec![];
    for n in 0..101 {
        files.push(add(&host, &hub, ph_examples::SPRINT, &format!("File {n}")).await?);
    }
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    for file in &files {
        client.delete(file, Propagation::Orphan).await?;
        client.reactor().purge(&file.document_id).await?;
    }
    let other = json!({"documentId":"other","branch":"main","scopes":[],"errorType":"UNCLASSIFIED",
        "error":"","jobId":"","operationCount":1});
    let peer = Reports(peer(&server), vec![other]);
    for _ in 0..2 {
        sync.sync(&remote, &peer, TIME).await?;
        for file in &files {
            let pending = sync.marker_pending(&file.document_id).await?;
            assert!(pending.len() == 1 && pending[0].refused, "{file:?}");
        }
    }
    assert!(host.read().get(&files[100]).await?.is_some());
    let channel = sync.load(Role::Request, NAME).await?;
    // They hide no other letter.
    assert_eq!(channel.dead_letters.len(), 101);
    assert!(
        channel
            .dead_letters
            .iter()
            .any(|d| d.document_id == "other")
    );
    Ok(())
}

/// The connection to a server ends after each push.
struct EndsAfterPush(LocalPeer, AtomicBool);
#[async_trait::async_trait]
impl Transport for EndsAfterPush {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.0.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        anyhow::ensure!(!self.1.load(Ordering::SeqCst), "the connection ended");
        self.0.poll(input).await
    }
    async fn push(&self, page: &[Envelope], revision: Option<String>) -> Result<bool> {
        self.1.store(true, Ordering::SeqCst);
        self.0.push(page, revision).await
    }
}

#[tokio::test]
async fn an_erasure_waits_until_the_client_can_hear_of_a_refusal() -> Result<()> {
    // The server can stop to take erasures before the client hears of it.
    for stops in [false, true] {
        let (host, server) = app()?;
        let (client, sync) = app()?;
        let quiet = server.clone();
        let server = server.with_purge_authorities([host.reactor().identity().did().into()])?;
        let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let file = add(&host, &hub, ph_examples::SPRINT, "File").await?;
        let remote = Remote::drive(NAME, &hub.document_id);
        sync.sync(&remote, &peer(&server), TIME).await?;
        client.delete(&file, Propagation::Orphan).await?;
        client.reactor().purge(&file.document_id).await?;

        let ends = EndsAfterPush(peer(&server), AtomicBool::new(false));
        // The second exchange only gets the position of the server.
        for _ in 0..2 {
            assert!(sync.sync(&remote, &ends, TIME).await.is_err());
            let pending = sync.marker_pending(&file.document_id).await?;
            assert_eq!(pending.len(), 1);
        }
        let server = if stops { quiet } else { server };
        for _ in 0..2 {
            sync.sync(&remote, &peer(&server), TIME).await?;
            let pending = sync.marker_pending(&file.document_id).await?;
            assert_eq!(pending.len(), 1, "stops: {stops}");
        }
        assert!(host.read().get(&file).await?.is_some());
    }
    Ok(())
}

#[tokio::test]
async fn a_client_takes_few_letters_of_a_server_and_saves_them_once() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let store = Watched::new(Arc::new(ph_reactor::MemoryStore::default()));
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let sync = SyncManager::new(reactor.build()?);
    let remote = Remote::drive(NAME, &hub.document_id);
    sync.sync(&remote, &peer(&server), TIME).await?;
    let saves = async |letters: Vec<Value>| {
        let before = store.commits.load(Ordering::SeqCst);
        let peer = Reports(peer(&server), letters);
        sync.sync(&remote, &peer, TIME).await?;
        anyhow::Ok(before - store.commits.load(Ordering::SeqCst))
    };
    let letter = |id: &str, kind: &str| {
        json!({"documentId":id,"branch":"main","scopes":["global"],"errorType":kind,
            "error":format!("ChannelError[inbox]: {}", "é".repeat(5000)),
            "jobId":format!("job of {id}"),"operationCount":1})
    };

    // Nobody sent the marker of this document.
    saves(vec![letter("unknown", "MARKER_REFUSED")]).await?;
    let channel = sync.load(Role::Request, NAME).await?;
    assert_eq!(channel.dead_letters, []);
    assert!(channel.marker_refusals.is_empty());

    let quiet = saves(vec![]).await?;
    let many = (0..10_000).map(|n| letter(&format!("document {n}"), "UNCLASSIFIED"));
    let many = saves(many.collect()).await?;
    assert!(many <= quiet + 1, "{many} and {quiet}");
    let channel = sync.load(Role::Request, NAME).await?;
    assert_eq!(channel.dead_letters.len(), 100);
    assert_eq!(channel.dead_letters[99].document_id, "document 99");
    let longest = channel.dead_letters.iter().map(|d| d.error.len()).max();
    assert!(longest <= Some(4096), "{longest:?}");
    let state = serde_json::to_string(&channel)?;
    assert!(!state.contains("document 100"));
    Ok(())
}

/// The remotes of the dead letters that a metric counts.
#[derive(Debug, Default)]
struct Labels(std::sync::Mutex<Vec<String>>);
impl ph_reactor::Observer for Labels {
    fn record(&self, event: ph_reactor::Observation<'_>) {
        if let ph_reactor::Observation::DeadLetter { remote } = event {
            self.0.lock().unwrap().push(remote.into());
        }
    }
}

#[tokio::test]
async fn the_names_of_clients_are_no_labels_of_a_metric() -> Result<()> {
    let labels = Arc::new(Labels::default());
    let mut registry = ph_sdk::Registry::new();
    registry.register(ph_examples::drive()?)?;
    let config = ph_reactor::Config {
        observer: Some(labels.clone()),
        ..Default::default()
    };
    let reactor = Reactor::builder(registry).config(config).build()?;
    let (host, server) = (Client::from(reactor.clone()), SyncManager::new(reactor));
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let (client, sync) = app()?;
    let remote = |n| Remote::drive(&format!("name {n}"), &hub.document_id);
    sync.sync(&remote(0), &peer(&server), TIME).await?;
    // The server cannot open it, so each channel gets a dead letter.
    add(&client, &hub, ph_examples::SPRINT, "Unknown").await?;
    for n in 0..20 {
        sync.sync(&remote(n), &peer(&server), TIME).await?;
    }
    assert_eq!(*labels.0.lock().unwrap(), vec!["client"; 20]);
    Ok(())
}
