use anyhow::{Result, bail};
use async_trait::async_trait;
use ph_reactor::MemoryStore;
use ph_rt::duty::Budget;
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Reactor, Subject};
use ph_sync::{
    Envelope, Filter, Manifest, Page, Poll, Remote, Role, SyncManager, Touch, Touched, Transport,
};
use serde_json::json;
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

use crate::watched;

const TIME: Duration = Duration::from_secs(5);
fn app() -> Result<(Client, SyncManager)> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    Ok((r.clone().into(), SyncManager::new(r).with_page_size(2)))
}
fn user() -> Subject {
    Subject::default()
}

#[tokio::test]
async fn filtered_backfill_late_creation_and_no_echo() -> Result<()> {
    let (host, a) = app()?;
    let (client, b) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let other = host.create_named(ph_examples::SPRINT, "Outside").await?;
    let file = host.create_named(ph_examples::SPRINT, "Included").await?;
    let remote = Remote::drive("child-channel", &drive.header.id);
    let server = a.peer(user());
    let initial = b.sync(&remote, &server, TIME).await?;
    assert_eq!((initial.applied, initial.pushed), (2, 0));
    assert!(client.read().get(&file.key()).await?.is_none());
    host.drive(&drive.key()).add(&file, None).await?;
    let got = b.sync(&remote, &server, TIME).await?;
    assert_eq!(got.applied, 3);
    assert!(client.read().get(&other.key()).await?.is_none());
    let file = client.read().require(&file.key()).await?;
    client
        .apply(
            &file.key(),
            Action::new("SET_GOAL", json!({"goal":"from replica"})),
        )
        .await?;
    let update = b.sync(&remote, &server, TIME).await?;
    assert_eq!(update.pushed, 1);
    assert!(update.acknowledged > 0);
    assert_eq!(
        host.read().require(&file.key()).await?.state[GLOBAL]["goal"],
        "from replica"
    );
    let none = b.sync(&remote, &server, TIME).await?;
    assert_eq!((none.received, none.pushed, none.pending), (0, 0, 0));
    Ok(())
}

#[tokio::test]
async fn two_documents_with_one_slug_arrive_on_both_peers() -> Result<()> {
    let (host, a) = app()?;
    let (client, b) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let remote = Remote::drive("same-slug", &drive.document_id);
    let server = a.peer(user());
    b.sync(&remote, &server, TIME).await?;
    let mut keys = vec![];
    for (app, name) in [(&client, "Here"), (&host, "There")] {
        let file = app.create_named(ph_examples::SPRINT, name).await?;
        app.slug(&file.key(), "plan").await?;
        app.drive(&drive).add(&file, None).await?;
        keys.push(file.key());
    }
    for _ in 0..2 {
        b.sync(&remote, &server, TIME).await?;
    }
    let mut owners = vec![];
    for (app, sync) in [(&host, &a), (&client, &b)] {
        for key in &keys {
            assert_eq!(app.read().require(key).await?.header.slug, "plan");
            assert!(app.drive(&drive).node(&key.document_id).await.is_ok());
        }
        for channel in sync.channels().await? {
            assert!(
                channel.dead_letters.is_empty(),
                "{:?}",
                channel.dead_letters
            );
        }
        app.reactor().rebuild_all().await?;
        let owner = app.reactor().resolve(&DocumentKey::main("plan")).await?;
        owners.push(owner);
    }
    assert_eq!(owners, [keys[1].clone(), keys[1].clone()]);
    Ok(())
}

#[tokio::test]
async fn a_late_edit_reaches_other_peers_without_resending_the_tail() -> Result<()> {
    let (host, server) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let key = host
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Sprint", None)
        .await?
        .key();
    let (_, reader) = app()?;
    let (writer, offline) = app()?;
    let read = Remote::drive("reader", &drive.header.id);
    let write = Remote::drive("writer", &drive.header.id);
    let peer = server.peer(user());
    reader.sync(&read, &peer, TIME).await?;
    offline.sync(&write, &peer, TIME).await?;

    let task = |id: String| Action::new("ADD_TASK", json!({"id":id,"title":"Task"}));
    writer.apply(&key, task("late".into())).await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    for n in 0..6 {
        host.apply(&key, task(format!("tail-{n}"))).await?;
    }
    assert_eq!(reader.sync(&read, &peer, TIME).await?.applied, 6);

    // The late edit sorts first, so the host appends all six others again.
    offline.sync(&write, &peer, TIME).await?;
    let got = reader.sync(&read, &peer, TIME).await?;
    assert_eq!((got.received, got.applied, got.duplicates), (1, 1, 0));

    // A new peer reads the same log from the start, once per operation.
    let (_, joined) = app()?;
    let join = Remote::drive("joined", &drive.header.id);
    let got = joined.sync(&join, &peer, TIME).await?;
    assert_eq!((got.received, got.duplicates), (got.applied, 0));

    let expected = host.read().require(&key).await?.state;
    let tasks = expected[GLOBAL]["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 7);
    assert_eq!(tasks[0]["id"], "late");
    for replica in [&reader, &offline, &joined] {
        assert_eq!(
            Client::new(replica.reactor().clone())
                .read()
                .require(&key)
                .await?
                .state,
            expected
        );
    }
    Ok(())
}

#[tokio::test]
async fn each_received_signature_is_checked_once() -> Result<()> {
    let (host, server) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    for n in 0..3 {
        let files = host.drive(&drive.key());
        let file = files.create(ph_examples::SPRINT, "Sprint", None).await?;
        for goal in 0..=n {
            let edit = Action::new("SET_GOAL", json!({"goal":goal.to_string()}));
            host.apply(&file.key(), edit).await?;
        }
    }
    let (client, replica) = app()?;
    let remote = Remote::drive("replica", &drive.header.id);
    let peer = server.peer(user());
    let got = replica.sync(&remote, &peer, TIME).await?;
    assert_eq!(got.received, got.applied);
    let checks = || replica.reactor().signature_checks();
    assert_eq!(checks(), got.applied as u64);
    // The replica signs its own edit, and the host checks it.
    let edit = Action::new("SET_NAME", json!({"name":"Renamed"}));
    client.apply(&drive.key(), edit).await?;
    let (own, before) = (checks(), server.reactor().signature_checks());
    assert_eq!(replica.sync(&remote, &peer, TIME).await?.pushed, 1);
    assert_eq!(checks(), own);
    assert_eq!(server.reactor().signature_checks(), before + 1);
    Ok(())
}

struct LostReply<T>(T);
#[async_trait]
impl<T: Transport> Transport for LostReply<T> {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.0.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        self.0.poll(input).await
    }
    async fn push(&self, envelopes: &[Envelope], rev: Option<String>) -> Result<bool> {
        self.0.push(envelopes, rev).await?;
        bail!("simulated connection drop")
    }
}
#[tokio::test]
async fn lost_push_response_then_reopen_sqlite() -> Result<()> {
    let path = tempfile::tempdir()?;
    let database = path.path().join("local.db");
    let open = || async {
        let store = ph_store_sqlite::SqliteStore::open(&database).await?;
        let r = Reactor::builder(ph_examples::registry()?)
            .store(Arc::new(store))
            .build()?;
        Ok::<_, anyhow::Error>((Client::new(r.clone()), SyncManager::new(r)))
    };
    let (host, server) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let doc = host
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Sprint", None)
        .await?;
    let remote = Remote::drive("restart", &drive.header.id);
    let before = {
        let (client, local) = open().await?;
        local.sync(&remote, &server.peer(user()), TIME).await?;
        client
            .apply(
                &doc.key(),
                Action::new("ADD_TASK", json!({"id":"test","title":"Only once"})),
            )
            .await?;
        let error = local
            .sync(&remote, &LostReply(server.peer(user())), TIME)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("simulated"));
        let status = local.load(Role::Request, "restart").await?.info();
        assert_eq!(status.pending, 1);
        assert_eq!(status.progress.acknowledged, 0);
        status
    };
    let (_, local) = open().await?;
    let exchange = local.sync(&remote, &server.peer(user()), TIME).await?;
    assert_eq!((exchange.pushed, exchange.pending), (0, 0));
    assert_eq!(exchange.acknowledged, before.progress.emitted);
    assert_eq!(
        host.read().require(&doc.key()).await?.state[GLOBAL]["tasks"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    Ok(())
}

#[tokio::test]
async fn held_documents_resume_with_fresh_positions_and_a_later_ack_restarts() -> Result<()> {
    let (host, a) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let file = host
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Sprint", None)
        .await?;
    let mut old = Manifest::new(1, None);
    old.protocols.remove("signature");
    old.refresh();
    let mut input = Touch {
        id: "m".into(),
        name: "constrained".into(),
        collection_id: format!("drive.main.{}", drive.header.id),
        filter: Filter::all("main"),
        since_timestamp_utc_ms: "0".into(),
        manifest: Some(old.clone()),
    };
    a.touch(&user(), input.clone()).await?;
    let mut poll = Poll {
        channel_id: "m".into(),
        outbox_ack: 0,
        outbox_latest: 0,
        manifest_revision: Some(old.revision),
        refusals: None,
    };
    assert!(a.poll(&user(), poll.clone()).await?.envelopes.is_empty());
    let state = a.load(Role::Serve, "m").await?;
    assert_eq!(state.holds.len(), 2);
    assert!(state.holds.contains_key(&file.header.id));
    assert!(state.progress.scanned > 0);
    let current = Manifest::new(2, None);
    input.manifest = Some(current.clone());
    a.touch(&user(), input).await?;
    assert!(a.poll(&user(), poll.clone()).await?.envelopes.is_empty());
    poll.manifest_revision = Some(current.revision);
    let page = a.poll(&user(), poll.clone()).await?;
    assert!(page.has_more);
    assert_eq!(
        page.envelopes.iter().map(|e| e.rows().len()).sum::<usize>(),
        2
    );
    poll.outbox_ack = 999;
    poll.outbox_latest = 999;
    // This server never sent that position, so another one did. Everything is
    // sent again, after the positions that the client knows.
    let page = a.poll(&user(), poll.clone()).await?;
    let positions = page.envelopes.iter().flat_map(|e| e.rows());
    let positions: Vec<_> = positions.map(|r| r.context.ordinal).collect();
    assert_eq!(positions, [1000, 1001]);
    assert_eq!(a.load(Role::Serve, "m").await?.info().pending, 5);
    poll.outbox_ack = 0;
    poll.outbox_latest = 0;
    let stranger = Subject {
        key: Some("not-owned".into()),
        address: None,
    };
    assert!(a.poll(&stranger, poll).await.is_err());
    Ok(())
}

#[tokio::test]
async fn structural_page_faults_do_not_advance_the_ack() -> Result<()> {
    let (_, local) = app()?;
    let page: Page = serde_json::from_str(include_str!("../../../tests/fixtures/typescript.json"))?;
    let remote = Remote::drive("p1", "example");
    local.register(&remote, None).await?;
    let mut bad = page.envelopes.clone();
    let mut rows: Vec<_> = bad
        .iter_mut()
        .flat_map(|e| e.operations.iter_mut().flatten())
        .collect();
    // An untrustworthy routing coordinate is a page error. An independently
    // routable action with a bad signature follows the refusal rule below.
    rows[2].context.scope = "document".into();
    assert!(local.receive(Role::Request, "p1", &bad).await.is_err());
    assert_eq!(local.load(Role::Request, "p1").await?.progress.processed, 0);
    let mut cyclic = page.envelopes.clone();
    cyclic[0].depends_on = Some(vec![cyclic[0].key.clone().unwrap()]);
    assert!(local.receive(Role::Request, "p1", &cyclic).await.is_err());
    // A TypeScript peer names a job that it sent in an earlier page.
    let mut later = page.envelopes.clone();
    later[0].depends_on = Some(vec!["earlier page".into()]);
    let receipt = local.receive(Role::Request, "p1", &later).await?;
    assert_eq!(receipt.applied, 3);
    let progress = local.load(Role::Request, "p1").await?.progress;
    assert_eq!(
        (progress.seen, progress.processed, progress.acknowledged),
        (6, 6, 0)
    );
    assert_eq!(
        local
            .receive(Role::Request, "p1", &page.envelopes)
            .await?
            .duplicates,
        3
    );
    Ok(())
}

#[tokio::test]
async fn load_filters_one_bad_signature_and_retains_independent_valid_rows() -> Result<()> {
    let mut page: Page = serde_json::from_str(include_str!("../../../contracts/v1/ledger.json"))?;
    let id = page.envelopes[0].rows()[0].context.document_id.clone();
    let key = ph_sdk::DocumentKey::main(&id);
    let remote = Remote::drive("p1", "contract").only(vec![id.clone()]);
    let (client, mgr) = app()?;
    let mut events = client.reactor().subscribe();
    mgr.register(&remote, None).await?;
    let original = page.clone();
    page.envelopes
        .last_mut()
        .unwrap()
        .operations
        .as_mut()
        .unwrap()
        .last_mut()
        .unwrap()
        .operation
        .action
        .input["points"] = 3.into();
    let receipt = mgr.receive(Role::Request, "p1", &page.envelopes).await?;
    assert_eq!((receipt.applied, receipt.rejected), (2, 1));
    assert_eq!(client.read().require(&key).await?.state[GLOBAL]["total"], 0);
    let ch = mgr.load(Role::Request, "p1").await?;
    assert_eq!(ch.progress.processed, 6);
    assert_eq!(ch.progress.signature_refusals, 1);
    assert_eq!(ch.dead_letters.len(), 1);
    assert_eq!(ch.dead_letters[0].error_type, "SIGNATURE_INVALID");
    assert_eq!(ch.dead_letters[0].document_id, id);
    assert_eq!(ch.progress.acknowledged, 0);
    assert!(matches!(
        events.try_recv()?,
        ph_reactor::Event::SignatureRefused {
            code: "HASH_MISMATCH",
            path: "load",
            ..
        }
    ));
    // A valid retransmission is still admissible. Never put the rejected
    // action ID in an applied-ID set or filter missing rows by an ack alone.
    let receipt = mgr
        .receive(Role::Request, "p1", &original.envelopes)
        .await?;
    assert_eq!((receipt.applied, receipt.duplicates), (1, 2));
    assert_eq!(client.read().require(&key).await?.state[GLOBAL]["total"], 2);
    Ok(())
}

#[tokio::test]
async fn another_operation_time_refuses_only_that_operation() -> Result<()> {
    let page: Page = serde_json::from_str(include_str!("../../../contracts/v1/ledger.json"))?;
    let id = page.envelopes[0].rows()[0].context.document_id.clone();
    let (client, mgr) = app()?;
    let mut events = client.reactor().subscribe();
    let remote = Remote::drive("p1", "contract").only(vec![id.clone()]);
    mgr.register(&remote, None).await?;
    let mut changed = page.envelopes.clone();
    let last = changed.last_mut().and_then(|e| e.operations.as_mut());
    let row = last.and_then(|rows| rows.last_mut()).unwrap();
    row.operation.timestamp_utc_ms = "2020-01-01T00:00:00.000Z".into();
    let receipt = mgr.receive(Role::Request, "p1", &changed).await?;
    assert_eq!((receipt.applied, receipt.rejected), (2, 1));
    let ch = mgr.load(Role::Request, "p1").await?;
    assert_eq!(
        (ch.progress.processed, ch.progress.signature_refusals),
        (6, 1)
    );
    assert_eq!(ch.dead_letters.len(), 1);
    assert_eq!(ch.dead_letters[0].error_type, "SIGNATURE_INVALID");
    assert!(ch.dead_letters[0].error.contains("[TIMESTAMP_MISMATCH]"));
    assert!(matches!(
        events.try_recv()?,
        ph_reactor::Event::SignatureRefused {
            code: "TIMESTAMP_MISMATCH",
            path: "load",
            ..
        }
    ));
    let receipt = mgr.receive(Role::Request, "p1", &page.envelopes).await?;
    assert_eq!((receipt.applied, receipt.duplicates), (1, 2));
    let ch = mgr.load(Role::Request, "p1").await?;
    assert!(ch.dead_letters.is_empty());
    Ok(())
}

#[tokio::test]
async fn rows_outside_the_filter_are_reported_and_not_stored() -> Result<()> {
    let page: Page = serde_json::from_str(include_str!("../../../contracts/v1/ledger.json"))?;
    for remote in [
        Remote::drive("p1", "contract").only(vec!["unrelated".into()]),
        Remote::drive("p1", "contract").scopes(vec!["document".into()]),
    ] {
        let (client, mgr) = app()?;
        mgr.register(&remote, None).await?;
        let receipt = mgr.receive(Role::Request, "p1", &page.envelopes).await?;
        assert!(receipt.rejected > 0);
        let channel = mgr.load(Role::Request, "p1").await?;
        // The channel continues after them.
        assert_eq!(channel.progress.processed, 6);
        assert_eq!(
            model_names(&channel),
            [("OUTSIDE_FILTER", "operation outside channel filter")]
        );
        let stored = client.reactor().store().feed(0, 100).await?;
        assert_eq!(stored.len(), receipt.applied);
        for event in stored {
            assert!(
                remote
                    .filter
                    .matches(&event_key(&event), &event.stream.scope)
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn connect_default_filter_stays_inside_the_named_branch() -> Result<()> {
    let (host, server) = app()?;
    let (client, replica) = app()?;
    let drive = host
        .create_named(ph_examples::DRIVE, "Trip planning")
        .await?;
    let mut defaults = Remote::drive("connect", &drive.header.id);
    defaults.filter.branch.clear();
    let link = server.peer(user());
    assert_eq!(replica.sync(&defaults, &link, TIME).await?.applied, 2);
    assert_eq!(replica.sync(&defaults, &link, TIME).await?.applied, 0);
    assert_eq!(
        client.read().require(&drive.key()).await?.header.name,
        "Trip planning"
    );
    // The effective binding is identical across empty and explicit filters.
    defaults.filter.branch = "main".into();
    assert_eq!(replica.sync(&defaults, &link, TIME).await?.applied, 0);
    let mut draft = Remote::branch("draft", &drive.header.id, "work.in.progress");
    draft.filter.branch.clear();
    let channel = replica.register(&draft, None).await?;
    assert_eq!(channel.drive, drive.header.id);
    assert_eq!(channel.filter.branch, "work.in.progress");
    assert_eq!(replica.sync(&draft, &link, TIME).await?.applied, 0);
    draft.filter.branch = "main".into();
    assert!(replica.register(&draft, None).await.is_err());
    assert!(
        replica
            .register(&Remote::drive("wrong", "id.with.dots"), None)
            .await
            .is_err()
    );
    for bad in ["drive..id", "drive.main.", "other.main.id", "drive.id"] {
        draft.collection_id = bad.into();
        draft.filter.branch.clear();
        assert!(replica.register(&draft, None).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn committed_unlink_stops_delivery_before_views_catch_up() -> Result<()> {
    let (host, a) = app()?;
    let (client, b) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Shelf").await?;
    let file = host
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Notebook", None)
        .await?;
    let remote = Remote::drive("member", &drive.header.id);
    let server = a.peer(user());
    b.sync(&remote, &server, TIME).await?;
    let original = client.read().require(&file.key()).await?;
    let parent = host.read().require(&drive.key()).await?;
    let edits = ph_sdk::detach_file(&parent, &file.header.id)?;
    host.reactor().pause_projections();
    host.reactor()
        .submit(&parent.key(), edits)
        .await?
        .written()
        .await?
        .ensure_applied()?;
    host.reactor()
        .submit(
            &file.key(),
            vec![Action::new("SET_GOAL", json!({"goal":"after departure"}))],
        )
        .await?
        .written()
        .await?
        .ensure_applied()?;
    // The read-side still contains the edge, even though it is already closed.
    assert!(
        !host
            .read()
            .require(&drive.key())
            .await?
            .relationships
            .is_empty()
    );
    let receipt = b.sync(&remote, &server, TIME).await?;
    assert!(receipt.received > 0);
    assert!(
        client
            .read()
            .require(&drive.key())
            .await?
            .relationships
            .is_empty()
    );
    assert_eq!(client.read().require(&file.key()).await?, original);
    let (visitor, c) = app()?;
    c.sync(&Remote::drive("visitor", &drive.header.id), &server, TIME)
        .await?;
    assert!(visitor.read().get(&file.key()).await?.is_none());
    host.reactor().resume_projections().await?;
    let doc = host.read().require(&file.key()).await?;
    host.drive(&drive.key()).add(&doc, None).await?;
    b.sync(&remote, &server, TIME).await?;
    assert_eq!(
        client.read().require(&file.key()).await?.state[GLOBAL]["goal"],
        "after departure"
    );
    assert_eq!(b.sync(&remote, &server, TIME).await?.received, 0);
    Ok(())
}

#[tokio::test]
async fn backup_predating_a_remote_ack_reboots_without_losing_either_edit() -> Result<()> {
    let (host, server) = app()?;
    let (old, previous) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Backup").await?;
    let doc = host
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Field trip", None)
        .await?;
    let remote = Remote::drive("laptop", &drive.header.id);
    let peer = server.peer(user());
    let add = |id: &str| Action::new("ADD_TASK", json!({"id":id,"title":id}));
    previous.sync(&remote, &peer, TIME).await?;
    old.apply(&doc.key(), add("common")).await?;
    previous.sync(&remote, &peer, TIME).await?;
    let backup = old.reactor().store().export().await?;
    old.apply(&doc.key(), add("server saw this")).await?;
    previous.sync(&remote, &peer, TIME).await?;

    let (restored, requester) = app()?;
    restored.reactor().store().restore(backup).await?;
    requester.recover().await?;
    restored
        .apply(&doc.key(), add("draft after restore"))
        .await?;
    let before = requester.load(Role::Request, &remote.id).await?.info();
    let err = requester.sync(&remote, &peer, TIME).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("acknowledgement exceeds emitted work")
    );
    let unchanged = requester.load(Role::Request, &remote.id).await?.info();
    assert_eq!(before.progress, unchanged.progress);
    assert!(unchanged.replacement_id.is_none());

    requester
        .sync_after_restore(&remote, &peer, TIME, &Budget::unlimited())
        .await?;
    let rebound = requester.load(Role::Request, &remote.id).await?;
    assert_ne!(rebound.transport_id(), remote.id);
    assert_eq!(rebound.info().pending, 0);
    let follow = SyncManager::new(restored.reactor().clone());
    let idle = follow.sync(&remote, &peer, TIME).await?;
    assert_eq!((idle.received, idle.pushed), (0, 0));
    host.apply(&doc.key(), add("later")).await?;
    assert_eq!(follow.sync(&remote, &peer, TIME).await?.applied, 1);
    let a = host.read().require(&doc.key()).await?;
    let b = restored.read().require(&doc.key()).await?;
    assert_eq!(a.state[GLOBAL], b.state[GLOBAL]);
    let mut ids = a.state[GLOBAL]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["id"].as_str().unwrap())
        .collect::<Vec<_>>();
    ids.sort();
    assert_eq!(
        ids,
        ["common", "draft after restore", "later", "server saw this"]
    );
    Ok(())
}

/// A server that announces this key.
struct WithKey(ph_sync::LocalPeer, Option<&'static str>);
#[async_trait]
impl Transport for WithKey {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        let mut response = self.0.touch(input).await?;
        response.manifest.as_mut().unwrap().app_key = self.1.map(Into::into);
        Ok(response)
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        self.0.poll(input).await
    }
    async fn push(&self, page: &[Envelope], revision: Option<String>) -> Result<bool> {
        self.0.push(page, revision).await
    }
}

/// A new store with this backup, as after `ph-rs restore`.
async fn restored(backup: ph_store::Snapshot) -> Result<(Client, SyncManager)> {
    let (restored, requester) = app()?;
    let mut lines = backup.into_export()?;
    let mut copy = restored.reactor().store().begin_import().await?;
    let head = loop {
        let mut page = lines.next().await?;
        SyncManager::prepare_restore(&mut page.lines)?;
        copy.add(page.lines).await?;
        if let Some(head) = page.head {
            break head;
        }
    };
    copy.finish(head).await?;
    requester.recover().await?;
    Ok((restored, requester))
}

/// The peer does not send again what the lost store had confirmed.
#[tokio::test]
async fn a_backup_from_before_a_received_edit_gets_that_edit_again() -> Result<()> {
    // A TypeScript server without an identity has no key.
    for key in [Some("server"), None] {
        restore_with(key).await?;
    }
    Ok(())
}
async fn restore_with(key: Option<&'static str>) -> Result<()> {
    let (host, server) = app()?;
    let (old, previous) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Backup").await?;
    let doc = host
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Field trip", None)
        .await?;
    let remote = Remote::drive("laptop", &drive.header.id);
    let peer = WithKey(server.peer(user()), key);
    previous.sync(&remote, &peer, TIME).await?;
    let backup = old.reactor().store().export().await?;
    let goal = |goal: &str| Action::new("SET_GOAL", json!({"goal":goal}));
    host.apply(&doc.key(), goal("after the backup")).await?;
    previous.sync(&remote, &peer, TIME).await?;
    previous.sync(&remote, &peer, TIME).await?;

    let (restored, requester) = restored(backup).await?;
    if key.is_some() {
        // It can be another server, so nothing changes until someone decides.
        let other = WithKey(server.peer(user()), Some("other"));
        for _ in 0..2 {
            let error = requester
                .sync_after_restore(&remote, &other, TIME, &Budget::unlimited())
                .await
                .unwrap_err();
            assert!(error.to_string().contains("ChannelRestoreRefusedError"));
        }
    }
    requester
        .sync_after_restore(&remote, &peer, TIME, &Budget::unlimited())
        .await?;
    let doc = restored.read().require(&doc.key()).await?;
    assert_eq!(doc.state[GLOBAL]["goal"], "after the backup");
    let first = requester.load(Role::Request, &remote.id).await?.info();
    assert!(first.replacement_id.is_some());

    // The next start is a normal one.
    let restarted = SyncManager::new(restored.reactor().clone());
    let again = restarted
        .sync_after_restore(&remote, &peer, TIME, &Budget::unlimited())
        .await?;
    assert_eq!((again.received, again.pushed), (0, 0));
    let second = restarted.load(Role::Request, &remote.id).await?.info();
    assert_eq!(second.replacement_id, first.replacement_id);
    Ok(())
}

/// The server was away, so the channel in the backup had no answer yet.
#[tokio::test]
async fn a_backup_from_before_the_first_answer_gets_every_edit() -> Result<()> {
    let (host, server) = app()?;
    let (old, previous) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Backup").await?;
    let doc = host
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Field trip", None)
        .await?;
    let remote = Remote::drive("laptop", &drive.header.id);
    let peer = server.peer(user());
    previous.register(&remote, None).await?;
    let backup = old.reactor().store().export().await?;
    previous.sync(&remote, &peer, TIME).await?;
    let goal = |goal: &str| Action::new("SET_GOAL", json!({"goal":goal}));
    old.apply(&doc.key(), goal("after the backup")).await?;
    previous.sync(&remote, &peer, TIME).await?;

    let (restored, requester) = restored(backup).await?;
    requester
        .sync_after_restore(&remote, &peer, TIME, &Budget::unlimited())
        .await?;
    let copy = restored.read().require(&doc.key()).await?;
    assert_eq!(copy.state[GLOBAL]["goal"], "after the backup");
    restored.apply(&doc.key(), goal("next")).await?;
    requester.sync(&remote, &peer, TIME).await?;
    let doc = host.read().require(&doc.key()).await?;
    assert_eq!(doc.state[GLOBAL]["goal"], "next");
    Ok(())
}

struct InvalidAck<'a> {
    peer: &'a dyn Transport,
    change_key: bool,
}
#[async_trait]
impl Transport for InvalidAck<'_> {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        let mut response = self.peer.touch(input).await?;
        response.ack_ordinal = 999;
        if self.change_key {
            response.manifest.as_mut().unwrap().app_key = Some("other".into());
        }
        Ok(response)
    }
    async fn poll(&self, _: Poll) -> Result<Page> {
        panic!("unexpected poll on an unconfirmed replacement")
    }
    async fn push(&self, _: &[Envelope], _: Option<String>) -> Result<bool> {
        panic!("unexpected write to an unconfirmed replacement")
    }
}

#[tokio::test]
async fn a_future_ack_cannot_skip_pending_work_even_during_restore() -> Result<()> {
    let (host, server) = app()?;
    let (client, local) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Backup").await?;
    let doc = host
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Test", None)
        .await?;
    let remote = Remote::drive("phone", &drive.header.id);
    let peer = server.peer(user());
    let invalid = InvalidAck {
        peer: &peer,
        change_key: false,
    };
    assert!(
        local
            .sync_after_restore(&remote, &invalid, TIME, &Budget::unlimited())
            .await
            .unwrap_err()
            .to_string()
            .contains("exceeds emitted")
    );
    local.sync(&remote, &peer, TIME).await?;
    client
        .apply(
            &doc.key(),
            Action::new("SET_GOAL", json!({"goal":"pending"})),
        )
        .await?;
    assert!(
        local
            .sync(&remote, &LostReply(server.peer(user())), TIME)
            .await
            .is_err()
    );
    let before = local.load(Role::Request, &remote.id).await?.info();
    assert_eq!(before.pending, 1);
    for change_key in [true, false] {
        let forged = InvalidAck {
            peer: &peer,
            change_key,
        };
        let error = local
            .sync_after_restore(&remote, &forged, TIME, &Budget::unlimited())
            .await
            .unwrap_err();
        assert!(error.to_string().contains(if change_key {
            "exceeds emitted"
        } else {
            "ChannelRestoreRefusedError"
        }));
        let after = local.load(Role::Request, &remote.id).await?.info();
        assert_eq!(after.progress, before.progress);
        assert_eq!(after.pending, before.pending);
        assert_eq!(after.replacement_id, None);
    }
    let resumed = local
        .sync_after_restore(&remote, &peer, TIME, &Budget::unlimited())
        .await?;
    assert_eq!((resumed.pushed, resumed.pending), (0, 0));
    Ok(())
}

fn event_key(event: &ph_store::Event) -> ph_sdk::DocumentKey {
    ph_sdk::DocumentKey::new(&event.stream.document_id, &event.stream.branch)
}
fn model_names(channel: &ph_sync::Channel) -> Vec<(&str, &str)> {
    let letters = channel.dead_letters.iter();
    letters
        .map(|d| (d.error_type.as_str(), d.error.as_str()))
        .collect()
}

/// The reactor of `host` after its sprint model was removed.
fn without_sprint(host: &Client) -> Result<Reactor> {
    let mut registry = ph_sdk::Registry::new();
    registry.register(ph_examples::drive()?)?;
    let store = host.reactor().store().clone();
    Reactor::builder(registry).store(store).build()
}

#[tokio::test]
async fn refused_calls_tell_a_peer_that_access_is_missing() -> Result<()> {
    struct Only {
        read: bool,
    }
    impl ph_sync::Access for Only {
        fn read(&self, _: &Subject, _: &str) -> Result<bool> {
            Ok(self.read)
        }
        fn write(&self, _: &Subject, _: &str, _: &str) -> Result<bool> {
            Ok(false)
        }
    }
    let (host, _) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let server =
        |read| SyncManager::new(host.reactor().clone()).with_access(Arc::new(Only { read }));
    let (client, a) = app()?;
    let remote = Remote::drive("closed", &hub.header.id);
    let error = a.sync(&remote, &server(false).peer(user()), TIME).await;
    let error = error.expect_err("the drive is hidden");
    let fault = ph_sdk::Fault::of(&error).expect("a typed error");
    assert_eq!(fault.name(), "FORBIDDEN");
    let text = "Forbidden: insufficient permissions to read this document";
    assert_eq!(fault.detail(), Some(text));

    let error = a.greet(&remote, &server(false).peer(user())).await;
    assert_eq!(
        ph_sdk::Fault::of(&error.unwrap_err()).unwrap().name(),
        "FORBIDDEN"
    );

    // The first call only announces the client.
    let open = server(true);
    a.greet(&remote, &open.peer(user())).await?;
    assert!(client.read().get(&hub.key()).await?.is_none());
    a.sync(&remote, &open.peer(user()), TIME).await?;
    let drive = client.drive(&hub.key());
    drive.create(ph_examples::SPRINT, "Mine", None).await?;
    a.sync(&remote, &open.peer(user()), TIME).await?;
    let channel = a.load(Role::Request, "closed").await?;
    let letters = model_names(&channel);
    assert!(!letters.is_empty());
    let text = "insufficient permissions to write to this document";
    assert!(
        letters
            .iter()
            .all(|(kind, error)| *kind == "FORBIDDEN" && error.contains(text)),
        "{letters:?}"
    );
    // As in TypeScript, there is nothing to refuse.
    assert!(open.push(&user(), vec![], None).await?);
    Ok(())
}

#[tokio::test]
async fn tightened_access_reports_a_waiting_document_and_keeps_it() -> Result<()> {
    struct Closed;
    impl ph_sync::Access for Closed {
        fn read(&self, _: &Subject, _: &str) -> Result<bool> {
            Ok(true)
        }
        fn write(&self, _: &Subject, _: &str, _: &str) -> Result<bool> {
            Ok(false)
        }
    }
    let (host, _) = app()?;
    let server = SyncManager::new(without_sprint(&host)?);
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let (client, a) = app()?;
    let remote = Remote::drive("waiting", &hub.header.id);
    a.sync(&remote, &server.peer(user()), TIME).await?;
    let sprint = client
        .drive(&hub.key())
        .create(ph_examples::SPRINT, "Waiting", None)
        .await?;
    a.sync(&remote, &server.peer(user()), TIME).await?;

    let closed = SyncManager::new(host.reactor().clone()).with_access(Arc::new(Closed));
    for _ in 0..2 {
        assert_eq!(closed.recover().await?, 0);
        let channel = closed.load(Role::Serve, "waiting").await?;
        assert_eq!(
            model_names(&channel).last(),
            Some(&("FORBIDDEN", "Forbidden"))
        );
        assert!(host.read().get(&sprint.key()).await?.is_none());
    }
    let reopened = SyncManager::new(host.reactor().clone());
    assert_eq!(reopened.recover().await?, 1);
    let channel = reopened.load(Role::Serve, "waiting").await?;
    assert!(
        channel.dead_letters.is_empty(),
        "{:?}",
        channel.dead_letters
    );
    host.read().require(&sprint.key()).await?;
    Ok(())
}

#[tokio::test]
async fn a_read_only_document_refuses_incoming_operations_and_loses_none() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let sprint = host
        .drive(&hub.key())
        .create(ph_examples::SPRINT, "Plan", None)
        .await?;
    let (client, a) = app()?;
    let remote = Remote::drive("edits", &hub.header.id);
    a.sync(&remote, &server.peer(user()), TIME).await?;
    client
        .apply(
            &sprint.key(),
            Action::new("SET_GOAL", json!({"goal":"from the peer"})),
        )
        .await?;

    let reduced = SyncManager::new(without_sprint(&host)?);
    reduced.recover().await?;
    // The stored document still reaches a new peer.
    let (reader, b) = app()?;
    let late = Remote::drive("late", &hub.header.id);
    b.sync(&late, &reduced.peer(user()), TIME).await?;
    assert_eq!(
        reader.read().require(&sprint.key()).await?.header.name,
        "Plan"
    );
    a.sync(&remote, &reduced.peer(user()), TIME).await?;
    assert_eq!(reduced.recover().await?, 0);
    let channel = reduced.load(Role::Serve, "edits").await?;
    assert_eq!(channel.dead_letters[0].document_id, sprint.header.id);
    assert_eq!(channel.dead_letters[0].error_type, "MODEL_UNAVAILABLE");

    let complete = SyncManager::new(host.reactor().clone());
    assert_eq!(complete.recover().await?, 1);
    assert_eq!(
        host.read().require(&sprint.key()).await?.state[GLOBAL]["goal"],
        "from the peer"
    );
    a.sync(&remote, &complete.peer(user()), TIME).await?;
    Ok(())
}

#[tokio::test]
async fn one_large_push_is_applied_in_parts() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("offline", &hub.header.id);
    sync.sync(&remote, &server.peer(user()), TIME).await?;
    let mut rows = vec![];
    let mut keys = vec![];
    for name in ["One", "Two", "Three", "Four"] {
        let key = client.create_named(ph_examples::SPRINT, name).await?.key();
        for part in 0..2 {
            let goal =
                |n: usize| Action::new("SET_GOAL", json!({"goal":format!("{name} {part}-{n}")}));
            let handle = client.execute(&key, (0..250).map(goal).collect()).await?;
            handle.written().await?;
        }
        rows.extend(client.read().operations(&key, &Default::default()).await?);
        keys.push(key);
    }
    for (n, row) in rows.iter_mut().enumerate() {
        row.context.ordinal = n as u64 + 1;
    }
    let total = rows.len();
    assert!(total > 2_000);
    let envelope = |rows| Envelope::operations("offline", "job".into(), vec![], rows);
    let push = vec![envelope(rows)];

    let small = server.clone().with_max_push(1_000);
    let error = small.peer(user()).push(&push, None).await.unwrap_err();
    let error = error.to_string();
    assert!(
        error.contains("1000 (server.limits.maxPushOperations)"),
        "{error}"
    );
    assert!(server.peer(user()).push(&push, None).await?);
    let channel = server.load(Role::Serve, "offline").await?;
    assert_eq!(channel.progress.processed, total as u64);
    assert!(channel.dead_letters.is_empty());
    for key in &keys {
        let doc = host.read().require(key).await?;
        let stored = host.read().operations(key, &Default::default()).await?;
        assert_eq!(stored.len(), total / keys.len());
        assert_eq!(doc.state, client.read().require(key).await?.state);
    }
    Ok(())
}

#[tokio::test]
async fn the_next_poll_continues_an_interrupted_push() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let (client, sync) = app()?;
    let remote = Remote::drive("offline", &hub.header.id);
    sync.sync(&remote, &server.peer(user()), TIME).await?;
    let key = client.create_named(ph_examples::SPRINT, "S").await?.key();
    let goal = |n: usize| Action::new("SET_GOAL", json!({"goal":format!("goal {n}")}));
    for part in 0..8 {
        let goals = (part * 200..(part + 1) * 200).map(goal).collect();
        client.execute(&key, goals).await?.written().await?;
    }
    let mut rows = client.read().operations(&key, &Default::default()).await?;
    for (n, row) in rows.iter_mut().enumerate() {
        row.context.ordinal = n as u64 + 1;
    }
    let total = rows.len() as u64;
    let page = vec![Envelope::operations("offline", "a".into(), vec![], rows)];
    let peer = server.peer(user());
    let push = tokio::spawn(async move { peer.push(&page, None).await });
    loop {
        let progress = server.load(Role::Serve, "offline").await?.progress;
        if progress.processed > 0 {
            assert!(progress.processed < total, "the push ended too early");
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    push.abort();
    assert!(push.await.is_err());

    let poll = Poll {
        channel_id: "offline".into(),
        outbox_ack: 0,
        outbox_latest: 0,
        manifest_revision: Some(sync.manifest().revision.clone()),
        refusals: None,
    };
    let answer = server.peer(user()).poll(poll).await?;
    assert_eq!(answer.ack_ordinal, total);
    let doc = host.read().require(&key).await?;
    assert_eq!(doc.state, client.read().require(&key).await?.state);
    Ok(())
}

/// A server where somebody edits before each poll.
struct Busy<'a, T> {
    peer: T,
    host: &'a Client,
    key: DocumentKey,
}
#[async_trait]
impl<T: Transport> Transport for Busy<'_, T> {
    async fn touch(&self, input: Touch) -> Result<Touched> {
        self.peer.touch(input).await
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        let edit = Action::new("SET_GOAL", json!({"goal":"again"}));
        self.host.apply(&self.key, edit).await?;
        self.peer.poll(input).await
    }
    async fn push(&self, envelopes: &[Envelope], rev: Option<String>) -> Result<bool> {
        self.peer.push(envelopes, rev).await
    }
}
#[tokio::test]
async fn an_exchange_ends_although_the_server_always_has_news() -> Result<()> {
    let (host, server) = app()?;
    let (client, replica) = app()?;
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let file = host.drive(&drive.key());
    let key = file
        .create(ph_examples::SPRINT, "Sprint", None)
        .await?
        .key();
    let remote = Remote::drive("busy", &drive.header.id);
    let peer = Busy {
        peer: server.peer(user()),
        host: &host,
        key: key.clone(),
    };
    replica.sync(&remote, &peer, TIME).await?;
    let own = Action::new("ADD_TASK", json!({"id":"own","title":"Task"}));
    client.apply(&key, own).await?;
    let done = replica.sync(&remote, &peer, TIME).await?;
    assert_eq!((done.pushed, done.pending), (1, 0));
    assert!(done.received > 0);

    // What came last arrives with the next exchange.
    replica.sync(&remote, &peer.peer, TIME).await?;
    let [here, there] = [&client, &host].map(|side| side.read());
    let (here, there) = (here.require(&key).await?, there.require(&key).await?);
    assert_eq!(here.state, there.state);
    Ok(())
}

#[tokio::test]
async fn edits_of_another_drive_do_not_keep_an_exchange_open() -> Result<()> {
    let store = watched::Watched::new(Arc::new(MemoryStore::default()));
    let builder = Reactor::builder(ph_examples::registry()?);
    let reactor = builder.store(store.clone()).build()?;
    let (host, server) = (Client::new(reactor.clone()), SyncManager::new(reactor));
    let drive = host.create_named(ph_examples::DRIVE, "Hub").await?;
    let other = host.create_named(ph_examples::SPRINT, "Other").await?.key();
    let remote = Remote::drive("quiet", &drive.header.id);
    let peer = server.peer(user());
    let (_, replica) = app()?;
    replica.sync(&remote, &peer, TIME).await?;

    // Now a poll takes long enough for some edits of the other document.
    store.slow.store(true, SeqCst);
    let edits = async {
        loop {
            let edit = Action::new("SET_GOAL", json!({"goal":"again"}));
            if let Err(error) = host.apply(&other, edit).await {
                break error;
            }
        }
    };
    let exchanges = async {
        for _ in 0..10 {
            let done = replica.sync(&remote, &peer, TIME).await?;
            assert_eq!((done.polls, done.received), (1, 0));
        }
        anyhow::Ok(())
    };
    tokio::select! {
        error = edits => Err(error),
        done = exchanges => done,
    }
}
