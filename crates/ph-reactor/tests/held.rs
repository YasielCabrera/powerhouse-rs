//! Accepted writes whose model only some servers of a shared store have.
use crate::{upgrades, watched::Watched};
use anyhow::{Context, Result};
use ph_model::{Model, ModelVersion, Registry};
use ph_reactor::{
    Action, Admission, Creation, DocumentKey, JobStatus, MemoryStore, Reactor, TakeOver,
};
use ph_signing::Identity;
use ph_store::Store;
use ph_wire::{Fault, millis_iso, parse_millis};
use serde_json::json;
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

const HELD: &str = "reactor.held";

/// Servers with one identity and one store.
struct Fleet {
    store: Arc<Watched>,
    identity: Identity,
}
impl Fleet {
    fn new() -> Self {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        store.shares.store(true, SeqCst);
        let identity = Identity::ephemeral();
        Self { store, identity }
    }
    fn server(&self, models: Vec<Model>) -> Result<Reactor> {
        let mut registry = Registry::new();
        registry.register_all(models)?;
        let server = Reactor::builder(registry).identity(self.identity.clone());
        server.store(self.store.clone()).build()
    }
    fn complete(&self) -> Result<Reactor> {
        self.server(vec![ph_examples::sprint()?, ph_examples::drive()?])
    }
    fn reduced(&self) -> Result<Reactor> {
        self.server(vec![ph_examples::drive()?])
    }
    async fn held(&self) -> Result<usize> {
        Ok(self.store.scan(HELD, "", None, 10).await?.len())
    }
}
fn goal(text: &str) -> Vec<Action> {
    vec![Action::new("SET_GOAL", json!({ "goal": text }))]
}
async fn create(reactor: &Reactor) -> Result<DocumentKey> {
    let new = reactor.create(ph_examples::SPRINT, Creation::default());
    Ok(new.await?.document().await?.key())
}
async fn create_drive(reactor: &Reactor) -> Result<DocumentKey> {
    let new = reactor.create(ph_examples::DRIVE, Creation::default());
    Ok(new.await?.document().await?.key())
}
/// An operation that moved is there twice.
async fn goals(reactor: &Reactor, key: &DocumentKey) -> Result<Vec<String>> {
    let rows = reactor.history(key).await?;
    let rows = rows.stream("global").iter();
    let goals = rows.filter_map(|row| row.action.input["goal"].as_str());
    Ok(goals.map(str::to_owned).collect())
}
async fn missing(reactor: &Reactor) -> Result<Vec<Option<String>>> {
    let jobs = reactor.queue_state().await?.pending_jobs;
    Ok(jobs.into_iter().map(|job| job.missing_model).collect())
}

#[tokio::test]
async fn a_server_without_the_model_leaves_a_write_to_the_others() -> Result<()> {
    let fleet = Fleet::new();
    let complete = fleet.complete()?;
    let key = create(&complete).await?;
    let first = complete.accept(&key, goal("first"), Admission::Local);
    let first = first.await?;
    let second = complete.accept(&key, goal("second"), Admission::Local);
    let second = second.await?;

    let reduced = fleet.reduced()?;
    assert_eq!(reduced.hold_unrunnable().await?, 0);
    assert_eq!(fleet.held().await?, 0);
    assert_eq!(reduced.run(&key).await?, 0);
    let job = reduced.job(&first.id).await?.context("no job")?;
    assert_eq!(job.status, JobStatus::Pending);
    // Only the first job blocks the queue.
    let model = Some("lab/sprint v1".to_owned());
    assert_eq!(missing(&reduced).await?, [model, None]);
    assert_eq!(missing(&complete).await?, [None, None]);

    // A later start of a server with the model has nothing to bring back.
    assert_eq!(fleet.complete()?.hold_unrunnable().await?, 0);
    complete.take_over(&mut TakeOver::default()).await?;
    second.readable().await?.ensure_applied()?;
    assert_eq!(goals(&complete, &key).await?, ["first", "second"]);
    Ok(())
}

/// The server that looks after the writes of the others lacks the model.
#[tokio::test(start_paused = true)]
async fn a_server_with_the_model_runs_what_the_others_leave() -> Result<()> {
    let fleet = Fleet::new();
    let (complete, reduced) = (fleet.complete()?, fleet.reduced()?);
    let key = create(&complete).await?;
    let job = complete.accept(&key, goal("waits"), Admission::Local);
    let job = job.await?;
    let mut looks = [TakeOver::default(), TakeOver::default()];
    for _ in 0..2 {
        reduced.take_over(&mut TakeOver::default()).await?;
        reduced.run_stuck(&mut looks[0]).await?;
        complete.run_stuck(&mut looks[1]).await?;
        let stored = complete.job(&job.id).await?.context("no job")?;
        assert_eq!(stored.status, JobStatus::Pending);
        tokio::time::advance(Duration::from_secs(5)).await;
    }
    reduced.run_stuck(&mut looks[0]).await?;
    complete.run_stuck(&mut looks[1]).await?;
    job.readable().await?.ensure_applied()?;
    assert_eq!(goals(&complete, &key).await?, ["waits"]);
    Ok(())
}

/// No server has the model, so a look now and then is enough. The package can
/// come back.
#[tokio::test(start_paused = true)]
async fn a_write_that_no_server_can_run_costs_little() -> Result<()> {
    let fleet = Fleet::new();
    let complete = fleet.complete()?;
    let key = create(&complete).await?;
    let job = complete.accept(&key, goal("waits"), Admission::Local);
    let job = job.await?;
    drop(complete);

    let reduced = fleet.reduced()?;
    let mut looks = [TakeOver::default(), TakeOver::default()];
    fleet.store.take_namespaces();
    let (mut soon, mut read) = (0, 0);
    for second in 0..600 {
        soon += usize::from(reduced.take_over(&mut looks[0]).await?);
        if second % 5 == 0 {
            reduced.run_stuck(&mut looks[1]).await?;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        read += fleet
            .store
            .take_namespaces()
            .remove("reactor.input")
            .unwrap_or(0);
    }
    // After 5, 10, 20 and 40 seconds, and then once a minute.
    assert!((5..=20).contains(&read), "{read} reads of the write");
    assert!(soon <= 20, "{soon} times the next look is soon");

    let mut update = reduced.model_update(&reduced.registry(), false).await?;
    update.publish(fleet.complete()?.registry());
    drop(update);
    assert!(reduced.take_over(&mut looks[0]).await?);
    let job = reduced.handle(&job.id).await?.readable().await?;
    job.ensure_applied()?;
    Ok(())
}

/// Some server had the time to run the writes, and none has their model.
#[tokio::test(start_paused = true)]
async fn an_erasure_by_a_peer_ends_the_writes_that_no_server_can_run() -> Result<()> {
    let fleet = Fleet::new();
    let complete = fleet.complete()?;
    let (key, other) = (create(&complete).await?, create_drive(&complete).await?);
    let id = &key.document_id;
    let input = json!({ "documentId": id });
    let deletion = vec![Action::scoped(ph_wire::DOCUMENT, "DELETE_DOCUMENT", input)];
    let peer = Reactor::memory(fleet.complete()?.registry().as_ref().clone())?;
    let rows = complete
        .local()
        .operations(&key, &Default::default())
        .await?;
    peer.ingest("peer", &rows).await?.ensure_applied()?;
    peer.execute(&key, deletion).await?.ensure_applied()?;
    let marker = peer.purge_with(id, Default::default()).await?.marker;

    // The second write is behind the first one in both of its queues.
    let first = complete.accept(&key, goal("first"), Admission::Local);
    first.await?;
    let link = json!({
        "sourceId": other.document_id, "targetId": id, "relationshipType": "child",
    });
    let link = Action::scoped(ph_wire::DOCUMENT, "ADD_RELATIONSHIP", link);
    complete.accept(&key, vec![link], Admission::Local).await?;
    let name = vec![Action::new("SET_NAME", json!({ "name": "later" }))];
    let later = complete.accept(&other, name, Admission::Local).await?;
    drop(complete);

    let reduced = fleet.reduced()?;
    let mut looks = TakeOver::default();
    let erase = || reduced.import_marker(id, &marker, Default::default(), false);
    let mut refused = 0;
    let started = tokio::time::Instant::now();
    loop {
        reduced.take_over(&mut looks).await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        match erase().await {
            Ok(_) => break,
            Err(error) => assert!(Fault::PURGE_BUSY.caused(&error), "{error:#}"),
        }
        refused += 1;
        assert!(refused < 200, "the erasure never ends");
    }
    assert!(started.elapsed() >= Duration::from_secs(60));
    assert!(fleet.store.is_purged(id).await?);
    let later = reduced.handle(&later.id).await?.readable().await?;
    later.ensure_applied()?;
    for namespace in ["reactor.queue", "reactor.input"] {
        assert_eq!(fleet.store.scan(namespace, "", None, 10).await?.len(), 0);
    }
    Ok(())
}

/// Both writes fail with another error than a write to a document whose model is
/// missing.
#[tokio::test]
async fn a_bound_write_and_an_upgrade_wait_for_their_model() -> Result<()> {
    let fleet = Fleet::new();
    let next = upgrades::model(2)?.with_upgrade(1, |old, _| Ok(old.clone()));
    let old = || anyhow::Ok(vec![ph_examples::drive()?, upgrades::model(1)?]);
    let reduced = fleet.server(old()?)?;
    let new = [old()?, vec![ph_examples::sprint()?, next]].concat();
    let complete = fleet.server(new)?;
    let key = create(&complete).await?;
    let version = ModelVersion::of(&ph_examples::sprint()?)?;
    let bound = complete.accept_bound(&key, version, goal("bound")).await?;
    let note = reduced.create(upgrades::KIND, Creation::default()).await?;
    let note = note.document().await?;
    let (note, upgrade) = (note.key(), vec![upgrades::upgrade(&note, 2)]);
    let upgrade = complete.accept(&note, upgrade, Admission::Local);
    let upgrade = upgrade.await?;

    reduced.take_over(&mut TakeOver::default()).await?;
    let mut errors = vec![];
    for (key, job) in [(&key, &bound), (&note, &upgrade)] {
        reduced.run(key).await?;
        errors.push(reduced.job(&job.id).await?.context("no job")?.error);
    }
    assert_eq!(errors, [None, None]);
    complete.take_over(&mut TakeOver::default()).await?;
    bound.readable().await?.ensure_applied()?;
    upgrade.readable().await?.ensure_applied()?;
    Ok(())
}

/// A client can write its time in another form than this server, and the
/// signature covers the text.
#[tokio::test]
async fn a_held_write_of_a_client_keeps_a_signature_that_fits() -> Result<()> {
    let fleet = Fleet::new();
    let complete = fleet.complete()?;
    let mut held = vec![];
    for rest in ["Z", ".123456Z"] {
        for with_chosen in [false, true] {
            let key = create(&complete).await?;
            let mut actions = goal("held");
            // Later than everything that is stored.
            let time = parse_millis(&actions[0].timestamp_utc_ms)? + 2_000;
            let seconds = millis_iso(time)?[..19].to_owned();
            actions[0].timestamp_utc_ms = seconds + rest;
            if with_chosen {
                let mut chosen = goal("chosen");
                chosen[0].timestamp_utc_ms = "2020-01-01T00:00:00.000Z".into();
                actions.append(&mut chosen);
            }
            let job = complete.accept(&key, actions, Admission::Local).await?;
            held.push((key, job));
        }
    }
    fleet.store.shares.store(false, SeqCst);
    assert_eq!(fleet.reduced()?.hold_unrunnable().await?, 4);
    fleet.store.shares.store(true, SeqCst);

    let started = fleet.complete()?;
    assert_eq!(started.hold_unrunnable().await?, 0);
    started.take_over(&mut TakeOver::default()).await?;
    for (key, job) in held {
        let job = started.handle(&job.id).await?.readable().await?;
        job.ensure_applied()?;
        for row in started.history(&key).await?.stream("global") {
            ph_signing::verify(&key.document_id, &row.action)?;
        }
    }
    Ok(())
}

/// An earlier version took the writes out of the queue, and the other servers
/// accepted an edit after that.
#[tokio::test]
async fn an_answered_edit_keeps_its_place_when_a_held_write_comes_back() -> Result<()> {
    let fleet = Fleet::new();
    let complete = fleet.complete()?;
    let (key, dated) = (create(&complete).await?, create(&complete).await?);
    let returned = create(&complete).await?;
    let mut held = vec![];
    for text in ["held", "held too"] {
        held.push(complete.accept(&key, goal(text), Admission::Local).await?);
    }
    // Its author chose this time, and it counts.
    let mut chosen = goal("dated");
    chosen[0].timestamp_utc_ms = "2020-01-01T00:00:00.000Z".into();
    let chosen = complete.accept(&dated, chosen, Admission::Local).await?;
    // This server signed it before, and a peer sends it back.
    let mut own = goal("returned");
    let (id, branch) = (&returned.document_id, &returned.branch);
    fleet.identity.sign_for(id, branch, &mut own[0], "")?;
    let sent = own[0].clone();
    let peer = Admission::Peer {
        channel: "peer".into(),
        document_type: ph_examples::SPRINT.into(),
    };
    let own = complete.accept(&returned, own, peer).await?;

    fleet.store.shares.store(false, SeqCst);
    assert_eq!(fleet.reduced()?.hold_unrunnable().await?, 4);
    fleet.store.shares.store(true, SeqCst);
    assert_eq!(fleet.held().await?, 4);
    let model_missing = fleet.reduced()?;
    assert_eq!(model_missing.hold_unrunnable().await?, 4);
    assert_eq!(fleet.held().await?, 4);
    let later = complete.execute(&returned, goal("later")).await?;
    later.ensure_applied()?;

    let answered = complete.execute(&key, goal("answered")).await?;
    answered.ensure_applied()?;
    let place = complete.history(&key).await?.stream("global")[0].index;
    // It still waits when the held ones come back.
    let waits = complete.accept(&key, goal("waits"), Admission::Local);
    let waits = waits.await?;

    let started = fleet.complete()?;
    assert_eq!(started.hold_unrunnable().await?, 0);
    assert_eq!(fleet.held().await?, 0);
    started.take_over(&mut TakeOver::default()).await?;
    for job in held.iter().chain([&waits, &chosen, &own]) {
        let job = started.handle(&job.id).await?.readable().await?;
        job.ensure_applied()?;
    }
    let order = ["answered", "waits", "held", "held too"];
    assert_eq!(goals(&started, &key).await?, order);
    assert_eq!(
        started.history(&key).await?.stream("global")[0].index,
        place
    );
    let history = started.history(&returned).await?;
    assert_eq!(
        goals(&started, &returned).await?[1..],
        ["returned", "later"]
    );
    assert_eq!(history.stream("global")[1].action, sent);
    let history = started.history(&dated).await?;
    let time = &history.stream("global")[0].action.timestamp_utc_ms;
    assert_eq!(time, "2020-01-01T00:00:00.000Z");
    Ok(())
}
