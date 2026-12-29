use crate::{idle, watched::Watched};
use anyhow::Result;
use ph_model::{Engine, Model, ModelBuilder, ModelType, Registry};
use ph_reactor::{
    Action, Admission, Config, Creation, DocumentKey, Event, JobStatus, Observation, Observer,
    Plan, Reactor,
};
use ph_store::{Commit, MemoryStore};
use ph_wire::Relationship;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

const OTHER: &str = "lab/other";

fn config() -> Config {
    Config {
        executors: 2,
        projection_worker: true,
        ..Config::default()
    }
}

async fn sprint(reactor: &Reactor) -> Result<DocumentKey> {
    Ok(reactor
        .create(ph_examples::SPRINT, Creation::default())
        .await?
        .document()
        .await?
        .key())
}

fn change(goal: &str) -> Action {
    Action::new("SET_GOAL", json!({"goal":goal}))
}

fn plan(label: &str, key: &DocumentKey, parents: &[&str]) -> Plan {
    Plan {
        key: label.into(),
        document_id_or_slug: key.document_id.clone(),
        branch: None,
        scope: "global".into(),
        actions: vec![change(label)],
        depends_on: parents.iter().map(|k| k.to_string()).collect(),
    }
}

fn counted(callback: impl Fn() + Send + Sync + 'static) -> Result<Reactor> {
    counted_with(config(), callback)
}
fn counted_with(config: Config, callback: impl Fn() + Send + Sync + 'static) -> Result<Reactor> {
    let model = ph_examples::sprint()?;
    let mut catalog = Registry::new();
    catalog.register(Model::new(
        model.definition().clone(),
        model.version(),
        move |state, action, ctx| {
            callback();
            model.reduce(state, action, ctx)
        },
    )?)?;
    Reactor::builder(catalog).config(config).build()
}

#[tokio::test(flavor = "current_thread")]
async fn independent_documents_reduce_in_parallel_under_a_shared_limit() -> Result<()> {
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let active = in_flight.clone();
    let maximum = peak.clone();
    let gate = (Mutex::new(false), Condvar::new());
    let r = counted(move || {
        let live = 1 + active.fetch_add(1, SeqCst);
        maximum.fetch_max(live, SeqCst);
        // The first reducer should be able to rendezvous with another
        // even when all async tasks share one thread. Bound the wait so
        // a regression in scheduling fails instead of hanging the suite.
        let mut ready = gate.0.lock().unwrap();
        if live >= 2 {
            *ready = true;
            gate.1.notify_all();
        } else if !*ready {
            ready = gate
                .1
                .wait_timeout_while(ready, Duration::from_secs(3), |r| !*r)
                .unwrap()
                .0;
        }
        drop(ready);
        std::thread::sleep(Duration::from_millis(5));
        active.fetch_sub(1, SeqCst);
    })?;
    let mut jobs = vec![];
    for i in 0..16 {
        jobs.push(plan(&format!("job-{i}"), &sprint(&r).await?, &[]));
    }
    let outcomes = r.submit_batch(jobs, Admission::Local).await?.wait().await?;
    assert_eq!(outcomes.len(), 16);
    for (key, job) in outcomes {
        job.ensure_applied()?;
        assert_eq!(
            r.local().require(&job.key()).await?.state["global"]["goal"],
            key
        );
    }
    assert_eq!(peak.load(SeqCst), 2);
    assert_eq!(in_flight.load(SeqCst), 0);
    assert!(r.worker_stats().projection_worker);
    assert_eq!(r.worker_stats().executors, 2);
    Ok(())
}

#[tokio::test]
async fn timestamp_ties_use_utf16_order_and_replay_on_older_or_damaged_checkpoints() -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let visits = calls.clone();
    // A stored state would shorten the replays.
    let mut whole = config();
    whole.keyframes.default.interval = Some(u32::MAX);
    let r = counted_with(whole, move || {
        visits.fetch_add(1, SeqCst);
    })?;
    let key = sprint(&r).await?;
    let slot = key.storage_key();
    let time = ph_wire::millis_iso(ph_wire::parse_millis(&ph_wire::timestamp())? + 10_000)?;
    let at = |id: &str| {
        let mut a = change(id);
        a.id = id.to_owned();
        a.timestamp_utc_ms.clone_from(&time);
        a
    };
    let mut handles = Vec::new();
    for i in 0..48 {
        handles.push(r.submit(&key, vec![at(&format!("tie-{i:03}"))]).await?);
    }
    for h in handles {
        h.readable().await?.ensure_applied()?;
    }
    assert_eq!(calls.load(SeqCst), 48);
    assert!(r.worker_stats().coalesced > 0);
    assert_eq!(r.worker_stats().conflicts, 0);
    let saved = r.store().get("reactor.head", &slot).await?;
    let mut data = saved.value.unwrap();
    assert_eq!(data["checkpoint"]["throughAction"], "tie-047");
    // Version 1 stopped at a timestamp. Its fields must still verify, but
    // it cannot tell whether a new event at that time is a strict suffix.
    data["checkpoint"]
        .as_object_mut()
        .unwrap()
        .remove("throughAction");
    let mut document = data["document"].clone();
    document["relationships"] = json!([]);
    document["folders"] = json!({});
    data["checkpoint"]["checksum"] = json!(ph_wire::state_hash(&json!([
        1,
        data["checkpoint"]["through"],
        data["checkpoint"]["options"],
        data["checkpoint"]["forward"],
        document,
        data["targets"]
    ]))?);
    let mut migration = Commit::default();
    migration
        .guard("reactor.head", &slot, saved.revision)
        .put("reactor.head", &slot, data);
    r.store().commit(migration).await?;
    assert!(r.validate_document(&key).await?.is_consistent);
    calls.store(0, SeqCst);
    r.submit(&key, vec![at("\u{e000}")])
        .await?
        .readable()
        .await?
        .ensure_applied()?;
    assert_eq!(calls.swap(0, SeqCst), 49);
    // U+1F600 follows U+E000 as a scalar and precedes it in JS UTF-16.
    let doc = r.submit(&key, vec![at("😀")]).await?.document().await?;
    assert_eq!(calls.swap(0, SeqCst), 50);
    assert_eq!(doc.state["global"]["goal"], "\u{e000}");
    assert_eq!(doc, r.replay(&key).await?.document);
    let saved = r.store().get("reactor.head", &slot).await?;
    let mut data = saved.value.unwrap();
    assert_eq!(data["checkpoint"]["throughAction"], "\u{e000}");
    data["checkpoint"]["throughAction"] = json!("a");
    let mut damage = Commit::default();
    damage
        .guard("reactor.head", &slot, saved.revision)
        .put("reactor.head", &slot, data);
    r.store().commit(damage).await?;
    assert!(!r.validate_document(&key).await?.is_consistent);
    calls.store(0, SeqCst);
    let fixed = r
        .submit(&key, vec![at("tie-049")])
        .await?
        .document()
        .await?;
    assert_eq!(calls.load(SeqCst), 51);
    assert_eq!(fixed, r.replay(&key).await?.document);
    assert!(r.validate_document(&key).await?.is_consistent);
    Ok(())
}

#[tokio::test]
async fn a_dependency_chain_returns_to_its_first_queue_and_recovers_before_publication()
-> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let open = || {
        Reactor::builder(ph_examples::registry()?)
            .config(config())
            .store(store.clone())
            .build()
    };
    let r = open()?;
    let a = sprint(&r).await?;
    let b = sprint(&r).await?;
    let c = sprint(&r).await?;
    r.pause_projections();
    let mut events = r.subscribe();
    // "finish" was authored first, although its dependency on "start"
    // means that it will have to arrive after it in the durable queue.
    let time = ph_wire::parse_millis(&ph_wire::timestamp())? + 1000;
    let mut first = plan("start", &a, &[]);
    let mut last = plan("finish", &a, &["left", "right"]);
    first.actions[0].timestamp_utc_ms = ph_wire::millis_iso(time + 1)?;
    last.actions[0].timestamp_utc_ms = ph_wire::millis_iso(time)?;
    let jobs = r
        .submit_batch(
            vec![
                last,
                plan("left", &b, &["start"]),
                plan("right", &c, &["fail"]),
                plan("fail", &DocumentKey::main("absent"), &["start"]),
                first,
            ],
            Admission::Local,
        )
        .await?;
    let mut ids = vec![];
    let mut labels = std::collections::BTreeMap::new();
    for (name, h) in jobs.jobs {
        labels.insert(h.id.clone(), name.clone());
        let j = h.wait_status(false).await?;
        if name == "fail" {
            assert_eq!(j.status, JobStatus::Failed);
        } else {
            j.ensure_applied()?;
            assert_eq!(j.status, JobStatus::WriteReady);
            ids.push(h.id);
        }
    }
    let mut completed = vec![];
    while let Ok(event) = events.try_recv() {
        if let ph_reactor::Event::Job { id, status, .. } = event
            && status.finished()
        {
            completed.push(labels[&id].as_str());
        }
    }
    assert_eq!(completed.len(), 5);
    assert_eq!(completed[0], "start");
    assert_eq!(completed[4], "finish");
    assert!(
        completed.iter().position(|n| *n == "fail") < completed.iter().position(|n| *n == "right")
    );
    assert_eq!(r.local().require(&a).await?.revision("global"), 0);
    drop(r);
    let reopened = open()?;
    reopened.recover().await?;
    for id in ids {
        assert_eq!(
            reopened.handle(&id).await?.info().await?.status,
            JobStatus::ReadReady
        );
    }
    for (k, goal) in [(&a, "start"), (&b, "left"), (&c, "right")] {
        let saved = reopened.local().require(k).await?;
        assert_eq!(saved.state["global"]["goal"], goal);
        assert_eq!(saved, reopened.replay(k).await?.document);
    }
    assert_eq!(reopened.queue_state().await?.total_pending, 0);
    Ok(())
}

#[tokio::test]
async fn batch_lists_survive_recovery_and_leave_with_the_last_job() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let open = || {
        Reactor::builder(ph_examples::registry()?)
            .store(store.clone())
            .build()
    };
    let r = open()?;
    let a = sprint(&r).await?;
    let b = sprint(&r).await?;
    let pending = r
        .accept_batch(
            vec![
                plan("first", &a, &[]),
                plan("next", &b, &["first"]),
                plan("end", &a, &["next"]),
            ],
            Admission::Local,
        )
        .await?;
    let ids: Vec<_> = pending.jobs.iter().map(|(_, h)| h.id.clone()).collect();
    let info = pending.jobs[0].1.info().await?;
    let index = info.meta.batch_id.clone();
    assert_eq!(json!(info.meta)["batchJobIds"], json!(ids));
    assert!(Arc::ptr_eq(
        &info.meta.batch_job_ids,
        &pending.jobs[1].1.info().await?.meta.batch_job_ids
    ));
    drop(pending);
    drop(r);
    let r = open()?;
    r.recover().await?;
    for id in &ids {
        assert_eq!(
            json!(r.local().wait_for_job(id).await?.meta)["batchJobIds"],
            json!(ids)
        );
    }
    for key in [&a, &b] {
        let action = Action::scoped(
            "document",
            "DELETE_DOCUMENT",
            json!({"documentId":key.document_id}),
        );
        r.execute(key, vec![action]).await?.ensure_applied()?;
        r.purge(&key.document_id).await?;
        let raw = r.store().get("reactor.batch", &index).await?;
        if key == &a {
            assert_eq!(raw.value.unwrap()["remaining"], 1);
            assert!(r.job(&ids[0]).await?.is_none());
            assert!(r.job(&ids[2]).await?.is_none());
            assert_eq!(
                json!(r.job(&ids[1]).await?.unwrap().meta)["batchJobIds"],
                json!(ids)
            );
        } else {
            assert!(raw.value.is_none());
            assert!(r.job(&ids[1]).await?.is_none());
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_large_batch_stores_each_job_identifier_once_in_its_index() -> Result<()> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    let jobs = (0..512)
        .map(|i| {
            plan(
                &format!("edit-{i}"),
                &DocumentKey::main(format!("external-{i}")),
                &[],
            )
        })
        .collect();
    let batch = r.accept_batch(jobs, Admission::Local).await?;
    let saved = r.store().scan("reactor.job", "", None, 1024).await?;
    assert_eq!(saved.len(), 512);
    assert!(
        saved
            .iter()
            .all(|entry| entry.value["meta"]["batchJobIds"] == json!([]))
    );
    let index = r.store().scan("reactor.batch", "", None, 5).await?;
    assert_eq!(index.len(), 1);
    assert_eq!(index[0].value["remaining"], 512);
    let ids: Vec<_> = batch.jobs.iter().map(|(_, h)| &h.id).collect();
    assert_eq!(index[0].value["ids"], json!(ids));
    let bytes = serde_json::to_vec(&index[0].value)?.len()
        + saved
            .iter()
            .map(|entry| serde_json::to_vec(&entry.value).unwrap().len())
            .sum::<usize>();
    assert!(bytes < 1024 * 512, "{bytes} bytes for 512 pending receipts");
    assert_eq!(r.queue_state().await?.total_pending, 512);
    Ok(())
}

#[tokio::test]
async fn purge_cannot_remove_a_prerequisite_before_the_last_dependent_commits() -> Result<()> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    let a = sprint(&r).await?;
    let b = sprint(&r).await?;
    let c = sprint(&r).await?;
    let mut remove = plan("remove", &a, &[]);
    remove.scope = "document".into();
    remove.actions = vec![Action::scoped(
        "document",
        "DELETE_DOCUMENT",
        json!({"documentId":a.document_id}),
    )];
    idle::idle(&r).await;
    let batch = r
        .accept_batch(
            vec![
                remove,
                plan("run", &b, &["remove", "other"]),
                plan("other", &c, &[]),
            ],
            Admission::Local,
        )
        .await?;
    // Run just one predecessor. The remaining queue has an independent
    // prerequisite, so the dependent cannot finish until recovery.
    assert_eq!(r.run(&a).await?, 1);
    let err = r.purge(&a.document_id).await.unwrap_err();
    assert!(err.to_string().contains("PurgeBusyError"), "{err:#}");
    assert!(r.marker(&a.document_id).await?.is_none());
    r.recover().await?;
    for info in batch.wait().await?.values() {
        info.ensure_applied()?;
    }
    r.purge(&a.document_id).await?;
    assert_eq!(r.local().require(&b).await?.state["global"]["goal"], "run");
    Ok(())
}

/// Hold the first executed job between its commit and its publication.
#[derive(Debug, Default)]
struct SlowPublication(AtomicUsize);
impl Observer for SlowPublication {
    fn record(&self, value: Observation<'_>) {
        if matches!(value, Observation::Executed { .. }) && self.0.fetch_add(1, SeqCst) == 0 {
            // Let another worker take the job that this commit just woke.
            tokio::task::block_in_place(|| std::thread::sleep(Duration::from_millis(200)));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_hear_about_a_prerequisite_before_the_job_that_needs_it() -> Result<()> {
    for projection_worker in [false, true] {
        // The jobs that create the documents are not slow.
        let slow = Arc::new(SlowPublication(AtomicUsize::new(1)));
        let reactor = Reactor::builder(ph_examples::registry()?)
            .config(Config {
                executors: 4,
                projection_worker,
                observer: Some(slow.clone()),
                ..Config::default()
            })
            .build()?;
        let mut events = reactor.subscribe();
        let mut heard = async || -> Result<Vec<DocumentKey>> {
            let mut order = vec![];
            while order.len() < 2 {
                let event = tokio::time::timeout(Duration::from_secs(5), events.recv()).await??;
                if let Event::Document { key, .. } = event {
                    order.push(key);
                }
            }
            Ok(order)
        };
        let first = sprint(&reactor).await?;
        let second = sprint(&reactor).await?;
        // A document can be readable a moment before its event, and an event of
        // the creation must not count as one of the batch.
        assert_eq!(heard().await?.len(), 2);
        slow.0.store(0, SeqCst);
        reactor
            .submit_batch(
                vec![plan("one", &first, &[]), plan("two", &second, &["one"])],
                Admission::Local,
            )
            .await?
            .wait()
            .await?;
        assert_eq!(
            heard().await?,
            [first, second],
            "worker: {projection_worker}"
        );
    }
    Ok(())
}

/// The clock of this test runs ahead when nothing else is left to do.
#[tokio::test(start_paused = true)]
async fn a_reader_that_waits_looks_into_the_store_less_and_less() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let open = || {
        let builder = Reactor::builder(ph_examples::registry()?);
        builder.store(store.clone()).build()
    };
    let (r, other) = (open()?, open()?);
    let (key, busy) = (sprint(&r).await?, sprint(&r).await?);
    r.hold(&busy.document_id);
    for _ in 0..1100 {
        r.execute(&busy, vec![change("Many")]).await?;
    }
    idle::idle(&r).await;
    // Whether the other one ends the job, and whether many events come before.
    for (elsewhere, lagged) in [(true, false), (false, false), (false, true)] {
        let job = r.accept(&key, vec![change("Wait")], Admission::Local);
        let job = job.await?;
        let mut waits = tokio::spawn({
            let job = job.clone();
            async move { job.readable().await }
        });
        store.take_namespaces();
        let early = tokio::time::timeout(Duration::from_secs(2), &mut waits);
        assert!(early.await.is_err());
        let reads = store.take_namespaces()["reactor.job"];
        assert!((2..15).contains(&reads), "{reads}");
        if lagged {
            // All of them at once are more than the channel has room for.
            r.release(&busy.document_id);
        }
        match elsewhere {
            true => other.run(&key).await?,
            false => r.run(&key).await?,
        };
        let ended = tokio::time::Instant::now();
        waits.await??.ensure_applied()?;
        let late = ended.elapsed();
        assert!(late <= Duration::from_secs(1));
        // An event tells it at once.
        assert!(elsewhere || late < Duration::from_millis(5), "{late:?}");
        // The same for a reader with the token of the write.
        r.wait_for(&job.info().await?.consistency_token).await?;
    }
    Ok(())
}

/// The store does not have the start of a job, because no recovery needs it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_shows_that_it_runs_without_a_commit() -> Result<()> {
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let open = gate.clone();
    let r = counted(move || {
        let closed = open.0.lock().unwrap();
        let limit = Duration::from_secs(20);
        drop(open.1.wait_timeout_while(closed, limit, |open| !*open));
    })?;
    let key = sprint(&r).await?;
    let mut events = r.subscribe();
    let job = r.submit(&key, vec![change("Slow")]).await?;
    let told = async {
        loop {
            if let Event::Job { id, status, .. } = events.recv().await?
                && id == job.id
                && status == JobStatus::Running
            {
                return anyhow::Ok(());
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(20), told).await??;
    assert_eq!(job.info().await?.status, JobStatus::Running);
    let stored = r.store().get("reactor.job", &job.id).await?;
    assert_eq!(stored.revision, 1);
    assert_eq!(stored.value.unwrap()["status"], "PENDING");
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
    job.readable().await?.ensure_applied()
}

/// Each edit to the goal "wait" waits in the reducer until the gate opens.
#[derive(Clone, Default)]
struct Gate {
    open: Arc<(Mutex<bool>, Condvar)>,
    running: Arc<AtomicUsize>,
}
impl Gate {
    fn new() -> Result<(Self, Registry)> {
        let gate = Self::default();
        let model = ph_examples::sprint()?;
        let mut catalog = Registry::new();
        let closed = gate.clone();
        catalog.register(Model::new(
            model.definition().clone(),
            model.version(),
            move |state, action, ctx| {
                closed.pass(action["input"]["goal"].as_str().unwrap_or_default());
                model.reduce(state, action, ctx)
            },
        )?)?;
        Ok((gate, catalog))
    }
    fn pass(&self, goal: &str) {
        if goal == "wait" {
            self.running.fetch_add(1, SeqCst);
            let (open, news) = &*self.open;
            let limit = Duration::from_secs(60);
            drop(news.wait_timeout_while(open.lock().unwrap(), limit, |open| !*open));
        }
    }
    /// A model of another type whose edits also wait here.
    fn other_model(&self) -> Result<Model> {
        #[derive(Default, Serialize, Deserialize, ModelType)]
        struct Goal {
            goal: String,
        }
        let gate = self.clone();
        let model = ModelBuilder::new(OTHER, "Other", 1, Goal::default());
        let model = model.global::<Goal>("goals", "setGoal", move |state, input, _| {
            gate.pass(&input.goal);
            *state = input;
            Ok(())
        });
        Ok(model.build()?)
    }
    /// How many of these edits came until now.
    fn running(&self) -> usize {
        self.running.load(SeqCst)
    }
    fn open(&self) {
        *self.open.0.lock().unwrap() = true;
        self.open.1.notify_all();
    }
}

/// A job of two documents is the first one in both queues.
#[tokio::test]
async fn a_job_that_runs_keeps_only_one_executor() -> Result<()> {
    let (gate, mut catalog) = Gate::new()?;
    catalog.register(ph_examples::drive()?)?;
    let r = Reactor::builder(catalog).config(config()).build()?;
    let (key, parent, other) = (sprint(&r).await?, sprint(&r).await?, sprint(&r).await?);
    let edge = Relationship::new(&parent, &key.document_id, "child");
    let both = vec![change("wait"), edge.action("ADD_RELATIONSHIP")];
    let long = r.submit(&key, both).await?;
    let edits = async {
        while gate.running() < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let behind = r.submit(&parent, vec![change("behind")]).await?;
        for n in 0..5 {
            let edit = r.execute(&other, vec![change(&n.to_string())]).await?;
            edit.ensure_applied()?;
        }
        Ok::<_, anyhow::Error>(behind)
    };
    let edits = tokio::time::timeout(Duration::from_secs(20), edits).await;
    gate.open();
    let behind = edits.expect("the job has two executors")?;
    long.readable().await?.ensure_applied()?;
    behind.readable().await?.ensure_applied()
}

/// An engine that runs one call at a time, as the one of a package does.
#[tokio::test]
async fn the_models_of_one_engine_leave_places_for_the_others() -> Result<()> {
    for queued in [true, false] {
        let (gate, catalog) = Gate::new()?;
        let mut catalog = in_one_engine(&catalog)?;
        catalog.register(ph_examples::drive()?)?;
        let r = Reactor::builder(catalog).config(config()).build()?;
        let drive = r.create(ph_examples::DRIVE, Creation::default()).await?;
        let drive = drive.document().await?.key();
        let mut keys = vec![];
        for _ in 0..4 {
            keys.push(sprint(&r).await?);
        }
        let mut jobs = tokio::task::JoinSet::new();
        for key in keys.clone() {
            let r = r.clone();
            jobs.spawn(async move {
                let edits = ["wait", "next"].map(change).to_vec();
                match queued {
                    true => r.submit(&key, edits).await?.readable().await?,
                    false => r.execute(&key, edits).await?,
                }
                .ensure_applied()
            });
        }
        // A reader needs the engine too.
        let (reader, key) = (r.clone(), keys[0].clone());
        let edits = async {
            while gate.running() < 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let read = tokio::spawn(async move { reader.replay(&key).await.map(drop) });
            for n in 0..5 {
                let rename = Action::new("RENAME_DRIVE", json!({"name":n.to_string()}));
                r.execute(&drive, vec![rename]).await?.ensure_applied()?;
            }
            Ok::<_, anyhow::Error>(read)
        };
        let edits = tokio::time::timeout(Duration::from_secs(30), edits).await;
        let at_once = gate.running();
        gate.open();
        edits
            .expect("edits wait for the engine of another package")?
            .await??;
        assert_eq!(at_once, 1);
        while let Some(done) = jobs.join_next().await {
            done??;
        }
        for key in keys {
            let document = r.local().require(&key).await?;
            assert_eq!(document.state["global"]["goal"], "next");
        }
    }
    Ok(())
}

/// The sprint model of this catalog in an engine with one call at a time.
fn in_one_engine(catalog: &Registry) -> Result<Registry> {
    let own = catalog.latest(ph_examples::SPRINT).unwrap().clone();
    let engine = Mutex::new(());
    let model = Model::new(
        own.definition().clone(),
        own.version(),
        move |state, action, ctx| {
            let _turn = engine.lock().unwrap();
            // Long enough that the jobs meet.
            std::thread::sleep(Duration::from_millis(5));
            own.reduce(state, action, ctx)
        },
    )?;
    let mut catalog = Registry::new();
    catalog.register(model.with_engine(Engine::new()))?;
    Ok(catalog)
}

/// A late edit reduces before and behind its place, and an edit of two
/// documents reduces both.
#[tokio::test]
async fn jobs_that_reduce_twice_get_places_for_all_of_it() -> Result<()> {
    for executors in [1, 2, 3] {
        let mut config = Config {
            executors,
            ..config()
        };
        config.keyframes.default.interval = Some(8);
        let mut sprints = Registry::new();
        sprints.register(ph_examples::sprint()?)?;
        let catalog = in_one_engine(&sprints)?;
        let r = Reactor::builder(catalog).config(config).build()?;
        let now = ph_wire::parse_millis(&ph_wire::timestamp())?;
        let at = |goal: &str, later: i64| {
            let mut action = change(goal);
            action.timestamp_utc_ms = ph_wire::millis_iso(now + later)?;
            Ok::<_, anyhow::Error>(action)
        };
        let mut keys = vec![];
        for _ in 0..4 {
            let key = sprint(&r).await?;
            for n in 0..7 {
                r.execute(&key, vec![at(&n.to_string(), 1000 + n)?]).await?;
            }
            r.execute(&key, vec![at("last", 3_600_000)?]).await?;
            keys.push(key);
        }
        let mut jobs = tokio::task::JoinSet::new();
        for (n, key) in keys.iter().enumerate() {
            let other = &keys[(n + 1) % keys.len()];
            let edge = Relationship::new(other, &key.document_id, "child");
            let both = vec![at("both", 3000)?, edge.action("ADD_RELATIONSHIP")];
            for edits in [vec![at("late", 2000)?], both] {
                let (r, key) = (r.clone(), key.clone());
                jobs.spawn(async move { r.execute(&key, edits).await?.ensure_applied() });
            }
        }
        let ended = async {
            while let Some(done) = jobs.join_next().await {
                done??;
            }
            Ok::<_, anyhow::Error>(())
        };
        let ended = tokio::time::timeout(Duration::from_secs(20), ended).await;
        ended.unwrap_or_else(|_| panic!("the jobs do not end with {executors} executors"))?;
        for key in keys {
            let document = r.local().require(&key).await?;
            assert_eq!(document.state["global"]["goal"], "last");
            assert_eq!(document.relationships.len(), 1);
            let replayed = r.replay(&key).await?;
            assert_eq!(replayed.document.state, document.state);
        }
    }
    Ok(())
}

#[tokio::test]
async fn large_jobs_of_one_engine_leave_a_place_for_a_large_one() -> Result<()> {
    let (gate, catalog) = Gate::new()?;
    let mut catalog = in_one_engine(&catalog)?;
    catalog.register(ph_examples::drive()?)?;
    let config = Config {
        executors: 4,
        ..config()
    };
    let r = Reactor::builder(catalog).config(config).build()?;
    let drive = r.create(ph_examples::DRIVE, Creation::default()).await?;
    let drive = drive.document().await?.key();
    let mut jobs = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let (r, key) = (r.clone(), sprint(&r).await?);
        jobs.spawn(async move { r.execute(&key, many("wait")).await?.ensure_applied() });
    }
    while gate.running() < 1 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The others take all places that they can get.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let names = (0..101).map(|n| Action::new("RENAME_DRIVE", json!({"name":n.to_string()})));
    let renames = r.execute(&drive, names.collect());
    let renamed = tokio::time::timeout(Duration::from_secs(20), renames).await;
    gate.open();
    renamed
        .expect("a large job waits for the engine of another package")?
        .ensure_applied()?;
    while let Some(done) = jobs.join_next().await {
        done??;
    }
    Ok(())
}

/// The models of two packages are slow at the same time.
#[tokio::test]
async fn all_engines_together_leave_a_place_for_the_other_models() -> Result<()> {
    let (gate, sprints) = Gate::new()?;
    let mut catalog = in_one_engine(&sprints)?;
    catalog.register(gate.other_model()?.with_engine(Engine::new()))?;
    catalog.register(ph_examples::drive()?)?;
    let r = Reactor::builder(catalog).config(config()).build()?;
    let drive = r.create(ph_examples::DRIVE, Creation::default()).await?;
    let drive = drive.document().await?.key();
    let mut jobs = tokio::task::JoinSet::new();
    for kind in [ph_examples::SPRINT, OTHER] {
        let document = r.create(kind, Creation::default()).await?;
        let (r, key) = (r.clone(), document.document().await?.key());
        jobs.spawn(async move {
            let job = r.execute(&key, vec![change("wait")]).await?;
            job.ensure_applied()
        });
    }
    while gate.running() < 1 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let rename = Action::new("RENAME_DRIVE", json!({"name":"free"}));
    let renamed = r.execute(&drive, vec![rename]);
    let renamed = tokio::time::timeout(Duration::from_secs(20), renamed).await;
    let at_once = gate.running();
    gate.open();
    renamed
        .expect("an edit waits for the engines of other packages")?
        .ensure_applied()?;
    // The only place of the engines.
    assert_eq!(at_once, 1);
    while let Some(done) = jobs.join_next().await {
        done??;
    }
    Ok(())
}

/// A large job of the engine waits for the end of the one of a drive. The small
/// jobs of the engine go on.
#[tokio::test]
async fn a_job_waits_for_the_large_ones_without_a_place_of_its_engine() -> Result<()> {
    let (engine_gate, sprints) = Gate::new()?;
    let other_gate = Gate::default();
    let mut catalog = in_one_engine(&sprints)?;
    catalog.register(other_gate.other_model()?)?;
    let r = Reactor::builder(catalog).config(config()).build()?;
    let other_key = r.create(OTHER, Creation::default()).await?;
    let other_key = other_key.document().await?.key();
    let (first, second, third) = (sprint(&r).await?, sprint(&r).await?, sprint(&r).await?);
    let start = |key: &DocumentKey, actions: Vec<Action>| {
        let (r, key) = (r.clone(), key.clone());
        tokio::spawn(async move {
            // With a queue, a job does not give up its place after some seconds.
            let job = r.submit(&key, actions).await?.readable().await?;
            job.ensure_applied()
        })
    };
    let pause = || tokio::time::sleep(Duration::from_millis(200));
    // A small job has the only place of the engine. A large one waits for it,
    // and then the large job of the other model begins.
    let small = start(&first, vec![change("wait")]);
    while engine_gate.running() < 1 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let large = start(&second, many("large"));
    pause().await;
    let other = start(&other_key, many("wait"));
    pause().await;
    engine_gate.open();
    small.await??;
    pause().await;
    let edit = start(&third, vec![change("edit")]);
    let edit = tokio::time::timeout(Duration::from_secs(20), edit).await;
    other_gate.open();
    edit.expect("an edit waits for the large job of another model")??;
    other.await??;
    large.await??;
    Ok(())
}

/// The only place is for everybody, and nobody keeps it while it waits.
#[tokio::test]
async fn one_executor_runs_the_models_of_an_engine() -> Result<()> {
    let model = ph_examples::sprint()?.with_engine(Engine::new());
    let mut catalog = Registry::new();
    catalog.register(model)?;
    let config = Config {
        executors: 1,
        ..config()
    };
    let r = Reactor::builder(catalog).config(config).build()?;
    let keys = [sprint(&r).await?, sprint(&r).await?, sprint(&r).await?];
    let work = async {
        let mut tasks = tokio::task::JoinSet::new();
        for (n, key) in keys.into_iter().enumerate() {
            let (writer, reader, same) = (r.clone(), r.clone(), key.clone());
            tasks.spawn(async move {
                for round in 0..4 {
                    let edits = match (n + round) % 2 {
                        0 => many("many"),
                        _ => vec![change("one")],
                    };
                    writer.execute(&key, edits).await?.ensure_applied()?;
                }
                Ok::<_, anyhow::Error>(())
            });
            tasks.spawn(async move {
                for _ in 0..8 {
                    reader.replay(&same).await?;
                }
                Ok(())
            });
        }
        while let Some(done) = tasks.join_next().await {
            done??;
        }
        Ok(())
    };
    tokio::time::timeout(Duration::from_secs(60), work).await?
}

/// The first action of a large job here waits until the test opens the gate.
/// A job is large with many actions, or with a few on a large state.
#[tokio::test]
async fn large_jobs_leave_executors_free_for_small_ones() -> Result<()> {
    let few = [change("wait"), change("1")].into_iter();
    let few: Vec<_> = few.chain((2..10).map(|n| change(&n.to_string()))).collect();
    let state = "x".repeat(2 * 1024 * 1024);
    for (queued, actions, before) in [
        (true, many("wait"), ""),
        (false, many("wait"), ""),
        (true, few.clone(), &state),
        (false, few, &state),
    ] {
        let (gate, catalog) = Gate::new()?;
        let config = Config {
            executors: 4,
            ..config()
        };
        let r = Reactor::builder(catalog).config(config).build()?;
        let small = [sprint(&r).await?, sprint(&r).await?];
        let (mut large, mut keys) = (vec![], vec![]);
        for n in 0..5 {
            let key = sprint(&r).await?;
            r.execute(&key, vec![change(before)])
                .await?
                .ensure_applied()?;
            let mut plan = plan(&format!("large-{n}"), &key, &[]);
            plan.actions = actions.clone();
            large.push(plan);
            keys.push(key);
        }
        let mut jobs = tokio::task::JoinSet::new();
        if queued {
            let r = r.clone();
            jobs.spawn(async move {
                let batch = r.submit_batch(large, Admission::Local).await?;
                for (_, job) in batch.wait().await? {
                    job.ensure_applied()?;
                }
                Ok::<_, anyhow::Error>(())
            });
        } else {
            for plan in large {
                let (r, key) = (r.clone(), DocumentKey::main(&plan.document_id_or_slug));
                jobs.spawn(async move {
                    r.execute(&key, plan.actions).await?.ensure_applied()?;
                    Ok(())
                });
            }
        }
        let edits = async {
            while gate.running() < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            for n in 0..5 {
                let (one, two) = (change(&n.to_string()), change(&n.to_string()));
                let one = r.execute(&small[0], vec![one]);
                let two = r.execute(&small[1], vec![two]);
                let (one, two) = tokio::try_join!(one, two)?;
                one.ensure_applied()?;
                two.ensure_applied()?;
            }
            // A small job of the same document comes after its large one.
            let mut behind = vec![];
            for key in &keys {
                behind.push(r.submit(key, vec![change("behind")]).await?);
            }
            Ok::<_, anyhow::Error>(behind)
        };
        let edits = tokio::time::timeout(Duration::from_secs(30), edits).await;
        let at_once = gate.running();
        gate.open();
        let behind = edits.expect("small edits wait for the large jobs")?;
        let case = format!("queued: {queued}, {} actions", actions.len());
        assert_eq!(at_once, 2, "half of the executors, {case}");
        while let Some(done) = jobs.join_next().await {
            done??;
        }
        assert_eq!(gate.running(), 5);
        for (job, key) in behind.into_iter().zip(&keys) {
            job.readable().await?.ensure_applied()?;
            let document = r.local().require(key).await?;
            assert_eq!(document.state["global"]["goal"], "behind", "{case}");
        }
    }
    Ok(())
}

/// A caller waits a few seconds for a write, and then the write gets into a
/// queue and starts again. The first attempt of a model does not stop, so a large
/// write would have two executors.
#[tokio::test]
async fn a_large_write_of_a_caller_that_waits_runs_once() -> Result<()> {
    let state = "x".repeat(2 * 1024 * 1024);
    let few: Vec<_> = many("wait").into_iter().take(10).collect();
    for (actions, before) in [(many("wait"), ""), (few, &state)] {
        let (gate, catalog) = Gate::new()?;
        let r = Reactor::builder(catalog).config(config()).build()?;
        let (key, small) = (sprint(&r).await?, sprint(&r).await?);
        r.execute(&key, vec![change(before)]).await?;
        let large = r.submit_awaited(&key, actions, Admission::Local).await?;
        let edit = async {
            while gate.running() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            r.execute(&small, vec![change("small")]).await
        };
        let edit = tokio::time::timeout(Duration::from_secs(30), edit).await;
        gate.open();
        edit.expect("the small edit waits for the large one")?
            .ensure_applied()?;
        large.readable().await?.ensure_applied()?;
        assert_eq!(gate.running(), 1);
    }
    Ok(())
}

fn many(first: &str) -> Vec<Action> {
    let rest = (1..101).map(|n: usize| change(&n.to_string()));
    std::iter::once(change(first)).chain(rest).collect()
}

/// A host that ends waits for its large jobs, also for one that has no place yet.
#[tokio::test]
async fn the_end_of_a_host_waits_for_large_jobs() -> Result<()> {
    let (gate, catalog) = Gate::new()?;
    let r = Reactor::builder(catalog).config(config()).build()?;
    let mut keys = [sprint(&r).await?, sprint(&r).await?];
    // The end of the host comes to the one that waits first.
    keys.sort_by_key(DocumentKey::storage_key);
    let [waits, runs] = keys;
    let state = "x".repeat(2 * 1024 * 1024);
    r.execute(&waits, vec![change(&state)]).await?;
    r.submit(&runs, many("wait")).await?;
    while gate.running() == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let few = (0..10).map(|n: usize| change(&n.to_string())).collect();
    r.accept(&waits, few, Admission::Local).await?;
    let mut end = Box::pin(r.finish());
    let early = tokio::time::timeout(Duration::from_millis(50), &mut end).await;
    gate.open();
    assert!(early.is_err());
    tokio::time::timeout(Duration::from_secs(30), end).await??;
    for (key, goal) in [(waits, "9"), (runs, "100")] {
        assert_eq!(r.local().require(&key).await?.state["global"]["goal"], goal);
    }
    Ok(())
}

/// A job that is refused must leave the only place for large jobs.
#[tokio::test]
async fn one_executor_runs_large_jobs_one_after_another() -> Result<()> {
    let config = Config {
        executors: 1,
        ..config()
    };
    let r = counted_with(config, || {})?;
    let keys = [sprint(&r).await?, sprint(&r).await?, sprint(&r).await?];
    let large = async {
        for round in 0..3 {
            let mut refused = many("refused");
            refused[100] = Action::new("SET_GOAL", json!({"goal":round}));
            let mut plans = vec![];
            for (n, key) in keys.iter().enumerate() {
                let mut plan = plan(&format!("{round}-{n}"), key, &[]);
                plan.actions = if n == 0 { refused.clone() } else { many("one") };
                plans.push(plan);
            }
            let batch = r.submit_batch(plans, Admission::Local).await?;
            for (label, job) in batch.wait().await? {
                let applied = job.ensure_applied().is_ok();
                assert_eq!(applied, !label.ends_with("-0"), "{label}");
            }
            let direct = r.execute(&keys[0], refused).await;
            assert!(direct.and_then(|job| job.ensure_applied()).is_err());
            r.execute(&keys[0], many("direct"))
                .await?
                .ensure_applied()?;
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::time::timeout(Duration::from_secs(60), large).await?
}

/// The recovery goes on with the small queues, and the large job that waits
/// runs later.
#[tokio::test]
async fn a_recovery_does_not_wait_behind_a_large_job() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let ended = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let mut keys = vec![];
    for _ in 0..9 {
        keys.push(sprint(&ended).await?);
    }
    // In the order of the queues, the first one runs already, and the second one
    // is large.
    keys.sort_by_key(DocumentKey::storage_key);
    let live = keys.remove(0);
    for (n, key) in keys.iter().enumerate() {
        let actions = if n == 0 {
            many("large")
        } else {
            vec![change("small")]
        };
        ended.accept(key, actions, Admission::Local).await?;
    }
    drop(ended);

    let (gate, catalog) = Gate::new()?;
    let r = Reactor::builder(catalog)
        .config(config())
        .store(store)
        .build()?;
    let job = tokio::spawn({
        let r = r.clone();
        async move { r.execute(&live, many("wait")).await?.ensure_applied() }
    });
    while gate.running() == 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let recovered = tokio::time::timeout(Duration::from_secs(30), r.recover()).await;
    let waits = r.local().require(&keys[0]).await?;
    gate.open();
    assert_eq!(recovered.expect("the recovery waits for the large job")?, 7);
    assert_ne!(waits.state["global"]["goal"], "100");
    job.await??;
    while r.local().require(&keys[0]).await?.state["global"]["goal"] != "100" {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}
