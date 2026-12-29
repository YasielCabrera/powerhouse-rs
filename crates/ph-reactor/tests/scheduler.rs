use crate::{idle, watched::Watched};
use anyhow::Result;
use ph_model::{Model, Registry};
use ph_reactor::{
    Action, Admission, Config, Creation, DocumentKey, Event, JobStatus, Observation, Observer,
    Plan, Reactor,
};
use ph_store::{Commit, MemoryStore};
use serde_json::json;
use std::{
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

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
                if action["input"]["goal"] == "wait" {
                    closed.running.fetch_add(1, SeqCst);
                    let (open, news) = &*closed.open;
                    let limit = Duration::from_secs(60);
                    drop(news.wait_timeout_while(open.lock().unwrap(), limit, |open| !*open));
                }
                model.reduce(state, action, ctx)
            },
        )?)?;
        Ok((gate, catalog))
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

/// The first action of a large job here waits until the test opens the gate.
#[tokio::test]
async fn large_jobs_leave_executors_free_for_small_ones() -> Result<()> {
    for queued in [true, false] {
        let (gate, catalog) = Gate::new()?;
        let config = Config {
            executors: 4,
            ..config()
        };
        let r = Reactor::builder(catalog).config(config).build()?;
        let small = [sprint(&r).await?, sprint(&r).await?];
        let mut large = vec![];
        for n in 0..5 {
            let mut plan = plan(&format!("large-{n}"), &sprint(&r).await?, &[]);
            plan.actions = many("wait");
            large.push(plan);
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
            Ok::<_, anyhow::Error>(())
        };
        let edits = tokio::time::timeout(Duration::from_secs(30), edits).await;
        let at_once = gate.running();
        gate.open();
        edits.expect("small edits wait for the large jobs")?;
        assert_eq!(at_once, 2, "half of the executors, queued: {queued}");
        while let Some(done) = jobs.join_next().await {
            done??;
        }
        assert_eq!(gate.running(), 5);
    }
    Ok(())
}

fn many(first: &str) -> Vec<Action> {
    let rest = (1..101).map(|n: usize| change(&n.to_string()));
    std::iter::once(change(first)).chain(rest).collect()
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
    let live = sprint(&ended).await?;
    let mut keys = vec![];
    for _ in 0..8 {
        keys.push(sprint(&ended).await?);
    }
    // The first one in the order of the queues is large.
    keys.sort_by_key(DocumentKey::storage_key);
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
    gate.open();
    assert_eq!(recovered.expect("the recovery waits for the large job")?, 7);
    job.await??;
    while r.local().require(&keys[0]).await?.state["global"]["goal"] != "100" {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}
