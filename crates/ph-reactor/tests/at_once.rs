//! An edit whose caller waits for its end needs one commit, and nobody can tell
//! the difference from one that went through the queue.
use crate::{
    outage::{Fate, Outage},
    watched::{Pause, Watched},
};
use anyhow::{Context, Result};
use futures::{FutureExt, future::BoxFuture};
use ph_model::{Model, Registry};
use ph_reactor::{
    Action, Admission, Config, Creation, DocumentKey, Event, JobStatus, LoadPlan, MemoryStore,
    Observation, Observer, Plan, Reactor, Unanswered, WriteHandle,
};
use ph_rt::duty::Holder;
use ph_signing::Identity;
use ph_store::{Share, Store, StoreError};
use ph_wire::Relationship;
use serde_json::json;
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::sync::Notify;

type New = fn(&str) -> Vec<Action>;
fn goal(text: &str) -> Vec<Action> {
    vec![Action::new("SET_GOAL", json!({ "goal": text }))]
}
async fn create(reactor: &Reactor) -> Result<DocumentKey> {
    let handle = reactor.create(ph_examples::SPRINT, Creation::default());
    Ok(handle.await?.document().await?.key())
}
async fn goals(reactor: &Reactor, key: &DocumentKey) -> Result<Vec<String>> {
    let rows = reactor.history(key).await?;
    let rows = rows.stream("global").iter();
    Ok(rows
        .filter_map(|row| row.action.input["goal"].as_str().map(str::to_owned))
        .collect())
}

/// Opens the gate at the end, because a test that fails would wait for its
/// reducers for ever.
struct Keeper(Arc<Gate>);
impl std::ops::Deref for Keeper {
    type Target = Gate;
    fn deref(&self) -> &Gate {
        &self.0
    }
}
impl Drop for Keeper {
    fn drop(&mut self) {
        self.set(false);
    }
}
/// Reducers wait while it is closed.
#[derive(Default)]
struct Gate {
    closed: Mutex<bool>,
    opened: Condvar,
    began: AtomicUsize,
}
impl Gate {
    fn set(&self, closed: bool) {
        *self.closed.lock().unwrap() = closed;
        self.opened.notify_all();
    }
    fn pass(&self) {
        self.began.fetch_add(1, SeqCst);
        let closed = self.closed.lock().unwrap();
        drop(self.opened.wait_while(closed, |closed| *closed).unwrap());
    }
    async fn reached(&self, count: usize) {
        while self.began.load(SeqCst) < count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}
fn gated(config: Config) -> Result<(Reactor, Keeper)> {
    gated_over(Arc::new(MemoryStore::default()), config)
}
fn gated_over(store: Arc<dyn Store>, config: Config) -> Result<(Reactor, Keeper)> {
    let executors = 2;
    gated_by(
        store,
        Config {
            executors,
            ..config
        },
    )
}
fn gated_by(store: Arc<dyn Store>, config: Config) -> Result<(Reactor, Keeper)> {
    let (gate, model) = (Arc::new(Gate::default()), ph_examples::sprint()?);
    let (inside, mut registry) = (gate.clone(), Registry::new());
    registry.register(Model::new(
        model.definition().clone(),
        model.version(),
        move |state, action, context| {
            if action["type"] == "SET_GOAL" {
                inside.pass();
            }
            model.reduce(state, action, context)
        },
    )?)?;
    let reactor = Reactor::builder(registry).store(store).config(config);
    Ok((reactor.build()?, Keeper(gate)))
}

#[tokio::test]
async fn an_awaited_edit_is_one_commit_with_the_same_result() -> Result<()> {
    let store = Outage::new();
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    let key = create(&reactor).await?;
    let slot = key.storage_key();
    let revision = async |namespace: &str, name: &str| -> Result<u64> {
        Ok(store.get(namespace, name).await?.revision)
    };
    let queue = revision("reactor.queue", &slot).await?;
    let fence = revision("reactor.admissions", &key.document_id).await?;
    let mut events = reactor.subscribe();
    let commits = store.commits.load(SeqCst);
    let awaited = reactor.execute(&key, goal("1")).await?;
    assert_eq!(store.commits.load(SeqCst), commits + 1);
    assert_eq!(revision("reactor.queue", &slot).await?, queue);
    assert_eq!(revision("reactor.input", &awaited.id).await?, 0);
    // An erasure that looked for receipts before has to look again.
    assert_eq!(
        revision("reactor.admissions", &key.document_id).await?,
        fence + 1
    );
    let mut told = async |id: &str| -> Result<Vec<JobStatus>> {
        let mut found = vec![];
        while found.last() != Some(&JobStatus::ReadReady) {
            if let Event::Job { id: of, status, .. } = events.recv().await?
                && of == id
            {
                found.push(status);
            }
        }
        Ok(found)
    };
    let first = told(&awaited.id).await?;
    let queued = reactor.submit(&key, goal("2")).await?.readable().await?;
    assert_eq!(first, told(&queued.id).await?);

    let shape = |job: &ph_reactor::Job| {
        let result = job.result.as_ref().context("no result")?;
        let index = job.consistency_token.coordinates[0].operation_index;
        anyhow::Ok((job.status, result.operations.len(), result.appended, index))
    };
    assert_eq!(shape(&awaited)?, (JobStatus::ReadReady, 1, 1, 0));
    assert_eq!(shape(&queued)?, (JobStatus::ReadReady, 1, 1, 1));

    // A refused edit has its receipt too.
    let failed = reactor
        .submit_awaited(
            &key,
            vec![Action::new("RETRACT", json!({"target":"nothing"}))],
            Admission::Local,
        )
        .await?;
    assert!(failed.readable().await.is_err());
    assert_eq!(failed.info().await?.status, JobStatus::Failed);
    Ok(())
}

/// A page of a channel has 128 operations. More of them can be a large job, and
/// the queue knows such a job before it runs.
#[tokio::test]
async fn a_page_of_a_peer_is_one_commit() -> Result<()> {
    let source = Reactor::builder(ph_examples::registry()?).build()?;
    let key = create(&source).await?;
    let edits = (0..400).flat_map(|n: usize| goal(&n.to_string())).collect();
    source.execute(&key, edits).await?;
    let events = source.store().feed(0, 500).await?;
    let rows = events.iter().map(ph_reactor::event_row);
    let rows = rows.collect::<Result<Vec<_>>>()?;

    let store = Outage::new();
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    let mut from = 0;
    for (count, needs) in [(20, 1), (128, 1), (129, 2)] {
        let commits = store.commits.load(SeqCst);
        let page = &rows[from..from + count];
        let job = reactor.ingest("peer", page).await?;
        assert_eq!(job.result.context("no result")?.appended, count);
        let commits = store.commits.load(SeqCst) - commits;
        assert_eq!(commits, needs, "{count} operations");
        from += count;
    }
    Ok(())
}

#[tokio::test]
async fn an_awaited_edit_comes_after_the_edits_that_wait() -> Result<()> {
    let store = Outage::new();
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    let key = create(&reactor).await?;
    // Another process accepted it, or this one before it ended.
    let before = reactor.accept(&key, goal("1"), Admission::Local).await?;
    reactor.execute(&key, goal("2")).await?.ensure_applied()?;
    before.readable().await?.ensure_applied()?;
    // Another commit is faster, so this one takes its turn.
    *store.raced.lock().unwrap() = ("reactor.job", 1);
    reactor.execute(&key, goal("3")).await?.ensure_applied()?;
    assert_eq!(goals(&reactor, &key).await?, ["1", "2", "3"]);
    Ok(())
}

#[tokio::test]
async fn whoever_waits_for_the_writes_also_waits_for_an_awaited_one() -> Result<()> {
    let (reactor, gate) = gated(Config::default())?;
    let key = create(&reactor).await?;
    gate.set(true);
    let writer = tokio::spawn({
        let (reactor, key) = (reactor.clone(), key.clone());
        async move { reactor.execute(&key, goal("1")).await }
    });
    gate.reached(1).await;
    assert!(!reactor.settle_writes(Duration::from_millis(20)).await);
    // Its model cannot go away.
    let models = reactor.registry();
    let update = reactor.model_update(&models, true);
    let mut update = std::pin::pin!(update);
    assert!(update.as_mut().now_or_never().is_none());
    // The caller goes away, and the edit still ends.
    writer.abort();
    gate.set(false);
    drop(update.await?);
    assert!(reactor.settle_writes(Duration::from_secs(60)).await);
    assert_eq!(goals(&reactor, &key).await?, ["1"]);
    Ok(())
}

/// The store ends a commit although its caller goes away in the middle, and then
/// somebody has to run the job.
#[tokio::test]
async fn an_accepted_job_runs_although_its_caller_goes_away() -> Result<()> {
    let store = Outage::new();
    let mut registry = ph_examples::registry()?;
    registry.register_all([ph_system_models::group()?])?;
    let source = Reactor::memory(registry.clone())?;
    let reactor = Reactor::builder(registry).store(store.clone()).build()?;
    let registry = reactor.registry();
    let sprint = registry.latest(ph_examples::SPRINT).context("no model")?;
    let author = Identity::ephemeral();
    let draft = || Creation::default().prepare(sprint, &author);
    let plan = |key: &DocumentKey| Plan {
        key: "edit".into(),
        document_id_or_slug: key.document_id.clone(),
        scope: "global".into(),
        branch: None,
        actions: goal("1"),
        depends_on: vec![],
    };

    let mut ways: Vec<(&str, DocumentKey, BoxFuture<'static, Result<()>>)> = vec![];
    let to = reactor.clone();
    let key = create(&reactor).await?;
    let on = key.clone();
    let write = async move { to.submit(&on, goal("1")).await.map(drop) };
    ways.push(("submit", key, write.boxed()));

    let (to, key) = (reactor.clone(), create(&reactor).await?);
    let (on, version) = (key.clone(), ph_model::ModelVersion::of(sprint)?);
    let write = async move { to.submit_bound(&on, version, goal("1")).await.map(drop) };
    ways.push(("submit_bound", key, write.boxed()));

    let (to, new) = (reactor.clone(), draft()?);
    let key = new.key.clone();
    let write = async move { to.submit_creation(&new.key, new.actions).await.map(drop) };
    ways.push(("submit_creation", key, write.boxed()));

    let (to, key) = (reactor.clone(), create(&reactor).await?);
    let plans = vec![plan(&key)];
    let write = async move { to.submit_batch(plans, Admission::Local).await.map(drop) };
    ways.push(("submit_batch", key, write.boxed()));

    let (to, key) = (reactor.clone(), create(&source).await?);
    let rows = source.history(&key).await?;
    let loads = vec![LoadPlan {
        key: "load".into(),
        document_id: key.document_id.clone(),
        document_type: None,
        scope: "document".into(),
        branch: key.branch.clone(),
        operations: rows.stream("document").to_vec(),
        depends_on: vec![],
        external_deps: vec![],
    }];
    let write = async move { to.load_batch("inbox", loads).await.map(drop) };
    ways.push(("load_batch", key, write.boxed()));

    let group = source.create(ph_policy::GROUP_DOCUMENT_TYPE, Creation::default());
    let (to, key) = (reactor.clone(), group.await?.document().await?.key());
    let page = source.group_page(&key.document_id, Default::default());
    let (id, page) = (key.document_id.clone(), page.await?.context("no group")?);
    let write = async move { to.copy_group(&id, page).await.map(drop) };
    ways.push(("copy_group", key, write.boxed()));

    // It is large, so it gets into the queue at once.
    let (to, key) = (reactor.clone(), create(&reactor).await?);
    let on = key.clone();
    let edits = (0..101).flat_map(|n: usize| goal(&n.to_string())).collect();
    let write = async move { to.execute(&on, edits).await.map(drop) };
    ways.push(("execute", key, write.boxed()));

    for (way, key, write) in ways {
        let slot = key.storage_key();
        let head = || reactor.store().get("reactor.head", &slot);
        let before = head().await?.revision;
        let answer = [Arc::new(Notify::new()), Arc::default()];
        *store.answer.lock().unwrap() = Some(answer.clone());
        let caller = tokio::spawn(write);
        answer[0].notified().await;
        caller.abort();
        assert!(caller.await.is_err_and(|end| end.is_cancelled()), "{way}");
        answer[1].notify_one();
        let applied = async {
            while head().await?.revision == before {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            anyhow::Ok(())
        };
        let applied = tokio::time::timeout(Duration::from_secs(30), applied).await;
        applied.with_context(|| format!("{way} does not run"))??;
    }
    Ok(())
}

/// The caller must not send an edit again that the store has.
#[tokio::test]
async fn a_stored_edit_is_no_failure_if_its_publication_fails() -> Result<()> {
    let store = Outage::new();
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    let (key, target) = (create(&reactor).await?, create(&reactor).await?);
    // The commit after the one that stores the edit fails, and then the store
    // goes away.
    store.leaves.store(true, SeqCst);
    *store.refused.lock().unwrap() = ("reactor.view", 1);
    // The job changes a second document, so it cannot publish in its own commit.
    let edge = Relationship::new(&key, &target.document_id, "child");
    let other = Relationship::new(&target, "elsewhere", "related");
    let actions = [edge, other].map(|edge| edge.action("ADD_RELATIONSHIP"));
    let handle = reactor.submit_awaited(&key, actions.into(), Admission::Local);
    let handle = handle.await?;
    assert!(store.down.load(SeqCst));

    store.down.store(false, SeqCst);
    let document = tokio::time::timeout(Duration::from_secs(60), handle.document());
    assert_eq!(document.await??.relationships.len(), 1);
    let job = reactor.job(&handle.id).await?.context("no job")?;
    assert_eq!(job.status, JobStatus::ReadReady);
    let rows = reactor.history(&key).await?;
    let added = rows.stream("document").iter();
    let added = added.filter(|row| row.action.kind == "ADD_RELATIONSHIP");
    assert_eq!(added.count(), 1);
    Ok(())
}

fn link(parent: &DocumentKey, child: &DocumentKey) -> Vec<Action> {
    let edge = Relationship::new(parent, &child.document_id, "child");
    vec![edge.action("ADD_RELATIONSHIP")]
}

/// The links of new documents wait for each other in memory. A place in the
/// queue would cost each of them a commit.
#[tokio::test]
async fn the_links_of_new_documents_need_one_commit_each() -> Result<()> {
    let store = Outage::new();
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    let parent = create(&reactor).await?;
    let mut children = vec![];
    for _ in 0..8 {
        children.push(create(&reactor).await?);
    }
    let before = store.commits.load(SeqCst);
    let links = children.iter().map(|child| async {
        let actions = link(&parent, child);
        let job = reactor.submit_attached(&parent, actions, Admission::Local, vec![]);
        let job = job.await?;
        let known = job.readable().await?;
        known.ensure_applied()?;
        // It knows the end without a question, and says the same as the store.
        let stored = reactor.job(&job.id).await?.context("no job")?;
        assert_eq!(serde_json::to_value(known)?, serde_json::to_value(stored)?);
        anyhow::Ok(())
    });
    futures::future::try_join_all(links).await?;
    assert_eq!(store.commits.load(SeqCst) - before, children.len());
    let parent = reactor.local().get(&parent).await?.context("no parent")?;
    assert_eq!(parent.relationships.len(), children.len());
    Ok(())
}

/// The memory for edits that wait has a limit.
#[tokio::test]
async fn links_without_room_in_memory_go_into_the_queue() -> Result<()> {
    let (reactor, gate) = gated(Config {
        max_job_bytes: 64 * 1024,
        ..Config::default()
    })?;
    let parent = create(&reactor).await?;
    let mut children = vec![];
    for _ in 0..40 {
        children.push(create(&reactor).await?);
    }
    gate.set(true);
    let slow = reactor.submit(&parent, goal("slow")).await?;
    gate.reached(1).await;
    let links = children.iter().map(|child| {
        let actions = link(&parent, child);
        reactor.submit_attached(&parent, actions, Admission::Local, vec![])
    });
    // They have an answer although the job before them still runs.
    let links = futures::future::try_join_all(links);
    let links = tokio::time::timeout(Duration::from_secs(60), links).await??;
    for job in &links {
        assert_eq!(job.info().await?.status, JobStatus::Pending);
    }
    gate.set(false);
    for job in links.iter().chain([&slow]) {
        job.readable().await?.ensure_applied()?;
    }
    let parent = reactor.local().get(&parent).await?.context("no parent")?;
    assert_eq!(parent.relationships.len(), children.len());
    Ok(())
}

/// After a while it goes into the queue, and it does not need its caller.
#[tokio::test]
async fn a_link_does_not_wait_long_for_the_job_before_it() -> Result<()> {
    let reports = Arc::new(Reports::default());
    let config = Config {
        read_timeout: Duration::from_millis(400),
        observer: Some(reports.clone()),
        ..Config::default()
    };
    let (reactor, gate) = gated(config)?;
    let parent = create(&reactor).await?;
    let children = [create(&reactor).await?, create(&reactor).await?];
    gate.set(true);
    let slow = reactor.submit(&parent, goal("slow")).await?;
    gate.reached(1).await;
    reports.0.lock().unwrap().clear();
    let [first, second] = children.each_ref().map(|child| {
        let (reactor, parent, actions) = (reactor.clone(), parent.clone(), link(&parent, child));
        tokio::spawn(async move {
            let job = reactor.submit_attached(&parent, actions, Admission::Local, vec![]);
            job.await
        })
    });
    // Before that, the second one would never come.
    reports.begun(2).await?;
    second.abort();
    let first = first.await??;
    assert!(!first.info().await?.status.finished());
    gate.set(false);
    let wait = async {
        while reactor
            .local()
            .get(&parent)
            .await?
            .context("no parent")?
            .relationships
            .len()
            < 2
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        for job in [&slow, &first] {
            let job = reactor.job(&job.id).await?.context("no job")?;
            job.ensure_applied()?;
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(60), wait).await?
}

/// Otherwise the server would write the first one again behind the other.
#[tokio::test]
async fn an_edit_that_comes_during_an_awaited_one_is_behind_it() -> Result<()> {
    let (reactor, gate) = gated(Config::default())?;
    let key = create(&reactor).await?;
    let earlier = goal("2");
    tokio::time::sleep(Duration::from_millis(5)).await;
    gate.set(true);
    let writer = tokio::spawn({
        let (reactor, key) = (reactor.clone(), key.clone());
        async move { reactor.execute(&key, goal("1")).await }
    });
    gate.reached(1).await;
    let second = reactor.submit(&key, earlier).await?;
    gate.set(false);
    for job in [writer.await??, second.readable().await?] {
        assert_eq!(job.result.context("no result")?.appended, 1);
    }
    assert_eq!(goals(&reactor, &key).await?, ["1", "2"]);
    Ok(())
}

#[tokio::test]
async fn a_full_queue_does_not_hide_a_lost_answer() -> Result<()> {
    let store = Outage::new();
    let config = Config {
        queue_capacity: 1,
        ..Config::default()
    };
    let (reactor, gate) = gated_over(store.clone(), config)?;
    let key = create(&reactor).await?;
    gate.set(true);
    let writer = tokio::spawn({
        let (reactor, key) = (reactor.clone(), key.clone());
        async move { reactor.execute(&key, goal("1")).await }
    });
    gate.reached(1).await;
    let other = reactor.accept(&key, goal("2"), Admission::Local).await?;
    *store.unwritten.lock().unwrap() = ("reactor.job", 1);
    gate.set(false);
    let error = writer.await?.err().context("an answer")?;
    assert!(error.is::<Unanswered>(), "{error:#}");
    other.readable().await?.ensure_applied()?;
    Ok(())
}

#[tokio::test]
async fn an_edit_without_a_caller_or_an_answer_is_reported() -> Result<()> {
    let store = Outage::new();
    let (reactor, gate) = gated_over(store.clone(), Config::default())?;
    let key = create(&reactor).await?;
    let mut events = reactor.subscribe();
    gate.set(true);
    let writer = tokio::spawn({
        let (reactor, key) = (reactor.clone(), key.clone());
        async move { reactor.execute(&key, goal("1")).await }
    });
    gate.reached(1).await;
    writer.abort();
    assert!(writer.await.is_err());
    store.lose("reactor.job");
    gate.set(false);
    let ended = async {
        loop {
            if let Event::Job { status, .. } = events.recv().await?
                && status == JobStatus::ReadReady
            {
                return anyhow::Ok(());
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(60), ended).await??;
    assert_eq!(goals(&reactor, &key).await?, ["1"]);
    Ok(())
}

#[tokio::test]
async fn a_stop_waits_for_an_awaited_edit() -> Result<()> {
    let (reactor, gate) = gated(Config::default())?;
    let key = create(&reactor).await?;
    gate.set(true);
    let writer = tokio::spawn({
        let (reactor, key) = (reactor.clone(), key.clone());
        async move { reactor.execute(&key, goal("1")).await }
    });
    gate.reached(1).await;
    let mut stop = std::pin::pin!(reactor.finish());
    let early = tokio::time::timeout(Duration::from_millis(50), stop.as_mut());
    assert!(early.await.is_err());
    gate.set(false);
    stop.await?;
    assert_eq!(goals(&reactor, &key).await?, ["1"]);
    writer.await??.ensure_applied()?;
    Ok(())
}

/// They wait in memory, so nobody else would have them later.
#[tokio::test]
async fn a_stop_waits_for_the_links_that_wait_for_each_other() -> Result<()> {
    let reports = Arc::new(Reports::default());
    let (reactor, gate) = gated(Config {
        observer: Some(reports.clone()),
        ..Config::default()
    })?;
    let parent = create(&reactor).await?;
    let children = [create(&reactor).await?, create(&reactor).await?];
    gate.set(true);
    let slow = tokio::spawn({
        let (reactor, parent) = (reactor.clone(), parent.clone());
        async move { reactor.execute(&parent, goal("slow")).await }
    });
    gate.reached(1).await;
    reports.0.lock().unwrap().clear();
    let links = children.each_ref().map(|child| {
        let (reactor, parent, actions) = (reactor.clone(), parent.clone(), link(&parent, child));
        tokio::spawn(async move {
            let job = reactor.submit_attached(&parent, actions, Admission::Local, vec![]);
            job.await
        })
    });
    reports.begun(2).await?;
    links.iter().for_each(|link| link.abort());
    let mut stop = std::pin::pin!(reactor.finish());
    let early = tokio::time::timeout(Duration::from_millis(50), stop.as_mut());
    assert!(early.await.is_err());
    gate.set(false);
    stop.await?;
    slow.await??.ensure_applied()?;
    let parent = reactor.local().get(&parent).await?.context("no parent")?;
    assert_eq!(parent.relationships.len(), children.len());
    Ok(())
}

/// The next commit with a new job waits.
fn pause_accepting(store: &Watched) -> Pause {
    let pause = Pause {
        namespace: "reactor.queue",
        read: Arc::default(),
        resume: Arc::default(),
    };
    *store.gate.lock().unwrap() = Some(pause.clone());
    pause
}

/// With and without other servers of the store.
#[tokio::test]
async fn a_stop_waits_for_a_job_that_the_store_does_not_have_yet() -> Result<()> {
    let alone = Watched::new(Arc::new(MemoryStore::default()));
    for store in [alone, shared()] {
        stop_during_a_commit(store).await?;
    }
    Ok(())
}
/// A large edit gets into the queue at once.
async fn stop_during_a_commit(store: Arc<Watched>) -> Result<()> {
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    let key = create(&reactor).await?;
    let pause = pause_accepting(&store);
    let writer = tokio::spawn({
        let (reactor, key) = (reactor.clone(), key.clone());
        let edits = (0..101).flat_map(|n: usize| goal(&n.to_string())).collect();
        async move { reactor.execute(&key, edits).await }
    });
    pause.read.notified().await;
    assert!(reactor.is_busy());
    let mut stop = std::pin::pin!(reactor.finish());
    let early = tokio::time::timeout(Duration::from_millis(50), stop.as_mut());
    assert!(early.await.is_err());
    pause.resume.notify_one();
    stop.await?;
    assert_eq!(goals(&reactor, &key).await?.len(), 101);
    writer.await??.ensure_applied()?;
    Ok(())
}

/// A client could otherwise fill the memory with edits for a slow document,
/// because it leaves its place at the server when it goes away.
#[tokio::test]
async fn an_edit_that_waits_for_another_one_ends_with_its_caller() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    let key = create(&reactor).await?;
    let pause = pause_accepting(&store);
    let first = tokio::spawn({
        let (reactor, key) = (reactor.clone(), key.clone());
        async move { reactor.submit(&key, goal("1")).await }
    });
    pause.read.notified().await;
    let mut second = Box::pin(reactor.submit(&key, goal("2")));
    assert!(second.as_mut().now_or_never().is_none());
    drop(second);
    pause.resume.notify_one();
    first.await??.readable().await?.ensure_applied()?;
    reactor.finish().await?;
    assert_eq!(goals(&reactor, &key).await?, ["1"]);
    Ok(())
}

/// The duty can be over before the jobs of others end.
#[tokio::test]
async fn a_queue_runs_without_the_duty_of_its_caller() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    let key = create(&reactor).await?;
    let seen = Arc::new(Mutex::new(BTreeSet::new()));
    let noted = seen.clone();
    let _ = store.committing.set(Box::new(move |batch| {
        if Holder::now().turn::<()>().is_some() {
            let names = batch.changes.iter().map(|change| change.0.clone());
            noted.lock().unwrap().extend(names);
        }
    }));
    let changed = || {
        let changed = std::mem::take(&mut *seen.lock().unwrap());
        ["reactor.queue", "reactor.head"].map(|name| changed.contains(name))
    };
    let duty = Holder::of(Arc::new(()));
    let edit = |text| reactor.submit_awaited(&key, goal(text), Admission::Local);
    duty.clone().hold(edit("1")).await?;
    assert_eq!(changed(), [false, true]);
    reactor.accept(&key, goal("2"), Admission::Local).await?;
    duty.clone().hold(reactor.run(&key)).await?;
    assert_eq!(changed(), [false, false]);
    let handle = duty.hold(reactor.submit(&key, goal("3"))).await?;
    handle.readable().await?.ensure_applied()?;
    assert_eq!(changed(), [true, false]);
    assert_eq!(goals(&reactor, &key).await?, ["1", "2", "3"]);
    Ok(())
}

/// The names of the reports about jobs, in their order.
#[derive(Debug, Default)]
struct Reports(Mutex<Vec<String>>);
impl Reports {
    /// Wait until so many jobs go on without their callers.
    async fn begun(&self, count: usize) -> Result<()> {
        let begun = |report: &&String| *report == "begun";
        let all = async {
            while self.0.lock().unwrap().iter().filter(begun).count() < count {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        Ok(tokio::time::timeout(Duration::from_secs(60), all).await?)
    }
}
impl Observer for Reports {
    fn record(&self, value: Observation<'_>) {
        let name = match value {
            Observation::Begun { .. } => "begun".into(),
            Observation::Executed { .. } => "executed".into(),
            Observation::Job { status, .. } => format!("{status:?}"),
            _ => return,
        };
        self.0.lock().unwrap().push(name);
    }
}
#[tokio::test]
async fn an_awaited_edit_is_measured_from_its_start() -> Result<()> {
    let reports = Arc::new(Reports::default());
    let (reactor, gate) = gated(Config {
        observer: Some(reports.clone()),
        ..Config::default()
    })?;
    let key = create(&reactor).await?;
    reports.0.lock().unwrap().clear();
    gate.set(true);
    let writer = tokio::spawn({
        let (reactor, key) = (reactor.clone(), key.clone());
        async move { reactor.execute(&key, goal("1")).await }
    });
    gate.reached(1).await;
    // Nobody hears of a state that is not stored.
    assert_eq!(*reports.0.lock().unwrap(), ["begun"]);
    gate.set(false);
    writer.await??;
    let expected = [
        "begun",
        "Pending",
        "Running",
        "executed",
        "WriteReady",
        "ReadReady",
    ];
    assert_eq!(*reports.0.lock().unwrap(), expected);
    Ok(())
}

#[tokio::test]
async fn a_slow_edit_gets_a_job_that_others_can_find() -> Result<()> {
    let (reactor, gate) = gated(Config {
        read_timeout: Duration::from_millis(100),
        ..Config::default()
    })?;
    let key = create(&reactor).await?;
    gate.set(true);
    let slow = tokio::spawn({
        let (reactor, key) = (reactor.clone(), key.clone());
        async move {
            let handle = reactor.submit_awaited(&key, goal("1"), Admission::Local);
            handle.await
        }
    });
    gate.reached(1).await;
    // This one comes while the first one runs, and stays behind it.
    let second = reactor.submit(&key, goal("2")).await?;
    let handle = slow.await??;
    let job = reactor.job(&handle.id).await?.context("no job")?;
    assert!(!job.status.finished());
    assert!(handle.readable().await.is_err());
    gate.set(false);
    assert!(reactor.settle_writes(Duration::from_secs(60)).await);
    for job in [handle.info().await?, second.readable().await?] {
        assert_eq!(job.status, JobStatus::ReadReady);
        assert_eq!(job.result.context("no result")?.appended, 1);
    }
    assert_eq!(goals(&reactor, &key).await?, ["1", "2"]);
    Ok(())
}

/// Edits of other documents that have all the executors.
async fn fill(reactor: &Reactor, gate: &Gate) -> Result<Vec<WriteHandle>> {
    let mut keys = vec![];
    for _ in 0..reactor.worker_stats().executors {
        keys.push(create(reactor).await?);
    }
    let began = gate.began.load(SeqCst);
    gate.set(true);
    let mut handles = vec![];
    for key in &keys {
        handles.push(reactor.submit(key, goal("fill")).await?);
    }
    gate.reached(began + keys.len()).await;
    Ok(handles)
}
/// So many jobs wait for an executor.
async fn waits(reactor: &Reactor, count: usize) {
    while reactor.worker_stats().waiting != count {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}
/// An edit whose caller waits, in a task of its own.
fn awaited(
    reactor: &Reactor,
    key: &DocumentKey,
    actions: Vec<Action>,
) -> tokio::task::JoinHandle<Result<WriteHandle>> {
    let (reactor, key) = (reactor.clone(), key.clone());
    let edit = async move {
        let edit = reactor.submit_awaited(&key, actions, Admission::Local);
        edit.await
    };
    tokio::spawn(Share::now().hold(edit))
}
/// An edit waits for at most a second, and a slow computer can need longer for
/// what a test does meanwhile.
const TRIES: usize = 10;

#[tokio::test]
async fn an_awaited_edit_waits_for_an_executor_without_a_queue() -> Result<()> {
    let store = Outage::new();
    let (reactor, gate) = gated_over(store.clone(), Config::default())?;
    let key = create(&reactor).await?;
    let mut direct = false;
    for _ in 0..TRIES {
        let filled = fill(&reactor, &gate).await?;
        let commits = store.commits.load(SeqCst);
        let edit = awaited(&reactor, &key, goal("1"));
        waits(&reactor, 1).await;
        // A change of the models does not wait for it.
        drop(reactor.model_update(&reactor.registry(), false).await?);
        gate.set(false);
        let handle = edit.await??;
        handle.readable().await?.ensure_applied()?;
        for handle in &filled {
            handle.readable().await?.ensure_applied()?;
        }
        // One for the end of each job.
        direct = store.commits.load(SeqCst) == commits + 1 + filled.len();
        if direct {
            break;
        }
    }
    assert!(direct);
    // Nobody gives it an executor in this time, so the store gets it.
    fill(&reactor, &gate).await?;
    let handle = awaited(&reactor, &key, goal("2")).await??;
    assert_eq!(handle.info().await?.status, JobStatus::Pending);
    gate.set(false);
    handle.readable().await?.ensure_applied()?;
    assert_eq!(goals(&reactor, &key).await?.last().unwrap(), "2");
    Ok(())
}

/// The edits of a pause stay in the queue, also one that waited before it.
#[tokio::test]
async fn an_edit_that_waits_for_an_executor_sees_a_pause() -> Result<()> {
    let (reactor, gate) = gated(Config::default())?;
    let key = create(&reactor).await?;
    let mut in_time = false;
    for _ in 0..TRIES {
        let count = goals(&reactor, &key).await?.len();
        let filled = fill(&reactor, &gate).await?;
        let began = std::time::Instant::now();
        let edit = awaited(&reactor, &key, goal("1"));
        waits(&reactor, 1).await;
        reactor.pause_queue();
        gate.set(false);
        let handle = edit.await??;
        in_time = began.elapsed() < Duration::from_millis(900);
        for handle in filled {
            handle.readable().await?;
        }
        assert_eq!(handle.info().await?.status, JobStatus::Pending);
        assert_eq!(goals(&reactor, &key).await?.len(), count);
        reactor.resume_queue().await?;
        handle.readable().await?.ensure_applied()?;
        if in_time {
            break;
        }
    }
    assert!(in_time);
    Ok(())
}

/// A job of another document can change this one while an edit waits. Whoever
/// asked for it has the answer, so the edit must not come before it.
#[tokio::test]
async fn an_edit_that_waited_comes_behind_a_job_of_another_document() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let executors = 1;
    let (reactor, gate) = gated_by(
        store,
        Config {
            executors,
            ..Config::default()
        },
    )?;
    let (parent, target) = (create(&reactor).await?, create(&reactor).await?);
    let link = |to: &str| {
        let input = json!({"sourceId":parent.document_id,"targetId":to,"relationshipType":"child"});
        Action::scoped(ph_wire::DOCUMENT, "ADD_RELATIONSHIP", input)
    };
    // Both callers have nothing, so the first name goes first.
    let (first, last) = (Share::edits("a"), Share::edits("b"));
    last.clone().hold(fill(&reactor, &gate)).await?;
    let waited = last.during(|| awaited(&reactor, &parent, vec![link(&target.document_id)]));
    waits(&reactor, 1).await;
    tick().await;
    let model = ph_examples::sprint()?;
    let new = Creation::default().prepare(&model, reactor.identity())?;
    let mut actions = new.actions;
    let mut add = link(&new.key.document_id);
    let identity = reactor.identity();
    identity.sign_for(&parent.document_id, &parent.branch, &mut add, "")?;
    actions.push(add);
    let client = Admission::Client(reactor.subject());
    let job = first.hold(reactor.submit_as(&new.key, actions, client));
    let job = job.await?;
    waits(&reactor, 2).await;
    gate.set(false);
    job.readable().await?.ensure_applied()?;
    waited.await??.readable().await?.ensure_applied()?;
    let history = reactor.history(&parent).await?;
    let rows: Vec<_> = history.stream(ph_wire::DOCUMENT).iter().collect();
    let links = rows
        .iter()
        .filter_map(|row| row.action.input["targetId"].as_str());
    assert_eq!(
        links.collect::<Vec<_>>(),
        [&new.key.document_id, &target.document_id]
    );
    assert!(rows.iter().all(|row| row.skip == 0));
    Ok(())
}

/// Another server could change the queue meanwhile, so nobody waits before it.
#[tokio::test]
async fn edits_keep_their_order_on_a_shared_store() -> Result<()> {
    let (reactor, gate) = gated_over(shared(), Config::default())?;
    let key = create(&reactor).await?;
    fill(&reactor, &gate).await?;
    let first = awaited(&reactor, &key, goal("1"));
    // It waits in the queue, or without one.
    waits(&reactor, 1).await;
    let second = awaited(&reactor, &key, goal("2"));
    let second = second.await??;
    gate.set(false);
    first.await??.readable().await?.ensure_applied()?;
    second.readable().await?.ensure_applied()?;
    assert_eq!(goals(&reactor, &key).await?, ["1", "2"]);
    Ok(())
}

/// The caller that began the queue of a document has many other edits.
#[tokio::test]
async fn a_document_takes_the_turns_of_its_last_caller() -> Result<()> {
    // With another executor, the other documents could all go on while the first
    // job of this one runs.
    let config = Config {
        executors: 1,
        ..Config::default()
    };
    let (reactor, gate) = gated_by(Arc::new(MemoryStore::default()), config)?;
    let both = create(&reactor).await?;
    let mut keys = vec![];
    for _ in 0..12 {
        keys.push(create(&reactor).await?);
    }
    let (busy, other) = (Share::edits("busy"), Share::edits("other"));
    let edit = |share: &Share, key: &DocumentKey, text: &str| {
        let (share, reactor, key) = (share.clone(), reactor.clone(), key.clone());
        let actions = goal(text);
        async move { share.hold(reactor.submit(&key, actions)).await }
    };
    fill(&reactor, &gate).await?;
    let mut events = reactor.subscribe();
    let mut handles = vec![edit(&busy, &both, "busy").await?];
    for key in &keys {
        handles.push(edit(&busy, key, "busy").await?);
    }
    let last = edit(&other, &both, "other").await?;
    waits(&reactor, 13).await;
    gate.set(false);
    let mut before = 0;
    loop {
        if let Event::Job { id, status, .. } = events.recv().await?
            && status == JobStatus::Running
        {
            if id == last.id {
                break;
            }
            before += usize::from(handles.iter().any(|handle| handle.id == id));
        }
    }
    assert!(before < 8, "{before}");
    for handle in handles {
        handle.readable().await?;
    }
    Ok(())
}

#[tokio::test]
async fn one_caller_with_many_edits_waits_for_itself() -> Result<()> {
    let (reactor, gate) = gated(Config::default())?;
    let mut documents = vec![];
    for _ in 0..12 {
        documents.push(create(&reactor).await?);
    }
    let last = documents.pop().context("no document")?;
    fill(&reactor, &gate).await?;
    let mut events = reactor.subscribe();
    let mut busy = vec![];
    for key in &documents {
        let edit = reactor.submit(key, goal("busy"));
        busy.push(Share::edits("busy").hold(edit).await?);
    }
    let other = Share::edits("other").hold(reactor.submit(&last, goal("other")));
    let other = other.await?;
    gate.set(false);
    other.readable().await?.ensure_applied()?;
    for handle in &busy {
        handle.readable().await?.ensure_applied()?;
    }
    let mut order = vec![];
    while order.len() <= busy.len() {
        if let Event::Job { id, status, .. } = events.recv().await?
            && status == JobStatus::Running
            && (id == other.id || busy.iter().any(|handle| handle.id == id))
        {
            order.push(id);
        }
    }
    let place = order.iter().position(|id| *id == other.id);
    assert!(place.is_some_and(|place| place < 3), "{place:?}");
    Ok(())
}

fn shared() -> Arc<Watched> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    store.shares.store(true, SeqCst);
    store
}
/// Another server can accept an edit with an earlier time while an awaited one
/// runs. If it sorted before that one, the log would have the awaited one again,
/// and it would move after its answer.
#[tokio::test]
async fn an_awaited_edit_sees_an_edit_that_waits_on_another_server() -> Result<()> {
    let store = shared();
    let (one, gate) = gated_over(store.clone(), Config::default())?;
    let (two, _) = gated_over(store.clone(), Config::default())?;
    let key = create(&one).await?;
    let earlier = goal("other");
    tokio::time::sleep(Duration::from_millis(5)).await;
    gate.set(true);
    let awaited = tokio::spawn({
        let (reactor, key) = (one.clone(), key.clone());
        async move { reactor.execute(&key, goal("awaited")).await }
    });
    gate.reached(1).await;
    let other = two.accept(&key, earlier, Admission::Local).await?;
    gate.set(false);
    awaited.await??.ensure_applied()?;
    two.run(&key).await?;
    other.readable().await?.ensure_applied()?;
    assert_eq!(goals(&one, &key).await?, ["other", "awaited"]);
    Ok(())
}

/// Runs `later` while a new write of `other` waits right before its commit.
async fn overtake<T: Send + 'static>(
    store: &Watched,
    other: impl Future<Output = Result<T>> + Send + 'static,
    later: impl Future<Output = Result<()>>,
) -> Result<T> {
    let (read, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    *store.gate.lock().unwrap() = Some(Pause {
        namespace: "reactor.job",
        read: read.clone(),
        resume: resume.clone(),
    });
    let other = tokio::spawn(other);
    read.notified().await;
    later.await?;
    tick().await;
    resume.notify_one();
    other.await?
}
fn now() -> i64 {
    Action::new("NOW", json!({})).own_time().unwrap()
}
/// Wait until the clock shows another millisecond.
async fn tick() {
    let begin = now();
    while now() == begin {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}
fn grant(id: &str) -> Vec<Action> {
    let grant = json!({"id":id, "effect":"allow", "description":"",
        "principal":{"address":"0xabc"}, "capability":{"can":"read"}});
    vec![Action::scoped(
        "auth",
        "SET_GRANT",
        json!({ "grant": grant }),
    )]
}
/// The names of the goals and grants. An operation that moved is there twice.
async fn names(reactor: &Reactor, key: &DocumentKey, scope: &str) -> Result<Vec<String>> {
    let history = reactor.history(key).await?;
    let names = history.stream(scope).iter().filter_map(|row| {
        let input = &row.action.input;
        input["goal"].as_str().or(input["grant"]["id"].as_str())
    });
    Ok(names
        .filter(|name| *name != "future")
        .map(str::to_owned)
        .collect())
}
/// A client with a wrong clock wrote this one. It stays the last operation.
fn from_the_future(mut action: Action) -> Result<Action> {
    action.set_own_time(now() + 60_000)?;
    action.keep_time();
    Ok(action)
}

/// The awaited one ends after the other server looked at the document, and
/// before the commit there.
#[tokio::test]
async fn an_edit_sees_an_awaited_one_that_another_server_just_stored() -> Result<()> {
    let store = shared();
    let identity = Identity::ephemeral();
    let open = || {
        let reactor = Reactor::builder(ph_examples::registry()?);
        let reactor = reactor.identity(identity.clone());
        reactor.store(store.clone()).build()
    };
    let (one, two) = (open()?, open()?);
    let edits: [(&str, New); 2] = [("global", goal), ("auth", grant)];
    let futures = [None, Some(goal as New), Some(grant)];
    let cases = futures.into_iter().enumerate();
    for (future, (scope, new)) in cases.flat_map(|future| edits.map(|edit| (future, edit))) {
        for kind in ["queued", "batch", "awaited"] {
            let key = create(&one).await?;
            if let Some(wrong) = future.1 {
                let wrong = wrong("future").into_iter().map(from_the_future);
                let wrong = one.execute(&key, wrong.collect::<Result<_>>()?).await?;
                wrong.ensure_applied()?;
            }
            let earlier = new("other");
            tick().await;
            let (server, document) = (two.clone(), key.clone());
            let other = async move {
                match kind {
                    "queued" => server.submit(&document, earlier).await?.readable().await,
                    "awaited" => server.execute(&document, earlier).await,
                    _ => {
                        let plan = Plan {
                            key: "one".into(),
                            document_id_or_slug: document.document_id.clone(),
                            branch: None,
                            scope: scope.into(),
                            actions: earlier,
                            depends_on: vec![],
                        };
                        let batch = server.submit_batch(vec![plan], Admission::Local).await?;
                        let (_, job) = batch.wait().await?.pop_first().context("no job")?;
                        Ok(job)
                    }
                }
            };
            let awaited = async {
                let job = one.execute(&key, new("awaited")).await?;
                job.ensure_applied()?;
                Ok(())
            };
            let job = overtake(&store, other, awaited).await?;
            job.ensure_applied()?;
            let names = names(&one, &key, scope).await?;
            assert_eq!(names, ["awaited", "other"], "{kind} {scope} {}", future.0);
        }
    }
    Ok(())
}

/// The other server admitted this change of rights before it knew the last one.
#[tokio::test]
async fn a_refused_change_of_rights_comes_behind_one_from_the_future() -> Result<()> {
    let store = shared();
    let identity = Identity::ephemeral();
    let open = || {
        let reactor = Reactor::builder(ph_examples::registry()?);
        let reactor = reactor.identity(identity.clone());
        reactor.store(store.clone()).build()
    };
    let (one, two) = (open()?, open()?);
    for awaited in [false, true] {
        let key = create(&one).await?;
        let (server, document) = (two.clone(), key.clone());
        let other = async move {
            match awaited {
                true => server.execute(&document, grant("other")).await,
                false => {
                    let other = server.submit(&document, grant("other")).await?;
                    other.readable().await
                }
            }
        };
        let faster = async {
            let wrong = grant("faster").into_iter().map(from_the_future);
            let job = one.execute(&key, wrong.collect::<Result<_>>()?).await?;
            job.ensure_applied()
        };
        let job = overtake(&store, other, faster).await?;
        job.ensure_applied()?;
        assert_eq!(names(&one, &key, "auth").await?, ["faster", "other"]);
    }
    Ok(())
}

/// An operation from the future hides the times of the others. An edit that
/// somebody prepared before the last one was stored still comes after it.
#[tokio::test]
async fn new_edits_keep_their_order_beside_an_operation_from_the_future() -> Result<()> {
    for store in [shared(), Watched::new(Arc::new(MemoryStore::default()))] {
        let reactor = Reactor::builder(ph_examples::registry()?).store(store);
        let reactor = reactor.build()?;
        let key = create(&reactor).await?;
        let wrong = goal("future").into_iter().map(from_the_future);
        let wrong = reactor.execute(&key, wrong.collect::<Result<_>>()?).await?;
        wrong.ensure_applied()?;
        for (scope, new) in [("global", goal as New), ("auth", grant)] {
            let early = ["2", "3", "4"].map(new);
            tick().await;
            reactor.execute(&key, new("1")).await?.ensure_applied()?;
            let [second, third, fourth] = early;
            tick().await;
            reactor.execute(&key, second).await?.ensure_applied()?;
            tick().await;
            let plan = |name: &str, actions| Plan {
                key: name.into(),
                document_id_or_slug: key.document_id.clone(),
                branch: None,
                scope: scope.into(),
                actions,
                depends_on: vec![],
            };
            let plans = vec![plan("third", third), plan("fourth", fourth)];
            let batch = reactor.submit_batch(plans, Admission::Local).await?;
            for job in batch.wait().await?.into_values() {
                job.ensure_applied()?;
            }
            let names = names(&reactor, &key, scope).await?;
            assert_eq!(names, ["1", "2", "3", "4"], "{scope}");
        }
    }
    Ok(())
}

/// The one from the future still waits, so also the queue tells only its time.
#[tokio::test]
async fn a_batch_keeps_its_order_behind_a_job_from_the_future() -> Result<()> {
    let reactor = Reactor::builder(ph_examples::registry()?).build()?;
    for _ in 0..3 {
        let key = create(&reactor).await?;
        // Of two with the same time, the one with the lower ID is first. So the
        // last one of the batch would win.
        let mut early = ["4", "3", "2", "1"].map(goal);
        early.reverse();
        tick().await;
        reactor.pause_queue();
        let wrong = goal("future").into_iter().map(from_the_future);
        let wrong = reactor.submit(&key, wrong.collect::<Result<_>>()?).await?;
        let plans = early.into_iter().enumerate().map(|(n, actions)| Plan {
            key: n.to_string(),
            document_id_or_slug: key.document_id.clone(),
            branch: None,
            scope: "global".into(),
            actions,
            depends_on: vec![],
        });
        let batch = reactor.submit_batch(plans.collect(), Admission::Local);
        let batch = batch.await?;
        reactor.resume_queue().await?;
        wrong.readable().await?.ensure_applied()?;
        for job in batch.wait().await?.into_values() {
            job.ensure_applied()?;
        }
        assert_eq!(names(&reactor, &key, "global").await?, ["1", "2", "3", "4"]);
    }
    Ok(())
}

/// Whoever sends it again, and in whatever way.
#[tokio::test]
async fn an_edit_that_is_stored_is_not_applied_again() -> Result<()> {
    let store = shared();
    let open = || {
        let reactor = Reactor::builder(ph_examples::registry()?);
        reactor.store(store.clone()).build()
    };
    let (one, two) = (open()?, open()?);
    let key = create(&one).await?;
    let sent = goal("once");
    one.execute(&key, sent.clone()).await?.ensure_applied()?;
    let stored = one.history(&key).await?.stream("global")[0].action.clone();
    one.execute(&key, goal("later")).await?.ensure_applied()?;
    for reactor in [&one, &two] {
        let direct = reactor.execute(&key, vec![stored.clone()]).await?;
        let queued = reactor.submit(&key, vec![stored.clone()]).await?;
        for job in [direct, queued.readable().await?] {
            let result = job.result.context("no result")?;
            assert_eq!((result.appended, result.duplicates), (0, 1));
        }
        assert_eq!(goals(reactor, &key).await?, ["once", "later"]);
    }
    Ok(())
}

/// Reactors with one store are like servers that share a database.
#[tokio::test]
async fn awaited_edits_of_two_servers_are_all_there_once() -> Result<()> {
    let store = shared();
    let open = || {
        let reactor = Reactor::builder(ph_examples::registry()?);
        reactor.store(store.clone()).build()
    };
    let (one, two) = (open()?, open()?);
    let key = create(&one).await?;
    let write = async |reactor: &Reactor, name: &str| -> Result<()> {
        for n in 0..20 {
            let job = reactor
                .execute(&key, goal(&format!("{name}{n:02}")))
                .await?;
            job.ensure_applied()?;
        }
        Ok(())
    };
    futures::try_join!(write(&one, "a"), write(&two, "b"), write(&two, "c"))?;
    let found = goals(&one, &key).await?;
    assert_eq!(found.len(), 60);
    for name in ["a", "b", "c"] {
        let own: Vec<_> = found.iter().filter(|goal| goal.starts_with(name)).collect();
        assert!(own.is_sorted() && own.len() == 20, "{own:?}");
    }
    Ok(())
}

/// A job that the store took waits for room. Nobody else has to wait with it.
#[tokio::test]
async fn a_job_without_room_on_the_disk_holds_up_no_caller() -> Result<()> {
    const QUICK: Duration = Duration::from_secs(10);
    let store = Outage::new();
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let reactor = reactor.build()?;
    let (full, other) = (create(&reactor).await?, create(&reactor).await?);
    store.judge("too much", Fate::NoRoom);
    let first = reactor.submit(&full, goal("too much")).await?;
    let mut behind = vec![];
    for _ in 0..100 {
        behind.push(reactor.submit(&full, goal("behind")).await?);
    }
    let plan = |key: &DocumentKey, name: &str, after: &[&str]| Plan {
        key: name.into(),
        document_id_or_slug: key.document_id.clone(),
        scope: "global".into(),
        branch: None,
        actions: goal(name),
        depends_on: after.iter().map(|&name| name.to_owned()).collect(),
    };
    let plans = vec![plan(&full, "one", &[]), plan(&other, "two", &["one"])];
    let batch = reactor.submit_batch(plans, Admission::Local).await?;
    let last = &batch.jobs[1].1;
    for handle in [&first, &behind[99], last] {
        let ended = tokio::time::timeout(QUICK, handle.readable()).await?;
        let error = ended.err().context("the job ended without room")?;
        let known = error.downcast_ref::<Unanswered>();
        assert_eq!(known.map(|known| &known.job), Some(&handle.id));
        assert!(error.chain().any(|cause| {
            let store = cause.downcast_ref::<StoreError>();
            store.is_some_and(StoreError::is_full)
        }));
    }
    // The store gets nothing of one more edit.
    let commits = async || store.inner.scan("reactor.input", "", None, 1000).await;
    let before = commits().await?.len();
    let refused = reactor.submit_awaited(&full, goal("refused"), Admission::Local);
    let error = refused.await.err().context("it must not wait")?;
    let error = error.downcast_ref::<StoreError>();
    assert!(error.is_some_and(StoreError::is_full), "{error:?}");
    assert_eq!(commits().await?.len(), before);

    // The queue goes on by itself. After its first job nobody hears of the disk
    // any more, however long the others need.
    store.heal();
    let ended = async { while first.readable().await.is_err() {} };
    tokio::time::timeout(QUICK, ended).await?;
    behind[99].readable().await?;
    last.readable().await?;
    let after = reactor.submit_awaited(&full, goal("after"), Admission::Local);
    after.await?.readable().await?;
    let goals = goals(&reactor, &full).await?;
    assert_eq!(goals.len(), 103);
    assert_eq!(goals.last().map(String::as_str), Some("after"));
    Ok(())
}
