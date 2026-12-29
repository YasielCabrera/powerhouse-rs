//! A journal that writes several commits at once. The executor works ahead of
//! it, and nobody may learn about a change that is not in the journal yet.
use crate::idle;
use anyhow::Result;
use async_trait::async_trait;
use ph_reactor::{Action, Admission, Creation, DocumentKey, Event, Job, JobStatus, Reactor};
use ph_store::{
    Commit, StoreError,
    journal::{Delta, Journal, JournalStore, Loaded},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
};
use tokio::sync::Semaphore;

struct Tape {
    data: Mutex<(usize, Delta)>,
    /// One permit for each write that may end.
    writes: Semaphore,
    fail: AtomicBool,
    groups: bool,
    most: Option<u64>,
}
impl Default for Tape {
    fn default() -> Self {
        let empty = Delta {
            head: "0".into(),
            ..Default::default()
        };
        Self {
            data: Mutex::new((0, empty)),
            writes: Semaphore::new(Semaphore::MAX_PERMITS),
            fail: AtomicBool::new(false),
            groups: true,
            most: None,
        }
    }
}
#[async_trait]
impl Journal for Tape {
    fn groups(&self) -> bool {
        self.groups
    }
    fn most_bytes(&self) -> Option<u64> {
        self.most
    }
    async fn load(&self) -> ph_store::Result<Loaded> {
        let tape = self.data.lock().unwrap();
        Ok(Loaded {
            version: 1,
            position: tape.0.to_string(),
            data: tape.1.clone().decode()?,
        })
    }
    async fn persist(&self, expected: &str, changes: Delta) -> ph_store::Result<String> {
        self.writes.acquire().await.expect("open").forget();
        if self.fail.load(SeqCst) {
            return Err(StoreError::Backend("the disk is full".into()));
        }
        let mut tape = self.data.lock().unwrap();
        assert_eq!(expected, tape.0.to_string());
        let mut records: BTreeMap<_, _> = std::mem::take(&mut tape.1.records)
            .into_iter()
            .map(|(namespace, key, body)| ((namespace, key), body))
            .collect();
        for (namespace, key, body) in changes.records {
            assert!(!body.is_empty());
            records.insert((namespace, key), body);
        }
        for name in &changes.forgotten {
            records.remove(name);
        }
        let records = records.into_iter().map(|((ns, key), body)| (ns, key, body));
        tape.1.records = records.collect();
        tape.1.events.extend(changes.events);
        tape.1.head = changes.head;
        tape.0 += 1;
        Ok(tape.0.to_string())
    }
}
impl Tape {
    fn written(&self) -> usize {
        self.data.lock().unwrap().0
    }
    /// What the next owner of this journal finds.
    fn job(&self, id: &str) -> Option<Job> {
        let tape = self.data.lock().unwrap();
        let (_, _, body) = tape
            .1
            .records
            .iter()
            .find(|(namespace, key, _)| namespace == "reactor.job" && key == id)?;
        let record: Value = serde_json::from_str(body).unwrap();
        Some(serde_json::from_value(record["value"].clone()).unwrap())
    }
}
async fn open(tape: &Arc<Tape>) -> Result<Reactor> {
    Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(JournalStore::open(tape.clone()).await?))
        .build()
}
async fn sprint(r: &Reactor) -> Result<DocumentKey> {
    let job = r.create(ph_examples::SPRINT, Creation::default()).await?;
    let key = job.document().await?.key();
    idle::idle(r).await;
    Ok(key)
}
fn task(n: usize) -> Vec<Action> {
    let input = json!({"id":format!("task-{n}"),"title":format!("Task {n}")});
    vec![Action::new("ADD_TASK", input)]
}
fn tasks(document: &ph_reactor::Document) -> usize {
    document.state["global"]["tasks"].as_array().unwrap().len()
}

#[tokio::test]
async fn a_burst_shares_writes_and_every_report_is_in_the_journal() -> Result<()> {
    const EDITS: usize = 120;
    let tape = Arc::new(Tape::default());
    let r = open(&tape).await?;
    let key = sprint(&r).await?;
    let before = tape.written();
    let mut events = r.subscribe();
    let mut edits = tokio::task::JoinSet::new();
    for n in 0..EDITS {
        let (r, key, tape) = (r.clone(), key.clone(), tape.clone());
        edits.spawn(async move {
            let handle = r.submit(&key, task(n)).await?;
            assert!(tape.job(&handle.id).is_some());
            handle.readable().await?;
            assert_eq!(tape.job(&handle.id).unwrap().status, JobStatus::ReadReady);
            anyhow::Ok(())
        });
    }
    let mut seen = BTreeMap::<String, Vec<JobStatus>>::new();
    let mut updates = 0;
    while seen.values().filter(|all| all.len() == 4).count() < EDITS {
        match events.recv().await? {
            Event::Job { id, status, .. } => {
                let stored = tape.job(&id).expect("an event before its write");
                assert!(stored.status == status || stored.status.finished());
                seen.entry(id).or_default().push(status);
            }
            Event::Document { .. } => updates += 1,
            _ => (),
        }
    }
    while let Some(edit) = edits.join_next().await {
        edit??;
    }
    assert_eq!(updates, EDITS);
    for statuses in seen.values() {
        use JobStatus::{Pending, ReadReady, Running, WriteReady};
        assert_eq!(*statuses, [Pending, Running, WriteReady, ReadReady]);
    }
    // Each edit makes four commits. This journal is much faster than a disk,
    // so the groups are small here.
    let writes = tape.written() - before;
    assert!(writes < 3 * EDITS, "{writes} writes for {EDITS} edits");
    assert_eq!(
        tasks(&open(&tape).await?.local().require(&key).await?),
        EDITS
    );
    Ok(())
}

#[tokio::test]
async fn an_import_that_the_journal_cannot_take_leaves_the_store_open() -> Result<()> {
    let source = open(&Arc::default()).await?;
    let from = sprint(&source).await?;
    source
        .execute(&from, (0..200).flat_map(task).collect())
        .await?;
    let rows = source.store().feed(0, 500).await?;
    let rows: Result<Vec<_>> = rows.iter().map(ph_reactor::event_row).collect();
    let actions = rows?.into_iter().map(|row| row.operation.action).collect();

    let tape = Arc::new(Tape {
        groups: false,
        most: Some(100_000),
        ..Default::default()
    });
    let r = open(&tape).await?;
    let key = sprint(&r).await?;
    let kind = ph_examples::SPRINT.to_owned();
    let error = r.import_history(&from, kind, actions).await.err().unwrap();
    let error = format!("{error:#}");
    assert!(error.contains("WriteRefusedError"), "{error}");
    assert!(error.contains("can have 100000 bytes"), "{error}");
    r.submit(&key, task(0)).await?.readable().await?;
    let next = open(&tape).await?;
    assert_eq!(tasks(&next.local().require(&key).await?), 1);
    assert!(next.local().get(&from).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn an_edit_is_not_reported_while_its_write_runs() -> Result<()> {
    let tape = Arc::new(Tape::default());
    let r = open(&tape).await?;
    let key = sprint(&r).await?;
    let mut events = r.subscribe();
    tape.writes.forget_permits(Semaphore::MAX_PERMITS);
    let submit = tokio::spawn({
        let (r, key) = (r.clone(), key.clone());
        async move { r.submit(&key, task(0)).await }
    });
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    assert!(!submit.is_finished());
    assert!(events.try_recv().is_err());
    // The job is durable after this write. Its result needs another one.
    tape.writes.add_permits(1);
    let handle = submit.await??;
    let id = handle.id.clone();
    let pending = events.recv().await?;
    assert!(matches!(pending, Event::Job { status, .. } if status == JobStatus::Pending));
    let readable = tokio::spawn(async move { handle.readable().await });
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    assert!(!readable.is_finished());
    assert!(events.try_recv().is_err());
    assert_eq!(r.job(&id).await?.unwrap().status, JobStatus::Pending);
    assert_eq!(tasks(&r.local().require(&key).await?), 0);
    tape.writes.add_permits(Semaphore::MAX_PERMITS / 2);
    readable.await??;
    assert_eq!(tasks(&r.local().require(&key).await?), 1);
    Ok(())
}

#[tokio::test]
async fn the_owner_can_follow_a_creation_before_its_write() -> Result<()> {
    let tape = Arc::new(Tape::default());
    let r = open(&tape).await?;
    tape.writes.forget_permits(Semaphore::MAX_PERMITS);
    tape.writes.add_permits(1);
    let job = r.create(ph_examples::SPRINT, Creation::default()).await?;
    let pending = r.local().job(&job.id).await?.expect("the owner's job");
    assert_eq!(pending.status, JobStatus::Pending);
    assert!(r.local().get(&pending.key()).await?.is_none());
    let other = ph_reactor::Subject {
        key: Some("did:key:someone-else".into()),
        address: None,
    };
    assert!(r.view(other).job(&job.id).await?.is_none());
    tape.writes.add_permits(Semaphore::MAX_PERMITS / 2);
    job.document().await?;
    Ok(())
}

#[tokio::test]
async fn no_edit_of_a_failed_write_is_reported() -> Result<()> {
    let tape = Arc::new(Tape::default());
    let r = open(&tape).await?;
    let key = sprint(&r).await?;
    let mut events = r.subscribe();
    tape.fail.store(true, SeqCst);
    let mut edits = tokio::task::JoinSet::new();
    for n in 0..20 {
        let (r, key) = (r.clone(), key.clone());
        edits.spawn(async move { r.submit(&key, task(n)).await });
    }
    while let Some(edit) = edits.join_next().await {
        let edit = edit?;
        assert!(format!("{:#}", edit.err().expect("a lost edit")).contains("disk is full"));
    }
    assert!(events.try_recv().is_err());
    assert!(r.local().get(&key).await.is_err());
    tape.fail.store(false, SeqCst);
    assert_eq!(tasks(&open(&tape).await?.local().require(&key).await?), 0);
    Ok(())
}

/// The browser has such a store, and its worker opens it in the same way.
#[tokio::test]
async fn a_job_that_the_store_refuses_does_not_stop_a_start() -> Result<()> {
    let tape = Arc::new(Tape::default());
    let r = open(&tape).await?;
    let (key, other) = (sprint(&r).await?, sprint(&r).await?);
    let refused = r.accept(&key, task(1), Admission::Local).await?.id;
    let next = r.accept(&key, task(2), Admission::Local).await?.id;
    let elsewhere = r.accept(&other, task(3), Admission::Local).await?.id;
    // An earlier version accepted this action.
    let grant = json!({
        "id":"g", "description":"", "effect":"allow",
        "principal":{"group":"a\0b"}, "capability":{"can":"read"}
    });
    let mut action = Action::scoped("auth", "SET_GRANT", json!({ "grant": grant }));
    r.identity()
        .sign_for(&key.document_id, &key.branch, &mut action, "")?;
    let mut input = r
        .store()
        .get("reactor.input", &refused)
        .await?
        .value
        .unwrap();
    input["actions"] = json!([action]);
    let mut batch = Commit::default();
    batch.put("reactor.input", &refused, input);
    r.store().commit(batch).await?;

    let r = open(&tape).await?;
    assert_eq!(r.recover().await?, 3);
    let job = tape.job(&refused).unwrap();
    assert_eq!(job.status, JobStatus::Failed);
    assert_eq!(job.error_name.as_deref(), Some("WriteRefusedError"));
    for id in [&next, &elsewhere] {
        assert_eq!(tape.job(id).unwrap().status, JobStatus::ReadReady);
    }
    assert_eq!(r.execute(&key, task(4)).await?.status, JobStatus::ReadReady);
    assert_eq!(tasks(&r.local().require(&key).await?), 2);
    Ok(())
}
