//! An erasure costs what its document costs, whatever else the server has.
use crate::watched::Watched;
use anyhow::{Context, Result};
use ph_reactor::{Action, Admission, Creation, DocumentKey, MemoryStore, Plan, Reactor, Store};
use ph_store::{Commit, Entry};
use ph_wire::Relationship;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering::SeqCst},
};
use uuid::{NoContext, Timestamp, Uuid};

const JOB: &str = "reactor.job";

fn open() -> Result<(Arc<Watched>, Reactor)> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let r = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    Ok((store, r))
}
async fn create(r: &Reactor, kind: &str) -> Result<DocumentKey> {
    let job = r.create(kind, Creation::default()).await?;
    Ok(job.document().await?.key())
}
async fn link(r: &Reactor, kind: &str, from: &DocumentKey, to: &DocumentKey) -> Result<()> {
    let link = Relationship::new(from, &to.document_id, "child");
    let action = link.action(&format!("{kind}_RELATIONSHIP"));
    r.execute(from, vec![action]).await?.ensure_applied()
}
async fn delete(r: &Reactor, key: &DocumentKey) -> Result<()> {
    let input = json!({"documentId":key.document_id});
    let delete = Action::scoped("document", "DELETE_DOCUMENT", input);
    r.execute(key, vec![delete]).await?.ensure_applied()
}
async fn rows(store: &Watched, namespace: &str) -> Result<Vec<Entry>> {
    let (mut rows, mut after) = (vec![], None::<String>);
    loop {
        let page = store.scan(namespace, "", after.as_deref(), 1024).await?;
        let Some(last) = page.last() else {
            return Ok(rows);
        };
        after = Some(last.key.clone());
        rows.extend(page);
    }
}
fn renamed(row: &Entry, from: &DocumentKey, to: &DocumentKey) -> Result<(String, Value)> {
    let key = row.key.replace(&from.storage_key(), &to.storage_key());
    let text = row.value.to_string();
    let text = text.replace(&from.document_id, &to.document_id);
    Ok((key, serde_json::from_str(&text)?))
}
/// Copies of the records of a document and of its place in a drive.
async fn add_others(store: &Watched, like: &DocumentKey, count: usize) -> Result<()> {
    let namespaces = ["reactor.head", "reactor.view", "reactor.link-incoming"];
    let mut found = vec![];
    for namespace in namespaces {
        let rows = rows(store, namespace).await?.into_iter();
        let mut rows = rows.filter(|row| row.key.starts_with(&like.storage_key()));
        found.push((namespace, rows.next().context("missing record")?));
    }
    let mut batch = Commit::default();
    for n in 0..count {
        let other = DocumentKey::main(format!("other-{n}"));
        for (namespace, row) in &found {
            let (key, value) = renamed(row, like, &other)?;
            batch.put(*namespace, key, value);
        }
    }
    store.commit(batch).await?;
    Ok(())
}
/// Receipts like the ones of a document, for this one.
async fn add_receipts(
    store: &Watched,
    like: &DocumentKey,
    key: &DocumentKey,
    count: usize,
    at: u64,
) -> Result<()> {
    let of = |row: &Entry| row.value["documentId"] == like.document_id.as_str();
    let found = rows(store, JOB).await?.into_iter().find(of);
    let found = found.context("missing receipt")?;
    let mut batch = Commit::default();
    for _ in 0..count {
        let (_, mut job) = renamed(&found, like, key)?;
        let id = Uuid::new_v7(Timestamp::from_unix(NoContext, at, 0)).to_string();
        job["id"] = json!(id);
        batch.put(JOB, id, job);
    }
    store.commit(batch).await?;
    Ok(())
}
fn now() -> u64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    now.unwrap().as_secs()
}
async fn receipts_of(store: &Watched, key: &DocumentKey) -> Result<usize> {
    let rows = rows(store, JOB).await?.into_iter();
    let id = &key.document_id;
    Ok(rows
        .filter(|row| row.value.to_string().contains(id))
        .count())
}
async fn erase(store: &Watched, r: &Reactor, id: &str) -> Result<BTreeMap<String, usize>> {
    store.take_namespaces();
    r.purge(id).await?;
    Ok(store.take_namespaces())
}

#[tokio::test]
async fn an_erasure_does_not_read_the_other_documents() -> Result<()> {
    let mut seen = vec![];
    for others in [100, 5000] {
        let (store, r) = open()?;
        let drive = create(&r, ph_examples::DRIVE).await?;
        let elsewhere = create(&r, ph_examples::DRIVE).await?;
        let shared = create(&r, ph_examples::SPRINT).await?;
        let only = create(&r, ph_examples::SPRINT).await?;
        let kept = create(&r, ph_examples::SPRINT).await?;
        for (from, to) in [
            (&drive, &shared),
            (&drive, &only),
            (&elsewhere, &shared),
            (&elsewhere, &kept),
        ] {
            link(&r, "ADD", from, to).await?;
        }
        add_others(&store, &kept, others).await?;
        for key in [&drive, &only] {
            delete(&r, key).await?;
        }
        // The exclusive child goes first.
        let error = r.purge(&drive.document_id).await.unwrap_err().to_string();
        assert!(error.contains(&only.document_id), "{error}");
        let mut reads = vec![];
        for key in [&only, &drive] {
            reads.push(erase(&store, &r, &key.document_id).await?);
        }
        assert!(r.local().get(&shared).await?.is_some());
        seen.push(reads);
    }
    assert_eq!(seen[0], seen[1]);
    Ok(())
}

#[tokio::test]
async fn an_erasure_reads_the_receipts_once_and_in_pages() -> Result<()> {
    const OTHERS: usize = 3000;
    const OWN: usize = 2500;
    let mut asked = vec![];
    for others in [0, OTHERS] {
        let (store, r) = open()?;
        let key = create(&r, ph_examples::SPRINT).await?;
        let other = create(&r, ph_examples::SPRINT).await?;
        delete(&r, &key).await?;
        add_receipts(&store, &other, &key, OWN, now()).await?;
        add_receipts(&store, &other, &other, others, now()).await?;
        // The first commit of the erasure loses against another one.
        *store.rival.lock().unwrap() = Some(("reactor.head".into(), key.storage_key()));
        store.take_reads();
        let read = erase(&store, &r, &key.document_id).await?;
        assert!(store.rival.lock().unwrap().is_none());
        asked.push(store.take_reads());
        // Each of its own ones is read again before it is deleted.
        assert!(read[JOB] < others + 3 * OWN, "{read:?}");
        assert_eq!(receipts_of(&store, &key).await?, 0);
        assert_eq!(receipts_of(&store, &other).await?, others + 1);
    }
    let pages = asked[1] - asked[0];
    assert!(
        (OTHERS / 256..=OTHERS / 256 + 1).contains(&pages),
        "{pages}"
    );
    Ok(())
}

#[tokio::test]
async fn a_stopped_erasure_goes_on_with_the_receipts() -> Result<()> {
    let (store, r) = open()?;
    let key = create(&r, ph_examples::SPRINT).await?;
    let other = create(&r, ph_examples::SPRINT).await?;
    add_receipts(&store, &other, &other, 1000, now() - 7200).await?;
    store.take_namespaces();
    while r.search_receipts(&key.document_id).await? {}
    assert!(store.take_namespaces()[JOB] >= 1000);
    // A document without a job never had a receipt.
    assert!(!r.search_receipts("unknown").await?);
    assert_eq!(store.take_namespaces().get(JOB), None);

    // It does not miss the jobs since then.
    delete(&r, &key).await?;
    let read = erase(&store, &r, &key.document_id).await?;
    // Only the last hour is read again.
    assert!(read[JOB] < 100, "{read:?}");
    assert_eq!(receipts_of(&store, &key).await?, 0);
    assert!(!r.search_receipts(&key.document_id).await?);
    Ok(())
}

#[tokio::test]
async fn an_erasure_keeps_the_list_of_a_batch_for_its_other_jobs() -> Result<()> {
    let (store, r) = open()?;
    let (a, b) = (
        create(&r, ph_examples::SPRINT).await?,
        create(&r, ph_examples::SPRINT).await?,
    );
    let plan = |key: &DocumentKey, name: &str| -> Result<Plan> {
        let goal = Action::new("SET_GOAL", json!({"goal":name}));
        Ok(serde_json::from_value(json!({
            "key":name,"documentIdOrSlug":key.document_id,"actions":[goal],"scope":"global","dependsOn":[]
        }))?)
    };
    let plans = vec![plan(&a, "a")?, plan(&b, "b")?];
    let batch = r.submit_batch(plans, Admission::Local).await?;
    batch.wait().await?;
    delete(&r, &a).await?;
    r.purge(&a.document_id).await?;
    assert_eq!(receipts_of(&store, &a).await?, 0);
    // The list of the batch stays for the other job.
    assert_eq!(rows(&store, "reactor.batch").await?.len(), 1);
    delete(&r, &b).await?;
    r.purge(&b.document_id).await?;
    assert_eq!(rows(&store, "reactor.batch").await?.len(), 0);
    Ok(())
}

/// A job names the documents that it wrote to only when it is finished.
#[tokio::test]
async fn an_erasure_finds_a_job_that_ended_after_the_search() -> Result<()> {
    let (store, r) = open()?;
    let key = create(&r, ph_examples::SPRINT).await?;
    let other = create(&r, ph_examples::SPRINT).await?;
    let input = json!({"documentId":key.document_id});
    let deletion = Action::scoped("document", "DELETE_DOCUMENT", input);
    // The store accepts the job and then fails for a moment.
    store.commits.store(1, SeqCst);
    let job = r.submit(&other, vec![deletion]).await?;
    while r.search_receipts(&key.document_id).await? {}
    let waiting = r.job(&job.id).await?.context("missing job")?;
    assert!(!waiting.status.finished());
    store.commits.store(usize::MAX, SeqCst);
    job.readable().await?.ensure_applied()?;
    r.purge(&key.document_id).await?;
    assert_eq!(receipts_of(&store, &key).await?, 0);
    Ok(())
}

#[tokio::test]
async fn two_erasures_at_the_same_time_leave_no_receipt() -> Result<()> {
    let (store, r) = open()?;
    let key = create(&r, ph_examples::SPRINT).await?;
    let other = create(&r, ph_examples::SPRINT).await?;
    delete(&r, &key).await?;
    for (key, count) in [(&other, 700), (&key, 700), (&other, 700)] {
        add_receipts(&store, &other, key, count, now()).await?;
    }
    let id = &key.document_id;
    let (first, second) = tokio::join!(r.purge(id), r.purge(id));
    first?;
    second?;
    assert_eq!(receipts_of(&store, &key).await?, 0);
    Ok(())
}
