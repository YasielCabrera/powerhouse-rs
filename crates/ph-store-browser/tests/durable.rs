#[path = "../../ph-store/tests/common/mod.rs"]
mod common;
use ph_store::{Commit, Result, Store, StoreError};
use ph_store_browser::{BrowserStore, Delta, Journal, Loaded, VERSION};
use serde_json::json;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU8, Ordering},
};

#[derive(Default)]
struct Faults {
    data: Mutex<(usize, Delta)>,
    fail: AtomicU8,
}
#[async_trait::async_trait]
impl Journal for Faults {
    fn groups(&self) -> bool {
        true
    }
    async fn load(&self) -> Result<Loaded> {
        let db = self.data.lock().unwrap();
        let mut data = db.1.clone();
        if data.head.is_empty() {
            data.head = "0".into();
        }
        Ok(Loaded {
            position: db.0.to_string(),
            data: data.decode()?,
            version: VERSION,
        })
    }
    async fn persist(&self, pos: &str, delta: Delta) -> Result<String> {
        let fail = self.fail.swap(0, Ordering::AcqRel);
        if fail == 1 {
            return Err(StoreError::Backend("QuotaExceededError".into()));
        }
        let mut db = self.data.lock().unwrap();
        if db.0.to_string() != pos {
            return Err(StoreError::Conflict("writer lost".into()));
        }
        db.0 += 1;
        db.1.head = delta.head;
        for record in delta.records {
            db.1.records
                .retain(|x| (x.0.as_str(), x.1.as_str()) != (record.0.as_str(), record.1.as_str()));
            db.1.records.push(record);
        }
        for (ns, key) in delta.forgotten {
            db.1.records.retain(|x| (&x.0, &x.1) != (&ns, &key));
        }
        db.1.events.extend(delta.events);
        db.1.events.retain(|event| !delta.purged.contains(&event.1));
        for id in delta.purged {
            if !db.1.purged.contains(&id) {
                db.1.purged.push(id);
            }
        }
        if fail == 2 {
            return Err(StoreError::Backend("reply lost".into()));
        }
        Ok(db.0.to_string())
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_browser_store_keeps_the_contract() -> Result<()> {
    let journal = Arc::new(Faults::default());
    let db = Arc::new(BrowserStore::open(journal.clone()).await?);
    common::contract(db.clone(), db.clone()).await?;
    // The journal has the same as the memory.
    let again = BrowserStore::open(journal).await?;
    assert_eq!(again.export().await?, db.export().await?);
    Ok(())
}
#[tokio::test]
async fn the_browser_store_moves_in_parts() -> Result<()> {
    let store = BrowserStore::open(Arc::<Faults>::default()).await?;
    common::an_export_shows_one_moment(Arc::new(store)).await?;
    let journal = Arc::new(Faults::default());
    let store = BrowserStore::open(journal.clone()).await?;
    // The journal takes one write, so nobody else can write during an import.
    let import = store.begin_import().await?;
    let mut batch = Commit::default();
    batch.put("app", "focus", json!("a"));
    let refused = store.commit(batch.clone()).await;
    assert!(refused.is_err_and(|error| error.is_conflict()));
    drop(import);
    common::an_import_is_complete_or_absent(&store).await?;
    store.commit(batch).await?;
    let again = BrowserStore::open(journal).await?;
    assert_eq!(again.export().await?, store.export().await?);
    Ok(())
}
#[tokio::test]
async fn lost_commit_reply_and_quota_fail_closed() -> Result<()> {
    for fault in [1, 2] {
        let journal = Arc::new(Faults::default());
        let db = BrowserStore::open(journal.clone()).await?;
        let mut batch = Commit::default();
        batch.put("app", "focus", json!("a"));
        db.commit(batch).await?;
        let mut batch = Commit::default();
        batch
            .guard("app", "focus", 1)
            .put("app", "focus", json!(null));
        journal.fail.store(fault, Ordering::Release);
        assert!(db.commit(batch).await.is_err());
        assert!(!db.healthy().await);
        assert!(db.get("app", "focus").await.is_err());
        let resumed = BrowserStore::open(journal.clone()).await?;
        let value = resumed.get("app", "focus").await?;
        assert_eq!(value.revision, fault as u64);
        assert_eq!(
            value.value,
            Some(if fault == 2 { json!(null) } else { json!("a") })
        );
    }
    Ok(())
}
#[tokio::test]
async fn guards_preserve_leases_across_reopen_and_invalidate_after_restore() -> Result<()> {
    let journal = Arc::new(Faults::default());
    let db = BrowserStore::open(journal.clone()).await?;
    let lease = db.acquire_lease("writer", "x", 10000).await?;
    let reopened = BrowserStore::open(journal.clone()).await?;
    let mut next = Commit::default();
    next.fence(&lease).put("data", "cursor", json!(7));
    reopened.commit(next.clone()).await?;
    let dest = BrowserStore::open(Arc::new(Faults::default())).await?;
    dest.restore(reopened.export().await?).await?;
    assert!(dest.commit(next.clone()).await.is_err());
    assert!(dest.healthy().await);
    assert!(db.commit(next).await.is_err());
    assert!(!db.healthy().await);
    Ok(())
}
fn put(key: &str, revision: u64, value: u64) -> Commit {
    let mut batch = Commit::default();
    batch
        .guard("app", key, revision)
        .put("app", key, json!(value));
    batch
}
#[tokio::test]
async fn commits_that_wait_share_one_write_and_nobody_sees_them_before() -> Result<()> {
    let journal = Arc::new(Faults::default());
    let db = BrowserStore::open(journal.clone()).await?;
    let ahead = db.ahead().expect("this journal writes groups");
    for n in 0..5 {
        ahead.commit(put("focus", n, n)).await?;
    }
    ahead.commit(put("other", 0, 7)).await?;
    // The next commit reads its own changes. Every other reader does not.
    assert_eq!(ahead.get("app", "focus").await?.revision, 5);
    assert_eq!(db.get("app", "focus").await?.revision, 0);
    assert_eq!(journal.data.lock().unwrap().0, 0);
    ahead.settle().await?;
    assert_eq!(db.get("app", "focus").await?.value, Some(json!(4)));
    let (writes, records) = {
        let data = journal.data.lock().unwrap();
        (data.0, data.1.records.len())
    };
    assert_eq!((writes, records), (1, 2));
    let reopened = BrowserStore::open(journal.clone()).await?;
    assert_eq!(reopened.export().await?, db.export().await?);
    // A caller that read the durable state loses against a commit that waits,
    // and its next attempt sees that commit.
    ahead.commit(put("focus", 5, 8)).await?;
    let late = db.commit(put("focus", 5, 9)).await;
    assert!(late.is_err_and(|error| error.is_conflict()));
    assert_eq!(db.get("app", "focus").await?.value, Some(json!(8)));
    db.commit(put("focus", 6, 9)).await?;
    Ok(())
}
#[tokio::test]
async fn a_failed_write_refuses_the_whole_group() -> Result<()> {
    let journal = Arc::new(Faults::default());
    let db = BrowserStore::open(journal.clone()).await?;
    let ahead = db.ahead().expect("this journal writes groups");
    ahead.commit(put("one", 0, 1)).await?;
    ahead.commit(put("two", 0, 2)).await?;
    journal.fail.store(1, Ordering::Release);
    assert!(ahead.settle().await.is_err());
    assert!(ahead.settle().await.is_err());
    assert!(ahead.get("app", "one").await.is_err());
    assert!(!db.healthy().await);
    let reopened = BrowserStore::open(journal).await?;
    assert_eq!(reopened.export().await?.records, []);
    Ok(())
}
