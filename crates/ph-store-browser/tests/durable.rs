use ph_store::{Commit, MemoryStore, Result, Store, StoreError};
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
    async fn load(&self) -> Result<Loaded> {
        let db = self.data.lock().unwrap();
        let mut data = db.1.clone();
        if data.head.is_empty() {
            data.head = "0".into();
        }
        Ok(Loaded {
            position: db.0.to_string(),
            data,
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
        db.1.events.extend(delta.events);
        if fail == 2 {
            return Err(StoreError::Backend("reply lost".into()));
        }
        Ok(db.0.to_string())
    }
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
#[tokio::test]
async fn stale_decision_cannot_publish_over_new_data() -> Result<()> {
    let db = MemoryStore::default();
    let mut first = Commit::default();
    first.put("values", "one", json!(1));
    let decision = db.prepare(first)?;
    assert!(db.get("values", "one").await?.value.is_none());
    let mut second = Commit::default();
    second.put("values", "one", json!(2));
    db.commit(second).await?;
    assert!(decision.publish().is_err());
    assert_eq!(db.get("values", "one").await?.value, Some(json!(2)));
    Ok(())
}
