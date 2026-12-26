use crate::outage::Outage;
use anyhow::Result;
use ph_runtime::Runtime;
use ph_store::{Commit, Store};
use serde_json::{Value, json};
use std::{sync::atomic::Ordering::SeqCst, time::Duration};

fn change(value: &str) -> Commit {
    let mut batch = Commit::default();
    batch.put("test", "value", json!(value));
    batch
}

/// The server `node` loses the store and its lease. Another writer changes what
/// `node` has in memory. From then on `node` never shows the old value, whether
/// it already knows about the other writer or not.
pub async fn never_older_than<S: Store>(store: &Outage<S>, node: &Runtime) -> Result<()> {
    let read = async || node.store().get("test", "value").await;
    node.store().commit(change("before")).await?;
    // The second read keeps it.
    for _ in 0..2 {
        read().await?;
    }
    let reads = store.reads.load(SeqCst);
    assert_eq!(read().await?.value, Some(json!("before")));
    assert_eq!(store.reads.load(SeqCst), reads, "it is not in memory");

    store.down.store(true, SeqCst);
    let mut other = store.take("another process", 60_000).await;
    let start = std::time::Instant::now();
    // The other writer did not even write yet, and the memory is already empty.
    assert!(read().await.is_err());
    let mut batch = change("after");
    batch.fence(&other);
    store.inner.commit(batch).await?;
    let mut answers = 0;
    while !node.lost().is_cancelled() {
        // The connection comes back at some time.
        if start.elapsed() > Duration::from_millis(300) {
            store.down.store(false, SeqCst);
        }
        if let Ok(record) = read().await {
            assert_ne!(record.value, Some(Value::from("before")));
            answers += 1;
        }
        assert!(start.elapsed() < Duration::from_secs(30), "no end");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(answers > 0);
    assert_eq!(read().await?.value, Some(json!("after")));
    // It also does not keep what it reads now.
    let mut batch = change("last");
    other = store.inner.renew_lease(&other, 60_000).await?;
    batch.fence(&other);
    store.inner.commit(batch).await?;
    assert_eq!(read().await?.value, Some(json!("last")));
    Ok(())
}
