//! What several processes with one store tell each other. A process keeps some
//! records in memory, such as permissions. Each kind of them is a topic with
//! one record here. A commit that changes them also writes this record, so its
//! revision tells every other process whether its memory is still right. The
//! records are empty, so that a look at all of them costs little.
use crate::{Commit, Receipt, Result, Store, StoreError};
use serde_json::Value;
use std::collections::BTreeMap;

/// The key is the name of the topic.
pub const NAMESPACE: &str = "runtime.changes";
/// What the last commits changed. The key is the topic and its revision.
const ITEMS: &str = "runtime.changes.items";
/// A reader that missed more commits than this reads everything again.
const KEPT: u64 = 64;
/// A larger item costs more than it saves.
const BYTES: usize = 64 * 1024;

fn item(topic: &str, revision: u64) -> String {
    format!("{topic}/{revision:020}")
}

/// Commit, and tell the other processes what changed for these topics. The
/// receipt has the revisions of the batch first.
///
/// Another process can write the same topic at the same time. Only that is
/// tried again here. Every other conflict comes back to the caller.
pub async fn commit(store: &dyn Store, batch: Commit, topics: &[(&str, Value)]) -> Result<Receipt> {
    loop {
        let mut batch = batch.clone();
        for (topic, change) in topics {
            let revision = store.get(NAMESPACE, topic).await?.revision;
            let next = revision + 1;
            batch.guard(NAMESPACE, *topic, revision);
            batch.put(NAMESPACE, *topic, Value::Null);
            if change.to_string().len() <= BYTES {
                batch.put(ITEMS, item(topic, next), change.clone());
            }
            if let Some(old) = next.checked_sub(KEPT) {
                batch.forget(ITEMS, item(topic, old));
            }
        }
        match store.commit(batch).await {
            Err(StoreError::Conflict(at))
                if topics
                    .iter()
                    .any(|(topic, _)| at == format!("{NAMESPACE}/{topic}")) => {}
            result => return result,
        }
    }
}

/// What the commits after the revision `known` of a topic changed, the oldest
/// first. None if the store does not tell, so that the reader has to read
/// everything.
pub async fn since(
    store: &dyn Store,
    topic: &str,
    revision: u64,
    known: u64,
) -> Result<Option<Vec<Value>>> {
    if known > revision || revision - known > KEPT {
        return Ok(None);
    }
    let keys: Vec<_> = (known + 1..=revision).map(|at| item(topic, at)).collect();
    if keys.is_empty() {
        return Ok(Some(vec![]));
    }
    let names: Vec<_> = keys.iter().map(String::as_str).collect();
    let found = store.lookup(ITEMS, &names).await?;
    let mut found: BTreeMap<_, _> = found.into_iter().map(|row| (row.key, row.value)).collect();
    Ok(keys.iter().map(|key| found.remove(key)).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryStore;
    use serde_json::json;

    #[tokio::test]
    async fn a_reader_learns_what_it_missed_or_that_it_missed_too_much() -> Result<()> {
        let store = MemoryStore::default();
        for n in 1..=70 {
            let topics = [("a", json!(n)), ("b", json!(n))];
            commit(&store, Commit::default(), &topics).await?;
        }
        assert_eq!(store.get(NAMESPACE, "a").await?.revision, 70);
        let missed = async |known| since(&store, "a", 70, known).await;
        assert_eq!(missed(70).await?, Some(vec![]));
        assert_eq!(missed(68).await?, Some(vec![json!(69), json!(70)]));
        assert_eq!(missed(6).await?.map(|items| items.len()), Some(64));
        assert_eq!(missed(5).await?, None);
        // The number of another store.
        assert_eq!(missed(71).await?, None);
        // The old items are gone, so the log does not grow.
        assert_eq!(store.scan(ITEMS, "", None, 256).await?.len(), 128);
        assert_eq!(store.get(ITEMS, &item("a", 6)).await?.revision, 0);
        // One change that is too large for the log.
        let large = json!("x".repeat(BYTES));
        commit(&store, Commit::default(), &[("a", large)]).await?;
        assert_eq!(since(&store, "a", 71, 70).await?, None);
        Ok(())
    }

    #[tokio::test]
    async fn only_a_conflict_about_the_topic_is_tried_again() -> Result<()> {
        let store = std::sync::Arc::new(MemoryStore::default());
        let writers = (0..8).map(|n| {
            let store = store.clone();
            async move {
                let mut batch = Commit::default();
                batch.put("rows", n.to_string(), json!(n));
                commit(store.as_ref(), batch, &[("a", json!(n))]).await
            }
        });
        for receipt in futures::future::join_all(writers).await {
            receipt?;
        }
        assert_eq!(store.get(NAMESPACE, "a").await?.revision, 8);
        let mut batch = Commit::default();
        batch.guard("rows", "0", 9);
        let refused = commit(store.as_ref(), batch, &[("a", json!(0))]).await;
        assert!(refused.unwrap_err().is_conflict());
        Ok(())
    }
}
