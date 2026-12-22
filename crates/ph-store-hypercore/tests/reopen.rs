use anyhow::Result;
use ph_reactor::{Action, Reactor, event_row};
use ph_sdk::{Client, Propagation};
use ph_store_hypercore::Reader;
use serde_json::json;
use std::{path::Path, sync::Arc};
async fn open(path: &Path) -> Result<Reactor> {
    let store = ph_store_hypercore::open(path).await?;
    Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(store))
        .build()
}

#[tokio::test]
async fn reopens_edits_undo_cursor_and_logical_purge() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path();
    let r = open(path).await?;
    let c = Client::new(r.clone());
    let key = c.create_named(ph_examples::SPRINT, "Weekly").await?.key();
    c.apply(&key, Action::new("SET_GOAL", json!({"goal":"Ship"})))
        .await?;
    c.undo(&key, "global").await?;
    let expected = c.redo(&key, "global").await?;
    let mut rows = r
        .store()
        .feed(0, 500)
        .await?
        .iter()
        .map(event_row)
        .collect::<Result<Vec<_>>>()?;
    assert!(rows.len() >= 4);
    r.store().close().await?;
    assert!(r.store().feed(0, 500).await.is_err());
    let mut source = Reader::open(path)?;
    let mut after = None;
    let mut copied = vec![];
    loop {
        let page = source.page(after, 1).await?;
        if let Some(row) = page.rows.first() {
            after = Some(row.context.ordinal);
            copied.push(row.clone());
        }
        if !page.more {
            break;
        }
    }
    source.close().await?;
    for (i, row) in rows.iter_mut().enumerate() {
        row.context.ordinal = i as u64;
    }
    assert_eq!(rows, copied);
    let r = open(path).await?;
    assert_eq!(r.replay(&key).await?.document, expected);
    let c = Client::new(r.clone());
    c.delete(&key, Propagation::Orphan).await?;
    r.purge(&key.document_id).await?;
    r.store().close().await?;
    let r = open(path).await?;
    assert!(r.store().is_purged(&key.document_id).await?);
    assert!(r.store().feed(0, 500).await?.is_empty());
    r.store().close().await?;
    let mut source = Reader::open(path)?;
    let page = source.page(None, 500).await?;
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].operation.action.kind, "PURGE_DOCUMENT");
    source.close().await
}
