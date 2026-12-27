use crate::common;
use ph_store::{MemoryStore, Result};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_contract() -> Result<()> {
    let db = Arc::new(MemoryStore::default());
    common::contract(db.clone(), db).await
}

#[tokio::test]
async fn the_store_moves_in_parts() -> Result<()> {
    common::an_export_shows_one_moment(Arc::new(MemoryStore::default())).await?;
    common::an_import_is_complete_or_absent(&MemoryStore::default()).await
}
