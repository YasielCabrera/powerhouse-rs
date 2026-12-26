use crate::common;
use ph_store::{MemoryStore, Result};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_contract() -> Result<()> {
    let db = Arc::new(MemoryStore::default());
    common::contract(db.clone(), db).await
}
