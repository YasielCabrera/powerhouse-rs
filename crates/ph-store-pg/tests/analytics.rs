//! The rows of analytics sources in PostgreSQL.
#![cfg(unix)]
#[path = "../../ph-analytics/tests/common/mod.rs"]
mod common;
mod support;
use anyhow::Result;
use ph_store_pg::PgStore;
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs initdb and pg_ctl on PATH, creates a private Unix socket cluster"]
async fn converts_and_shows_one_state() -> Result<()> {
    let cluster = support::Cluster::start();
    let url = cluster.url();
    common::converts(async || Ok(Arc::new(PgStore::connect(&url).await?) as _)).await?;
    common::one_state(Arc::new(PgStore::connect(&url).await?)).await
}
