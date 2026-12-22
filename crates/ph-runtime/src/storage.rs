//! Open the store that the settings name.
use crate::Config;
use anyhow::{Context, Result, ensure};
use ph_store::Store;
use std::sync::Arc;

impl Config {
    #[cfg(feature = "postgres")]
    fn postgres(&self) -> Result<Option<(ph_store_pg::Source, ph_store_pg::PoolLimits)>> {
        let Some(name) = self.postgres_env.as_ref().filter(|_| !self.memory) else {
            return Ok(None);
        };
        let url = std::env::var(name).with_context(|| format!("missing database URL in {name}"))?;
        ensure!(
            ph_store_pg::Source::is_url(&url),
            "{name} must have a postgres:// or postgresql:// URL. A TypeScript server also takes the folder of a PGlite store there, but this server does not support PGlite stores"
        );
        let source = ph_store_pg::Source::parse(&url).with_context(|| format!("invalid {name}"))?;
        let mut limits = ph_store_pg::PoolLimits::default();
        if let Some(count) = self.postgres_connections {
            limits.max_connections = count;
        }
        if let Some(ms) = self.postgres_acquire_timeout_ms {
            limits.acquire_timeout = std::time::Duration::from_millis(ms);
        }
        Ok(Some((source, limits)))
    }

    fn sqlite(&self) -> std::path::PathBuf {
        self.data_dir.join("reactor.sqlite3")
    }

    /// For offline restore and migration tools. Application code should use
    /// Runtime::open so every commit includes a live ownership fence.
    pub async fn database(&self) -> Result<Arc<dyn Store>> {
        self.validate()?;
        self.directory()?;
        if self.memory {
            return Ok(Arc::new(ph_store::MemoryStore::default()));
        }
        if let Some(path) = &self.hypercore {
            return Ok(Arc::new(ph_store_hypercore::open(path).await?));
        }
        #[cfg(feature = "postgres")]
        if let Some((source, limits)) = self.postgres()? {
            return Ok(Arc::new(source.open(limits).await?));
        }
        #[cfg(not(feature = "postgres"))]
        if let Some(name) = &self.postgres_env {
            anyhow::bail!("rebuild with the postgres feature to use {name}");
        }
        Ok(Arc::new(
            ph_store_sqlite::SqliteStore::open(self.sqlite()).await?,
        ))
    }
}
