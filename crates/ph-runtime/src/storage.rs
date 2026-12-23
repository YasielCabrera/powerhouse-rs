//! Find out what a data directory or a database holds before this port writes
//! to it. A TypeScript server uses the same settings and other formats, so a
//! moved server would otherwise start empty beside its own documents.
use crate::{Config, StoreInUse};
use anyhow::{Context, Result, bail, ensure};
use ph_store::Store;
use std::{path::Path, sync::Arc};

const GUIDE: &str =
    "\"Move the documents of a TypeScript server\" in docs/operations.md tells how to move them";

fn refuse_pglite(folder: &Path) -> Result<()> {
    // PGlite and PostgreSQL keep this file in each of their folders.
    ensure!(
        !folder.join("PG_VERSION").exists(),
        "{} is a PGlite folder, the format of a TypeScript server. This server cannot read its documents, and did not write to it. Choose another folder. {GUIDE}",
        folder.display()
    );
    Ok(())
}

impl Config {
    pub(crate) fn refuse_foreign_folder(&self) -> Result<()> {
        if self.memory {
            return Ok(());
        }
        refuse_pglite(&self.data_dir)?;
        self.hypercore.as_deref().map_or(Ok(()), refuse_pglite)
    }

    #[cfg(feature = "postgres")]
    fn postgres(&self) -> Result<Option<(ph_store_pg::Source, ph_store_pg::PoolLimits)>> {
        let Some(name) = self.postgres_env.as_ref().filter(|_| !self.memory) else {
            return Ok(None);
        };
        let url = std::env::var(name).with_context(|| format!("missing database URL in {name}"))?;
        ensure!(
            ph_store_pg::Source::is_url(&url),
            "{name} must have a postgres:// or postgresql:// URL. A TypeScript server also takes the folder of a PGlite store there, but this server does not support PGlite stores. {GUIDE}"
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

    /// Refuse the store of a TypeScript server. This writes nothing, so call
    /// it before anything else uses the data directory or the database.
    pub async fn check_storage(&self) -> Result<()> {
        self.refuse_foreign_folder()?;
        #[cfg(feature = "postgres")]
        if let Some((source, limits)) = self.postgres()?
            && !self.allow_typescript_database
        {
            ensure!(
                !source.is_typescript(limits).await?,
                "{} has the documents of a TypeScript reactor in its schema \"reactor\". This server cannot read that format and would start empty. Nothing was changed. Use another database. {GUIDE}. To create the tables of this server beside the others, set node.allowTypescriptDatabase or PH_ALLOW_TYPESCRIPT_DATABASE to true for the first start",
                source.place()
            );
        }
        Ok(())
    }

    /// The store in the words of an operator, without credentials.
    pub(crate) fn store_name(&self) -> String {
        if self.memory {
            return "the store in memory".into();
        }
        if let Some(path) = &self.hypercore {
            return format!("the Hypercore store {}", path.display());
        }
        #[cfg(feature = "postgres")]
        if let Ok(Some((source, _))) = self.postgres() {
            return source.place().to_owned();
        }
        format!("the store {}", self.sqlite().display())
    }
    /// Refuse to create a store for a command that needs the one of a server.
    pub(crate) fn existing_store(&self) -> Result<()> {
        let local = match &self.hypercore {
            Some(folder) => folder.clone(),
            None => self.sqlite(),
        };
        ensure!(
            self.postgres_env.is_some() || local.exists(),
            "{} does not exist. Name the data directory and the storage of the server",
            self.store_name()
        );
        Ok(())
    }
    /// The version of the SQL schema and the migrations that the next start
    /// runs. This changes nothing. A store in memory or Hypercore has none.
    pub async fn schema(&self) -> Result<Option<ph_store::sql::Schema>> {
        self.check_storage().await?;
        if self.memory {
            return Ok(None);
        }
        self.existing_store()?;
        if self.hypercore.is_some() {
            return Ok(None);
        }
        #[cfg(feature = "postgres")]
        if let Some((source, limits)) = self.postgres()? {
            return Ok(Some(source.schema(limits).await?));
        }
        #[cfg(not(feature = "postgres"))]
        if let Some(name) = &self.postgres_env {
            bail!("rebuild with the postgres feature to use {name}");
        }
        let schema = ph_store_sqlite::SqliteStore::schema(self.sqlite()).await;
        Ok(Some(schema.with_context(|| {
            format!("could not read {}", self.store_name())
        })?))
    }
    fn sqlite(&self) -> std::path::PathBuf {
        self.data_dir.join("reactor.sqlite3")
    }

    /// The database file of this profile. Close it before you move the file:
    /// `Store::close` keeps the connections, and Windows moves no open file.
    pub async fn open_sqlite(&self) -> Result<ph_store_sqlite::SqliteStore> {
        Ok(ph_store_sqlite::SqliteStore::open(self.sqlite()).await?)
    }

    /// For offline restore and migration tools. Application code should use
    /// Runtime::open so every commit includes a live ownership fence.
    pub async fn database(&self) -> Result<Arc<dyn Store>> {
        self.validate()?;
        self.check_storage().await?;
        self.directory()?;
        if self.memory {
            return Ok(Arc::new(ph_store::MemoryStore::default()));
        }
        if let Some(path) = &self.hypercore {
            return match ph_store_hypercore::open(path).await {
                Ok(store) => Ok(Arc::new(store)),
                // The files have a lock of their own, before any lease.
                Err(error) if error.to_string().contains("ELOCKED") => {
                    let name = self.store_name();
                    bail!(StoreInUse(format!("another process has {name} open")))
                }
                Err(error) => Err(error),
            };
        }
        #[cfg(feature = "postgres")]
        if let Some((source, limits)) = self.postgres()? {
            return Ok(Arc::new(source.open(limits).await?));
        }
        #[cfg(not(feature = "postgres"))]
        if let Some(name) = &self.postgres_env {
            bail!("rebuild with the postgres feature to use {name}");
        }
        Ok(Arc::new(self.open_sqlite().await?))
    }
}
