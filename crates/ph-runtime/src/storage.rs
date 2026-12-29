//! Find out what a data directory or a database holds before this port writes
//! to it. A TypeScript server uses the same settings and other formats, so a
//! moved server would otherwise start empty beside its own documents.
use crate::{Config, Runtime, StoreInUse, attachments::Service, owner::Place};
use anyhow::{Context, Result, bail, ensure};
use ph_identity::private;
use ph_store::Store;
use serde_json::Value;
use std::{
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
};

/// The program has the code of such a future only once.
type Work<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

fn sqlite_at(path: PathBuf) -> Work<'static, ph_store_sqlite::SqliteStore> {
    Box::pin(async { Ok(ph_store_sqlite::SqliteStore::open(path).await?) })
}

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

/// It is no error if there is nothing to delete.
fn remove(result: std::io::Result<()>) -> Result<()> {
    match result {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            Err(error).context("could not delete the old store")
        }
        _ => Ok(()),
    }
}

impl Config {
    pub(crate) fn refuse_foreign_folder(&self) -> Result<()> {
        if self.memory {
            return Ok(());
        }
        refuse_pglite(&self.data_dir)?;
        self.hypercore.as_deref().map_or(Ok(()), refuse_pglite)
    }

    /// Create the data directory if it is missing. Git ignores a new one,
    /// because it holds signing keys.
    pub fn directory(&self) -> Result<()> {
        self.refuse_foreign_folder()?;
        if !self.memory && !self.data_dir.exists() {
            private::create_folder(&self.data_dir)?;
            match std::fs::File::create_new(self.data_dir.join(".gitignore")) {
                Ok(mut file) => file.write_all(b"*\n")?,
                // Another process created the directory at the same time.
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
        }
        if let Some(folder) = self.documents.as_ref().filter(|_| !self.memory) {
            private::create_folder(folder)?;
        }
        // The folder of a volume or of a user can belong to somebody else, so
        // its permissions stay.
        if cfg!(windows) && !self.memory {
            private::warn_exposed(&self.data_dir, "the documents");
        }
        Ok(())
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
    pub(crate) fn place(&self) -> Place {
        let lock = self.sqlite_file();
        Place {
            name: self.store_name(),
            lock: lock.map(|file| file.with_file_name("reactor.lock")),
        }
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
    fn documents(&self) -> &Path {
        self.documents.as_deref().unwrap_or(&self.data_dir)
    }
    fn sqlite(&self) -> PathBuf {
        self.documents().join("reactor.sqlite3")
    }
    /// The database file of this profile. None if it has another store.
    pub fn sqlite_file(&self) -> Option<PathBuf> {
        let other = self.memory || self.hypercore.is_some() || self.postgres_env.is_some();
        (!other).then(|| self.sqlite())
    }
    pub(crate) fn attachments(&self) -> PathBuf {
        self.documents().join("attachments")
    }

    /// The database file of this profile. Use `close_for_move` before you move
    /// the file: `Store::close` keeps the connections, and Windows moves no open
    /// file.
    pub async fn open_sqlite(&self) -> Result<ph_store_sqlite::SqliteStore> {
        sqlite_at(self.sqlite()).await
    }

    /// Whether `clear_storage` can empty the store, or why not.
    pub fn clearable(&self) -> Result<()> {
        ensure!(!self.memory, "this profile exists only in memory");
        ensure!(
            self.hypercore.is_none() && self.postgres_env.is_none(),
            "the documents are in {}, which this app does not delete",
            self.store_name()
        );
        Ok(())
    }
    /// Delete all documents of this profile, their history and their files, so
    /// that the next start has an empty store. The keys, the sign-in, the list
    /// of the installed packages stay, and the new store also gets these
    /// records, each with its namespace and its key. An identity in the store
    /// stays too. No program can have the store open.
    ///
    /// The new store takes the place of the old one in one step, so an error
    /// leaves the documents as they were.
    pub fn clear_storage<'a>(
        &'a self,
        records: Vec<(&'a str, &'a str, Value)>,
    ) -> impl Future<Output = Result<()>> + Send + 'a {
        let work: Work<'a, ()> = Box::pin(self.replace_storage(records));
        work
    }
    async fn replace_storage(&self, records: Vec<(&str, &str, Value)>) -> Result<()> {
        use crate::management::{KEY, STATE};
        self.clearable()?;
        self.existing_store()?;
        let old = self.open_sqlite().await?;
        let store: Arc<dyn Store> = Arc::new(old.clone());
        let wait = crate::owner::Wait::default();
        let (place, sharing) = (self.place(), crate::owner::Sharing::One);
        let owner = crate::owner::Owner::acquire(store, place, self.lease_ms, 0, wait, sharing);
        let owner = owner.await?;
        let mut batch = ph_store::Commit::default();
        let packages = old.get(STATE, KEY).await?.value;
        let packages = packages.map(|value| (STATE, KEY, value));
        for (namespace, key, value) in records.into_iter().chain(packages) {
            batch.guard(namespace, key, 0).put(namespace, key, value);
        }
        // In files, these stay too.
        ph_identity::copy_identity(&old, &mut batch).await?;
        owner.close().await?;
        // Its `-wal` goes before the file does, and an error can come between.
        old.close_for_move().await?;

        let fresh = self.documents().join("reactor.cleared.sqlite3");
        let files = self.attachments();
        let aside = self.documents().join("attachments.cleared");
        let parts = |path: &Path| {
            ["-wal", "-shm"].map(|end| {
                let mut name = path.as_os_str().to_owned();
                name.push(end);
                PathBuf::from(name)
            })
        };
        // An earlier attempt can have stopped before its end.
        for path in parts(&fresh).iter().chain([&fresh]) {
            remove(std::fs::remove_file(path))?;
        }
        remove(std::fs::remove_dir_all(&aside))?;
        let store = sqlite_at(fresh.clone()).await?;
        store.commit(batch).await?;
        // Only this file gets the name of the store.
        store.close_for_move().await?;
        // This fails while a program has one of the files open, on Windows.
        remove(std::fs::rename(&files, &aside))?;
        let replaced = (|| {
            for path in parts(&self.sqlite()) {
                remove(std::fs::remove_file(path))?;
            }
            for path in parts(&fresh) {
                remove(std::fs::remove_file(path))?;
            }
            std::fs::rename(&fresh, self.sqlite()).context("could not replace the store")
        })();
        if replaced.is_err() {
            let _ = std::fs::rename(&aside, &files);
            return replaced;
        }
        // Without their documents nothing uses these files. The next time
        // deletes what this one could not.
        if let Err(error) = remove(std::fs::remove_dir_all(&aside)) {
            tracing::warn!(path = %aside.display(), error = format!("{error:#}"), "files of a cleared store are still there");
        }
        Ok(())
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
impl Runtime {
    /// The native desktop and CLI share this per-profile content cache.
    pub fn attachment_cache(&self) -> Result<Service> {
        if self.config.memory {
            Ok(Service::memory(self.reactor().clone()))
        } else {
            Service::filesystem(self.reactor().clone(), self.config.attachments())
        }
    }
}
