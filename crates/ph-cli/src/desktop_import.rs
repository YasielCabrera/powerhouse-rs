//! Moves the documents of a TypeScript desktop app to the database of the Rust
//! app that replaces it. All documents arrive, or none.
use crate::typescript_store::{Contents, builder, rebuild};
use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use ph_runtime::{Config, Runtime};
use ph_store::{MemoryStore, Store};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Args)]
pub struct Options {
    /// The data folder of the app. It contains .ph/reactor-storage.
    folder: PathBuf,
    /// The Rust app has a native window (`ph-rs run HOST build` without --tauri).
    #[arg(long)]
    window: bool,
    /// Leave out the documents that this version cannot open. Without this
    /// option, one such document stops the import.
    #[arg(long)]
    skip_unsupported: bool,
    /// Rust SDK checkout with npm dependencies installed.
    #[arg(long)]
    sdk: Option<PathBuf>,
}

impl Options {
    pub async fn run(&self, settings: bool, mut config: Config) -> Result<Value> {
        // The first import fixes the replay rules of the database, and the app
        // refuses a database with other rules than its own.
        ensure!(
            settings,
            "pass the settings of the app with --switchboard-config. The window of the app shows the complete command"
        );
        ensure!(
            config.postgres_env.is_none() && config.hypercore.is_none() && !config.memory,
            "a desktop app keeps its database in its own folder"
        );
        let folder = dunce::canonicalize(&self.folder).context("missing app folder")?;
        let store = folder.join(".ph").join("reactor-storage");
        ensure!(
            store.join("PG_VERSION").is_file(),
            "{} is not the store of a TypeScript app",
            store.display()
        );
        let parent = if self.window {
            folder.clone()
        } else {
            folder.join(".ph")
        };
        let target = parent.join("switchboard");
        ensure!(
            !target.try_exists()?,
            "{} exists, so this app has a Rust database already",
            target.display()
        );
        let work = ph_identity::private::TemporaryFolder::new()?;
        // On the same disk as the target, so that one rename publishes it.
        let staging = tempfile::Builder::new()
            .prefix("switchboard-import-")
            .tempdir_in(&parent)?;
        // A new folder is private. It keeps that under its last name.
        config.data_dir = staging.path().join("switchboard");
        config.forget_drives()?;
        let stage = Arc::new(MemoryStore::default());
        let trial = builder(config.clone()).store(stage.clone()).open().await?;
        let read = self.read(&store, work.path(), &trial).await;
        let closed = trial.close().await;
        let report = read?;
        closed?;
        let state = stage.export().await?;
        state.validate()?;
        let database = config.open_sqlite().await?;
        let result = if state.head == 0 {
            Ok(())
        } else {
            database.restore(state).await
        };
        database.close().await;
        result?;
        ph_packages::archive::rename_folder(&config.data_dir, &target)
            .with_context(|| format!("could not create {}", target.display()))?;
        Ok(report)
    }
    async fn read(&self, store: &Path, work: &Path, trial: &Runtime) -> Result<Value> {
        let reactor = trial.reactor();
        let request =
            json!({"store":{"folder":store},"program":"earlier app","place":"This version"});
        let name = store.display().to_string();
        let contents = Contents::read(&self.sdk, work, trial, &name, request)?;
        let mut skipped = vec![];
        for document in contents.documents()? {
            let document = document?;
            if let Some(reason) = document.reason.as_ref().filter(|_| !document.deleted) {
                skipped.push(document.skipped(reason));
            }
        }
        if !skipped.is_empty() && !self.skip_unsupported {
            bail!(
                "nothing was imported, because this version cannot open these documents. Add the missing models with --package, or leave the documents out with --skip-unsupported\n{}",
                serde_json::to_string_pretty(&skipped)?
            );
        }
        let (mut imported, mut operations) = (0, 0);
        let (mut files, mut drives) = (vec![], vec![]);
        for document in contents.documents()? {
            let mut document = document?;
            if document.reason.is_some() {
                continue;
            }
            imported += 1;
            if let Some(drive) = document.drive {
                drives.push(drive);
                continue;
            }
            operations += document.load(trial).await?.operations;
            if !document.attachments.is_empty() {
                files.push(document.name);
            }
        }
        // A new drive can list only the documents that are there.
        let mut rebuilt = vec![];
        for drive in drives {
            rebuilt.push(rebuild(&drive, trial).await?);
        }
        reactor.recover().await?;
        reactor.verify_projections().await?;
        Ok(
            json!({"documents":imported,"operations":operations,"newDrives":rebuilt,"skipped":skipped,"attachedFiles":files}),
        )
    }
}
