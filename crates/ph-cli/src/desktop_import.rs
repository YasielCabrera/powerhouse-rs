//! Moves the documents of a TypeScript desktop app to the database of the Rust
//! app that replaces it. All documents arrive, or none.
use crate::connect::sdk_root;
use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use ph_runtime::{Builder, Config, Runtime};
use ph_sdk::{DocumentKey, LoadPlan, rebuild::EarlierDrive};
use ph_store::{MemoryStore, Store};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
};

#[derive(Args)]
pub struct Options {
    /// The data folder of the app. It contains .ph/reactor-storage.
    folder: PathBuf,
    /// The Rust app has a native window (`ph-rs build` without --tauri).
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

#[derive(Deserialize)]
struct Document {
    id: String,
    #[serde(rename = "type")]
    document_type: String,
    name: String,
    deleted: bool,
    reason: Option<String>,
    files: bool,
    drive: Option<EarlierDrive>,
    branches: Vec<Branch>,
}
#[derive(Deserialize)]
struct Branch {
    branch: String,
    jobs: Value,
    hashes: BTreeMap<String, String>,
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
        let work = tempfile::tempdir()?;
        // On the same disk as the target, so that one rename publishes it.
        let staging = tempfile::Builder::new()
            .prefix("switchboard-import-")
            .tempdir_in(&parent)?;
        config.data_dir = staging.path().into();
        // The app finds its configured drives among the imported ones.
        config.drives.clear();
        let stage = Arc::new(MemoryStore::default());
        let trial = Builder::new(config.clone())
            .store(stage.clone())
            .open()
            .await?;
        let read = self.read(&store, work.path(), &trial).await;
        let closed = trial.close().await;
        let report = read?;
        closed?;
        let state = stage.export().await?;
        state.validate()?;
        let database = config.database().await?;
        let result = if state.head == 0 {
            Ok(())
        } else {
            database.restore(state).await
        };
        let closed = database.close().await;
        result?;
        closed?;
        fs::rename(staging.path(), &target)
            .with_context(|| format!("could not create {}", target.display()))?;
        Ok(report)
    }
    async fn read(&self, store: &Path, work: &Path, trial: &Runtime) -> Result<Value> {
        let reactor = trial.reactor();
        let models: Vec<_> = reactor
            .registry()
            .iter()
            .map(|m| json!({"id":m.id(),"version":m.version()}))
            .collect();
        let list = work.join("models.json");
        let output = work.join("documents.jsonl");
        fs::write(&list, serde_json::to_vec(&models)?)?;
        fs::write(&output, "")?;
        let result = Command::new("node")
            .arg("crates/ph-cli/js/desktop-store.mjs")
            .args([store, &list, &output])
            .current_dir(sdk_root(&self.sdk)?)
            .output()
            .context("starting Node, which reads the TypeScript store")?;
        ensure!(
            result.status.success(),
            "could not read {}\n{}",
            store.display(),
            String::from_utf8_lossy(&result.stderr)
        );
        let documents = || -> Result<_> {
            let lines = BufReader::new(fs::File::open(&output)?).lines();
            Ok(lines.map(|line| -> Result<Document> { Ok(serde_json::from_str(&line?)?) }))
        };
        let mut skipped = vec![];
        for document in documents()? {
            let document = document?;
            if let Some(reason) = document.reason.filter(|_| !document.deleted) {
                skipped.push(json!({"id":document.id,"name":document.name,"type":document.document_type,"reason":reason}));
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
        for document in documents()? {
            let document = document?;
            if document.reason.is_some() {
                continue;
            }
            imported += 1;
            if let Some(drive) = document.drive {
                drives.push(drive);
                continue;
            }
            for part in document.branches {
                let failed = || format!("importing {} ({})", document.name, document.id);
                let plans = LoadPlan::parse(part.jobs).with_context(failed)?;
                trial
                    .client
                    .load_batch("desktop-import", plans)
                    .await
                    .with_context(failed)?;
                let key = DocumentKey::new(&document.id, &part.branch);
                let history = reactor.history(&key).await?;
                let actual: BTreeMap<_, _> = history
                    .effective()
                    .into_iter()
                    .map(|op| (op.id.clone(), op.hash.clone()))
                    .collect();
                ensure!(
                    actual == part.hashes,
                    "{} ({}) differs from the original after the replay",
                    document.name,
                    document.id
                );
                operations += actual.len();
            }
            if document.files {
                files.push(document.name);
            }
        }
        // A new drive can list only the documents that are there.
        let mut rebuilt = vec![];
        for drive in drives {
            let id = drive.rebuild(&trial.client).await;
            let id = id.with_context(|| format!("making a new drive for {}", drive.name))?;
            rebuilt.push(json!({"name":drive.name,"earlierId":drive.id,"id":id}));
        }
        reactor.recover().await?;
        reactor.verify_projections().await?;
        Ok(
            json!({"documents":imported,"operations":operations,"newDrives":rebuilt,"skipped":skipped,"attachedFiles":files}),
        )
    }
}
