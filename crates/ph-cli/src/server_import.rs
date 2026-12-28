//! Moves the documents of a stopped TypeScript server to the store of this one.
//! A trial finds each document that cannot move before the first write. A second
//! run adds only what is missing, so a stopped run can continue.
use crate::typescript_store::{
    Contents, Document, Permissions, Record, Remote, about_store, builder, rebuild,
};
use anyhow::{Context, Result, ensure};
use clap::Args;
use ph_api::{edit_stored_permissions, guard_stored_permissions};
use ph_attachments::Header;
use ph_runtime::{Peer, Runtime};
use ph_sdk::DocumentKey;
use ph_switchboard::Config;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

#[derive(Args)]
pub struct Options {
    /// The data folder .ph of the server, or its PGlite folder reactor-storage.
    #[arg(long, value_name = "FOLDER", required_unless_present = "from_env")]
    from: Option<PathBuf>,
    /// Read the PostgreSQL URL of the server from this environment variable.
    #[arg(long, value_name = "VARIABLE", conflicts_with = "from")]
    from_env: Option<String>,
    /// The variable with the URL of the read models, if they have a database of
    /// their own. It holds the list of the attachments.
    #[arg(long, value_name = "VARIABLE")]
    from_read_env: Option<String>,
    /// The PGlite folder read-storage of the server, if only its documents are
    /// in PostgreSQL.
    #[arg(long, value_name = "FOLDER", conflicts_with_all = ["from", "from_read_env"])]
    from_read: Option<PathBuf>,
    /// The folder with the attachment files of the server. For S3, download the
    /// files first. Not needed for a data folder with its own attachments.
    #[arg(long, value_name = "FOLDER")]
    attachments: Option<PathBuf>,
    /// Write nothing. Only list what can move and what cannot.
    #[arg(long)]
    check: bool,
    /// Continue although other programs use the PostgreSQL database. The
    /// TypeScript server must not be one of them.
    #[arg(long)]
    ignore_connections: bool,
    /// Rust SDK checkout with npm dependencies installed.
    #[arg(long)]
    sdk: Option<PathBuf>,
}

/// Where the server kept its data.
struct Source {
    name: String,
    request: Value,
    attachments: Option<PathBuf>,
}

/// The documents that stay behind, by id.
type Refused = BTreeMap<String, Value>;

impl Options {
    fn source(&self) -> Result<Source> {
        let mut request = json!({"server":true,"program":"TypeScript server","place":"This server","requireStopped":!self.check && !self.ignore_connections});
        if let Some(variable) = &self.from_env {
            request["store"] = json!({"variable":variable});
            request["reads"] = match (&self.from_read_env, &self.from_read) {
                (Some(name), _) => json!({"variable":name}),
                (None, Some(folder)) => {
                    ensure!(
                        folder.join("PG_VERSION").is_file(),
                        "{} is not a PGlite folder",
                        folder.display()
                    );
                    json!({"folder":dunce::canonicalize(folder)?})
                }
                (None, None) => Value::Null,
            };
            return Ok(Source {
                name: format!("the database in {variable}"),
                request,
                attachments: self.attachments.clone(),
            });
        }
        let folder = self.from.as_ref().context("missing source")?;
        let folder = dunce::canonicalize(folder).context("missing data folder")?;
        let inner = folder.join("reactor-storage");
        let store = if inner.join("PG_VERSION").is_file() {
            inner
        } else {
            folder
        };
        ensure!(
            store.join("PG_VERSION").is_file(),
            "{} is not the store of a TypeScript server",
            store.display()
        );
        request["store"] = json!({"folder":store});
        request["reads"] = match &self.from_read_env {
            Some(name) => json!({"variable":name}),
            None => json!({"folder":store.with_file_name("read-storage")}),
        };
        Ok(Source {
            name: store.display().to_string(),
            request,
            attachments: self
                .attachments
                .clone()
                .or_else(|| Some(store.with_file_name("attachments"))),
        })
    }

    pub async fn run(&self, settings: &Config) -> Result<Value> {
        let mut settings = settings.clone();
        settings.node.forget_drives()?;
        if !self.check {
            ensure!(!settings.node.memory, "an import needs a persistent store");
            settings.node.check_storage().await?;
        }
        let source = self.source()?;
        let work = ph_identity::private::TemporaryFolder::new()?;

        let mut trial = settings.node.clone();
        trial.postgres_env = None;
        trial.hypercore = None;
        trial.memory = false;
        let mut contents = None;
        let mut refused = Refused::new();
        // A document that fails leaves the store of its trial, because it can
        // change others, such as a group that a grant names.
        let (contents, mut report) = loop {
            let folder = tempfile::tempdir_in(work.path())?;
            trial.data_dir = folder.path().into();
            let runtime = builder(trial.clone()).open().await?;
            let mut report = Report::default();
            let read = match contents.take() {
                Some(contents) => Ok(contents),
                None => {
                    let request = source.request.clone();
                    Contents::read(&self.sdk, work.path(), &runtime, &source.name, request)
                }
            };
            let tried = match read {
                Ok(read) => report
                    .try_all(&read, &mut refused, &runtime)
                    .await
                    .map(|settled| (read, settled)),
                Err(error) => Err(error),
            };
            let closed = runtime.close().await;
            let (read, settled) = tried?;
            closed?;
            if settled {
                break (read, report);
            }
            contents = Some(read);
        };

        if self.check {
            report.check(&contents, &refused, &source).await?;
            return Ok(report.print(false));
        }
        report = Report::default();
        let runtime = builder(settings.node.clone())
            .wait_for_store(settings.lease_wait(), || {
                eprintln!(
                    "another process has the store. Waiting until it stops or its lease ends"
                );
            })
            .open()
            .await?;
        let moved = report
            .write(&contents, &refused, &source, &settings, &runtime)
            .await;
        let closed = runtime.close().await;
        moved.context("the import stopped. Run it again to continue")?;
        closed?;
        Ok(report.print(true))
    }
}

/// A connection of the old server, with an entry for `peers` in the settings of
/// this server. The operator adds it, because the exchange goes both ways and
/// the other server does not know the key of this server yet.
fn connection(remote: Remote, refused: &Refused) -> Value {
    let mut lost = remote.lost;
    let mut result = json!({"name":remote.name,"drive":remote.drive});
    let (Some(url), Some(drive)) = (remote.url, remote.drive) else {
        result["reason"] = "The store has no valid address or drive for it.".into();
        result["notKept"] = json!(lost);
        return result;
    };
    if refused.contains_key(&drive) {
        result["reason"] = "Its drive did not move.".into();
    } else {
        // A new channel, because the other server counts for the old one what
        // the old store had.
        let mut peer = Peer::new(&format!("typescript-{}", remote.id), &url, &drive);
        peer.branch = remote.branch.unwrap_or(peer.branch);
        peer.documents = remote.documents;
        peer.scopes = remote.scopes;
        peer.interval_ms = remote.interval_ms.unwrap_or(peer.interval_ms);
        if let Err(error) = peer.check_address() {
            lost.push(format!("url: {}", error.root_cause()));
        }
        result["peer"] = json!(peer);
    }
    result["notKept"] = json!(lost);
    result
}

#[derive(Default)]
struct Report {
    documents: usize,
    unchanged: usize,
    operations: usize,
    rejected: usize,
    erased: usize,
    drives: Vec<Value>,
    skipped: Vec<Value>,
    copied: usize,
    missing: Vec<Value>,
    permissions: usize,
    remotes: Vec<Value>,
    manual: Vec<String>,
}

/// The attachments that the moved documents name, with one document for each.
type Files = BTreeMap<String, String>;

impl Report {
    fn print(self, written: bool) -> Value {
        json!({
            "written": written,
            "documents": self.documents,
            "unchanged": self.unchanged,
            "operations": self.operations,
            "rejectedOperations": self.rejected,
            "erased": self.erased,
            "newDrives": self.drives,
            "skipped": self.skipped,
            "attachments": {"copied": self.copied, "missing": self.missing},
            "permissions": self.permissions,
            "remotes": self.remotes,
            "manual": self.manual,
        })
    }

    /// Load everything into a store that is deleted afterwards. False if a
    /// document was refused only after a part of it was stored.
    async fn try_all(
        &mut self,
        contents: &Contents,
        refused: &mut Refused,
        trial: &Runtime,
    ) -> Result<bool> {
        let mut settled = true;
        let mut drives = vec![];
        for document in contents.documents()? {
            let mut document = document?;
            if refused.contains_key(&document.id) {
                continue;
            }
            if let Some(reason) = &document.reason {
                refused.insert(document.id.clone(), document.skipped(reason));
                continue;
            }
            if let Some(drive) = document.drive.take() {
                drives.push((drive, document));
                continue;
            }
            match document.load(trial).await {
                Ok(loaded) => {
                    self.operations += loaded.operations;
                    self.rejected += loaded.rejected;
                }
                Err(error) => {
                    refused.insert(document.id.clone(), failed(&document, error)?);
                    settled = false;
                }
            }
        }
        for (drive, document) in drives {
            if let Err(error) = rebuild(&drive, trial).await {
                refused.insert(drive.id, failed(&document, error)?);
            }
        }
        Ok(settled)
    }

    /// What an import would do in an empty store.
    async fn check(
        &mut self,
        contents: &Contents,
        refused: &Refused,
        source: &Source,
    ) -> Result<()> {
        let mut files = Files::new();
        let mut moved = BTreeSet::new();
        for document in contents.documents()? {
            let document = document?;
            if let Some(reason) = refused.get(&document.id) {
                self.skipped.push(reason.clone());
                continue;
            }
            self.documents += 1;
            moved.insert(document.id.clone());
            name_files(&document, &mut files);
            if let Some(drive) = document.drive {
                self.drives
                    .push(json!({"name":drive.name,"earlierId":drive.id}));
            }
        }
        for record in contents.records()? {
            match record? {
                Record::Marker(marker) => {
                    ph_sdk::reactor::validate_marker(&marker.id, &marker.operation()?)
                        .with_context(|| format!("the erasure of {}", marker.id))?;
                    self.erased += 1;
                }
                Record::Permissions(item) if moved.contains(&item.id) => self.permissions += 1,
                Record::Attachment(header) => {
                    if files.contains_key(&header.hash)
                        && let Some(file) = source.file(&header.hash)
                        && std::fs::metadata(file).is_ok_and(|m| m.len() == header.size_bytes)
                    {
                        files.remove(&header.hash);
                        self.copied += 1;
                    }
                }
                Record::Remote(remote) => {
                    self.remotes.push(connection(remote, refused));
                }
                Record::Manual(text) => self.manual.push(text),
                _ => {}
            }
        }
        self.miss(files);
        Ok(())
    }

    async fn write(
        &mut self,
        contents: &Contents,
        refused: &Refused,
        source: &Source,
        settings: &Config,
        runtime: &Runtime,
    ) -> Result<()> {
        let store = runtime.store();
        let mut files = Files::new();
        let mut ids = BTreeMap::new();
        let mut drives = vec![];
        for document in contents.documents()? {
            let mut document = document?;
            if let Some(reason) = refused.get(&document.id) {
                self.skipped.push(reason.clone());
                continue;
            }
            if store.is_purged(&document.id).await? {
                self.skipped
                    .push(document.skipped("It was erased in this store."));
                continue;
            }
            name_files(&document, &mut files);
            match document.drive.take() {
                Some(drive) => drives.push((drive, document)),
                None => {
                    ids.insert(document.id.clone(), document.id);
                }
            }
        }
        let mut permissions = vec![];
        for record in contents.records()? {
            if let Record::Permissions(item) = record? {
                permissions.push(item);
            }
        }
        // Before the documents, so that an import that stops never leaves a
        // protected document open.
        self.grant(&permissions, &ids, settings, runtime).await?;
        let mut done = 0;
        for document in contents.documents()? {
            let mut document = document?;
            if !ids.contains_key(&document.id) {
                continue;
            }
            let loaded = document.load(runtime).await?;
            if loaded.added {
                self.documents += 1;
            } else {
                self.unchanged += 1;
            }
            self.operations += loaded.operations;
            self.rejected += loaded.rejected;
            if done % 50 == 0 {
                eprintln!("{} of {} documents", done + 1, ids.len());
            }
            done += 1;
        }
        // A new drive can list only the documents that are there. Its id here
        // differs from the one in the original.
        let mut rebuilt = BTreeMap::new();
        for (drive, document) in drives {
            let known = drive.is_rebuilt(&runtime.client).await?;
            let address = drive.slug.as_ref().filter(|slug| !slug.is_empty());
            let address = DocumentKey::main(address.unwrap_or(&drive.id));
            let present = runtime.client.read().get(&address).await?;
            if known && present.is_none_or(|drive| drive.deleted()) {
                self.skipped.push(document.skipped(
                    "Its new drive was deleted in this store, or has another address now.",
                ));
                continue;
            }
            let new = match rebuild(&drive, runtime).await {
                Ok(new) => new,
                Err(error) => {
                    self.skipped.push(failed(&document, error)?);
                    continue;
                }
            };
            let id = new["id"].as_str().context("missing drive id")?;
            rebuilt.insert(drive.id, id.to_owned());
            if known {
                self.unchanged += 1;
            } else {
                self.documents += 1;
            }
            self.drives.push(new);
        }
        self.grant(&permissions, &rebuilt, settings, runtime)
            .await?;
        // An erasure also removes the permissions that are here.
        let access = settings.authorization.permissions();
        guard_stored_permissions(runtime.reactor(), access).await?;
        let service = settings.attachments.service(runtime)?;
        for record in contents.records()? {
            match record? {
                Record::Marker(marker) => {
                    if store.is_purged(&marker.id).await? {
                        continue;
                    }
                    let drives = marker.drives.iter();
                    let drives = drives
                        .map(|id| rebuilt.get(id).unwrap_or(id).clone())
                        .collect();
                    runtime
                        .reactor()
                        .import_marker(&marker.id, &marker.operation()?, drives, false)
                        .await
                        .with_context(|| format!("the erasure of {}", marker.id))?;
                    self.erased += 1;
                }
                Record::Attachment(header) => {
                    self.copy(&header, &mut files, source, &service).await?;
                }
                Record::Remote(remote) => {
                    self.remotes.push(connection(remote, refused));
                }
                Record::Manual(text) => self.manual.push(text),
                Record::Document(_) | Record::Permissions(_) => {}
            }
        }
        self.miss(files);
        Ok(())
    }

    async fn copy(
        &mut self,
        header: &Header,
        files: &mut Files,
        source: &Source,
        service: &ph_attachments::Service,
    ) -> Result<()> {
        if !files.contains_key(&header.hash) {
            return Ok(());
        }
        let Some(file) = source.file(&header.hash) else {
            return Ok(());
        };
        match service.adopt(header, &file).await {
            Ok(added) => {
                self.copied += usize::from(added);
                files.remove(&header.hash);
                Ok(())
            }
            // Without its file, or with other contents, it is missing.
            Err(error) if ph_attachments::is_unusable(&error) => Ok(()),
            Err(error) => Err(error).context(format!("attachment {}", header.hash)),
        }
    }

    fn miss(&mut self, files: Files) {
        let missing = files.into_iter();
        self.missing
            .extend(missing.map(|(hash, document)| json!({"hash":hash,"document":document})));
    }

    /// Grants that this server has already win.
    async fn grant(
        &mut self,
        items: &[Permissions],
        ids: &BTreeMap<String, String>,
        settings: &Config,
        runtime: &Runtime,
    ) -> Result<()> {
        let settings = settings.authorization.permissions();
        let mut count = 0;
        edit_stored_permissions(runtime.reactor(), settings, |auth| {
            for item in items {
                let Some(id) = ids.get(&item.id) else {
                    continue;
                };
                if auth.permissions(id).is_some_and(|row| {
                    row.owner.is_some()
                        || row.protected.is_some()
                        || !row.grants.is_empty()
                        || !row.operations.is_empty()
                }) {
                    continue;
                }
                count += 1;
                if let Some(protected) = item.protected {
                    auth.set_protected(id, protected);
                }
                if let Some(owner) = &item.owner {
                    auth.set_owner(id, owner);
                }
                for grant in &item.users {
                    if let Some(level) = grant.level {
                        // The second call keeps the first time as the creation.
                        for at in [&grant.created_at, &grant.updated_at] {
                            auth.grant_by(id, &grant.user, level, &grant.by, at);
                        }
                    }
                }
                for grant in &item.operations {
                    if let Some(operation) = &grant.operation {
                        auth.grant_operation_by(
                            id,
                            operation,
                            &grant.user,
                            &grant.by,
                            &grant.created_at,
                        );
                    }
                }
            }
            count > 0
        })
        .await?;
        self.permissions += count;
        Ok(())
    }
}

/// The entry of a document that could not be stored. An error of the store
/// itself stops the import.
fn failed(document: &Document, error: anyhow::Error) -> Result<Value> {
    if about_store(&error) {
        return Err(error);
    }
    Ok(document.skipped(&format!("{:#}", error.root_cause())))
}

fn name_files(document: &Document, files: &mut Files) {
    for hash in &document.attachments {
        files
            .entry(hash.clone())
            .or_insert_with(|| document.id.clone());
    }
}

impl Source {
    fn file(&self, hash: &str) -> Option<PathBuf> {
        let folder = self.attachments.as_ref()?;
        let folder = std::path::absolute(folder).ok()?;
        // The hash comes from a database, so it could name another folder.
        ph_attachments::reference(hash).ok()?;
        Some(folder.join(&hash[..2]).join(&hash[2..4]).join(hash))
    }
}
