//! A backup is a folder with the archive of the store and the current files of
//! the attachments. App keys and deployment secrets are backed up apart.
use anyhow::{Context, Result, bail, ensure};
use ph_attachments::{Header, NAMES, Service, Status, is_unusable};
use ph_identity::{private, store_account, stored_account};
use ph_runtime::{Builder, Config, Runtime, now};
use ph_store::{
    Export, MAX_PAGE, Snapshot, Store, StoredRecord,
    archive::{self, Reader, Writer},
    scan_around,
    transfer::{Line, Page, Text, copy},
};
use ph_store_sqlite::SqliteStore;
use ph_switchboard::Attachments;
use ph_sync::SyncManager;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    io::{BufWriter, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

/// The archive in the folder of a backup.
pub const ARCHIVE: &str = "store.jsonl.gz";
/// The database file of a Worker, if a person puts the files beside it.
const DATABASE: &str = "store.sqlite3";
pub const FILES: &str = "attachments";
pub const PRIVATE: &str = "The backup has the documents, permissions, sessions and encrypted secrets of the server, so keep it private. It does not have the application key, the secrets key and the tables of packages. Save them apart.";
pub const HEADERS: &str = "attachments.metadata";

/// Version 1, which has the whole store in one JSON file.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Manifest {
    version: u32,
    store_sha256: String,
    identity: String,
    head: u64,
}
impl Manifest {
    fn read(folder: &Path) -> Result<(Self, Snapshot)> {
        let manifest: Self = serde_json::from_slice(&fs::read(folder.join("manifest.json"))?)?;
        ensure!(manifest.version == 1, "unsupported backup format");
        let data = fs::read(folder.join("store.json"))?;
        ensure!(
            ph_packages::sha256(&data) == manifest.store_sha256,
            "store checksum mismatch"
        );
        let snapshot: Snapshot = serde_json::from_slice(&data)?;
        ensure!(snapshot.head == manifest.head, "backup position mismatch");
        Ok((manifest, snapshot))
    }
}

/// What a restore can read.
pub enum Source {
    Snapshot(PathBuf),
    Archive(PathBuf),
    /// The database file of a Durable Object, or of a stopped native server.
    Database(PathBuf),
}
impl Source {
    pub fn find(path: &Path) -> Result<Self> {
        if path.is_dir() {
            let archive = path.join(ARCHIVE);
            let database = path.join(DATABASE);
            return Ok(if archive.exists() {
                Self::Archive(archive)
            } else if database.exists() {
                Self::Database(database)
            } else {
                Self::Snapshot(path.into())
            });
        }
        let mut start = Vec::new();
        let file =
            File::open(path).with_context(|| format!("could not open {}", path.display()))?;
        file.take(16).read_to_end(&mut start)?;
        if start == b"SQLite format 3\0" {
            Ok(Self::Database(path.into()))
        } else if start.starts_with(&[0x1f, 0x8b]) {
            Ok(Self::Archive(path.into()))
        } else {
            bail!(
                "{} is no backup. Name the folder of `ph-rs backup`, an archive of a store, or the database file of a Durable Object",
                path.display()
            )
        }
    }
    /// Fill an empty store. Returns its head and the key of the earlier server.
    /// The files of a server on this computer have the names of their content, so
    /// it needs the names of a bucket only until it has the files.
    async fn copy_to(&self, store: &dyn Store, names: bool) -> Result<(u64, Option<String>)> {
        let copy = async |export: &mut dyn Export| {
            let mut export = Moved { export, names };
            copy(&mut export, store).await
        };
        Ok(match self {
            Self::Snapshot(folder) => {
                let (manifest, snapshot) = Manifest::read(folder)?;
                let head = copy(snapshot.into_export()?.as_mut()).await?;
                (head, Some(manifest.identity))
            }
            Self::Archive(path) => {
                let mut archive = Reader::new(File::open(path)?)?;
                let head = copy(&mut archive).await?;
                (head, archive.header().identity.clone())
            }
            Self::Database(path) => {
                let database = SqliteStore::exported(path).await?;
                let head = copy(database.begin_export().await?.as_mut()).await?;
                database.close().await;
                (head, None)
            }
        })
    }
    /// Write it as an archive of this version.
    pub async fn write_to<W: Write + Send>(&self, out: W) -> Result<W> {
        let archive = |identity| Writer::new(out, &archive::Header::new(identity));
        let (out, _) = match self {
            Self::Snapshot(folder) => {
                let (manifest, snapshot) = Manifest::read(folder)?;
                let mut export = snapshot.into_export()?;
                archive::write(export.as_mut(), archive(Some(manifest.identity))?).await?
            }
            Self::Archive(path) => {
                let mut source = Reader::new(File::open(path)?)?;
                let out = archive(source.header().identity.clone())?;
                archive::write(&mut source, out).await?
            }
            Self::Database(path) => {
                let database = SqliteStore::exported(path).await?;
                let mut export = database.begin_export().await?;
                let written = archive::write(export.as_mut(), archive(None)?).await?;
                drop(export);
                database.close().await;
                written
            }
        };
        Ok(out)
    }
}

/// What a server on this computer takes from an export.
struct Moved<'a> {
    export: &'a mut dyn Export,
    names: bool,
}
#[ph_rt::async_trait]
impl Export for Moved<'_> {
    async fn next(&mut self) -> ph_store::Result<Page> {
        let mut page = self.export.next().await?;
        SyncManager::prepare_restore(&mut page.lines)?;
        if !self.names {
            page.lines.retain(|line| match line {
                Line::Record(record) => !NAMES.contains(&&*record.namespace),
                _ => true,
            });
        }
        Ok(page)
    }
}

pub fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}
pub fn write(path: &Path, data: &[u8]) -> Result<()> {
    persist(tempfile::NamedTempFile::new_in(parent(path))?, path, data)
}
/// Write documents. Only this account can open the file.
pub fn write_private(path: &Path, data: &[u8]) -> Result<()> {
    persist(private::temporary_in(parent(path))?, path, data)
}
fn persist(mut temp: tempfile::NamedTempFile, path: &Path, data: &[u8]) -> Result<()> {
    temp.write_all(data)?;
    temp.as_file().sync_all()?;
    temp.persist_noclobber(path)?;
    Ok(())
}

/// The attachment of a record in the store, if its file is there.
fn header(key: &str, value: Value) -> Result<Option<Header>> {
    let header: Header = serde_json::from_value(value)?;
    ensure!(
        header.hash == key
            && key.len() == 64
            && key
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "invalid attachment digest"
    );
    Ok(matches!(header.status, Status::Available).then_some(header))
}
/// The attachment of this line of an archive.
pub fn attachment(record: &StoredRecord<Text>) -> Result<Option<Header>> {
    match &record.value {
        Some(value) if record.namespace == HEADERS => {
            header(&record.key, serde_json::from_str(value.get())?)
        }
        _ => Ok(None),
    }
}
/// Do this with each attachment of the store. Returns how many there are.
async fn each_file(
    store: &dyn Store,
    mut work: impl AsyncFnMut(&Header) -> Result<()>,
) -> Result<u64> {
    let mut count = 0;
    each_record(store, async |key, value| {
        if let Some(header) = header(key, value?)? {
            work(&header).await?;
            count += 1;
        }
        Ok(())
    })
    .await?;
    Ok(count)
}
/// The same with each record of an attachment, also a damaged one.
async fn each_record(
    store: &dyn Store,
    mut work: impl AsyncFnMut(&str, ph_store::Result<Value>) -> Result<()>,
) -> Result<()> {
    let mut after = None;
    loop {
        let page = scan_around(store, HEADERS, "", after.as_deref(), MAX_PAGE / 10).await?;
        for damage in page.damaged {
            let key = damage.key.clone();
            work(&key, Err(damage.into())).await?;
        }
        for entry in page.entries {
            work(&entry.key, Ok(entry.value)).await?;
        }
        after = page.next;
        if after.is_none() {
            return Ok(());
        }
    }
}
/// Read every file. Gives the number of those with the contents of their hash,
/// and a line for each problem.
pub async fn check_files(runtime: &Runtime, settings: &Attachments) -> (u64, Vec<String>) {
    let (mut service, mut sound, mut problems) = (None, 0, vec![]);
    let work = each_record(runtime.store().as_ref(), async |key, value| {
        let found = value.map_err(Into::into);
        let header = match found.and_then(|value| header(key, value)) {
            Ok(Some(header)) => header,
            Ok(None) => return Ok(()),
            Err(error) => {
                let reason = ph_wire::reason(&error);
                problems.push(format!("{key}: its record is not valid: {reason}"));
                return Ok(());
            }
        };
        if service.is_none() {
            service = Some(settings.service(runtime)?);
        }
        let Some(service) = &service else {
            return Ok(());
        };
        match service.verify_object(&header).await {
            Ok(()) => sound += 1,
            Err(error) => {
                let reason = ph_wire::reason(&error);
                problems.push(match is_unusable(&error) {
                    true => format!("{key}: {reason}"),
                    // The file itself can be sound.
                    false => format!("{key}: could not be read: {reason}"),
                });
            }
        }
        Ok(())
    });
    if let Err(error) = work.await {
        let reason = ph_wire::reason(&error);
        problems.push(format!("the check of the attachments stopped: {reason}"));
    }
    (sound, problems)
}
fn blob(root: &Path, hash: &str) -> PathBuf {
    root.join(FILES).join("content").join(&hash[..2]).join(hash)
}
async fn check_file(root: &Path, files: &Service, header: &Header) -> Result<()> {
    let name = files.path_of(header).await?;
    let name = name.with_context(|| format!("missing attachment {}", header.hash))?;
    let path = root.join(FILES).join(name);
    let meta = fs::symlink_metadata(&path)
        .with_context(|| format!("missing attachment {}", header.hash))?;
    ensure!(
        meta.is_file() && meta.len() == header.size_bytes,
        "attachment length mismatch"
    );
    ensure!(
        path.canonicalize()?.starts_with(root.canonicalize()?),
        "attachment outside backup"
    );
    Ok(())
}
pub async fn save(runtime: &Runtime, settings: &Attachments, path: &Path) -> Result<Value> {
    ensure!(!path.try_exists()?, "backup destination already exists");
    let stage = private::TemporaryFolder::new_in(parent(path))?;
    let temp = stage.path();
    if settings.s3.is_some() {
        settings.service(runtime)?.sweep().await?;
    }
    let name = temp.join(ARCHIVE);
    let identity = runtime.key.did();
    let out = BufWriter::new(private::create_file(&name)?);
    let out = Writer::new(out, &archive::Header::new(Some(identity.into())))?;
    let mut export = runtime.store().begin_export().await?;
    let (out, end) = archive::write(export.as_mut(), out).await?;
    drop(export);
    out.into_inner()?.sync_all()?;

    // Read it again, for the attachments and to check what is on the disk.
    let mut archive = Reader::new(File::open(&name)?)?;
    let (mut files, mut places) = (0, None);
    loop {
        let page = archive.next().await?;
        for line in page.lines {
            let Line::Record(record) = line else {
                continue;
            };
            let Some(header) = attachment(&record)? else {
                continue;
            };
            if places.is_none() {
                let destination = Service::filesystem(runtime.reactor().clone(), temp.join(FILES))?;
                places = Some((settings.service(runtime)?, destination));
            }
            if let Some((source, destination)) = &places {
                source.copy_object_to(&header, destination).await?;
                // Windows only flushes files that are open for writing.
                fs::OpenOptions::new()
                    .write(true)
                    .open(blob(temp, &header.hash))?
                    .sync_all()?;
                files += 1;
            }
        }
        if page.head.is_some() {
            break;
        }
    }
    // Windows does not rename a folder with an open file.
    drop(archive);
    ensure!(runtime.store().writable(), "lost ownership during backup");
    ph_packages::archive::rename_folder(temp, path)?;
    eprintln!("{PRIVATE}");
    Ok(json!({
        "backup": path,
        "head": end.head,
        "operations": end.events,
        "sha256": end.sha256,
        "key": identity,
        "attachments": files,
        "includesApplicationKey": false,
        "includesSecretsKey": false,
    }))
}
pub async fn restore(config: Config, settings: &Attachments, path: &Path) -> Result<Value> {
    ensure!(!config.memory, "restore requires a persistent destination");
    let source = Source::find(path)?;
    // One file has no attachments, so they come another way.
    let folder = path.is_dir().then_some(path);
    if let Some(warning) = folder.and_then(|path| private::exposed(path, "the backup")) {
        eprintln!("warning: {warning}");
    }
    let backend = config.database().await?;
    match backend.begin_import().await {
        Ok(import) => drop(import),
        Err(error) if error.is_conflict() => bail!("destination store must be empty"),
        Err(error) => return Err(error.into()),
    }
    // Verify the actual recovery path on a temporary database before writing
    // any production rows. This catches missing or changed model families.
    let scratch = private::TemporaryFolder::new_in(&config.data_dir)?;
    let copied = SqliteStore::open(scratch.path().join("trial.sqlite3")).await?;
    let (head, identity) = source.copy_to(&copied, true).await?;
    let trial = Builder::new(config.clone())
        .store(Arc::new(copied.clone()))
        .trial()
        .open()
        .await?;
    let key = trial.key.clone();
    let check = async {
        trial.reactor().verify_projections().await?;
        let store = trial.store();
        let store = store.as_ref();
        let Some(folder) = folder else {
            let mut destination = None;
            let mut missing = 0;
            let files = each_file(store, async |header| {
                if destination.is_none() {
                    destination = Some(settings.service(&trial)?);
                }
                if let Some(place) = &destination {
                    match place.verify_object(header).await {
                        Err(error) if is_unusable(&error) => missing += 1,
                        result => result?,
                    }
                }
                Ok(())
            });
            return Ok((files.await?, missing));
        };
        let place = folder.join(FILES);
        let mut source = None;
        let files = each_file(store, async |header| {
            if source.is_none() {
                ensure!(place.is_dir(), "missing attachment {}", header.hash);
                source = Some(Service::copied(trial.reactor().clone(), &place)?);
            }
            match &source {
                Some(source) => check_file(folder, source, header).await,
                None => Ok(()),
            }
        });
        let files = files.await?;
        if let Some(source) = source {
            // Validate the entire input before writing even one object.
            each_file(store, async |header| source.verify_object(header).await).await?;
            let destination = settings.service(&trial)?;
            let copy = async |header: &Header| source.copy_object_to(header, &destination).await;
            each_file(store, copy).await?;
        }
        Ok::<_, anyhow::Error>((files, 0))
    }
    .await;
    trial.close().await?;
    copied.close().await;
    // It can be as large as the store.
    drop(scratch);
    let (files, missing) = check?;
    // Content addressed files are idempotent. Commit the store last, so an
    // interruption never publishes a row referencing an incomplete copy.
    source.copy_to(backend.as_ref(), false).await?;
    // The account signs in only its own key, so another key could not start.
    if let Some(account) = stored_account(backend.as_ref()).await?
        && account["credentialSubject"]["id"] != key.did()
    {
        store_account(backend.as_ref(), None, key.did(), now()).await?;
    }
    backend.close().await?;
    if missing > 0 {
        eprintln!(
            "warning: {missing} attachments of the store are not in the place for the files of this server. {} does not have them. Copy each one from the earlier server to content/ab/abcdef..., where abcdef... is its SHA-256 digest",
            path.display()
        );
    }
    Ok(json!({
        "restored": path,
        "head": head,
        // A database file does not say it.
        "sameIdentity": identity.as_deref().map(|identity| identity == key.did()),
        "originalKey": identity,
        "attachments": files - missing,
        "missingAttachments": missing,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_attachments::{Blobs, Memory, Options, hash};

    #[tokio::test]
    async fn a_backup_and_an_external_attachment_folder_are_private() -> Result<()> {
        let root = tempfile::tempdir()?;
        #[cfg(unix)]
        let private = |path: &Path| {
            use std::os::unix::fs::PermissionsExt;
            fs::metadata(path).unwrap().permissions().mode() & 0o777 == 0o700
        };
        #[cfg(windows)]
        let private = {
            let shared = std::process::Command::new("icacls")
                .arg(root.path())
                .args(["/grant", "*S-1-5-32-545:(OI)(CI)RX"])
                .output()?;
            assert!(shared.status.success(), "{shared:?}");
            |path: &Path| private::exposed(path, "it").is_none()
        };
        let volume = |name: &str| Attachments {
            directory: Some(root.path().join(name)),
            ..Default::default()
        };
        let settings = volume("volume");
        let runtime = Runtime::open(Config::at(root.path().join("data"))).await?;
        let files = settings.service(&runtime)?;
        assert!(private(&root.path().join("volume")));
        let user = runtime.reactor().subject();
        let options = Options::new("note.txt", "text/plain");
        let id = files.reserve(&user, options).await?.reservation_id;
        files.put(&user, &id, "note".into()).await?;
        let backup = root.path().join("backup");
        assert_eq!(save(&runtime, &settings, &backup).await?["attachments"], 1);
        runtime.close().await?;
        assert!(private(&backup));
        assert!(private(&backup.join("attachments")));
        #[cfg(windows)]
        assert!(private(&backup.join(ARCHIVE)));

        let config = Config::at(root.path().join("restored"));
        let settings = volume("restored-volume");
        restore(config.clone(), &settings, &backup).await?;
        assert!(private(&root.path().join("restored-volume")));
        let runtime = Runtime::open(config).await?;
        let (_, file) = settings.service(&runtime)?.get(&hash(b"note")).await?;
        assert_eq!(file.bytes().await?.as_ref(), b"note");
        runtime.close().await
    }

    #[tokio::test]
    async fn a_check_of_the_files_names_each_problem_and_goes_on() -> Result<()> {
        let root = tempfile::tempdir()?;
        let runtime = Runtime::open(Config::at(root.path().join("data"))).await?;
        let volume = |name: &str| Attachments {
            directory: Some(root.path().join(name)),
            ..Default::default()
        };
        let settings = volume("volume");
        let files = settings.service(&runtime)?;
        let user = runtime.reactor().subject();
        for text in ["sound", "changed"] {
            let options = Options::new("note.txt", "text/plain");
            let id = files.reserve(&user, options).await?.reservation_id;
            files.put(&user, &id, text.into()).await?;
        }
        let changed = hash(b"changed");
        let header = files.stat(&changed).await?;
        let path = files.path_of(&header).await?.context("no path")?;
        fs::write(root.path().join("volume").join(path), "CHANGED")?;
        let mut batch = ph_store::Commit::default();
        batch.put(HEADERS, "0", serde_json::json!({"status":"available"}));
        runtime.store().commit(batch).await?;

        let (sound, problems) = check_files(&runtime, &settings).await;
        assert_eq!((sound, problems.len()), (1, 2), "{problems:?}");
        assert!(problems[0].starts_with("0: its record is not valid"));
        assert_eq!(
            problems[1],
            format!("{changed}: attachment checksum mismatch")
        );

        // Without the storage, nobody knows whether a file is damaged.
        fs::write(root.path().join("a file"), "")?;
        let (sound, problems) = check_files(&runtime, &volume("a file")).await;
        assert_eq!((sound, problems.len()), (0, 2), "{problems:?}");
        assert!(problems[1].contains("the check of the attachments stopped"));
        runtime.close().await
    }

    /// The bucket of a Worker has names of its own, and its store knows them.
    #[tokio::test]
    async fn the_files_of_a_bucket_get_the_names_of_their_content() -> Result<()> {
        let root = tempfile::tempdir()?;
        let runtime = Runtime::open(Config::at(root.path().join("data"))).await?;
        let bucket = Arc::new(Memory::default());
        let files = Service::over(runtime.reactor().clone(), bucket.clone());
        let user = runtime.reactor().subject();
        let options = Options::new("note.txt", "text/plain");
        let id = files.reserve(&user, options).await?.reservation_id;
        files.put(&user, &id, "note".into()).await?;
        let backup = root.path().join("backup");
        fs::create_dir_all(backup.join(FILES))?;
        let out = File::create(backup.join(ARCHIVE))?;
        let out = Writer::new(out, &archive::Header::new(None))?;
        archive::write(runtime.store().begin_export().await?.as_mut(), out).await?;
        runtime.close().await?;

        let config = Config::at(root.path().join("restored"));
        let settings = Attachments::default();
        let missing = restore(config.clone(), &settings, &backup).await;
        assert!(missing.unwrap_err().to_string().contains("missing"));
        for (name, _) in bucket.list(None).await?.files {
            let file = bucket.open(&name, None).await?.unwrap();
            fs::write(backup.join(FILES).join(name), file.bytes().await?)?;
        }
        let restored = restore(config.clone(), &settings, &backup).await?;
        assert_eq!(restored["attachments"], 1);
        let runtime = Runtime::open(config).await?;
        let (_, file) = settings.service(&runtime)?.get(&hash(b"note")).await?;
        assert_eq!(file.bytes().await?.as_ref(), b"note");
        for name in NAMES {
            assert!(runtime.store().scan(name, "", None, 1).await?.is_empty());
        }
        runtime.close().await
    }
}
