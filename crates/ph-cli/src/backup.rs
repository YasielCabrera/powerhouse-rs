//! A backup is a folder with the archive of the store and the current files of
//! the attachments. App keys and deployment secrets are backed up apart.
use anyhow::{Context, Result, bail, ensure};
use ph_attachments::{Header, Service, Status, is_unusable};
use ph_identity::{private, store_account, stored_account};
use ph_runtime::{Builder, Config, Runtime, now};
use ph_store::{
    Export, MAX_PAGE, Snapshot, Store,
    archive::{self, Reader, Writer},
    transfer::{Line, copy},
};
use ph_store_sqlite::SqliteStore;
use ph_switchboard::Attachments;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    io::{BufWriter, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

/// The archive in the folder of a backup.
const ARCHIVE: &str = "store.jsonl.gz";
const FILES: &str = "attachments";
const HEADERS: &str = "attachments.metadata";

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
enum Source {
    Snapshot(PathBuf),
    Archive(PathBuf),
    /// The database file of a Durable Object, or of a stopped native server.
    Database(PathBuf),
}
impl Source {
    fn find(path: &Path) -> Result<Self> {
        if path.is_dir() {
            let archive = path.join(ARCHIVE);
            return Ok(if archive.exists() {
                Self::Archive(archive)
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
    async fn copy_to(&self, store: &dyn Store) -> Result<(u64, Option<String>)> {
        Ok(match self {
            Self::Snapshot(folder) => {
                let (manifest, snapshot) = Manifest::read(folder)?;
                let head = copy(snapshot.into_export()?.as_mut(), store).await?;
                (head, Some(manifest.identity))
            }
            Self::Archive(path) => {
                let mut archive = Reader::new(File::open(path)?)?;
                let head = copy(&mut archive, store).await?;
                (head, archive.header().identity.clone())
            }
            Self::Database(path) => {
                let database = SqliteStore::exported(path).await?;
                let head = copy(database.begin_export().await?.as_mut(), store).await?;
                database.close().await;
                (head, None)
            }
        })
    }
}

fn parent(path: &Path) -> &Path {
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
/// Do this with each attachment of the store. Returns how many there are.
async fn each_file(
    store: &dyn Store,
    mut work: impl AsyncFnMut(&Header) -> Result<()>,
) -> Result<u64> {
    let (mut after, mut count) = (None, 0);
    loop {
        let page = store
            .scan(HEADERS, "", after.as_deref(), MAX_PAGE / 10)
            .await?;
        let Some(last) = page.last() else {
            return Ok(count);
        };
        after = Some(last.key.clone());
        for entry in page {
            if let Some(header) = header(&entry.key, entry.value)? {
                work(&header).await?;
                count += 1;
            }
        }
    }
}
fn blob(root: &Path, hash: &str) -> PathBuf {
    root.join(FILES).join("content").join(&hash[..2]).join(hash)
}
fn check_file(root: &Path, header: &Header) -> Result<()> {
    let path = blob(root, &header.hash);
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
            let Some(value) = record.value.filter(|_| record.namespace == HEADERS) else {
                continue;
            };
            let Some(header) = header(&record.key, serde_json::from_str(value.get())?)? else {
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
    eprintln!(
        "The backup has the documents, permissions, sessions and encrypted secrets of the server, so keep it private. It does not have the application key, the secrets key and the tables of packages. Save them apart."
    );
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
    let (head, identity) = source.copy_to(&copied).await?;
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
        let files = each_file(store, async |header| check_file(folder, header)).await?;
        if files > 0 {
            let source = Service::filesystem(trial.reactor().clone(), folder.join(FILES))?;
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
    source.copy_to(backend.as_ref()).await?;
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
    use ph_attachments::{Options, hash};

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
}
