//! Portable logical snapshots include the current attachment content. App
//! keys, credentials and deployment secrets are backed up independently.
use anyhow::{Context, Result, ensure};
use ph_attachments::Service;
use ph_identity::{private, store_account, stored_account};
use ph_runtime::{Builder, Config, Runtime, now};
use ph_store::{MemoryStore, Snapshot, Store};
use ph_switchboard::Attachments;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Manifest {
    version: u32,
    store_sha256: String,
    identity: String,
    head: u64,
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

fn headers(snapshot: &Snapshot) -> Result<Vec<ph_attachments::Header>> {
    let mut headers = vec![];
    for row in &snapshot.records {
        if row.namespace != "attachments.metadata" {
            continue;
        }
        let Some(v) = row.value.as_ref() else {
            continue;
        };
        let h: ph_attachments::Header = serde_json::from_value(v.clone())?;
        ensure!(
            h.hash == row.key
                && h.hash.len() == 64
                && h.hash
                    .bytes()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
            "invalid attachment digest"
        );
        if matches!(h.status, ph_attachments::Status::Available) {
            headers.push(h);
        }
    }
    Ok(headers)
}
fn blob(root: &Path, hash: &str) -> PathBuf {
    root.join("attachments/content").join(&hash[..2]).join(hash)
}
fn check_file(root: &Path, header: &ph_attachments::Header) -> Result<()> {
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
    let snapshot = runtime.store().export().await?;
    snapshot.validate()?;
    let store = serde_json::to_vec(&snapshot)?;
    let manifest = Manifest {
        version: 1,
        store_sha256: ph_packages::sha256(&store),
        identity: runtime.key.did().into(),
        head: snapshot.head,
    };
    write(&temp.join("store.json"), &store)?;
    let files = headers(&snapshot)?;
    if !files.is_empty() {
        let source = settings.service(runtime)?;
        let destination = Service::filesystem(runtime.reactor().clone(), temp.join("attachments"))?;
        for h in &files {
            source.copy_object_to(h, &destination).await?;
            // Windows only flushes files that are open for writing.
            fs::OpenOptions::new()
                .write(true)
                .open(blob(temp, &h.hash))?
                .sync_all()?;
        }
    }
    write(
        &temp.join("manifest.json"),
        &serde_json::to_vec_pretty(&manifest)?,
    )?;
    ensure!(runtime.store().writable(), "lost ownership during backup");
    ph_packages::archive::rename_folder(temp, path)?;
    Ok(
        json!({"backup":path,"head":snapshot.head,"sha256":manifest.store_sha256,"key":manifest.identity,"attachments":files.len(),"includesApplicationKey":false}),
    )
}
pub async fn restore(config: Config, settings: &Attachments, path: &Path) -> Result<Value> {
    ensure!(!config.memory, "restore requires a persistent destination");
    let manifest: Manifest = serde_json::from_slice(&fs::read(path.join("manifest.json"))?)?;
    ensure!(manifest.version == 1, "unsupported backup format");
    let data = fs::read(path.join("store.json"))?;
    ensure!(
        ph_packages::sha256(&data) == manifest.store_sha256,
        "store checksum mismatch"
    );
    let snapshot: Snapshot = serde_json::from_slice(&data)?;
    snapshot.validate()?;
    ensure!(snapshot.head == manifest.head, "backup position mismatch");
    let files = headers(&snapshot)?;
    if let Some(warning) = private::exposed(path, "the backup") {
        eprintln!("warning: {warning}");
    }
    for h in &files {
        check_file(path, h)?;
    }
    let backend = config.database().await?;
    let current = backend.export().await?;
    ensure!(
        current.records.is_empty() && current.head == 0 && current.purged.is_empty(),
        "destination store must be empty"
    );
    // Verify the actual recovery path on a temporary database before writing
    // any production rows. This catches missing or changed model families.
    let scratch = Arc::new(MemoryStore::default());
    scratch.restore(snapshot.clone()).await?;
    let trial = Builder::new(config.clone())
        .store(scratch)
        .trial()
        .open()
        .await?;
    let key = trial.key.clone();
    let same_identity = manifest.identity == key.did();
    let check = async {
        trial.reactor().verify_projections().await?;
        if !files.is_empty() {
            let source = Service::filesystem(trial.reactor().clone(), path.join("attachments"))?;
            // Validate the entire input before writing even one object.
            for h in &files {
                source.verify_object(h).await?;
            }
            let destination = settings.service(&trial)?;
            for h in &files {
                source.copy_object_to(h, &destination).await?;
            }
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    trial.close().await?;
    check?;
    // Content addressed files are idempotent. Commit the store last, so an
    // interruption never publishes a row referencing an incomplete copy.
    backend.restore(snapshot).await?;
    // The account signs in only its own key, so another key could not start.
    if let Some(account) = stored_account(backend.as_ref()).await?
        && account["credentialSubject"]["id"] != key.did()
    {
        store_account(backend.as_ref(), None, key.did(), now()).await?;
    }
    backend.close().await?;
    Ok(
        json!({"restored":path,"head":manifest.head,"sameIdentity":same_identity,"originalKey":manifest.identity,"attachments":files.len()}),
    )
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
        assert!(private(&backup.join("store.json")));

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
