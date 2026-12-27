//! The packages that an administrator uploaded to a server without folders.
//! The files are in a storage of the host. What the server accepted is in its
//! store: a file without a record is only waste, which [`Unused`] removes.
use crate::{
    Store,
    management::{Installed, KEY, Records, STATE, is_name, label},
};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::{Stream, StreamExt};
use ph_model::ModelError;
use ph_packages::{
    PackageFiles, PackageManifest, VerifiedPackage,
    bundle::{Part, Reader},
    sha256, verify_stored,
};
use ph_rt::{
    duty::{Budget, Duty, Next},
    time::{sleep, timeout},
};
use ph_store::{Commit, Entry};
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

/// One record for each digest of a package.
const UPLOADS: &str = "runtime.package-uploads";
/// The digest of the last upload for each name.
const LATEST: &str = "runtime.package-latest";
const PAGE: u32 = 256;
/// An upload ends when no byte arrives for this time.
const STALL: Duration = Duration::from_secs(30);
/// The most time to read one package. A start waits for it.
const READING: Duration = Duration::from_secs(10);
const TRIES: u32 = 3;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Upload {
    /// `installed_at` is the time of the upload.
    package: Installed,
    /// The digests of its files, without the manifest.
    files: BTreeSet<String>,
    /// Since when it is neither installed nor the last upload of its name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unused_since: Option<u64>,
}

#[derive(Clone)]
pub struct Uploads {
    store: Arc<dyn Store>,
    files: Arc<dyn PackageFiles>,
    /// One change of the files at a time, because two packages can share some.
    /// Another server with the same store does not know this turn.
    turn: Arc<tokio::sync::Mutex<()>>,
    /// Whether a companion runs the code that needs Node.
    companion: bool,
}
impl Uploads {
    pub(crate) fn new(
        store: Arc<dyn Store>,
        files: Arc<dyn PackageFiles>,
        companion: bool,
    ) -> Self {
        Self {
            store,
            files,
            companion,
            turn: Arc::default(),
        }
    }
    /// Take the archive of the package with this digest, see
    /// [`ph_packages::bundle`]. It then waits for `installPackage`. After an
    /// error everything is as it was before.
    ///
    /// `authorize` runs before the first byte is read and again before the
    /// package counts as approved.
    pub async fn receive<S>(
        &self,
        digest: &str,
        registry: Option<String>,
        body: S,
        authorize: impl Fn() -> Result<()> + Send + 'static,
    ) -> Result<Installed>
    where
        S: Stream<Item = Result<Bytes>> + Send + Unpin + 'static,
    {
        authorize()?;
        let reader = Reader::new(digest).map_err(refused)?;
        if let Some(url) = &registry {
            let checked = label(url);
            checked.map_err(|error| Fault::BAD_USER_INPUT.because(error.to_string()))?;
        }
        let turn = self.turn.clone().lock_owned().await;
        let uploads = self.clone();
        // It also ends in order when the client leaves.
        let work = ph_rt::spawn(async move {
            let _turn = turn;
            let mut written = vec![];
            let stored = uploads.store_all(reader, body, registry, &mut written, authorize);
            let stored = Box::pin(stored).await;
            if stored.is_err()
                && let Err(error) = uploads.discard(written).await
            {
                tracing::warn!("files of a refused package stay for some days: {error:#}");
            }
            stored
        });
        work.await.context("the upload stopped")?
    }
    async fn store_all(
        &self,
        mut reader: Reader,
        mut body: impl Stream<Item = Result<Bytes>> + Unpin,
        registry: Option<String>,
        written: &mut Vec<String>,
        authorize: impl Fn() -> Result<()>,
    ) -> Result<Installed> {
        let mut version = None;
        loop {
            let block = timeout(STALL, body.next()).await;
            let block = block.map_err(|_| Fault::BAD_USER_INPUT.because("the upload stopped"))?;
            let Some(block) = block else { break };
            let block = block.map_err(|error| {
                tracing::warn!("an upload of a package ended early: {error:#}");
                Fault::BAD_USER_INPUT.because("the upload ended early")
            })?;
            let mut block = &block[..];
            while let Some(part) = reader.read(&mut block).map_err(refused)? {
                let (sha256, bytes) = match part {
                    Part::Manifest(manifest) => {
                        accept(&manifest, self.companion)?;
                        (manifest.digest()?, manifest.canonical()?)
                    }
                    Part::File {
                        path,
                        sha256,
                        bytes,
                    } => {
                        if path == "package.json" {
                            version = version_in(&bytes);
                        }
                        (sha256, bytes)
                    }
                };
                // Also after an error, the storage can have it.
                written.push(sha256.clone());
                self.files.write(&sha256, bytes).await?;
            }
        }
        let manifest = reader.finish().map_err(refused)?;
        let package = Installed::of(&manifest, version, registry)?;
        let files = manifest.artifacts.iter().map(|file| file.sha256.clone());
        let upload = Upload {
            files: files.collect(),
            package: package.clone(),
            unused_since: None,
        };
        let (name, digest) = (&package.name, &package.digest);
        let latest = self.store.get(LATEST, name).await?;
        let before = self.store.get(UPLOADS, digest).await?;
        let mut batch = Commit::default();
        batch
            .guard(LATEST, name, latest.revision)
            .guard(UPLOADS, digest, before.revision)
            .put(LATEST, name, json!(digest))
            .put(UPLOADS, digest, json!(upload));
        authorize()?;
        self.store.commit(batch).await?;
        Ok(package)
    }
    /// Delete these files, except those that an accepted package has. Another
    /// server can need them for its upload, and then they stay for [`Unused`].
    async fn discard(&self, files: Vec<String>) -> Result<()> {
        if files.is_empty() || self.store.shared().is_some() {
            return Ok(());
        }
        let used = used_files(&self.all().await?);
        for file in files.iter().filter(|file| !used.contains(*file)) {
            self.files.remove(file).await?;
        }
        Ok(())
    }
    async fn entries(&self, namespace: &str) -> Result<Vec<Entry>> {
        let mut all: Vec<Entry> = vec![];
        loop {
            let after = all.last().map(|entry| entry.key.clone());
            let page = self.store.scan(namespace, "", after.as_deref(), PAGE);
            let page = page.await?;
            let last = page.len() < PAGE as usize;
            all.extend(page);
            if last {
                return Ok(all);
            }
        }
    }
    /// Each upload with the revision of its record.
    async fn all(&self) -> Result<BTreeMap<String, (u64, Upload)>> {
        let entries = self.entries(UPLOADS).await?.into_iter();
        let uploads = entries.map(|entry| {
            let upload = serde_json::from_value(entry.value)?;
            Ok((entry.key, (entry.revision, upload)))
        });
        uploads.collect()
    }
    /// The digest of the last upload for each name.
    async fn newest(&self) -> Result<BTreeSet<String>> {
        let entries = self.entries(LATEST).await?.into_iter();
        let digests = entries.map(|entry| Ok(serde_json::from_value(entry.value)?));
        digests.collect()
    }
    /// The last upload for each name.
    pub(crate) async fn available(&self) -> Result<Vec<Installed>> {
        let newest = self.newest().await?;
        let uploads = self.all().await?.into_iter();
        let last = uploads.filter(|(digest, _)| newest.contains(digest));
        Ok(last.map(|(_, (_, upload))| upload.package).collect())
    }
    /// The last upload with this name.
    pub(crate) async fn latest(&self, name: &str) -> Result<Option<Installed>> {
        if !is_name(name) {
            return Ok(None);
        }
        let Some(digest) = self.store.get(LATEST, name).await?.value else {
            return Ok(None);
        };
        let digest: String = serde_json::from_value(digest)?;
        let upload = self.store.get(UPLOADS, &digest).await?.value;
        let upload = upload.context("the last upload of the package has no record")?;
        Ok(Some(serde_json::from_value::<Upload>(upload)?.package))
    }
    /// Read a package from the storage and check it again. The digest comes
    /// from the store of this server.
    pub(crate) async fn open(&self, digest: &str) -> Result<Arc<VerifiedPackage>> {
        let reading = async {
            let mut tries = 1;
            loop {
                let error = match self.read(digest).await {
                    Ok(package) => return Ok(Arc::new(package)),
                    Err(error) => error,
                };
                // Another try cannot make a wrong file right.
                if tries == TRIES || error.is::<ModelError>() {
                    return Err(error);
                }
                sleep(Duration::from_millis(200) * tries).await;
                tries += 1;
            }
        };
        let read = timeout(READING, reading).await;
        read.context("the storage of the packages did not answer in time")?
    }
    async fn read(&self, digest: &str) -> Result<VerifiedPackage> {
        let manifest = self.files.read(digest).await?;
        let manifest = manifest.ok_or_else(|| {
            ModelError::Unavailable("the storage does not have the manifest".into())
        })?;
        ensure!(
            sha256(&manifest) == digest,
            ModelError::Invalid("the storage has another manifest under this digest".into())
        );
        verify_stored(&manifest, self.files.as_ref()).await
    }
    /// The work that removes what no package needs any more.
    pub fn unused(&self) -> impl Duty + use<> {
        Unused {
            uploads: self.clone(),
            place: Mutex::default(),
        }
    }
}

fn refused(error: ModelError) -> Fault {
    let text = match error {
        ModelError::Invalid(text) => text,
        error => error.to_string(),
    };
    Fault::BAD_USER_INPUT.because(text)
}
/// Say as early as possible that this server can never run the package.
fn accept(manifest: &PackageManifest, companion: bool) -> Result<()> {
    ensure!(
        is_name(&manifest.name),
        Fault::BAD_USER_INPUT.because("the package needs a name as in npm")
    );
    let node = manifest.needs_node(companion);
    if node.is_empty() {
        return Ok(());
    }
    let mut text = format!(
        "PackageNeedsNodeError: this server does not have Node, and {}",
        node.join(", ")
    );
    // The other parts would stay refused.
    if !companion && manifest.needs_node(true).is_empty() {
        text +=
            ". Set extensions.companion to true, and a companion container runs what needs Node";
    }
    Err(Fault::BAD_USER_INPUT.because(text).into())
}
pub(crate) fn version_in(package_json: &[u8]) -> Option<String> {
    let data: serde_json::Value = serde_json::from_slice(package_json).ok()?;
    data["version"].as_str().map(str::to_owned)
}
fn used_files(uploads: &BTreeMap<String, (u64, Upload)>) -> BTreeSet<String> {
    let uploads = uploads.iter();
    let files = uploads.flat_map(|(digest, (_, upload))| upload.files.iter().chain([digest]));
    files.cloned().collect()
}

/// Removes old versions, and files that no package has.
struct Unused {
    uploads: Uploads,
    /// Where the next page of the files begins.
    place: Mutex<Option<String>>,
}
impl Unused {
    const INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
    /// An upload has the files now.
    const BUSY: Duration = Duration::from_secs(10 * 60);
    /// The time in which an operator can look at an old version, and in which
    /// an unfinished upload can still become complete.
    const KEPT: u64 = 7 * 24 * 60 * 60 * 1000;

    /// Forget the versions that are unused for too long. Returns the others.
    async fn forget(&self, now: u64) -> Result<BTreeMap<String, (u64, Upload)>> {
        let store = &self.uploads.store;
        let installed = store.get(STATE, KEY).await?;
        let records = installed.value.map(serde_json::from_value::<Records>);
        let records = records.transpose()?.unwrap_or_default();
        let mut used = self.uploads.newest().await?;
        used.extend(records.into_values().map(|package| package.digest));
        let mut uploads = self.uploads.all().await?;
        let mut batch = Commit::default();
        batch.guard(STATE, KEY, installed.revision);
        uploads.retain(|digest, (revision, upload)| {
            let before = upload.unused_since;
            upload.unused_since = (!used.contains(digest)).then(|| before.unwrap_or(now));
            let kept = upload.unused_since.is_none_or(|at| at + Self::KEPT > now);
            if !kept {
                batch.guard(UPLOADS, digest, *revision);
                batch.delete(UPLOADS, digest);
            } else if upload.unused_since != before {
                batch.guard(UPLOADS, digest, *revision);
                batch.put(UPLOADS, digest, json!(upload));
            }
            kept
        });
        if !batch.changes.is_empty() {
            store.commit(batch).await?;
        }
        Ok(uploads)
    }
}
#[ph_rt::async_trait]
impl Duty for Unused {
    fn name(&self) -> &str {
        "powerhouse/packages/unused"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        budget.item();
        let Ok(_turn) = self.uploads.turn.try_lock() else {
            return Ok(Next::after(Self::BUSY));
        };
        let now = self.uploads.store.now_ms().await?;
        let used = used_files(&self.forget(now).await?);
        let place = || self.place.lock().unwrap_or_else(PoisonError::into_inner);
        let mut after = place().take();
        loop {
            let page = self.uploads.files.list(after).await?;
            let old = page.files.into_iter().filter(|(file, written)| {
                !used.contains(file) && written.saturating_add(Self::KEPT) <= now
            });
            let old: Vec<_> = old.map(|(file, _)| file).collect();
            for file in &old {
                self.uploads.files.remove(file).await?;
            }
            budget.item();
            after = page.after;
            if after.is_none() {
                return Ok(Next::after(Self::INTERVAL));
            }
            if budget.spent() {
                *place() = after;
                return Ok(Next::Now);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_packages::{Artifact, ExtensionEntry, Folder, bundle, verify_files};
    use ph_store::MemoryStore;
    use std::{
        fs::File,
        sync::atomic::{AtomicBool, Ordering::SeqCst},
        time::{Duration, SystemTime},
    };

    async fn upload(uploads: &Uploads, code: &'static str) -> Result<String> {
        upload_while(uploads, code, || Ok(())).await
    }
    async fn upload_while(
        uploads: &Uploads,
        code: &'static str,
        authorize: impl Fn() -> Result<()> + Send + 'static,
    ) -> Result<String> {
        let mut manifest = PackageManifest::new("notes");
        for (path, content) in [("entry.js", code), ("shared.json", "{}")] {
            manifest.artifacts.push(Artifact {
                path: path.into(),
                sha256: sha256(content.as_bytes()),
            });
        }
        manifest.extensions.push(ExtensionEntry {
            kind: "job".into(),
            export: "Entry".into(),
            path: "entry.js".into(),
            options: json!({}),
        });
        let package = verify_files(&serde_json::to_vec(&manifest)?, |path| {
            Ok(if path == "entry.js" { code } else { "{}" }.into())
        })?;
        let mut archive = vec![];
        let digest = bundle::write(&package, &mut archive)?;
        let body = futures::stream::iter([Ok(Bytes::from(archive))]);
        uploads.receive(&digest, None, body, authorize).await?;
        Ok(digest)
    }

    #[tokio::test]
    async fn rights_that_end_during_an_upload_do_not_count() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let files = Arc::new(Folder::new(folder.path()));
        let uploads = Uploads::new(Arc::new(MemoryStore::default()), files, false);
        let asked = AtomicBool::new(false);
        let once = move || {
            ensure!(!asked.swap(true, SeqCst), Fault::FORBIDDEN);
            Ok(())
        };
        let refused = upload_while(&uploads, "1", once).await.unwrap_err();
        assert_eq!(Fault::of(&refused), Some(&Fault::FORBIDDEN));
        assert!(uploads.available().await?.is_empty());
        assert_eq!(std::fs::read_dir(folder.path())?.count(), 0);
        Ok(())
    }

    #[test]
    fn a_refusal_names_the_setting_only_if_it_helps() -> Result<()> {
        let mut manifest = PackageManifest::new("notes");
        let entry = |kind: &str| ExtensionEntry {
            kind: kind.into(),
            export: "Entry".into(),
            path: "entry.js".into(),
            options: json!({}),
        };
        manifest.extensions.push(entry("job"));
        let bundle = json!({"runs":"node","node":["child_process"]});
        let bundle = serde_json::from_value(bundle)?;
        manifest.bundles.insert("entry.js".into(), bundle);
        accept(&manifest, true)?;
        let refused = |manifest: &PackageManifest, companion| {
            let error = accept(manifest, companion).unwrap_err();
            error.to_string()
        };
        let text = refused(&manifest, false);
        assert!(text.contains("PackageNeedsNodeError"), "{text}");
        assert!(text.contains("Set extensions.companion to true"), "{text}");
        manifest.extensions.push(entry("plugin"));
        for companion in [false, true] {
            let text = refused(&manifest, companion);
            assert!(text.contains("the plugin Entry"), "{text}");
            assert!(!text.contains("extensions.companion"), "{text}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn an_old_version_stays_for_a_week() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let files = Arc::new(Folder::new(folder.path()));
        let uploads = Uploads::new(store.clone(), files.clone(), false);
        let clean = async || uploads.unused().pass(&Budget::new(10, 100)).await;
        // Make everything older, because nobody can wait for so long.
        let age = async |days: u64| -> Result<()> {
            let time = Duration::from_secs(days * 24 * 60 * 60);
            for file in std::fs::read_dir(folder.path())? {
                let file = File::options().write(true).open(file?.path())?;
                file.set_modified(SystemTime::now() - time)?;
            }
            for (digest, (revision, mut upload)) in uploads.all().await? {
                let earlier = |at: u64| at - time.as_millis() as u64;
                upload.unused_since = upload.unused_since.map(earlier);
                let mut batch = Commit::default();
                batch.guard(UPLOADS, &digest, revision);
                batch.put(UPLOADS, &digest, json!(upload));
                store.commit(batch).await?;
            }
            Ok(())
        };
        let old = upload(&uploads, "1").await?;
        // Files of an upload that was killed.
        files.write(&sha256(b"lost"), b"lost".into()).await?;
        let installed = json!({"notes": uploads.latest("notes").await?});
        let mut batch = Commit::default();
        batch.guard(STATE, KEY, 0).put(STATE, KEY, installed);
        store.commit(batch).await?;
        clean().await?;
        assert!(files.read(&sha256(b"lost")).await?.is_some());
        let new = upload(&uploads, "2").await?;
        age(8).await?;
        clean().await?;
        assert!(files.read(&sha256(b"lost")).await?.is_none());
        // It is still installed.
        uploads.open(&old).await?;

        let installed = store.get(STATE, KEY).await?;
        let mut batch = Commit::default();
        batch.guard(STATE, KEY, installed.revision);
        batch.put(STATE, KEY, json!({"notes": uploads.latest("notes").await?}));
        store.commit(batch).await?;
        clean().await?;
        age(6).await?;
        clean().await?;
        uploads.open(&old).await?;
        age(8).await?;
        clean().await?;
        assert!(uploads.open(&old).await.is_err());
        assert!(files.read(&sha256(b"1")).await?.is_none());
        // Both versions have the other file.
        uploads.open(&new).await?;
        Ok(())
    }
}
