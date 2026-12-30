//! Transport a reviewed package without including unrelated files from the
//! project directory. Verification and unpacking never evaluate the package.
use crate::{Binding, VerifiedPackage, verify};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{self, BufReader, BufWriter, Seek, Write},
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError, mpsc},
    time::Duration,
};
use web_time::Instant;
use zip::{ZipArchive, ZipWriter, write::SimpleFileOptions};

const MANIFEST: &str = "powerhouse.json";
const MAX_EXPANDED: u64 = 5 * 1024 * 1024 * 1024;
const MAX_ENTRIES: usize = 520_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Receipt {
    pub name: String,
    pub digest: String,
    pub sha256: String,
    pub entries: usize,
    pub bytes: u64,
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}
fn checksum(file: &mut File) -> Result<String> {
    file.rewind()?;
    let mut hash = Sha256::new();
    io::copy(file, &mut hash)?;
    file.rewind()?;
    Ok(format!("{:x}", hash.finalize()))
}
pub fn file_digest(path: &Path) -> Result<String> {
    ensure!(
        fs::symlink_metadata(path)?.is_file(),
        "expected a regular resource"
    );
    checksum(&mut File::open(path)?)
}
pub const NODE_FILE: &str = if cfg!(windows) {
    "powerhouse-node.exe"
} else {
    "powerhouse-node"
};
fn normalized(raw: &str) -> Result<&str> {
    let name = raw.strip_suffix('/').unwrap_or(raw);
    ensure!(
        !name.contains(['\\', ':', '\0'])
            && name.split('/').all(|part| !matches!(part, "" | "." | ".."))
            && name.split('/').take(100).count() < 100
            && name.len() <= 4096,
        "invalid package path"
    );
    Ok(name)
}

fn add_tree(root: &Path, dir: &str, files: &mut BTreeSet<String>) -> Result<()> {
    ensure!(files.len() < MAX_ENTRIES, "too many archive entries");
    files.insert(format!("{dir}/"));
    for entry in fs::read_dir(root.join(dir))? {
        let entry = entry?;
        let file = entry
            .file_name()
            .into_string()
            .map_err(|_| anyhow::anyhow!("non-UTF-8 dependency"))?;
        let name = format!("{dir}/{file}");
        normalized(&name)?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            add_tree(root, &name, files)?;
        } else {
            ensure!(kind.is_file(), "unexpected dependency type");
            files.insert(name);
        }
    }
    Ok(())
}
fn inventory(pkg: &VerifiedPackage) -> Result<BTreeSet<String>> {
    let mut files = BTreeSet::from([MANIFEST.to_string()]);
    for item in &pkg.manifest.artifacts {
        ensure!(
            normalized(&item.path)? == item.path && files.insert(item.path.clone()),
            "invalid archive artifact"
        );
    }
    if pkg.node_tree().is_some() {
        add_tree(pkg.directory(), "node_modules", &mut files)?;
    } else {
        ensure!(
            pkg.manifest
                .models
                .iter()
                .all(|m| !matches!(m, Binding::Node { .. }))
                && pkg
                    .extensions
                    .iter()
                    .all(|e| matches!(e.kind.as_str(), "editor" | "app")),
            "import Node packages with --standalone before packing"
        );
    }
    ensure!(files.len() <= MAX_ENTRIES, "too many archive entries");
    Ok(files)
}
fn create(file: &mut File, pkg: &VerifiedPackage) -> Result<usize> {
    let files = inventory(pkg)?;
    let mut out = ZipWriter::new(BufWriter::new(file));
    let options = SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated)
        .compression_level(Some(3))
        .unix_permissions(0o600);
    let mut size = 0;
    for name in &files {
        if name.ends_with('/') {
            out.add_directory(name, SimpleFileOptions::default().unix_permissions(0o700))?;
            continue;
        }
        if name == MANIFEST {
            out.start_file(name, options)?;
            let mut bytes = serde_json::to_vec_pretty(&pkg.manifest)?;
            bytes.push(b'\n');
            out.write_all(&bytes)?;
            size += bytes.len() as u64;
        } else if pkg.has(name) {
            let bytes = pkg.bytes(name)?;
            out.start_file(name, options)?;
            out.write_all(&bytes)?;
            size += bytes.len() as u64;
        } else {
            let path = pkg.directory().join(name);
            let meta = fs::symlink_metadata(&path)?;
            ensure!(meta.is_file(), "unexpected dependency type");
            out.start_file(name, options.large_file(meta.len() >= u32::MAX.into()))?;
            size += io::copy(&mut File::open(path)?, &mut out)?;
        }
        ensure!(size <= MAX_EXPANDED, "package archive too large");
    }
    out.finish()?.flush()?;
    Ok(files.len())
}

/// Create a portable, digest-pinned ZIP. The caller distributes the receipt
/// through a trusted channel separately from the bytes.
pub fn pack(manifest: &Path, path: &Path) -> Result<Receipt> {
    ensure!(!path.try_exists()?, "archive already exists");
    let pkg = verify(manifest)?;
    fs::create_dir_all(parent(path))?;
    let mut temp = tempfile::NamedTempFile::new_in(parent(path))?;
    let entries = create(temp.as_file_mut(), &pkg)?;
    pkg.recheck()?;
    temp.as_file().sync_all()?;
    let receipt = Receipt {
        name: pkg.name.clone(),
        digest: pkg.digest()?,
        entries,
        sha256: checksum(temp.as_file_mut())?,
        bytes: temp.as_file().metadata()?.len(),
    };
    temp.persist_noclobber(path)?;
    Ok(receipt)
}

/// How many files are on their way to the disk together. One after the other,
/// the thousands of files of a large package take minutes.
const SYNCS: usize = 8;

/// The files are on the disk at the end. Otherwise some of them can be empty
/// after a loss of power, although their folder has its name.
fn extract(file: File, root: &Path) -> Result<BTreeSet<String>> {
    let (written, files) = mpsc::sync_channel::<File>(SYNCS);
    let files = Mutex::new(files);
    let next = || files.lock().unwrap_or_else(PoisonError::into_inner).recv();
    std::thread::scope(|scope| {
        let sync = || {
            let mut result = Ok(());
            while let Ok(file) = next() {
                result = result.and(file.sync_all());
            }
            result
        };
        let syncs: Vec<_> = (0..SYNCS).map(|_| scope.spawn(sync)).collect();
        let names = write_files(file, root, &written);
        drop(written);
        for sync in syncs {
            sync.join()
                .map_err(|_| anyhow::anyhow!("a sync stopped"))??;
        }
        names
    })
}
fn write_files(
    file: File,
    root: &Path,
    written: &mpsc::SyncSender<File>,
) -> Result<BTreeSet<String>> {
    let mut archive = ZipArchive::new(BufReader::new(file))?;
    ensure!(
        (1..=MAX_ENTRIES).contains(&archive.len()),
        "invalid package archive size"
    );
    let mut files = BTreeSet::new();
    let mut remaining = MAX_EXPANDED;
    for i in 0..archive.len() {
        let mut entry = archive.by_index(i)?;
        let name = entry.name()?.into_owned();
        let path = root.join(normalized(&name)?);
        ensure!(
            entry.name_raw() == name.as_bytes() && files.insert(name),
            "ambiguous package archive path"
        );
        ensure!(
            !entry.is_symlink() && entry.size() <= remaining,
            "invalid dependency type or size"
        );
        if entry.is_dir() {
            ensure!(entry.size() == 0, "unexpected directory content");
            fs::create_dir_all(path)?;
            continue;
        }
        fs::create_dir_all(parent(&path))?;
        let mut output = BufWriter::new(File::create_new(&path)?);
        let size = entry.size();
        let actual = io::copy(&mut std::io::Read::take(&mut entry, size + 1), &mut output)?;
        ensure!(actual == size, "archive length mismatch");
        let output = output.into_inner().map_err(|error| error.into_error())?;
        written.send(output)?;
        remaining -= size;
    }
    Ok(files)
}

/// Install only after checking the entire archive against an independent
/// expected SHA-256 and verifying the staged manifest and dependency tree.
pub fn unpack(path: &Path, destination: &Path, expected_sha256: &str) -> Result<Receipt> {
    ensure!(
        !destination.try_exists()?,
        "installation directory already exists"
    );
    let mut file = File::open(path)?;
    let bytes = file.metadata()?.len();
    ensure!(
        bytes <= MAX_EXPANDED + 1024 * 1024 * 1024,
        "archive too large"
    );
    let sha256 = checksum(&mut file)?;
    ensure!(sha256 == expected_sha256, "archive digest mismatch");
    fs::create_dir_all(parent(destination))?;
    let stage = tempfile::tempdir_in(parent(destination))?;
    let files = extract(file, stage.path())?;
    let pkg = verify(&stage.path().join(MANIFEST))?;
    ensure!(
        inventory(&pkg)? == files,
        "archive differs from the approved inventory"
    );
    let receipt = Receipt {
        name: pkg.name.clone(),
        digest: pkg.digest()?,
        entries: files.len(),
        sha256,
        bytes,
    };
    ensure!(
        !destination.try_exists()?,
        "installation directory already exists"
    );
    rename_folder(stage.path(), destination)?;
    Ok(receipt)
}

/// Give a finished folder its name. Windows refuses that while another program,
/// such as a virus scanner, reads one of the new files, so wait for it.
pub fn rename_folder(from: &Path, to: &Path) -> std::io::Result<()> {
    const PATIENCE: Duration = Duration::from_secs(20);
    // ERROR_ACCESS_DENIED and ERROR_SHARING_VIOLATION.
    let in_use = |error: &io::Error| cfg!(windows) && matches!(error.raw_os_error(), Some(5 | 32));
    let start = Instant::now();
    loop {
        match fs::rename(from, to) {
            Err(error) if in_use(&error) && !to.exists() && start.elapsed() < PATIENCE => {
                std::thread::sleep(Duration::from_millis(50));
            }
            done => return done,
        }
    }
}

/// The packages of an app in the folder of a person. Another version of the app
/// removes none of them while this value exists.
#[derive(Debug, Default)]
pub struct Installed {
    cache: PathBuf,
    /// The manifests, in the order of the receipts.
    pub packages: Vec<PathBuf>,
    /// What was wrong with each folder that this start replaced.
    pub repaired: Vec<String>,
    /// The digests in use, with their locks.
    used: Vec<(String, File)>,
}
/// How long a folder stays that no lock tells about. The versions before the
/// locks made such folders, and one of them can still run.
const UNUSED: Duration = Duration::from_secs(30 * 24 * 60 * 60);
/// The last damaged folder, for a person who looks for the cause.
const DAMAGED: &str = "damaged";

fn open_lock(path: PathBuf) -> io::Result<File> {
    let options = &mut File::options();
    let options = options.read(true).write(true).create(true).truncate(false);
    options.open(path)
}
/// Only one program at a time changes the folder. The locks of the packages
/// are only opened, and removed, with this one.
fn lock_cache(cache: &Path) -> Result<File> {
    let lock = open_lock(cache.join("install.lock"))?;
    lock.lock().context("cannot lock the installed packages")?;
    Ok(lock)
}
fn remove_any(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
        Ok(found) if found.is_file() => fs::remove_file(path),
        Ok(_) => fs::remove_dir_all(path),
    }
}
/// Windows keeps an earlier damaged folder while a program uses one of its
/// files. That must not stop the start, so the next one gets a number.
fn place_for_damaged(cache: &Path) -> Result<PathBuf> {
    const MOST: usize = 100;
    let numbered = (1..MOST).map(|n| format!("{DAMAGED}-{n}"));
    let names = std::iter::once(DAMAGED.to_owned()).chain(numbered);
    let mut free = names.map(|name| cache.join(name));
    free.find(|path| remove_any(path).is_ok())
        .context("cannot remove the earlier damaged packages")
}

impl Installed {
    fn add(&mut self, receipt: &Receipt, archive: &Path) -> Result<()> {
        let Self { cache, .. } = self;
        let digest = &receipt.sha256;
        let used = open_lock(cache.join(format!("{digest}.lock")))?;
        used.lock_shared()?;
        remove_any(&cache.join(format!("{digest}.unused")))?;
        let root = cache.join(digest);
        if fs::symlink_metadata(&root).is_ok()
            && let Err(error) = receipt.check(&root)
        {
            let damaged = place_for_damaged(cache)?;
            rename_folder(&root, &damaged)
                .with_context(|| format!("cannot replace the damaged package ({error:#})"))?;
            self.repaired.push(format!(
                "the installed package {} was damaged and is unpacked again: {error:#}",
                receipt.name
            ));
        }
        if !root.try_exists()? {
            let installed = unpack(archive, &root, digest).context("install desktop package")?;
            ensure!(*receipt == installed, "wrong package receipt");
        }
        self.packages.push(root.join(MANIFEST));
        self.used.push((digest.clone(), used));
        Ok(())
    }
    /// Remove the folders of other versions after a successful start. The
    /// folder of a version that runs stays. Gives the digests of the others. The
    /// error names each folder that it could not remove.
    pub fn clean(&self) -> Result<Vec<String>> {
        let (mut removed, mut failed) = (vec![], vec![]);
        if !self.cache.try_exists()? {
            return Ok(removed);
        }
        let _alone = lock_cache(&self.cache)?;
        for entry in fs::read_dir(&self.cache)? {
            let Ok(name) = entry?.file_name().into_string() else {
                continue;
            };
            if !crate::manifest::valid_digest(&name)
                || self.used.iter().any(|(digest, _)| *digest == name)
            {
                continue;
            }
            match self.remove_unused(&name) {
                Ok(true) => removed.push(name),
                Ok(false) => {}
                Err(error) => failed.push(format!("{name}: {error:#}")),
            }
        }
        ensure!(failed.is_empty(), "{}", failed.join(", "));
        Ok(removed)
    }
    fn remove_unused(&self, digest: &str) -> Result<bool> {
        let [lock, unused] =
            ["lock", "unused"].map(|kind| self.cache.join(format!("{digest}.{kind}")));
        if lock.try_exists()? {
            if open_lock(lock.clone())?.try_lock().is_err() {
                return Ok(false);
            }
        } else if !unused.try_exists()? {
            File::create(&unused)?;
            return Ok(false);
        } else if !fs::metadata(&unused)?
            .modified()?
            .elapsed()
            .is_ok_and(|age| age > UNUSED)
        {
            return Ok(false);
        }
        remove_any(&self.cache.join(digest))?;
        remove_any(&unused)?;
        remove_any(&lock)?;
        Ok(true)
    }
}
impl Receipt {
    fn check(&self, root: &Path) -> Result<()> {
        ensure!(
            fs::symlink_metadata(root)?.is_dir(),
            "invalid package cache directory"
        );
        let verified = verify(&root.join(MANIFEST))?;
        ensure!(
            verified.name == self.name && verified.digest()? == self.digest,
            "desktop package changed"
        );
        Ok(())
    }
}

/// Compiled into the application's executable by `ph-rs bundle`. The installed
/// application never discovers executable paths by scanning the data directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Application {
    pub identifier: String,
    pub product_name: String,
    pub format: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_sha256: Option<String>,
    #[serde(default)]
    pub no_examples: bool,
    /// Named non-executable application assets pinned by the binary.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub resources: std::collections::BTreeMap<String, String>,
    pub packages: Vec<Receipt>,
}
impl Application {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.node_sha256
                .as_deref()
                .is_none_or(crate::manifest::valid_digest),
            "invalid Node runtime digest"
        );
        ensure!(
            (3..=170).contains(&self.identifier.len())
                && self.identifier.contains('.')
                && self.identifier.split('.').all(|part| !part.is_empty()
                    && !part.starts_with('-')
                    && !part.ends_with('-')
                    && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')),
            "invalid reverse domain identifier"
        );
        ensure!(
            !self.product_name.trim().is_empty()
                && self.product_name.len() <= 100
                && self.product_name.trim() == self.product_name
                && self
                    .product_name
                    .chars()
                    .all(|c| c.is_alphanumeric() || matches!(c, ' ' | '-' | '_')),
            "invalid application name"
        );
        for (name, digest) in &self.resources {
            ensure!(
                matches!(
                    name.as_str(),
                    "connect.zip" | "window.json" | "services.json" | "shell.json"
                ) && crate::manifest::valid_digest(digest),
                "invalid desktop asset"
            );
        }
        let mut packages = BTreeSet::new();
        for package in &self.packages {
            ensure!(
                packages.insert(&package.name)
                    && crate::manifest::valid_digest(&package.digest)
                    && crate::manifest::valid_digest(&package.sha256),
                "invalid or duplicate application package"
            );
        }
        Ok(())
    }
    /// Install each package once, and check it again before each launch. A
    /// folder that differs is never loaded. The approved archive in `resources`
    /// replaces it.
    pub fn install(&self, resources: &Path, cache: &Path) -> Result<Installed> {
        self.validate()?;
        let mut installed = Installed {
            cache: cache.into(),
            ..Installed::default()
        };
        if self.packages.is_empty() {
            return Ok(installed);
        }
        fs::create_dir_all(cache)?;
        let _alone = lock_cache(cache)?;
        for receipt in &self.packages {
            installed.add(receipt, &resources.join(receipt.filename()))?;
        }
        Ok(installed)
    }
}
impl Receipt {
    pub fn filename(&self) -> String {
        format!("{}.ph-package", self.sha256)
    }
}

#[test]
fn a_folder_gets_its_name_after_another_program_read_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let (from, to) = (dir.path().join("new"), dir.path().join("done"));
    fs::create_dir(&from).unwrap();
    fs::write(from.join("file"), "text").unwrap();
    let scanner = File::open(from.join("file")).unwrap();
    let reads = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(500));
        drop(scanner);
    });
    rename_folder(&from, &to).unwrap();
    reads.join().unwrap();
    assert_eq!(fs::read_to_string(to.join("file")).unwrap(), "text");
    // An earlier folder is not an obstacle that goes away.
    fs::create_dir(&from).unwrap();
    fs::write(from.join("file"), "other").unwrap();
    assert!(rename_folder(&from, &to).is_err());
}
