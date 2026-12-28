use crate::{
    Inventory, Page, Published, policy,
    published::{self, CONFIG, PLACE, RESERVED, digest, name_drives, reserved},
};
use anyhow::{Context, Result, ensure};
use axum::http::{HeaderMap, HeaderValue, header};
use bytes::Bytes;
use flate2::{Compression, write::GzEncoder};
use headers::{ETag, HeaderMapExt};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{Cursor, Read, Write},
    path::Path,
    sync::Arc,
};
use tokio::sync::OnceCell;
use walkdir::WalkDir;
use zip::{ZipArchive, ZipWriter, write::SimpleFileOptions};

const MAX_FILES: usize = 20_000;
const MAX_TOTAL: u64 = 512 * 1024 * 1024;
const MAX_FILE: u64 = 128 * 1024 * 1024;
pub(crate) const SHELL: &str = "index.html";
const BASE: &str = "connect.app.basePath";
/// The files that the build of the site named after a hash of their content.
const HASHED: &str = "powerhouse.hashed.json";
/// A path that starts and ends with `/`, as in TypeScript.
pub(crate) fn normal(text: &str) -> Result<String> {
    let mut path = String::from("/");
    let text = text.strip_prefix('.').unwrap_or(text);
    for part in text.split('/').filter(|part| !part.is_empty()) {
        ensure!(
            !part.starts_with('.')
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_~.".contains(&b)),
            "{BASE} {text} can have only letters, digits, - _ ~ and . between slashes"
        );
        path.push_str(part);
        path.push('/');
    }
    Ok(path)
}

/// The public path of a site from `connect.app.basePath`.
pub fn base_path(config: &serde_json::Value) -> Result<String> {
    let text = match config.pointer("/connect/app/basePath") {
        None | Some(serde_json::Value::Null) => "",
        Some(value) => value
            .as_str()
            .with_context(|| format!("{BASE} is no text"))?,
    };
    let path = normal(text)?;
    let first = path.trim_start_matches('/');
    ensure!(
        !reserved(first) && !first.starts_with("d/") && !first.starts_with("__"),
        "{BASE} {text} is a path of the server"
    );
    Ok(path)
}

fn validate(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name.len() <= 1024
            && name.split('/').all(|s| !s.is_empty()
                && !s.starts_with('.')
                && !s.ends_with('.')
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_~.@+".contains(&b)))
            && !reserved(name)
            && !name.starts_with("d/"),
        "not a public asset path: {name}"
    );
    let ext = name
        .rsplit_once('.')
        .map(|(_, s)| s)
        .unwrap_or_default()
        .to_lowercase();
    ensure!(
        matches!(
            ext.as_str(),
            "html"
                | "css"
                | "js"
                | "mjs"
                | "wasm"
                | "data"
                | "json"
                | "webmanifest"
                | "xml"
                | "txt"
                | "svg"
                | "png"
                | "jpg"
                | "jpeg"
                | "gif"
                | "ico"
                | "webp"
                | "avif"
                | "woff2"
                | "woff"
                | "ttf"
                | "otf"
                | "eot"
                | "mp3"
                | "mp4"
                | "wav"
                | "ogg"
                | "webm"
                | "pdf"
                | "bin"
        ),
        "unknown public asset extension: {name}"
    );
    Ok(())
}
fn etag(bytes: &[u8]) -> Result<ETag> {
    published::etag(bytes).parse().context("invalid etag")
}
fn gzip(bytes: &[u8]) -> Option<Bytes> {
    let mut encoder = GzEncoder::new(vec![], Compression::default());
    encoder.write_all(bytes).ok()?;
    let packed = encoder.finish().ok()?;
    (packed.len() < bytes.len()).then(|| packed.into())
}

#[derive(Clone)]
pub(crate) struct Asset {
    pub(crate) bytes: Bytes,
    pub(crate) mime: String,
    pub(crate) etag: ETag,
    /// The Content-Security-Policy of a page.
    pub(crate) policy: Option<HeaderValue>,
    /// The same bytes with gzip, from the first request for them on. A server
    /// without visitors needs neither the time nor the memory.
    pub(crate) gzip: Arc<OnceCell<Option<Bytes>>>,
}
impl Asset {
    /// Whether the answer can depend on `Accept-Encoding`. Most pictures, all
    /// sounds, films and web fonts are compressed already.
    pub(crate) fn compresses(&self) -> bool {
        let packed = ["image/", "audio/", "video/", "font/woff"];
        self.mime == "image/svg+xml" || !packed.iter().any(|kind| self.mime.starts_with(kind))
    }
    /// The bytes with gzip, if that makes them smaller. Requests that arrive
    /// together wait for the same result.
    pub(crate) async fn compressed(&self) -> Option<Bytes> {
        if let Some(done) = self.gzip.get() {
            return done.clone();
        }
        let (gzipped, bytes) = (self.gzip.clone(), self.bytes.clone());
        // The task goes on when its client leaves, so the next one needs no
        // second one.
        let task = tokio::spawn(async move {
            let compress = || async move {
                let task = tokio::task::spawn_blocking(move || gzip(&bytes));
                task.await.ok().flatten()
            };
            gzipped.get_or_init(compress).await.clone()
        });
        task.await.ok().flatten()
    }
    /// A page has a policy, unless the operator turned it off.
    fn is_page(&self) -> bool {
        self.mime.starts_with("text/html")
    }
    fn etag(&self) -> Result<String> {
        let mut headers = HeaderMap::new();
        headers.typed_insert(self.etag.clone());
        Ok(headers[header::ETAG].to_str()?.to_owned())
    }
    pub(crate) fn new(name: &str, bytes: Vec<u8>) -> Result<Self> {
        let etag = etag(&bytes)?;
        let mime = match name.rsplit('.').next() {
            Some("mjs" | "js") => "text/javascript".into(),
            Some("wasm") => "application/wasm".into(),
            Some("webmanifest") => "application/manifest+json".into(),
            _ => mime_guess::from_path(name)
                .first_or_octet_stream()
                .to_string(),
        };
        Ok(Self {
            bytes: bytes.into(),
            etag,
            mime,
            policy: None,
            gzip: Arc::default(),
        })
    }
}
#[derive(Clone)]
pub struct Bundle {
    pub(crate) files: Arc<BTreeMap<String, Asset>>,
    /// A browser can keep these files for good.
    pub(crate) hashed: Arc<BTreeSet<String>>,
    pub(crate) base: Arc<str>,
    pub inventory: Inventory,
    pub models: Option<Arc<crate::Catalog>>,
}

impl Bundle {
    /// The same site with the settings of one deployment. The archive and its
    /// digest do not change.
    pub fn with_settings(mut self, settings: &serde_json::Value) -> Result<Self> {
        let packaged = self
            .configuration()
            .context("this site has no powerhouse.config.json to change")?;
        let config = crate::settings::apply(&packaged, settings)?;
        ensure!(
            config.pointer("/connect/app/offline") != Some(&true.into())
                || packaged.pointer("/connect/app/offline") == Some(&true.into())
                || self.contains("service-worker.js"),
            "connect.app.offline needs a site that was built with it"
        );
        let mut files = BTreeMap::clone(&self.files);
        files.insert(
            CONFIG.into(),
            Asset::new(CONFIG, serde_json::to_vec_pretty(&config)?)?,
        );
        self.files = Arc::new(files);
        Ok(self)
    }

    /// The same site with the ids of the drives that its server has, by slug.
    pub fn with_drives(mut self, ids: &BTreeMap<String, String>) -> Result<Self> {
        let Some(mut config) = self.configuration() else {
            return Ok(self);
        };
        if !name_drives(&mut config, ids)? {
            return Ok(self);
        }
        let mut files = BTreeMap::clone(&self.files);
        files.insert(
            CONFIG.into(),
            Asset::new(CONFIG, serde_json::to_vec_pretty(&config)?)?,
        );
        self.files = Arc::new(files);
        Ok(self)
    }

    /// Write the files into `folder`, for a program that serves them without
    /// this one, and the rest into [`PLACE`]. Nothing may be there already. A
    /// file can have at most `limit` bytes. `settings` tells which settings of a
    /// server the site belongs to.
    pub fn publish(&self, folder: &Path, settings: String, limit: u64) -> Result<Published> {
        let mut site = Published {
            settings,
            base: self.base.to_string(),
            reserved: RESERVED.iter().map(|name| name.to_string()).collect(),
            pages: BTreeMap::new(),
            drives: false,
            models: self.models.as_deref().cloned(),
        };
        let write = |name: &str, bytes: &[u8]| -> Result<()> {
            let path = folder.join(name);
            std::fs::create_dir_all(path.parent().context("no folder")?)?;
            let file = File::create_new(path);
            let mut file = file.with_context(|| format!("could not write the file {name}"))?;
            Ok(file.write_all(bytes)?)
        };
        for (name, asset) in &*self.files {
            if name != CONFIG && !asset.is_page() {
                let size = asset.bytes.len() as u64;
                ensure!(
                    size <= limit,
                    "the file {name} of the site has {size} bytes, and the platform takes at most {limit}"
                );
                write(&format!("{}{name}", &self.base[1..]), &asset.bytes)?;
                continue;
            }
            let policy = asset.policy.as_ref().map(HeaderValue::to_str);
            let page = Page {
                text: String::from_utf8(asset.bytes.to_vec())?,
                mime: asset.mime.clone(),
                etag: asset.etag()?,
                policy: policy.transpose()?.map(str::to_owned),
            };
            site.pages.insert(name.clone(), page);
        }
        site.drives = match self.configuration() {
            Some(config) => published::needs_drives(&config),
            None => false,
        };
        write(PLACE, &serde_json::to_vec(&site)?)?;
        Ok(site)
    }

    /// The same site with another Content-Security-Policy. An object adds
    /// sources to the rules of the default, a text replaces the policy and
    /// `false` turns it off.
    pub fn with_policy(mut self, change: &serde_json::Value) -> Result<Self> {
        let mut files = BTreeMap::clone(&self.files);
        protect(&mut files, change)?;
        self.files = Arc::new(files);
        Ok(self)
    }

    /// Compile-time binding to a specific loopback origin and sign-in mode.
    pub fn desktop_policy(&self) -> Option<serde_json::Value> {
        serde_json::from_slice(&self.files.get("desktop-host.json")?.bytes).ok()
    }

    /// Configuration as served to the browser, before origin substitution.
    pub fn configuration(&self) -> Option<serde_json::Value> {
        serde_json::from_slice(&self.files.get(CONFIG)?.bytes).ok()
    }

    /// The path of the first page. It starts and ends with `/`.
    pub fn base(&self) -> &str {
        &self.base
    }

    /// Whether the site has a file with this name.
    pub fn contains(&self, name: &str) -> bool {
        self.files.contains_key(name)
    }

    /// Validate the complete site before making any byte public. No archive
    /// content is ever extracted onto the server filesystem.
    pub fn open(path: &Path, expected_sha256: Option<&str>) -> Result<Self> {
        let (mut files, inventory) = read(path, expected_sha256)?;
        ensure!(
            !files.contains_key(crate::shell::MANIFEST),
            "a compiler shell is not a public site"
        );
        let shell = files.get(SHELL).context("missing index.html")?;
        ensure!(
            !shell.bytes.is_empty() && std::str::from_utf8(&shell.bytes).is_ok(),
            "invalid Connect document"
        );
        let mut base = String::from("/");
        if let Some(settings) = files.get(CONFIG) {
            let config: serde_json::Value = serde_json::from_slice(&settings.bytes)
                .context("invalid Connect runtime config")?;
            ensure!(config.is_object(), "expected public Connect config");
            // Earlier builds ignored this setting and its value. Their files
            // stay at the root.
            let text = config.pointer("/connect/app/basePath");
            let path = text.and_then(|v| normal(v.as_str()?).ok());
            let page = String::from_utf8_lossy(&shell.bytes);
            if path.is_some_and(|path| page.contains(&format!("=\"{path}"))) {
                base = base_path(&config)?;
            }
        }
        let models = files
            .get(crate::CATALOG)
            .map(|asset| crate::Catalog::read(&asset.bytes).map(Arc::new))
            .transpose()
            .context("invalid Connect model inventory")?;
        let hashed: BTreeSet<String> = files
            .get(HASHED)
            .map(|asset| serde_json::from_slice(&asset.bytes))
            .transpose()
            .with_context(|| format!("invalid {HASHED}"))?
            .unwrap_or_default();
        protect(&mut files, &serde_json::Value::Null)?;
        Ok(Self {
            hashed: Arc::new(hashed),
            base: base.into(),
            models,
            inventory,
            files: Arc::new(files),
        })
    }
}

fn protect(files: &mut BTreeMap<String, Asset>, change: &serde_json::Value) -> Result<()> {
    for page in files.values_mut().filter(|asset| asset.is_page()) {
        let html = policy::strip(&String::from_utf8_lossy(&page.bytes));
        page.policy = policy::header(&html, change)?;
        // A stored copy must not keep the previous policy.
        let mut seen = html.clone().into_bytes();
        seen.extend(page.policy.iter().flat_map(|policy| policy.as_bytes()));
        page.etag = etag(&seen)?;
        page.bytes = html.into();
        page.gzip = Arc::default();
    }
    Ok(())
}

pub(crate) fn read(
    path: &Path,
    expected_sha256: Option<&str>,
) -> Result<(BTreeMap<String, Asset>, Inventory)> {
    let file =
        File::open(path).with_context(|| format!("open Connect bundle {}", path.display()))?;
    let mut source = vec![];
    file.take(MAX_TOTAL + 1).read_to_end(&mut source)?;
    ensure!(source.len() as u64 <= MAX_TOTAL, "Connect bundle too large");
    let sha256 = digest(&source);
    ensure!(
        expected_sha256.is_none_or(|s| s == sha256),
        "Connect bundle digest mismatch"
    );
    let mut zip = ZipArchive::new(Cursor::new(&source))?;
    ensure!(zip.len() <= MAX_FILES, "too many Connect assets");
    let mut files = BTreeMap::new();
    let mut public_bytes = 0;
    for i in 0..zip.len() {
        let mut f = zip.by_index(i)?;
        let name = f.name()?.into_owned();
        validate(&name)?;
        ensure!(
            f.enclosed_name().is_some()
                && f.is_file()
                && !f.is_symlink()
                && !f.encrypted()
                && f.size() <= MAX_FILE
                && f.size() <= MAX_TOTAL - public_bytes,
            "invalid Connect asset {name}"
        );
        let size = f.size();
        let mut bytes = vec![];
        f.by_ref().take(size + 1).read_to_end(&mut bytes)?;
        ensure!(bytes.len() as u64 == size, "unexpected Connect asset size");
        public_bytes += size;
        let asset = Asset::new(&name, bytes)?;
        ensure!(
            files.insert(name, asset).is_none(),
            "duplicate Connect asset"
        );
    }
    let inventory = Inventory {
        sha256,
        compressed_bytes: source.len() as u64,
        public_bytes,
        files: files.len(),
    };
    Ok((files, inventory))
}

/// Package a dedicated public output directory, in stable order. The source
/// checkout, runtime secrets and Reactor data must stay outside this tree.
pub fn pack(root: &Path, output: &Path) -> Result<Inventory> {
    write(root, output, |path| Ok(Bundle::open(path, None)?.inventory))
}

pub(crate) fn write(
    root: &Path,
    output: &Path,
    check: impl FnOnce(&Path) -> Result<Inventory>,
) -> Result<Inventory> {
    ensure!(
        root.is_dir() && !root.is_symlink() && !output.try_exists()?,
        "expected public directory and unused output path"
    );
    let mut assets = BTreeMap::new();
    for entry in WalkDir::new(root).follow_links(false).max_open(8) {
        let entry = entry?;
        if entry.file_type().is_dir() {
            continue;
        }
        ensure!(
            entry.file_type().is_file(),
            "refusing link or special file {}",
            entry.path().display()
        );
        let relative = entry.path().strip_prefix(root)?;
        let name = relative
            .iter()
            .map(|s| s.to_str().context("non-UTF8 site path"))
            .collect::<Result<Vec<_>>>()?
            .join("/");
        validate(&name)?;
        ensure!(
            assets.len() < MAX_FILES && assets.insert(name, entry.into_path()).is_none(),
            "too many or duplicate assets"
        );
    }
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    ensure!(
        !parent.canonicalize()?.starts_with(root.canonicalize()?),
        "keep the archive outside the public directory"
    );
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    let mut zip = ZipWriter::new(tmp.as_file_mut());
    let options = SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated)
        .compression_level(Some(3));
    let mut remaining = MAX_TOTAL;
    for (name, path) in assets {
        let limit = MAX_FILE.min(remaining);
        let file = File::open(&path)?;
        ensure!(file.metadata()?.len() <= limit, "oversized asset {name}");
        zip.start_file(&name, options)?;
        let n = std::io::copy(&mut file.take(limit + 1), &mut zip)?;
        ensure!(n <= limit, "oversized asset {name}");
        remaining -= n;
    }
    zip.finish()?.flush()?;
    tmp.as_file().sync_all()?;
    let inventory = check(tmp.path())?;
    tmp.persist_noclobber(output)?;
    Ok(inventory)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_file_is_compressed_once_also_when_the_first_client_leaves() -> Result<()> {
        let asset = Asset::new("main.js", b"Connect ".repeat(10_000))?;
        tokio::select! {
            biased;
            _ = asset.compressed() => anyhow::bail!("the first client did not leave"),
            () = std::future::ready(()) => {}
        }
        // Nobody asks again, and the work still ends.
        while asset.gzip.get().is_none() {
            tokio::task::yield_now().await;
        }
        let first = asset.compressed().await.context("not compressed")?;
        let second = asset.compressed().await.context("not compressed")?;
        assert_eq!(first.as_ptr(), second.as_ptr());
        Ok(())
    }
}
