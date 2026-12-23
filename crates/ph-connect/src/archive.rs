use crate::policy;
use anyhow::{Context, Result, ensure};
use axum::http::HeaderValue;
use bytes::Bytes;
use headers::ETag;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::File,
    io::{Cursor, Read, Write},
    path::Path,
    sync::Arc,
};
use walkdir::WalkDir;
use zip::{ZipArchive, ZipWriter, write::SimpleFileOptions};

const MAX_FILES: usize = 20_000;
const MAX_TOTAL: u64 = 512 * 1024 * 1024;
const MAX_FILE: u64 = 128 * 1024 * 1024;
pub(crate) const SHELL: &str = "index.html";
const CONFIG: &str = "powerhouse.config.json";
const BASE: &str = "connect.app.basePath";
/// In the public configuration, `${drive:SLUG}` stands for the id of a drive.
/// A server creates its drives, so nobody knows their ids earlier.
const DRIVE: &str = "${drive:";

/// Reserved namespaces always belong to the API, including during SPA navigation.
pub(crate) fn reserved(name: &str) -> bool {
    matches!(
        name.split('/').next().unwrap_or_default(),
        "api"
            | "graphql"
            | "subscriptions"
            | "admin"
            | "mcp"
            | "metrics"
            | "operations"
            | "health"
            | "ready"
            | "attachments"
            | "attachment"
            | "webhooks"
            | "explorer"
            | "workflows"
            | "ai"
            | "oauth"
            | ".well-known"
    )
}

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
fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn etag(bytes: &[u8]) -> Result<ETag> {
    format!(r#"W/"{}""#, digest(bytes))
        .parse()
        .context("invalid etag")
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Inventory {
    pub sha256: String,
    pub compressed_bytes: u64,
    pub public_bytes: u64,
    pub files: usize,
}

#[derive(Clone)]
pub(crate) struct Asset {
    pub(crate) bytes: Bytes,
    pub(crate) mime: String,
    pub(crate) etag: ETag,
    /// The Content-Security-Policy of a page.
    pub(crate) policy: Option<HeaderValue>,
}
impl Asset {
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
        })
    }
}
#[derive(Clone)]
pub struct Bundle {
    pub(crate) files: Arc<BTreeMap<String, Asset>>,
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
        protect(&mut files, &serde_json::Value::Null)?;
        Ok(Self {
            base: base.into(),
            models,
            inventory,
            files: Arc::new(files),
        })
    }
}

/// Replaces every `${drive:SLUG}`. Returns whether there was one.
fn name_drives(value: &mut serde_json::Value, ids: &BTreeMap<String, String>) -> Result<bool> {
    let fill = |text: &str| -> Result<Option<String>> {
        let mut parts = text.split(DRIVE);
        let mut filled = parts.next().unwrap_or_default().to_owned();
        if filled.len() == text.len() {
            return Ok(None);
        }
        for part in parts {
            let (slug, rest) = part
                .split_once('}')
                .with_context(|| format!("invalid drive in {CONFIG}: {text}"))?;
            let id = ids.get(slug).with_context(|| {
                format!("this site needs the id of the drive {slug}, and its server does not have this drive. Serve the site with the Switchboard of its host")
            })?;
            filled.push_str(id);
            filled.push_str(rest);
        }
        Ok(Some(filled))
    };
    let mut changed = false;
    match value {
        serde_json::Value::String(text) => {
            if let Some(filled) = fill(text)? {
                *text = filled;
                changed = true;
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                changed |= name_drives(item, ids)?;
            }
        }
        serde_json::Value::Object(object) => {
            let entries = std::mem::take(object);
            for (key, mut item) in entries {
                let name = fill(&key)?;
                changed |= name_drives(&mut item, ids)? || name.is_some();
                object.insert(name.unwrap_or(key), item);
            }
        }
        _ => {}
    }
    Ok(changed)
}

fn protect(files: &mut BTreeMap<String, Asset>, change: &serde_json::Value) -> Result<()> {
    let pages = |asset: &&mut Asset| asset.mime.starts_with("text/html");
    for page in files.values_mut().filter(pages) {
        let html = policy::strip(&String::from_utf8_lossy(&page.bytes));
        page.policy = policy::header(&html, change)?;
        // A stored copy must not keep the previous policy.
        let mut seen = html.clone().into_bytes();
        seen.extend(page.policy.iter().flat_map(|policy| policy.as_bytes()));
        page.etag = etag(&seen)?;
        page.bytes = html.into();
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
