//! A reusable, trusted compiler input. Keep it distinct from a deployable
//! site, which contains application-specific code, models and settings.
use crate::{Inventory, archive};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fs::File, io::Write, path::Path};

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ShellInfo {
    pub format: String,
    pub schema_version: u32,
    pub version: String,
    pub revision: String,
    pub license: String,
    pub rpc: u32,
}
pub const MANIFEST: &str = "ph-shell.json";
/// Raise it with each change that a site build expects of the shell.
const SCHEMA: u32 = 3;
const REQUIRED: &[&str] = &[
    MANIFEST,
    "connect.js",
    "generic.js",
    "design.js",
    "workbox.js",
    "style.css",
    "template.html",
    "NOTICE.txt",
    "LICENSE.txt",
    "licenses.json",
    "icon.ico",
    "pwa-192x192.png",
    "pwa-512x512.png",
    "pwa-512x512-maskable.png",
    "document-icon-192x192.png",
    "document-icon-512x512.png",
];

fn valid_file(name: &str) -> bool {
    if REQUIRED.contains(&name) || matches!(name, "connect.css" | "generic.css") {
        return true;
    }
    let Some((prefix, rest)) = name.split_once('-') else {
        return false;
    };
    let Some((hash, extension)) = rest.split_once('.') else {
        return false;
    };
    hash.len() == 8
        && hash
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        && match prefix {
            "asset" => matches!(
                extension,
                "woff" | "woff2" | "ttf" | "png" | "svg" | "jpg" | "webp"
            ),
            "chunk" => matches!(extension, "js" | "css"),
            _ => false,
        }
}

pub struct Shell {
    pub info: ShellInfo,
    pub inventory: Inventory,
    files: BTreeMap<String, archive::Asset>,
}
impl Shell {
    pub fn pack(root: &Path, output: &Path) -> Result<Inventory> {
        archive::write(root, output, |path| Ok(Self::open(path, None)?.inventory))
    }
    pub fn open(path: &Path, sha256: Option<&str>) -> Result<Self> {
        let (files, inventory) = archive::read(path, sha256)?;
        let manifest = files
            .get(MANIFEST)
            .with_context(|| format!("missing Connect shell asset {MANIFEST}"))?;
        let info: ShellInfo =
            serde_json::from_slice(&manifest.bytes).context("invalid Connect shell manifest")?;
        ensure!(
            info.schema_version == SCHEMA,
            "this Connect shell was compiled by another release. Build it again with ph-rs connect shell"
        );
        ensure!(
            info.format == "ph-connect-shell"
                && info.rpc == 4
                && info.license == "AGPL-3.0-only"
                && !info.version.is_empty()
                && matches!(info.revision.len(), 40 | 64)
                && info.revision.bytes().all(|b| b.is_ascii_hexdigit()),
            "unsupported Connect shell"
        );
        for name in REQUIRED {
            ensure!(
                files.get(*name).is_some_and(|a| !a.bytes.is_empty()),
                "missing Connect shell asset {name}"
            );
        }
        for name in files.keys() {
            ensure!(valid_file(name), "unexpected Connect shell input {name}");
        }
        Ok(Self {
            info,
            inventory,
            files,
        })
    }

    /// Only validated, flat compiler inputs in a fresh temporary directory.
    /// Keep the guard alive until esbuild exits.
    pub fn materialize(&self) -> Result<tempfile::TempDir> {
        let dir = tempfile::tempdir()?;
        for (name, asset) in &self.files {
            let mut file = File::create_new(dir.path().join(name))?;
            file.write_all(&asset.bytes)?;
        }
        Ok(dir)
    }
}
