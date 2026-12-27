//! A site whose files another program serves, such as the platform of a Worker.
//! The server only checks it, and names the drives that it needs.
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(crate) const CONFIG: &str = "powerhouse.config.json";
/// In the public configuration, `${drive:SLUG}` stands for the id of a drive.
/// A server creates its drives, so nobody knows their ids earlier.
const DRIVE: &str = "${drive:";
/// Where a published site has what no file server can answer.
#[cfg(feature = "bundle")]
pub(crate) const PLACE: &str = "__ph/site.json";

/// Reserved namespaces always belong to the API, including during SPA navigation.
#[cfg(feature = "bundle")]
pub(crate) const RESERVED: &[&str] = &[
    "api",
    "graphql",
    "subscriptions",
    "admin",
    "mcp",
    "metrics",
    "operations",
    "health",
    "ready",
    "attachments",
    "attachment",
    "webhooks",
    "explorer",
    "workflows",
    "ai",
    "oauth",
    ".well-known",
];
#[cfg(feature = "bundle")]
pub(crate) fn reserved(name: &str) -> bool {
    RESERVED.contains(&name.split('/').next().unwrap_or_default())
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Inventory {
    pub sha256: String,
    pub compressed_bytes: u64,
    pub public_bytes: u64,
    pub files: usize,
}

/// A file that needs headers of its own.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page {
    pub text: String,
    pub mime: String,
    pub etag: String,
    /// The Content-Security-Policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub policy: Option<String>,
}

/// What the program that serves the files has to know about a site, and what
/// the server checks. `Bundle::publish` makes it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Published {
    /// Names the settings of the server that the site belongs to.
    pub settings: String,
    /// The path of the first page. It starts and ends with `/`.
    pub base: String,
    /// The first parts of the paths that belong to the API.
    pub reserved: Vec<String>,
    /// All HTML pages and the configuration, by their names.
    pub pages: BTreeMap<String, Page>,
    /// Whether the configuration needs the ids of drives. Then only the server
    /// has the complete one.
    pub drives: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub models: Option<crate::Catalog>,
}
impl Published {
    /// The same site with the ids of the drives that its server has, by slug.
    pub fn with_drives(mut self, ids: &BTreeMap<String, String>) -> Result<Self> {
        if let Some(page) = self.pages.get_mut(CONFIG).filter(|_| self.drives) {
            let mut config = serde_json::from_str(&page.text)?;
            name_drives(&mut config, ids)?;
            page.text = serde_json::to_string_pretty(&config)?;
            page.etag = etag(page.text.as_bytes());
            self.drives = false;
        }
        Ok(self)
    }
    /// The configuration that a browser reads.
    pub fn configuration(&self) -> Option<&Page> {
        self.pages.get(CONFIG)
    }
}

pub(crate) fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
pub(crate) fn etag(bytes: &[u8]) -> String {
    format!(r#"W/"{}""#, digest(bytes))
}

/// Whether a text of this configuration has a `${drive:SLUG}`.
#[cfg(feature = "bundle")]
pub(crate) fn needs_drives(config: &serde_json::Value) -> bool {
    config.to_string().contains(DRIVE)
}
/// Replaces every `${drive:SLUG}`. Returns whether there was one.
pub(crate) fn name_drives(
    value: &mut serde_json::Value,
    ids: &BTreeMap<String, String>,
) -> Result<bool> {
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
