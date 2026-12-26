//! Declarative, slug-keyed provisioning shared by the CLI, Switchboard and
//! desktop hosts. A declaration supplies defaults for a new drive. It never
//! replays settings over an existing document.
use crate::{Config, Peer, Runtime};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use ph_sdk::Client;
use ph_store::Commit;
use ph_system_models::{DRIVE, document_drive::ID};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io::ErrorKind, path::Path};

pub use ph_sdk::seed::*;
pub trait ResolveDrive: Sized {
    fn resolve(&self, root: &Path) -> Result<Self>;
}

pub fn project_drive_id(root: &str, slug: &str) -> String {
    format!(
        "{slug}-{}",
        hex::encode(&Sha256::digest(root.as_bytes())[..4])
    )
}

fn icon(root: &Path, s: &str) -> Result<Option<String>> {
    let lower = s.to_ascii_lowercase();
    if ["https:", "http:", "data:", "blob:", "//"]
        .iter()
        .any(|prefix| lower.starts_with(prefix))
    {
        return Ok(Some(s.to_owned()));
    }
    let kind = match Path::new(&lower).extension().and_then(|s| s.to_str()) {
        Some("png") => "png",
        Some("jpg" | "jpeg") => "jpeg",
        Some("svg") => "svg+xml",
        Some("gif") => "gif",
        Some("webp") => "webp",
        Some("ico") => "x-icon",
        _ => return Ok(None),
    };
    let root = match root.canonicalize() {
        // This host has no files.
        Err(e) if e.kind() == ErrorKind::Unsupported => return Ok(None),
        root => root?,
    };
    let path = match root.join(s).canonicalize() {
        Ok(p) => p,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    ensure!(
        path.starts_with(&root),
        "drive icon must be inside the project"
    );
    let metadata = path.metadata()?;
    if !metadata.is_file() || metadata.len() > 65536 {
        return Ok(None);
    }
    let bytes = std::fs::read(path)?;
    ensure!(bytes.len() <= 65536, "drive icon too large");
    Ok(Some(format!(
        "data:image/{kind};base64,{}",
        STANDARD.encode(bytes)
    )))
}
impl ResolveDrive for DriveDeclaration {
    fn resolve(&self, root: &Path) -> Result<Self> {
        let mut out = self.clone();
        ph_wire::validate_name(&self.slug)?;
        ensure!(
            !self.slug.contains(['/', '?', '#']),
            "drive slug must be a single URL segment"
        );
        ensure!(matches!(self.model(), ID | DRIVE), "unknown drive type");
        if let Some(ProjectHash::Enabled(true) | ProjectHash::Id(_)) = self.project_hash {
            let id = project_drive_id(
                root.to_str().context("project root must be UTF-8")?,
                &self.slug,
            );
            if matches!(self.project_hash, Some(ProjectHash::Enabled(true))) {
                out.slug = id.clone()
            }
            out.id = Some(id);
        }
        out.project_hash = None;
        out.name = Some(self.name.clone().unwrap_or_else(|| self.slug.clone()));
        ph_wire::validate_name(out.name.as_deref().unwrap_or(""))?;
        if let Some(id) = &out.id {
            ph_wire::validate_name(id)?;
        }
        if let Some(remote) = &self.remote {
            ensure!(
                Peer::is_drive_link(&remote.url),
                "expected a /d/ drive link"
            );
            ph_sync_graphql::Graphql::address(&remote.url, remote.allow_insecure_http)
                .with_context(|| format!("drive {:?}", self.slug))?;
            out.icon = None;
            out.preferred_editor = None;
            out.document_type = None;
        } else if let Some(s) = &self.icon {
            out.icon = icon(root, s)?;
            if out.icon.is_none() {
                tracing::warn!(slug=%self.slug,"skipped missing, unsupported or oversized drive icon");
            }
        }
        Ok(out)
    }
}
impl Config {
    /// Leave the configured drives to the server. An import uses this, because
    /// the server finds its drives among the imported ones.
    pub fn forget_drives(&mut self) -> Result<()> {
        let drives = self.resolve_drives()?;
        self.document_drive |= drives
            .iter()
            .any(|drive| drive.model() == ph_system_models::document_drive::ID);
        self.drives.clear();
        Ok(())
    }
    pub fn resolve_drives(&self) -> Result<Vec<DriveDeclaration>> {
        let mut seen = BTreeSet::new();
        let root = self
            .project_root
            .as_deref()
            .unwrap_or_else(|| Path::new("."));
        self.drives
            .iter()
            .map(|decl| {
                let resolved = decl.resolve(root)?;
                ensure!(
                    seen.insert(resolved.slug.clone()),
                    "duplicate drive slug {}",
                    resolved.slug
                );
                Ok(resolved)
            })
            .collect()
    }

    pub(crate) async fn provision(&self, client: &Client) -> Result<DriveReport> {
        let mut report = DriveReport::default();
        for drive in &self.drives {
            drive.seed(client, &mut report).await?;
        }
        Ok(report)
    }
}

impl Runtime {
    /// Discover a link once and persist the canonical endpoint, the ID and the
    /// channel. A later offline start reuses the same sync channel. A changed
    /// URL gets a new channel and cannot inherit another drive's cursor. The
    /// same declaration in another store gets another channel too, because the
    /// source remembers for each channel what it already sent. The work does
    /// not borrow the runtime, so it can run in its own task.
    ///
    /// A server that does not answer does not stop the search for the others.
    /// `known_peers` then has these.
    pub fn declared_peers(&self) -> impl Future<Output = Result<Vec<Peer>>> + Send + use<> {
        self.links(true)
    }
    /// The declared links that `declared_peers` found before. This does not use
    /// the network.
    pub fn known_peers(&self) -> impl Future<Output = Result<Vec<Peer>>> + Send + use<> {
        self.links(false)
    }
    fn links(&self, discover: bool) -> impl Future<Output = Result<Vec<Peer>>> + Send + use<> {
        const NS: &str = "runtime.drive-links";
        let store = self.store().clone();
        let mut declared = Vec::new();
        for drive in &self.config.drives {
            if let Some(remote) = &drive.remote {
                // Without a token, so this needs no account.
                let resolve = |id: &str| {
                    Peer {
                        allow_insecure_http: remote.allow_insecure_http,
                        ..Peer::new(id, &remote.url, drive.id.as_deref().unwrap_or(""))
                    }
                    .resolve_link(self)
                };
                let key = ph_wire::digest(&json!([drive.slug, remote.url, drive.id]));
                declared.push(key.map(|key| {
                    let found = resolve(&format!("host-drive-{}", uuid::Uuid::new_v4()));
                    (key, remote.clone(), found)
                }));
            }
        }
        async move {
            let mut peers = Vec::new();
            let mut silent = None;
            for entry in declared {
                let (key, remote, found) = entry?;
                let known = |v: serde_json::Value| {
                    let target = v["url"].as_str().context("missing stored endpoint")?;
                    let document = v["drive"].as_str().context("missing stored drive id")?;
                    // An earlier version named it after the declaration.
                    let id = match v["channel"].as_str() {
                        Some(id) => id.to_owned(),
                        None => format!("host-drive-{key}"),
                    };
                    ensure!(
                        url::Url::parse(target)?.origin() == url::Url::parse(&remote.url)?.origin(),
                        "drive link endpoint changed origin"
                    );
                    anyhow::Ok(Peer {
                        allow_insecure_http: remote.allow_insecure_http,
                        ..Peer::new(&id, target, document)
                    })
                };
                let stored = store.get(NS, &key).await?;
                let peer = match stored.value {
                    Some(value) => known(value)?,
                    None if !discover => continue,
                    None => {
                        let peer = match found.await {
                            Ok(peer) => peer,
                            Err(error) => {
                                silent.get_or_insert(error);
                                continue;
                            }
                        };
                        let mut batch = Commit::default();
                        batch.guard(NS, &key, stored.revision).put(
                            NS,
                            &key,
                            json!({"url":peer.url,"drive":peer.drive,"channel":peer.id}),
                        );
                        match store.commit(batch).await {
                            // Another server that starts found it first.
                            Err(error) if error.is_conflict() => {
                                let stored = store.get(NS, &key).await?.value;
                                known(stored.context("missing stored endpoint")?)?
                            }
                            result => result.map(|_| peer)?,
                        }
                    }
                };
                peer.channel()?;
                peers.push(peer);
            }
            silent.map_or(Ok(peers), Err)
        }
    }
}
