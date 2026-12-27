//! Declarative, slug-keyed provisioning shared by the CLI, Switchboard and
//! desktop hosts. A declaration supplies defaults for a new drive. It never
//! replays settings over an existing document.
use crate::{Config, Peer, Runtime};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use ph_sdk::Client;
use ph_store::{Commit, Store};
use ph_system_models::{DRIVE, document_drive::ID};
use ph_wire::Fault;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io::ErrorKind, path::Path, sync::Arc};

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
            match drive.seed(client, &mut report).await {
                // The server has to start, because somebody must make room.
                Err(error) if Fault::STORE_FULL.caused(&error) => {
                    tracing::warn!(slug = %drive.slug, "the declared drive does not exist yet: {error}");
                }
                // It only reads now.
                Err(error) if client.reactor().store().moved_to().is_some() => {
                    tracing::warn!(slug = %drive.slug, "the declared drive does not exist here: {error:#}");
                }
                done => done?,
            }
        }
        Ok(report)
    }
}

/// A drive of the settings that is on another server.
#[derive(Clone)]
pub struct DriveLink {
    /// The name of the drive in the settings.
    pub slug: String,
    key: String,
    remote: RemoteDrive,
    /// The ID that the settings expect.
    drive: Option<String>,
    store: Arc<dyn Store>,
}
const LINKS: &str = "runtime.drive-links";
impl DriveLink {
    fn peer(&self, channel: &str, url: &str, drive: &str) -> Peer {
        Peer {
            allow_insecure_http: self.remote.allow_insecure_http,
            ..Peer::new(channel, url, drive)
        }
    }
    fn read(&self, stored: &Value) -> Result<Peer> {
        let target = stored["url"].as_str().context("missing stored endpoint")?;
        let document = stored["drive"]
            .as_str()
            .context("missing stored drive id")?;
        // An earlier version named it after the declaration.
        let channel = match stored["channel"].as_str() {
            Some(id) => id.to_owned(),
            None => format!("host-drive-{}", self.key),
        };
        ensure!(
            url::Url::parse(target)?.origin() == url::Url::parse(&self.remote.url)?.origin(),
            "drive link endpoint changed origin"
        );
        let peer = self.peer(&channel, target, document);
        peer.channel()?;
        Ok(peer)
    }
    /// What [`DriveLink::find`] found before. This does not use the network.
    pub async fn known(&self) -> Result<Option<Peer>> {
        let stored = self.store.get(LINKS, &self.key).await?.value;
        stored.map(|stored| self.read(&stored)).transpose()
    }
    /// Discover the link once and persist the canonical endpoint, the ID and the
    /// channel. A later offline start reuses the same sync channel. A changed
    /// URL gets a new channel and cannot inherit another drive's cursor. The
    /// same declaration in another store gets another channel too, because the
    /// source remembers for each channel what it already sent.
    pub async fn find(&self) -> Result<Peer> {
        match self.known().await? {
            Some(peer) => Ok(peer),
            None => self.keep(self.ask().await?).await,
        }
    }
    /// The first half of [`DriveLink::find`]. It uses only the network, so the
    /// caller can give it up.
    pub async fn ask(&self) -> Result<Peer> {
        let channel = format!("host-drive-{}", uuid::Uuid::new_v4());
        let expected = self.drive.as_deref().unwrap_or("");
        let peer = self.peer(&channel, &self.remote.url, expected);
        // Without a token, so this needs no account.
        let peer = peer.resolve(None::<fn() -> Result<String>>).await?;
        peer.channel()?;
        Ok(peer)
    }
    /// The second half, which stores the answer.
    pub async fn keep(&self, peer: Peer) -> Result<Peer> {
        let stored = self.store.get(LINKS, &self.key).await?;
        if let Some(stored) = &stored.value {
            return self.read(stored);
        }
        let mut batch = Commit::default();
        batch.guard(LINKS, &self.key, stored.revision).put(
            LINKS,
            &self.key,
            json!({"url":peer.url,"drive":peer.drive,"channel":peer.id}),
        );
        match self.store.commit(batch).await {
            // Another server found it first.
            Err(error) if error.is_conflict() => {
                self.known().await?.context("missing stored endpoint")
            }
            stored => Ok(stored.map(|_| peer)?),
        }
    }
}

impl Runtime {
    /// The drives of the settings that are on other servers.
    pub fn drive_links(&self) -> Result<Vec<DriveLink>> {
        let mut links = vec![];
        for drive in &self.config.drives {
            if let Some(remote) = &drive.remote {
                links.push(DriveLink {
                    slug: drive.slug.clone(),
                    key: ph_wire::digest(&json!([drive.slug, remote.url, drive.id]))?,
                    remote: remote.clone(),
                    drive: drive.id.clone(),
                    store: self.store().clone(),
                });
            }
        }
        Ok(links)
    }
    /// Find all of them, see [`DriveLink::find`]. The work does not borrow the
    /// runtime, so it can run in its own task.
    ///
    /// A server that does not answer does not stop the search for the others.
    /// `known_peers` then has these.
    pub fn declared_peers(&self) -> impl Future<Output = Result<Vec<Peer>>> + Send + use<> {
        let links = self.drive_links();
        async move {
            let (mut peers, mut silent) = (vec![], None);
            for link in links? {
                match link.find().await {
                    Ok(peer) => peers.push(peer),
                    Err(error) => drop(silent.get_or_insert(error)),
                }
            }
            silent.map_or(Ok(peers), Err)
        }
    }
    /// The declared links that `declared_peers` found before. This does not use
    /// the network.
    pub fn known_peers(&self) -> impl Future<Output = Result<Vec<Peer>>> + Send + use<> {
        let links = self.drive_links();
        async move {
            let mut peers = vec![];
            for link in links? {
                peers.extend(link.known().await?);
            }
            Ok(peers)
        }
    }
}
