//! Drives of other servers that an administrator connected with the MCP tool
//! `addRemoteDrive`. The store keeps them, so a restart connects them again.
use crate::background::Follower;
use anyhow::{Context, Result, ensure};
use ph_api::{async_trait, json};
use ph_attachments::Service;
use ph_extensions::{Monitor, Supervisor, Task};
use ph_mcp::{Code, ToolError};
use ph_runtime::{Client, Peer};
use ph_sdk::DocumentKey;
use ph_store::{Commit, Store};
use ph_sync::{SyncManager, Transport};
use ph_sync_graphql::{DriveLinkError, Graphql, Refused};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::sync::Mutex;

const NS: &str = "server.remote-drives";

pub(crate) struct RemoteDrives {
    client: Client,
    sync: SyncManager,
    store: Arc<dyn Store>,
    attachments: Option<Service>,
    state: Mutex<State>,
}
struct State {
    /// The drives with a connection, also those of the settings.
    connected: BTreeSet<String>,
    /// Loaded before the server is ready.
    waiting: Vec<Arc<dyn Task>>,
    /// Absent before the start and after the stop.
    workers: Option<Supervisor>,
}

impl RemoteDrives {
    /// Load the stored drives. A drive in `configured` follows the settings.
    pub async fn load(
        client: Client,
        sync: SyncManager,
        store: Arc<dyn Store>,
        attachments: Option<Service>,
        configured: BTreeSet<String>,
    ) -> Result<Self> {
        let remotes = Self {
            client,
            sync,
            store,
            attachments,
            state: Mutex::new(State {
                connected: configured,
                waiting: vec![],
                workers: None,
            }),
        };
        let mut after: Option<String> = None;
        loop {
            let page = remotes.store.scan(NS, "", after.as_deref(), 512).await?;
            let Some(last) = page.last() else { break };
            after = Some(last.key.clone());
            let mut state = remotes.state.lock().await;
            for entry in &page {
                if state.connected.contains(&entry.key) {
                    continue;
                }
                let endpoint = entry.value["url"].as_str().unwrap_or_default();
                match remotes.follower(endpoint, &entry.key).await {
                    Ok(task) => {
                        state.connected.insert(entry.key.clone());
                        state.waiting.push(task);
                    }
                    Err(error) => tracing::warn!(
                        drive = entry.key,
                        "a connected remote drive is not followed: {}",
                        ph_wire::reason(&error)
                    ),
                }
            }
        }
        Ok(remotes)
    }
    async fn follower(&self, endpoint: &str, drive: &str) -> Result<Arc<dyn Task>> {
        // A drive that moves to another address gets a channel of its own.
        let id = ph_wire::digest(&json!([endpoint, drive]))?;
        let peer = Peer::new(&format!("remote-drive-{id}"), endpoint, drive);
        let session = peer.anonymous_session(&self.sync, self.attachments.as_ref())?;
        let source = Transport::source(&session.transport);
        self.sync.register(&session.remote, source).await?;
        Ok(Arc::new(Follower {
            session,
            interval: Duration::from_millis(peer.interval_ms),
        }))
    }
    pub async fn start(&self, monitor: Monitor) -> Result<()> {
        let mut state = self.state.lock().await;
        let mut workers = Supervisor::reporting_to(monitor);
        for task in state.waiting.drain(..) {
            workers.mount(task)?;
        }
        state.workers = Some(workers);
        Ok(())
    }
    pub async fn stop(&self, timeout: Duration) -> Result<()> {
        match self.state.lock().await.workers.take() {
            Some(mut workers) => workers.stop(timeout).await,
            None => Ok(()),
        }
    }
}

/// The same rules as for a peer: HTTPS, or plain HTTP on this computer, and
/// no redirect. TypeScript has these codes for the same failures.
async fn discover(link: &str) -> Result<(String, String), ToolError> {
    let url = url::Url::parse(link).map_err(|_| ToolError::invalid("Invalid URL of the drive"))?;
    let origin = url.origin().ascii_serialization();
    if let Err(error) = Graphql::address(link, false) {
        let message = format!("This server does not allow fetching {origin}: {error}");
        return Err(ToolError::forbidden(message));
    }
    if !Graphql::is_drive_link(link) {
        return Err(ToolError::invalid(
            "Expected the link of a drive, such as https://example.org/d/team",
        ));
    }
    let found = async { Graphql::new(link)?.discover_drive().await };
    let error = match found.await {
        Ok((_, info)) => return Ok((info.id, info.graphql_endpoint)),
        Err(error) => error,
    };
    if let Some(DriveLinkError::OtherOrigin) = error.downcast_ref() {
        return Err(ToolError::forbidden(format!("{link}: {error}")));
    }
    if error.downcast_ref::<DriveLinkError>().is_some() {
        return Err(ToolError::not_found(format!(
            "{link} did not describe a drive"
        )));
    }
    let Some(refused) = error.downcast_ref::<Refused>() else {
        let message = format!("Could not reach {origin}: {}", ph_wire::reason(&error));
        return Err(ToolError::new(Code::ReducerError, message));
    };
    let failed = format!("Failed to resolve drive info from {link}: {refused}");
    Err(match refused.status {
        300..=399 => ToolError::forbidden(format!("{link} redirected; give the drive's final URL")),
        404 => ToolError::not_found(failed),
        401 | 403 => ToolError::new(
            Code::Conflict,
            format!("{failed}. A drive that needs a token belongs in `peers` of the settings"),
        ),
        _ => ToolError::new(Code::Conflict, failed),
    })
}

#[async_trait]
impl ph_mcp::RemoteDrives for RemoteDrives {
    async fn connect(&self, url: &str) -> Result<String> {
        let (drive, endpoint) = discover(url).await?;
        let mut state = self.state.lock().await;
        if state.connected.contains(&drive) {
            return Ok(drive);
        }
        ensure!(
            state.workers.is_some(),
            "the server is starting or stopping. Try again later"
        );
        // Sync goes both ways. A link must not make this server send a drive
        // of its own to whoever answers there.
        let key = DocumentKey::main(&drive);
        if self.client.read().get(&key).await?.is_some() {
            return Err(ToolError::new(
                Code::Conflict,
                format!("This server already has the drive {drive}. To sync it with {endpoint}, add that server to `peers` in the settings"),
            )
            .into());
        }
        let task = self.follower(&endpoint, &drive).await?;
        let stored = self.store.get(NS, &drive).await?;
        let mut commit = Commit::default();
        commit
            .guard(NS, &drive, stored.revision)
            .put(NS, &drive, json!({"url":endpoint}));
        self.store.commit(commit).await?;
        state.connected.insert(drive.clone());
        let workers = state.workers.as_mut().context("no workers")?;
        workers.mount(task)?;
        Ok(drive)
    }
}
