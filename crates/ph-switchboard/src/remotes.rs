//! Drives of other servers that an administrator connected with the MCP tool
//! `addRemoteDrive`. The store keeps them, so a restart connects them again until
//! somebody ends the connection.
use crate::{background::Followers, fleet::REMOTES};
use anyhow::{Context, Result, ensure};
use ph_api::{async_trait, json};
use ph_extensions::{Supervisor, Task};
use ph_mcp::{Code, ToolError};
use ph_runtime::{Client, DriveLink, Peer};
use ph_sdk::DocumentKey;
use ph_store::{Commit, Store, StoreError, changes};
use ph_sync::{Role, SyncManager};
use ph_sync_graphql::{DriveLinkError, Graphql, Refused};
use ph_wire::Fault;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;

const NS: &str = "server.remote-drives";
/// The drives whose connection ended, with the address of each. This server
/// already sent its copy there, so the same address can have it again. A
/// `channel` in an entry is still to remove.
const ENDED: &str = "server.remote-drives.ended";
/// The worker stops between two requests, and is ended after this time.
const DRAIN: Duration = Duration::from_secs(10);

pub(crate) struct RemoteDrives {
    client: Client,
    sync: SyncManager,
    store: Arc<dyn Store>,
    followers: Followers,
    /// The declared drives whose server did not answer before this start.
    links: Vec<DriveLink>,
    state: Mutex<State>,
}
struct State {
    /// The drives with a connection. Those of the settings have no worker here.
    connected: BTreeMap<String, Option<Worker>>,
    /// The names of the declared drives that this server found since its start.
    found: BTreeSet<String>,
    /// Loaded before the server is ready.
    waiting: Vec<Arc<dyn Task>>,
    /// Absent before the start and after the stop.
    workers: Option<Supervisor>,
}
struct Worker {
    name: String,
    channel: String,
}
impl State {
    async fn unmount(&mut self, drive: &str) -> Option<Worker> {
        let worker = self.connected.remove(drive).flatten()?;
        if let Some(workers) = &mut self.workers
            && let Err(error) = workers.remove(&worker.name, DRAIN).await
        {
            // It ended without a chance to finish its last request.
            tracing::warn!(drive, "{}", ph_wire::reason(&error));
        }
        Some(worker)
    }
}

impl RemoteDrives {
    /// Load the stored drives. A drive in `configured` follows the settings.
    pub async fn load(
        client: Client,
        sync: SyncManager,
        store: Arc<dyn Store>,
        followers: Followers,
        links: Vec<DriveLink>,
        configured: BTreeSet<String>,
    ) -> Result<Self> {
        let remotes = Self {
            client,
            sync,
            store,
            followers,
            links,
            state: Mutex::new(State {
                connected: configured.into_iter().map(|id| (id, None)).collect(),
                found: BTreeSet::new(),
                waiting: vec![],
                workers: None,
            }),
        };
        remotes.finish_all().await?;
        let mut after: Option<String> = None;
        loop {
            let page = remotes.store.scan(NS, "", after.as_deref(), 512).await?;
            let Some(last) = page.last() else { break };
            after = Some(last.key.clone());
            let mut state = remotes.state.lock().await;
            for entry in &page {
                if state.connected.contains_key(&entry.key) {
                    continue;
                }
                match remotes.follower(&entry.value, &entry.key).await {
                    Ok((task, worker)) => {
                        state.connected.insert(entry.key.clone(), Some(worker));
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
    /// Remove the channels that a crash left behind.
    async fn finish_all(&self) -> Result<()> {
        if self.store.moved_to().is_some() {
            return Ok(());
        }
        let mut after: Option<String> = None;
        loop {
            let page = self.store.scan(ENDED, "", after.as_deref(), 512).await?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = Some(last.key.clone());
            for entry in &page {
                match self.finish(&entry.key).await {
                    // Another server finishes it now.
                    Err(error) if self.shared() && is_conflict(&error) => {}
                    finished => {
                        finished?;
                    }
                }
            }
        }
    }
    fn shared(&self) -> bool {
        self.store.shared().is_some()
    }
    /// Store a change of the connections, and tell the other servers.
    async fn store(&self, commit: Commit) -> Result<()> {
        let store = self.store.as_ref();
        if self.shared() {
            changes::commit(store, commit, &[(REMOTES, Value::Null)]).await?;
        } else {
            store.commit(commit).await?;
        }
        Ok(())
    }
    /// Whether this server follows the declared drive already.
    pub async fn has(&self, link: &DriveLink) -> bool {
        self.state.lock().await.found.contains(&link.slug)
    }
    /// Follow a declared drive that was found after the start.
    pub async fn adopt(&self, link: &DriveLink, peer: Peer) -> Result<()> {
        self.adopt_into(&mut *self.state.lock().await, link, peer)
            .await?;
        if self.shared() {
            self.store(Commit::default()).await?;
        }
        Ok(())
    }
    async fn adopt_into(&self, state: &mut State, link: &DriveLink, peer: Peer) -> Result<()> {
        if state.found.contains(&link.slug) {
            return Ok(());
        }
        let task = Arc::new(self.followers.follow(&peer, None).await?);
        // The settings win over a connection of addRemoteDrive, as at a start.
        state.unmount(&peer.drive).await;
        match &mut state.workers {
            Some(workers) => workers.mount(task)?,
            None => state.waiting.push(task),
        }
        state.connected.insert(peer.drive, None);
        state.found.insert(link.slug.clone());
        Ok(())
    }
    /// Take over what other servers with this store connected or disconnected.
    pub async fn follow(&self) -> Result<()> {
        if !self.shared() {
            return Ok(());
        }
        let mut state = self.state.lock().await;
        self.follow_others(&mut state).await
    }
    async fn follow_others(&self, state: &mut State) -> Result<()> {
        if !self.shared() || state.workers.is_none() {
            return Ok(());
        }
        let mut stored = BTreeMap::new();
        let mut after: Option<String> = None;
        loop {
            let page = self.store.scan(NS, "", after.as_deref(), 512).await?;
            let Some(last) = page.last() else { break };
            after = Some(last.key.clone());
            stored.extend(page.into_iter().map(|row| (row.key, row.value)));
        }
        let mut ended = vec![];
        for (drive, worker) in &state.connected {
            let Some(worker) = worker else { continue };
            let record = stored.get(drive);
            let channel = record.map(|record| Self::channel(record, drive));
            if channel.transpose()?.as_ref() != Some(&worker.channel) {
                ended.push(drive.clone());
            }
        }
        for drive in ended {
            if let Some(worker) = state.unmount(&drive).await {
                // Its last exchange can have stored the channel once more.
                self.sync.remove(Role::Request, &worker.channel).await?;
            }
        }
        for (drive, record) in stored {
            if state.connected.contains_key(&drive) {
                continue;
            }
            let (task, worker) = self.follower(&record, &drive).await?;
            let workers = state.workers.as_mut().context("no workers")?;
            workers.mount(task)?;
            state.connected.insert(drive, Some(worker));
        }
        for link in &self.links {
            if !state.found.contains(&link.slug)
                && let Some(peer) = link.known().await?
            {
                self.adopt_into(state, link, peer).await?;
            }
        }
        Ok(())
    }
    /// The last step of a disconnection. False if nothing was left to do.
    async fn finish(&self, drive: &str) -> Result<bool> {
        let ended = self.store.get(ENDED, drive).await?;
        let Some(record) = &ended.value else {
            return Ok(false);
        };
        let Some(channel) = record["channel"].as_str() else {
            return Ok(false);
        };
        self.sync.remove(Role::Request, channel).await?;
        let mut commit = Commit::default();
        commit
            .guard(ENDED, drive, ended.revision)
            .put(ENDED, drive, json!({"url":record["url"]}));
        self.store.commit(commit).await?;
        Ok(true)
    }
    /// The ID of the channel for a stored connection.
    fn channel(record: &Value, drive: &str) -> Result<String> {
        if let Some(id) = record["channel"].as_str() {
            return Ok(id.into());
        }
        // A drive that moves to another address gets a channel of its own.
        let id = ph_wire::digest(&json!([record["url"], drive]))?;
        Ok(format!("remote-drive-{id}"))
    }
    async fn follower(&self, record: &Value, drive: &str) -> Result<(Arc<dyn Task>, Worker)> {
        let endpoint = record["url"].as_str().unwrap_or_default();
        let channel = Self::channel(record, drive)?;
        let peer = Peer::new(&channel, endpoint, drive);
        let task = self.followers.follow(&peer, None).await?;
        let name = task.name().to_owned();
        Ok((Arc::new(task), Worker { name, channel }))
    }
    /// End the connection of a drive, also after a restart. The drive and its
    /// documents stay here and on the other server.
    pub async fn disconnect(&self, drive: &str) -> Result<()> {
        let mut state = self.state.lock().await;
        self.follow_others(&mut state).await?;
        if let Some(None) = state.connected.get(drive) {
            return Err(Fault::BAD_USER_INPUT
                .because(format!(
                    "the settings connect the drive {drive}. Remove it from `peers` and start the server again"
                ))
                .into());
        }
        // An earlier request can have stopped before its last step.
        let finished = self.finish(drive).await?;
        let stored = self.store.get(NS, drive).await?;
        let Some(record) = &stored.value else {
            if finished {
                return Ok(());
            }
            return Err(Fault::REMOTE_NOT_FOUND
                .because(format!(
                    "the drive {drive} has no connection of addRemoteDrive"
                ))
                .into());
        };
        ensure!(
            state.workers.is_some(),
            "the server is starting or stopping. Try again later"
        );
        // First the record. After a crash here, the next start does not connect.
        let ended = self.store.get(ENDED, drive).await?;
        let mut commit = Commit::default();
        commit
            .guard(NS, drive, stored.revision)
            .delete(NS, drive)
            .guard(ENDED, drive, ended.revision)
            .put(
                ENDED,
                drive,
                json!({"url":record["url"],"channel":Self::channel(record, drive)?}),
            );
        self.store(commit).await?;
        state.unmount(drive).await;
        self.finish(drive).await?;
        Ok(())
    }
    /// Follow the drives with this supervisor.
    pub async fn start(&self, mut workers: Supervisor) -> Result<()> {
        let mut state = self.state.lock().await;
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

fn is_conflict(error: &anyhow::Error) -> bool {
    let error = error.downcast_ref::<StoreError>();
    error.is_some_and(StoreError::is_conflict)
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
        self.follow_others(&mut state).await?;
        if state.connected.contains_key(&drive) {
            return Ok(drive);
        }
        ensure!(
            state.workers.is_some(),
            "the server is starting or stopping. Try again later"
        );
        // Sync goes both ways. A link must not make this server send a drive
        // of its own to whoever answers there.
        let key = DocumentKey::main(&drive);
        let local = self.client.read().outline(&key, true).await?;
        if local.as_ref().is_some_and(|drive| drive.deleted()) {
            return Err(ToolError::new(
                Code::Conflict,
                format!("The drive {drive} was deleted on this server. A connection would delete it on {endpoint} too"),
            )
            .into());
        }
        let new = ph_sdk::reactor::NewNames {
            ids: [drive.clone()].into(),
            ..Default::default()
        };
        let taken = self.client.reactor().taken_elsewhere(new);
        if local.is_none() && taken.await?.is_some() {
            return Err(ToolError::new(
                Code::Conflict,
                format!("Another object of this server already has the drive {drive}"),
            )
            .into());
        }
        let ended = self.store.get(ENDED, &drive).await?;
        let before = ended.value.is_some_and(|before| before["url"] == endpoint);
        if !before && local.is_some() {
            return Err(ToolError::new(
                Code::Conflict,
                format!("This server already has the drive {drive}. To sync it with {endpoint}, add that server to `peers` in the settings"),
            )
            .into());
        }
        let mut record = json!({"url":endpoint});
        if before {
            // A new channel sends everything again, so that neither side misses
            // what changed in the meantime. Each side skips what it has.
            record["channel"] = json!(format!("remote-drive-{}", uuid::Uuid::new_v4()));
        }
        let (task, worker) = self.follower(&record, &drive).await?;
        let stored = self.store.get(NS, &drive).await?;
        let mut commit = Commit::default();
        commit
            .guard(NS, &drive, stored.revision)
            .put(NS, &drive, record);
        self.store(commit).await?;
        state.connected.insert(drive.clone(), Some(worker));
        let workers = state.workers.as_mut().context("no workers")?;
        workers.mount(task)?;
        Ok(drive)
    }
}
