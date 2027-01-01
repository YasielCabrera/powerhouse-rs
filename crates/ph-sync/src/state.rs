use crate::{
    Filter, INBOX, Manifest, STATE, Subject, SyncManager, Touch, VISIBLE,
    drives::DRIVES,
    erasures::Erasing,
    filling::Filling,
    inbox::Stored,
    older_copy::OlderCopy,
    quarantine::{Quarantine, Rejection},
    queue::{Pointer, Queue},
    retention::{SWEEP, removed_key},
    unconfirmed::Unconfirmed,
    visible::{Memo, Visible},
};
use anyhow::{Context, Result, ensure};
use ph_store::{Commit, Damage, Entry, StoreError, scan_around};
use ph_wire::{HoldReason, Refusal, parse_millis, validate_name};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// How old the stored time of the last exchange can get in milliseconds.
const QUIET_MS: i64 = 60_000;
/// How many confirmed operations the store can still have in a channel.
const FEW: usize = 8;

#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Request,
    Serve,
}
impl Role {
    pub fn key(self, id: &str) -> String {
        format!(
            "{}:{id}",
            match self {
                Self::Request => "request",
                Self::Serve => "serve",
            }
        )
    }
}
#[derive(Clone, Default, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase")]
pub struct Progress {
    /// Rejected attempts. No refused payload is retained or forwarded.
    pub signature_refusals: u64,
    /// How often this side refused an erasure of the server when 100 others had
    /// a dead letter already.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub unlisted_refusals: u64,
    /// Highest inbound wire position durably received.
    pub seen: u64,
    /// Recoverable decision, advertised to the other peer on the next poll.
    pub processed: u64,
    /// Remote confirmation for locally emitted work.
    pub acknowledged: u64,
    /// Highest outgoing wire position sent at least once.
    pub emitted: u64,
    /// Source database ordinal scanned, possibly ahead of emitted work.
    pub scanned: u64,
    pub allocated: u64,
}
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Hold {
    pub remote_name: String,
    pub document_id: String,
    pub branch: String,
    pub reason: HoldReason,
    pub held_at_utc_ms: String,
}
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DeadLetter {
    pub document_id: String,
    pub error: String,
    pub error_type: String,
    pub job_id: String,
    pub branch: String,
    pub scopes: Vec<String>,
    pub operation_count: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Channel {
    pub role: Role,
    pub id: String,
    /// Only a restored requester may negotiate a new transport id. Its
    /// storage key remains stable for channel locks and echo suppression.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) replacement_id: Option<String>,
    /// The store is a copy, and the peer was not asked since. It can have
    /// confirmed or sent more than this state knows.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) restored: bool,
    pub name: String,
    pub collection_id: String,
    pub drive: String,
    pub filter: Filter,
    pub owner: Subject,
    pub peer: Option<Manifest>,
    #[serde(default)]
    pub peer_received_at: Option<i64>,
    /// The revision that the peer announced last. It differs from the one of
    /// `peer` when that announcement was older and thus ignored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) announced: Option<String>,
    /// Last authenticated poll with mutually current manifests. The store of a
    /// server can be up to `QUIET_MS` behind this process.
    #[serde(default)]
    pub last_exchange_at: Option<i64>,
    /// The time of the last exchange in the store.
    #[serde(skip)]
    pub(crate) saved_exchange_at: Option<i64>,
    /// How many operations the peer confirmed that the store still has.
    #[serde(skip)]
    pub(crate) unstored_acks: usize,
    /// The last exchange that this side asked for and that moved an operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) changed_at: Option<i64>,
    /// Whether a scan met events. A later scan must not read them again.
    #[serde(skip)]
    pub(crate) scanned_events: bool,
    #[serde(default)]
    pub staged: usize,
    /// Parts of a received page that are stored and not yet processed.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(crate) parts: u64,
    /// Which stored parts these are. An earlier version did not name them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) inbox: Option<Stored>,
    /// The last page with a part that was not in the store any more.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) lost: Option<String>,
    #[serde(default)]
    pub progress: Progress,
    #[serde(default)]
    pub holds: BTreeMap<String, Hold>,
    #[serde(default)]
    pub dead_letters: Vec<DeadLetter>,
    #[serde(skip)]
    tracked_letters: std::collections::BTreeSet<String>,
    /// The last received row of each drive stream after which both peers had
    /// the same state: its index at the peer and here. None after that order
    /// was lost. A stream without an entry has the same rows on both peers.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) agreed: BTreeMap<String, Option<(u32, u32)>>,
    #[serde(default)]
    pub refusals: Vec<Refusal>,
    /// None in the record of an earlier version. It has an entry for each
    /// erasure in `marker_acks` or `holds`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) erasures: Option<Erasing>,
    /// Erasures that the peer knows, because it sent them or confirmed them in
    /// an earlier version. They go when `erasures` covers them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) marker_acks: BTreeMap<String, u64>,
    #[serde(default)]
    pub marker_refusals: BTreeSet<String>,
    /// Documents that are maybe erased, or whose marker the peer missed. The
    /// next look at the erasures keeps only the markers without room in the
    /// queue.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(crate) owed: BTreeSet<String>,
    #[serde(default)]
    pub(crate) outbox: Queue,
    /// More of them that the log has. The next look at it queues them again.
    #[serde(default, skip_serializing_if = "is_none")]
    pub(crate) unsent: usize,
    /// Stored apart from this state, see `set`.
    #[serde(
        default,
        serialize_with = "write_visible",
        deserialize_with = "read_visible"
    )]
    pub(crate) visible: Arc<Visible>,
    /// Names the stored documents that belong to this state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) set: Option<String>,
    #[serde(skip)]
    pub(crate) set_changed: bool,
    #[serde(skip)]
    pub(crate) memo: Memo,
    /// Of the look at the log that made the queue, see `Looked`.
    #[serde(skip)]
    pub(crate) epoch: Option<u64>,
    #[serde(default)]
    pub(crate) refused: BTreeSet<String>,
    /// Documents whose received rows wait for a retry.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) quarantined: BTreeMap<String, Quarantine>,
    /// Documents that the peer refuses.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) rejected: BTreeMap<String, Rejection>,
    #[serde(default, skip_serializing_if = "Unconfirmed::is_empty")]
    pub(crate) unconfirmed: Unconfirmed,
    #[serde(default)]
    pub(crate) catch_up: BTreeMap<String, u64>,
    /// See `Remote::since`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) since: Option<i64>,
    /// Documents that the peer could not take before. Their earlier operations
    /// go to it in spite of `since`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(crate) was_held: BTreeSet<String>,
    /// Documents that the peer made and that have no record of their own yet,
    /// see `CREATED`.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub(crate) created: BTreeSet<String>,
    #[serde(default)]
    pub(crate) source: Option<String>,
    /// The server went on with an older copy of its data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) older_copy: Option<OlderCopy>,
    /// The end of the log when the client registered. What it sent before that
    /// came through a channel that is gone, and the client can have lost it.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(crate) opened_at: u64,
    /// The list of the channels of the drive has it. An earlier version leaves
    /// this out, and then the next save adds the channel again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) listed: bool,
    #[serde(skip)]
    pub(crate) ending: Ending,
    #[serde(skip)]
    pub(crate) revision: u64,
}

/// The end of a page that waits for the commit of the next one.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Ending {
    /// Another page comes now, so the end of this one needs no commit.
    pub follows: bool,
    pub page: Option<Ended>,
}
/// All of it is applied. The store still has it in the inbox, and after a crash
/// it finds that nothing of it is missing.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Ended {
    pub name: String,
    pub key: String,
    /// What the store knows as processed.
    pub stored: u64,
}

fn write_visible<S: Serializer>(visible: &Arc<Visible>, to: S) -> Result<S::Ok, S::Error> {
    visible.as_ref().serialize(to)
}
fn read_visible<'de, D: Deserializer<'de>>(from: D) -> Result<Arc<Visible>, D::Error> {
    Visible::deserialize(from).map(Arc::new)
}
fn is_zero(count: &u64) -> bool {
    *count == 0
}
fn is_none(count: &usize) -> bool {
    *count == 0
}

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct ChannelInfo {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement_id: Option<String>,
    pub name: String,
    pub role: Role,
    pub collection_id: String,
    pub progress: Progress,
    pub pending: usize,
    #[serde(default)]
    pub staged: usize,
    pub held: usize,
    pub failed: usize,
    pub peer_manifest_revision: Option<String>,
    /// What is wrong with the whole channel, and what to do.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
}
impl Channel {
    pub fn transport_id(&self) -> &str {
        self.replacement_id.as_deref().unwrap_or(&self.id)
    }
    /// A channel belongs to an address, whatever its letter case and the key
    /// that signs for it. Without an address it belongs to exactly its subject.
    pub fn is_owned_by(&self, subject: &Subject) -> bool {
        match (&self.owner.address, &subject.address) {
            (Some(own), Some(other)) => own.eq_ignore_ascii_case(other),
            _ => self.owner == *subject,
        }
    }
    /// Port transports are scoped to the owning process. A new browser
    /// session retires these saved queues before it opens new links.
    pub fn is_local_port(&self) -> bool {
        self.role == Role::Request && self.source.as_ref().is_some_and(|s| s.starts_with("port:"))
    }
    /// The peer behind a local port. It stays the same when a new session
    /// opens the port again under another channel id.
    pub fn local_peer(&self) -> Option<&str> {
        self.source.as_deref().filter(|_| self.is_local_port())
    }
    /// The name that TypeScript stores for this kind of channel.
    pub fn channel_type(&self) -> &'static str {
        match self.role {
            Role::Serve => "polling",
            Role::Request if self.is_local_port() => "local",
            Role::Request => "gql",
        }
    }
    /// Check a persisted channel's endpoint without exposing it in reports.
    pub fn matches_source(&self, source: &str) -> bool {
        self.role == Role::Request && self.source.as_deref() == Some(source)
    }
    /// Last negotiated document set. Byte transfer and other side effects
    /// must recheck current permissions before acting on these candidates.
    pub fn candidates(&self) -> impl Iterator<Item = (&str, &BTreeSet<String>)> {
        self.visible
            .iter()
            .map(|(id, scopes)| (id.as_str(), scopes))
    }
    /// A name that changes together with the candidates.
    pub fn candidates_version(&self) -> Option<&str> {
        self.set.as_deref()
    }
    pub fn storage_key(&self) -> String {
        self.role.key(&self.id)
    }
    pub fn info(&self) -> ChannelInfo {
        ChannelInfo {
            id: self.id.clone(),
            replacement_id: self.replacement_id.clone(),
            name: self.name.clone(),
            role: self.role,
            collection_id: self.collection_id.clone(),
            progress: self.progress.clone(),
            pending: self.outbox.len() + self.unsent + self.unconfirmed.rows(),
            staged: self.staged,
            held: self.held(),
            failed: self.dead_letters.len(),
            peer_manifest_revision: self.peer.as_ref().map(|m| m.revision.clone()),
            notice: self.notice().map(Into::into),
        }
    }
    pub(crate) fn new(role: Role, t: &Touch, owner: Subject) -> Result<Self> {
        validate_name(&t.id)?;
        validate_name(&t.name)?;
        let (drive, branch) = ph_drive::parse_collection(&t.collection_id)?;
        let mut filter = t.filter.clone();
        // Connect leaves the filter branch empty to select the entire
        // collection. Its collection id still pins the replication branch.
        if filter.branch.is_empty() {
            filter.branch = branch.into();
        }
        filter.check()?;
        ensure!(filter.branch == branch, "InvalidCollectionError");
        ensure!(
            t.filter.document_id.len() <= 4096 && t.filter.scope.len() <= 128,
            "filter exceeds limits"
        );
        Ok(Self {
            role,
            id: t.id.clone(),
            replacement_id: None,
            restored: false,
            name: t.name.clone(),
            collection_id: t.collection_id.clone(),
            drive: drive.into(),
            filter,
            owner,
            peer: None,
            peer_received_at: None,
            announced: None,
            last_exchange_at: None,
            saved_exchange_at: None,
            unstored_acks: 0,
            changed_at: None,
            scanned_events: false,
            staged: 0,
            parts: 0,
            inbox: None,
            lost: None,
            progress: Progress::default(),
            outbox: Queue::default(),
            unsent: 0,
            visible: Arc::default(),
            set: None,
            set_changed: false,
            memo: Memo::default(),
            epoch: None,
            holds: BTreeMap::new(),
            dead_letters: vec![],
            tracked_letters: Default::default(),
            refused: BTreeSet::new(),
            quarantined: BTreeMap::new(),
            rejected: BTreeMap::new(),
            unconfirmed: Unconfirmed::default(),
            agreed: BTreeMap::new(),
            refusals: vec![],
            erasures: Some(Erasing::default()),
            marker_acks: BTreeMap::new(),
            marker_refusals: BTreeSet::new(),
            owed: BTreeSet::new(),
            catch_up: BTreeMap::new(),
            since: None,
            was_held: BTreeSet::new(),
            created: BTreeSet::new(),
            source: None,
            older_copy: None,
            opened_at: 0,
            listed: false,
            ending: Ending::default(),
            revision: 0,
        })
    }
    /// What this side can confirm. The store knows that it is processed.
    pub(crate) fn confirmable(&self) -> u64 {
        let ended = self.ending.page.as_ref();
        ended.map_or(self.progress.processed, |page| page.stored)
    }
    /// Whether the peer asks for a page, or gives one, before the last one is
    /// confirmed.
    pub(crate) fn reads_ahead(&self) -> bool {
        self.peer.as_ref().is_some_and(|peer| peer.reads_ahead)
    }
    /// Whether the peer can still add operations to the channel after its answer
    /// to a touch.
    pub(crate) fn filling(&self) -> Result<Option<Filling>> {
        let now = parse_millis(&ph_wire::timestamp())?;
        Ok((!self.reads_ahead()).then(|| Filling::new(now)))
    }
    /// Hear what the peer supports. An older announcement than the held one is
    /// ignored, as in TypeScript. It can come from a server with a slow clock.
    pub(crate) fn negotiate(&mut self, manifest: Option<Manifest>) -> Result<()> {
        if let Some(m) = &manifest {
            m.check()?;
        }
        self.announced = manifest.as_ref().map(|m| m.revision.clone());
        let older = |held: &Manifest| {
            manifest
                .as_ref()
                .is_some_and(|m| m.sequence < held.sequence)
        };
        if self.peer.as_ref().is_some_and(older) {
            return Ok(());
        }
        let revision = manifest.as_ref().map(|m| &m.revision);
        let changed = self.peer.as_ref().map(|m| &m.revision) != revision;
        if changed {
            // Any of them can be erased. The next look at the markers keeps
            // only those.
            self.owed.append(&mut self.refused);
            self.owed
                .extend(std::mem::take(&mut self.holds).into_keys());
            self.offer_again();
            self.memo.markers = None;
        }
        self.peer = manifest;
        if changed {
            self.offer_markers_again();
        }
        self.peer_received_at = Some(ph_wire::parse_millis(&ph_wire::timestamp())?);
        Ok(())
    }
    /// The state without what each request of an idle peer moves.
    pub(crate) fn lasting(&mut self) -> Self {
        let mut state = self.packed();
        state.last_exchange_at = None;
        state.peer_received_at = None;
        state.progress.scanned = 0;
        if let Some(now) = &mut state.erasures {
            (now.told, now.seen) = (0, 0);
        }
        // A look at the log finds more of them and changes nothing.
        state.unsent = 0;
        state
    }
    /// The state for the store. The documents have their own record.
    fn packed(&mut self) -> Self {
        let visible = std::mem::take(&mut self.visible);
        let memo = std::mem::take(&mut self.memo);
        let mut state = self.clone();
        (self.visible, self.memo) = (visible, memo);
        state.saved_exchange_at = None;
        state.scanned_events = false;
        state.set_changed = false;
        state.tracked_letters.clear();
        state.ending = Ending::default();
        state.revision = 0;
        state.epoch = None;
        state.pack();
        state
    }
    pub(crate) fn state(&mut self) -> Value {
        let mut state = json!(self.packed());
        if let Some(fields) = state.as_object_mut() {
            fields.remove("visible");
        }
        state
    }
    /// The peer has received more than this channel ever sent, because this
    /// store was replaced with an older or a new one. Send everything again,
    /// after the positions that the peer knows. It skips the operations that it
    /// has.
    pub(crate) fn restart(&mut self, received: u64) {
        // `visible` stays, because it tells which deletions to send.
        self.take_back_markers();
        self.outbox.clear();
        self.unsent = 0;
        self.memo.markers = None;
        self.catch_up.clear();
        self.progress.scanned = 0;
        self.progress.acknowledged = received;
        self.progress.emitted = received;
        self.progress.allocated = received;
    }
    /// Whether the store can hear later of this confirmation. The client
    /// repeats it with each poll. Another server does not wait for it, unless
    /// it is about an erased document or a deleted one, see
    /// [`Self::names_deleted`]. Many of them make the record of the channel
    /// small again, so that is worth a commit.
    pub(crate) fn can_ack_later(&self, ordinal: u64) -> bool {
        let sent = self.outbox.iter().filter(|p| p.sent);
        let confirmed = || sent.clone().filter(|p| p.ordinal <= ordinal);
        ordinal <= self.progress.emitted
            && self.unstored_acks + confirmed().count() <= FEW
            && confirmed().all(|p| !p.marker)
    }
    /// Whether an operation up to this position is of a document that the last
    /// walk of `now` found deleted. An erasure waits until the store knows that
    /// the peer has all of them, also those from before the deletion.
    pub(crate) fn names_deleted(&self, ordinal: u64, now: &Self) -> bool {
        let mut confirmed = self.outbox.iter().filter(|p| p.ordinal <= ordinal);
        confirmed.any(|p| now.memo.deleted.contains(&p.id))
    }
    pub(crate) fn ack(&mut self, ordinal: u64) -> Result<()> {
        ensure!(
            ordinal <= self.progress.emitted,
            "acknowledgement exceeds emitted work for {:?} (received {ordinal}, emitted {}, acknowledged {}, allocated {}, scanned {})",
            self.role,
            self.progress.emitted,
            self.progress.acknowledged,
            self.progress.allocated,
            self.progress.scanned
        );
        self.take_ack(ordinal);
        Ok(())
    }
    pub(crate) fn take_ack(&mut self, ordinal: u64) {
        if ordinal <= self.progress.acknowledged {
            return;
        }
        // A marker of an earlier version can still be after `erasures`.
        let old = |p: &&Pointer| p.marker && p.source == 0 && p.sent && p.ordinal <= ordinal;
        for item in self.outbox.iter().filter(old) {
            self.marker_acks.insert(item.id.clone(), item.ordinal);
        }
        self.memo.markers = None;
        self.outbox
            .retain(|item| !item.sent || item.ordinal > ordinal);
        self.progress.acknowledged = ordinal;
    }
}
impl SyncManager {
    /// The drive of a channel that a client negotiated here.
    pub async fn served_drive(&self, id: &str) -> Result<Option<String>> {
        let key = Role::Serve.key(id);
        let record = self.reactor.store().get(STATE, &key).await?;
        let drive = record.value.and_then(|channel| {
            let drive = channel["drive"].as_str();
            drive.map(str::to_owned)
        });
        Ok(drive)
    }
    /// One of another form is damaged like one that is no JSON.
    pub(crate) fn read_channel(&self, key: &str, revision: u64, value: Value) -> Result<Channel> {
        let damage = |_| StoreError::from(Damage::new(STATE, key, revision));
        Ok(serde_json::from_value(value).map_err(damage)?)
    }
    pub(crate) async fn maybe(&self, role: Role, id: &str) -> Result<(u64, Option<Channel>)> {
        validate_name(id)?;
        loop {
            let r = self.reactor.store().get(STATE, &role.key(id)).await?;
            let read = |value| self.read_channel(&role.key(id), r.revision, value);
            let mut channel = r.value.map(read).transpose()?;
            if let Some(ch) = &mut channel {
                ch.revision = r.revision;
                ch.saved_exchange_at = ch.last_exchange_at;
                ch.track_letters();
                if !self.load_visible(ch).await? {
                    continue;
                }
            }
            return Ok((r.revision, channel));
        }
    }
    pub async fn load(&self, role: Role, id: &str) -> Result<Channel> {
        self.maybe(role, id).await?.1.context("Channel not found")
    }
    pub(crate) async fn save(&self, state: &mut Channel, mut batch: Commit) -> Result<()> {
        let key = state.storage_key();
        self.save_visible(state, &mut batch)?;
        let created = self.save_created(state, &mut batch);
        let listed = std::mem::replace(&mut state.listed, true);
        if !listed {
            batch.put(DRIVES, state.drive_key(), json!(true));
        }
        if let Some(page) = &state.ending.page {
            batch.delete(INBOX, &page.key);
        }
        batch
            .guard(STATE, &key, state.revision)
            .put(STATE, &key, state.state());
        let commit = self.reactor.store().commit(batch);
        let receipt = match self.tally.watch(commit).await {
            Ok(receipt) => receipt,
            Err(error) => {
                state.created.extend(created);
                state.listed = listed;
                return Err(error.into());
            }
        };
        if self.reactor.config().observer.is_some() {
            // A client chooses its name, and a metric keeps each label.
            let remote = match state.role {
                Role::Request => &state.name,
                Role::Serve => "client",
            };
            for letter in &state.dead_letters {
                if !state.tracked_letters.contains(&letter.job_id) {
                    self.reactor
                        .observe(ph_reactor::Observation::DeadLetter { remote });
                }
            }
            state.track_letters();
        }
        state.revision = *receipt
            .revisions
            .last()
            .context("missing channel revision")?;
        state.ending.page = None;
        state.set_changed = false;
        state.saved_exchange_at = state.last_exchange_at;
        state.unstored_acks = 0;
        state.scanned_events = false;
        self.remember(state);
        self.timers.note(state);
        self.tally.saved(&key, state);
        Ok(())
    }
    /// Save what a request of a peer changed since `before`. An idle peer asks
    /// every second and moves only the times and the scanned position, so those
    /// alone are stored once in a while. After a restart the channel scans the
    /// same empty range again. `before` can have what the client confirmed, and
    /// then this waits too.
    pub(crate) async fn save_request(
        &self,
        ch: &mut Channel,
        before: Option<&Channel>,
    ) -> Result<()> {
        let quiet = match (ch.saved_exchange_at, ch.last_exchange_at) {
            (Some(saved), Some(last)) => (0..QUIET_MS).contains(&(last - saved)),
            (saved, last) => saved == last,
        };
        if quiet
            && !ch.set_changed
            && !ch.scanned_events
            && before.is_some_and(|before| *before == ch.lasting())
        {
            self.remember(ch);
            self.tally.saved(&ch.storage_key(), ch);
            return Ok(());
        }
        self.save(ch, Commit::default()).await
    }
    pub async fn channels(&self) -> Result<Vec<Channel>> {
        let states = self.states().await?;
        self.with_visible(states).await
    }
    /// All of them, or an error if one is damaged. An erasure must know every
    /// peer that can have the document.
    pub(crate) async fn every_channel(&self) -> Result<Vec<Channel>> {
        let states = self.every_state(|_| true).await?;
        self.with_visible(states).await
    }
    async fn with_visible(&self, states: Vec<Channel>) -> Result<Vec<Channel>> {
        let mut result = vec![];
        for mut channel in states {
            if self.load_visible(&mut channel).await? {
                result.push(channel);
            } else if let (_, Some(channel)) = self.maybe(channel.role, &channel.id).await? {
                result.push(channel);
            }
        }
        Ok(result)
    }
    /// As [`SyncManager::states_where`], but a damaged one is an error. Use this
    /// where a missing channel would give a wrong answer.
    pub async fn every_state(
        &self,
        mut keep: impl FnMut(&Channel) -> bool,
    ) -> Result<Vec<Channel>> {
        let store = self.reactor.store();
        let (mut result, mut after) = (vec![], None::<String>);
        loop {
            let page = store.scan(STATE, "", after.as_deref(), 512).await?;
            let Some(last) = page.last() else {
                break;
            };
            after = Some(last.key.clone());
            for entry in page {
                let place = Damage::new(STATE, &entry.key, entry.revision);
                let channel = Channel::stored(entry).map_err(|_| StoreError::from(place))?;
                if keep(&channel) {
                    result.push(channel);
                }
            }
        }
        self.recall_polls(&mut result);
        Ok(result)
    }
    /// The channels without their `candidates`, which are a record of their own.
    /// A server keeps the channel of every client that it ever had.
    pub async fn states(&self) -> Result<Vec<Channel>> {
        self.states_where(|_| true).await
    }
    /// The states that `keep` selects. The others leave the memory page by
    /// page. Use this for a question that anybody can ask often: the records
    /// of 25,000 closed clients need 140 MB at once.
    pub async fn states_where(
        &self,
        mut keep: impl FnMut(&Channel) -> bool,
    ) -> Result<Vec<Channel>> {
        let mut result = vec![];
        let mut after = None;
        while let Some(mut page) = self.states_page(&mut after, 512).await? {
            page.retain(&mut keep);
            result.append(&mut page);
        }
        self.recall_polls(&mut result);
        Ok(result)
    }
    /// The next channels in the order of their keys, or `None` after the last.
    pub(crate) async fn states_page(
        &self,
        after: &mut Option<String>,
        limit: u32,
    ) -> Result<Option<Vec<Channel>>> {
        let store = self.reactor.store();
        let page = scan_around(store.as_ref(), STATE, "", after.as_deref(), limit).await?;
        let keys = page.entries.iter().map(|entry| &entry.key);
        let keys = keys.chain(page.damaged.iter().map(|damage| &damage.key));
        let Some(last) = keys.max() else {
            return Ok(None);
        };
        *after = Some(last.clone());
        Ok(Some(self.sound_states(page.entries, page.damaged)))
    }
    /// The states in these entries. A damaged one stops only its own peer.
    pub(crate) fn sound_states(
        &self,
        entries: Vec<Entry>,
        mut damaged: Vec<Damage>,
    ) -> Vec<Channel> {
        let mut found = Vec::with_capacity(entries.len());
        for entry in entries {
            let place = Damage::new(STATE, &entry.key, entry.revision);
            match Channel::stored(entry) {
                Ok(channel) => found.push(channel),
                Err(_) => damaged.push(place),
            }
        }
        damaged.iter().for_each(|one| self.reactor.leave_out(one));
        found
    }
    pub async fn remove(&self, role: Role, id: &str) -> Result<()> {
        let _guard = self.lock(&role.key(id)).await;
        let (revision, channel) = self.maybe(role, id).await?;
        self.remove_channel(role, id, revision, channel.as_ref())
            .await
    }
    /// The caller has the lock of the channel.
    pub(crate) async fn remove_channel(
        &self,
        role: Role,
        id: &str,
        revision: u64,
        channel: Option<&Channel>,
    ) -> Result<()> {
        let key = role.key(id);
        let mut batch = Commit::default();
        if let Some(channel) = channel {
            batch
                .delete(DRIVES, channel.drive_key())
                .put(SWEEP, removed_key(&key), json!(true));
        }
        batch
            .guard(STATE, &key, revision)
            .delete(STATE, &key)
            .delete(VISIBLE, &key)
            .delete(INBOX, &key);
        let commit = self.reactor.store().commit(batch);
        self.tally.watch(commit).await?;
        self.forget(&key);
        self.end_session(id);
        self.timers.forget(&key);
        self.crowds.forget(&key);
        self.tally.removed(&key);
        match channel {
            Some(_) => self.finish_removal(&key).await,
            None => Ok(()),
        }
    }
    /// The TypeScript create selector negotiates the reducer independently
    /// of the signature policy. An unavailable model can return a hint, but
    /// creation still requires a registered code-first version.
    pub async fn creation_protocols(
        &self,
        view: &ph_reactor::View,
        available: bool,
        parent: Option<&ph_reactor::Document>,
    ) -> Result<Value> {
        let mut base = if available { 3 } else { 2 };
        if let Some(doc) = parent {
            let earlier = |ch: &Channel| {
                ch.peer.as_ref().is_none_or(|p| {
                    !p.protocols
                        .get("base-reducer")
                        .is_some_and(|v| v.contains(&3))
                })
            };
            let id = &doc.header.id;
            let mut found = self.any_of_drive(id, earlier).await?;
            if !found {
                let mut parents = BTreeSet::new();
                for rel in view.edges(&doc.key(), true, None).await? {
                    let kind = rel.relationship_type.as_str();
                    if matches!(kind, "child" | ph_drive::CHILD) && rel.source_id != *id {
                        parents.insert(rel.source_id);
                    }
                }
                for parent in parents {
                    found = found || self.any_of_drive(&parent, earlier).await?;
                }
            }
            if found {
                base = 2;
            }
        }
        Ok(json!({"base-reducer":base}))
    }
    /// Baselines describe a peer that announced nothing. They never enable
    /// running a model against a protocol outside our own manifest.
    pub fn agreement_basis(&self) -> Value {
        json!({"local":self.manifest(),"legacy":{"protocols":{"base-reducer":[1,2],"signature":[2],"document-purge":[]},"features":{"marker-refusal":[]}},"wanted":ph_wire::protocols()})
    }
    /// What the peers of a collection can do, from its
    /// [`SyncManager::states_in`].
    pub fn agreement(&self, collection: &str, channels: &[Channel]) -> Value {
        let basis = self.agreement_basis();
        let mut members = vec![];
        let mut limits = BTreeMap::<String, Vec<String>>::new();
        for ch in channels {
            let peer = ch.peer.as_ref();
            let support = peer
                .map(|p| json!(p))
                .unwrap_or_else(|| basis["legacy"].clone());
            for (protocol, n) in basis["wanted"].as_object().unwrap() {
                if !support["protocols"][protocol]
                    .as_array()
                    .is_some_and(|v| v.contains(n))
                {
                    limits
                        .entry(protocol.clone())
                        .or_default()
                        .push(ch.name.clone())
                }
            }
            members.push(json!({"remoteName":ch.name,"announced":peer.is_some(),
                "protocols":support["protocols"],
                "features":support["features"]}));
        }
        let limited: Vec<_> = limits
            .into_iter()
            .map(|(protocol, names)| json!({"protocol":protocol,"remoteNames":names}))
            .collect();
        json!({"collectionId":collection,"local":self.manifest(),"members":members,"limitedBy":limited})
    }
}

impl Channel {
    /// The state as a scan or a lookup of the store returns it.
    pub(crate) fn stored(entry: Entry) -> Result<Self> {
        let mut channel: Self = serde_json::from_value(entry.value)?;
        channel.revision = entry.revision;
        channel.saved_exchange_at = channel.last_exchange_at;
        channel.track_letters();
        Ok(channel)
    }
    fn track_letters(&mut self) {
        self.tracked_letters = self.dead_letters.iter().map(|d| d.job_id.clone()).collect();
    }
}
