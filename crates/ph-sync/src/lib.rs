//! Recoverable bidirectional channels. Outgoing mail references immutable
//! local events. An incoming page is durably staged before invoking Reactor.
//! Acknowledgements are advanced only after durable job completion.
mod drives;
mod erasures;
mod filling;
mod follow;
mod health;
pub use health::{Health, connection};
mod inbox;
mod intake;
pub use intake::{Intake, Place, Rows};
mod local;
mod moves;
mod older_copy;
pub use local::{LocalChannel, LocalMessage};
pub use moves::{Peers, door};
mod outbox;
mod purge;
mod quarantine;
mod queue;
pub use purge::Unconfirmed;
pub use quarantine::Remedy;
mod received;
mod repair;
pub use repair::Repair;
mod requester;
mod responder;
mod retention;
pub use retention::{Round, Silence, Swept};
mod state;
mod status;
mod tally;
mod unchecked;
mod unconfirmed;
mod visible;
use anyhow::{Result, ensure};
pub use inbox::{HASH_MISMATCH, ProgressReceipt, ordered};
use ph_reactor::{Reactor, Subject};
use ph_rt::{duty::CancellationToken, time::Duration};
use ph_store::transfer::Line;
use ph_store::{Commit, StoreError};
use ph_wire::Fault;
pub use ph_wire::{Envelope, EnvelopeType, Filter, Manifest, Page, Poll, Row, Touch, Touched};
pub use requester::{Exchange, Remote, Transport};
pub use responder::LocalPeer;
pub use state::{Channel, ChannelInfo, DeadLetter, Hold, Progress, Role};
pub use status::SyncStatus;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock, Weak, atomic::AtomicBool};
pub use tally::Totals;
use tokio::sync::{Mutex, OwnedMutexGuard};

const STATE: &str = "sync.channel";
/// What all servers with this store announce, if there are several.
const GROUP: &str = "sync.manifest";
const INBOX: &str = "sync.inbox";
/// The documents of a channel, apart from its state. An exchange that finds
/// nothing new then neither reads nor writes them.
const VISIBLE: &str = "sync.visible";
/// One record for each document that a peer made here. It has the document, also
/// when it may not read it any more.
const CREATED: &str = "sync.created";

/// See [`Access::versions`]. The two parts move on their own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AccessVersion {
    /// Of the rules and of the rights to single documents.
    pub rules: u64,
    /// Of the links from a document to the ones that pass their rights on.
    pub links: u64,
}

/// Host ACLs are independent of document policy and signature verification.
/// `false` is final for a peer. An error says that nobody can decide now, so
/// the peer has to ask again.
pub trait Access: Send + Sync {
    fn read(&self, actor: &Subject, id: &str) -> Result<bool>;
    fn write(&self, actor: &Subject, id: &str, operation: &str) -> Result<bool>;
    /// Moves with each change that can affect `read`. A channel uses it to skip
    /// the checks of documents that nothing changed. Without one, every poll
    /// checks every document.
    fn version(&self) -> Option<u64> {
        None
    }
    /// The version in its parts, for an implementation that knows which
    /// documents changed.
    fn versions(&self) -> Option<AccessVersion> {
        let rules = self.version()?;
        Some(AccessVersion { rules, links: 0 })
    }
    /// Whether `read` can have another answer about one of these documents than
    /// at this version. True if this cannot be told.
    fn changed(&self, since: AccessVersion, _has: &dyn Fn(&str) -> bool) -> bool {
        self.versions() != Some(since)
    }
    fn can_link(&self, actor: &Subject, id: &str, inherits: bool) -> Result<bool> {
        if inherits {
            self.write(actor, id, "ADD_RELATIONSHIP")
        } else {
            self.read(actor, id)
        }
    }
    fn allow_operation(
        &self,
        actor: &Subject,
        key: &ph_wire::DocumentKey,
        action: &ph_wire::Action,
    ) -> Result<bool> {
        let target = action.write_key(key);
        if !self.write(actor, &key.document_id, &action.kind)?
            || target != *key && !self.write(actor, &target.document_id, &action.kind)?
        {
            return Ok(false);
        }
        match action.link_target() {
            Some((id, inherits)) => self.can_link(actor, id, inherits),
            None => Ok(true),
        }
    }
}
/// A damaged record above a document, so nothing goes on before its repair. The
/// peer gets the same answer as for an outage, and keeps what it has.
#[derive(Debug)]
pub(crate) struct Unrepaired(String);
impl std::fmt::Display for Unrepaired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Unrepaired {}
impl Unrepaired {
    fn error(what: impl ToString) -> anyhow::Error {
        let busy = Fault::SERVER_BUSY.because(
            "This drive waits for the repair of a damaged record. The operator can find it with `ph-rs doctor`. Try again later.",
        );
        anyhow::Error::new(Self(what.to_string())).context(busy)
    }
}
/// Only a repair in the store helps, and no other request.
fn is_damage(error: &anyhow::Error) -> bool {
    error.is::<Unrepaired>() || ph_reactor::damage(error).is_some()
}
/// Nobody can decide now about a document.
pub(crate) fn undecided(error: anyhow::Error) -> anyhow::Error {
    if let Some(damage) = ph_reactor::damage(&error) {
        return Unrepaired::error(damage);
    }
    error.context(
        Fault::SERVER_BUSY
            .because("The server cannot decide about a document at this moment. Try again later."),
    )
}
struct Open;
impl Access for Open {
    fn version(&self) -> Option<u64> {
        Some(0)
    }
    fn read(&self, _: &Subject, _: &str) -> Result<bool> {
        Ok(true)
    }
    fn write(&self, _: &Subject, _: &str, _: &str) -> Result<bool> {
        Ok(true)
    }
}

/// The manifest of the last start. An earlier version stored no `basis`.
#[derive(serde::Serialize, serde::Deserialize)]
struct Announced {
    #[serde(flatten)]
    manifest: Manifest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    basis: Option<String>,
}

#[derive(Clone)]
pub struct SyncManager {
    reactor: Reactor,
    manifest: Arc<Manifest>,
    group: Arc<OnceLock<Manifest>>,
    access: Arc<dyn Access>,
    purge_authorities: Arc<BTreeSet<String>>,
    /// See `follow_erasures`.
    follows: bool,
    locks: Arc<Mutex<BTreeMap<String, Weak<Mutex<()>>>>>,
    known: Arc<std::sync::Mutex<visible::Memory>>,
    tally: Arc<tally::Tally>,
    /// The store has the complete list of the channels by their drives.
    drives: Arc<AtomicBool>,
    forget_after: std::time::Duration,
    health: Arc<std::sync::Mutex<BTreeMap<String, Health>>>,
    sessions: Arc<std::sync::Mutex<BTreeMap<String, requester::Session>>>,
    page_size: usize,
    max_buffered: usize,
    max_push: usize,
    max_answer: usize,
    max_request: Option<usize>,
    /// Present if somebody calls `apply_step`.
    waiting: Option<intake::Waiting>,
    timers: unchecked::Timers,
    max_waiting: usize,
    crowds: quarantine::Crowds,
    /// The documents with an operation that nobody can read, by its position.
    unreadable: Arc<std::sync::Mutex<BTreeMap<u64, String>>>,
}
/// A 50 MiB request, the default limit of a server, holds fewer operations.
pub const MAX_PUSH_OPERATIONS: usize = 100_000;
/// The operations of one page as JSON. A larger operation has a page of its
/// own.
const PAGE_BYTES: usize = 4 * 1024 * 1024;

/// The operations that fit into a message of this size, with an eighth left for
/// what is around them.
fn page_within(message: usize) -> usize {
    (message - message / 8).min(PAGE_BYTES)
}

/// What a pass over the channels did.
#[derive(Debug, Default)]
pub struct Recovered {
    /// The resumed pages and documents.
    pub count: usize,
    /// A channel stopped at a failure that can go away.
    pub busy: bool,
}

impl SyncManager {
    pub fn new(reactor: Reactor) -> Self {
        // A later start announces a later manifest, as in TypeScript. So peers
        // hear when a feature is gone or another server took over the address.
        // A server keeps the one of its last start instead, see `join`.
        let started = ph_wire::parse_millis(&ph_wire::timestamp()).unwrap_or(1);
        let manifest = Manifest::new(started, Some(reactor.identity().did().into()));
        Self {
            reactor,
            manifest: Arc::new(manifest),
            group: Arc::default(),
            access: Arc::new(Open),
            purge_authorities: Arc::default(),
            follows: false,
            locks: Arc::default(),
            known: Arc::default(),
            tally: Arc::default(),
            drives: Arc::default(),
            forget_after: std::time::Duration::from_secs(600),
            health: Arc::default(),
            sessions: Arc::default(),
            page_size: 128,
            // The rest stays in the log.
            max_buffered: 1024,
            max_push: MAX_PUSH_OPERATIONS,
            max_answer: PAGE_BYTES,
            max_request: None,
            waiting: None,
            timers: Default::default(),
            max_waiting: quarantine::MAX_WAITING,
            crowds: Default::default(),
            unreadable: Default::default(),
        }
    }
    /// The most operations that one received page can hold.
    pub fn with_max_push(mut self, operations: usize) -> Self {
        self.max_push = operations;
        self
    }
    /// How many documents of one client can wait here for a repair.
    pub fn with_max_waiting(mut self, documents: usize) -> Self {
        self.max_waiting = documents;
        self
    }
    /// The largest request that reaches this server. If an ordinary push would
    /// not fit, a peer hears of it and sends smaller ones.
    pub fn with_request_limit(mut self, bytes: usize) -> Self {
        self.max_request = (page_within(bytes) < PAGE_BYTES).then_some(bytes);
        self
    }
    /// The largest answer to a poll. Only one operation alone can exceed it.
    pub fn with_answer_limit(mut self, bytes: usize) -> Self {
        self.max_answer = page_within(bytes);
        self
    }
    /// How long this process remembers the documents of a channel after its
    /// last exchange. An exchange after that finds them again.
    pub fn with_channel_cache(mut self, time: std::time::Duration) -> Self {
        self.forget_after = time;
        self
    }
    pub fn with_page_size(mut self, size: usize) -> Self {
        self.page_size = size.clamp(1, 1024);
        self
    }
    pub fn with_access(mut self, access: Arc<dyn Access>) -> Self {
        self.access = access;
        self.known = Arc::default();
        self
    }
    pub fn with_manifest(mut self, manifest: Manifest) -> Result<Self> {
        manifest.check()?;
        ensure!(
            !manifest.supports("document-purge", 1)
                || self.follows
                || !self.purge_authorities.is_empty(),
            "configure trusted purge authorities first"
        );
        self.manifest = Arc::new(manifest);
        Ok(self)
    }
    pub fn manifest(&self) -> &Manifest {
        self.group.get().unwrap_or(&self.manifest)
    }
    /// Announce the same manifest as the last start, and as the other servers
    /// with this store. A client negotiates again at each difference, and a
    /// server that sleeps between requests starts many times a day.
    ///
    /// A new version, model or setting that decides what this server takes gets
    /// a higher sequence, so that peers offer again what it refused. Servers
    /// that share a store do this only if the manifest itself differs. During an
    /// upgrade two versions run at once, and peers would hear of a change with
    /// each request that reaches the other one.
    pub async fn join(&self) -> Result<()> {
        let store = self.reactor.store();
        let shared = store.shared().is_some();
        let basis = self.manifest_basis()?;
        loop {
            // The sequence is the time of the start, so a lost one is no
            // problem. The peers only negotiate again.
            let (revision, known) = match store.get(GROUP, GROUP).await {
                Err(StoreError::Damaged(damage)) => {
                    tracing::warn!("{damage}, so the peers get a new one");
                    (damage.revision, None)
                }
                record => record.map(|record| (record.revision, record.value))?,
            };
            // One of another form is lost too.
            let known = known.and_then(|known| serde_json::from_value::<Announced>(known).ok());
            let own = &*self.manifest;
            let mut next = own.clone();
            if let Some(known) = known {
                next.sequence = known.manifest.sequence;
                next.refresh();
                if next == known.manifest && (shared || known.basis.as_ref() == Some(&basis)) {
                    let _ = self.group.set(next);
                    return Ok(());
                }
                next.sequence = own.sequence.max(known.manifest.sequence + 1);
                next.refresh();
            }
            let announced = Announced {
                manifest: next,
                basis: Some(basis.clone()),
            };
            let mut batch = Commit::default();
            batch
                .guard(GROUP, GROUP, revision)
                .put(GROUP, GROUP, serde_json::json!(announced));
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => {}
                stored => {
                    stored?;
                    let _ = self.group.set(announced.manifest);
                    return Ok(());
                }
            }
        }
    }
    /// Everything apart from the manifest that decides which operations this
    /// server takes.
    fn manifest_basis(&self) -> Result<String> {
        let models = self.reactor.registry();
        let models = models
            .iter()
            .map(|model| ph_wire::digest(&serde_json::json!([model.version(), model.definition()])))
            .collect::<Result<Vec<_>>>()?;
        ph_wire::digest(&serde_json::json!({
            "version": env!("CARGO_PKG_VERSION"),
            "replay": self.reactor.config().replay.fingerprint(),
            "maxRequestBytes": self.max_request,
            "purgeAuthorities": &*self.purge_authorities,
            "models": models,
        }))
    }
    /// Change the lines of a copy for the store that it is restored into. Peers
    /// can know a later manifest than an older copy has, so its next start
    /// announces a new one. They can also have confirmed or sent operations
    /// that the copy does not have, see [`SyncManager::sync_after_restore`].
    pub fn prepare_restore(lines: &mut Vec<Line>) -> ph_store::Result<()> {
        lines.retain(|line| !matches!(line, Line::Record(record) if record.namespace == GROUP));
        for line in lines {
            if let Line::Record(record) = line
                && record.namespace == STATE
                && let Some(value) = &mut record.value
            {
                let broken = |e: serde_json::Error| StoreError::Invalid(e.to_string());
                let mut channel: serde_json::Value =
                    serde_json::from_str(value.get()).map_err(broken)?;
                if channel["role"] == serde_json::json!(Role::Request) {
                    channel["restored"] = true.into();
                    *value = serde_json::value::to_raw_value(&channel).map_err(broken)?;
                }
            }
        }
        Ok(())
    }
    /// Whether another server with this store was faster, so that a request
    /// begins again with what that one stored. A TypeScript client gives up
    /// the operations of a request with an error.
    async fn raced(&self, error: &anyhow::Error, tries: &mut u32) -> bool {
        if self.is_new_damage(error) {
            return true;
        }
        // A commit can change who may use a document, also without other servers.
        let changing = Fault::SERVER_BUSY.caused(error)
            && error.downcast_ref().is_some_and(StoreError::is_conflict);
        if !(changing || self.lost_race(error)) || *tries >= 32 {
            return false;
        }
        *tries += 1;
        ph_rt::time::sleep(std::time::Duration::from_millis(u64::from(*tries) * 5)).await;
        true
    }
    fn lost_race(&self, error: &anyhow::Error) -> bool {
        let error = error.downcast_ref::<StoreError>();
        error.is_some_and(StoreError::is_conflict) && self.reactor.store().shared().is_some()
    }
    pub fn reactor(&self) -> &Reactor {
        &self.reactor
    }
    async fn lock(&self, key: &str) -> OwnedMutexGuard<()> {
        let mutex = {
            let mut locks = self.locks.lock().await;
            locks.retain(|_, v| v.strong_count() > 0);
            match locks.get(key).and_then(Weak::upgrade) {
                Some(m) => m,
                None => {
                    let m = Arc::new(Mutex::new(()));
                    locks.insert(key.into(), Arc::downgrade(&m));
                    m
                }
            }
        };
        mutex.lock_owned().await
    }
    pub async fn recover(&self) -> Result<usize> {
        self.recover_reactor().await?;
        self.recover_channels().await
    }
    /// The part of [`Self::recover`] that ends before anybody reads or writes a
    /// document. An app is ready after it and does the rest in the background.
    pub async fn recover_reactor(&self) -> Result<()> {
        self.reactor.recover().await?;
        if self.follows {
            // An app has no background work that ends an interrupted erasure.
            self.reactor.finish_purges().await?;
        }
        Ok(())
    }
    /// Resume durable inboxes after the embedding host has recovered its
    /// Reactor and installed the current authorization state. Then retry each
    /// document that waits, because its access or model can be back. One whose
    /// model is still missing waits for the next start without a write. A failure
    /// concerns one document, or one channel when its page cannot be read.
    /// Returns the number of resumed pages and documents. A channel where nothing
    /// waits costs no write, because most belong to clients that are gone.
    pub async fn recover_channels(&self) -> Result<usize> {
        Ok(self.recover_channels_until(|| false).await?.count)
    }
    /// The same, but no other document begins after `stopped` is true.
    pub async fn recover_channels_until(
        &self,
        stopped: impl Fn() -> bool + Sync,
    ) -> Result<Recovered> {
        let (mut all, mut after) = (Recovered::default(), None);
        while !stopped() {
            match self.recover_page(&mut after, 512, &stopped).await? {
                Some(page) => {
                    all.count += page.count;
                    all.busy |= page.busy;
                }
                None => break,
            }
        }
        Ok(all)
    }
    /// The same for an app, whose window or page is open meanwhile. After a
    /// failure that can go away it begins again, with pauses that grow, because
    /// nothing else tries these documents before the next start.
    pub async fn resume_channels(&self, stop: &CancellationToken) -> Result<()> {
        let mut failures = 0;
        while !stop.is_cancelled() {
            match self.recover_channels_until(|| stop.is_cancelled()).await {
                Ok(Recovered { busy: false, .. }) => break,
                Ok(Recovered { count: 0, .. }) => {}
                Ok(_) => failures = 0,
                Err(error) if quarantine::temporary(&error) => {
                    tracing::warn!("received operations wait for the next attempt: {error:#}");
                }
                Err(error) => return Err(error),
            }
            let pause = Duration::from_secs(1 << failures.min(8));
            failures += 1;
            let _ = stop.run_until_cancelled(ph_rt::time::sleep(pause)).await;
        }
        Ok(())
    }
    /// The same for the next `limit` channels, or `None` after the last one.
    /// Until then a channel goes on with its page at its next use, but not with
    /// the documents that wait.
    pub async fn recover_channels_page(
        &self,
        after: &mut Option<String>,
        limit: u32,
    ) -> Result<Option<usize>> {
        let page = self.recover_page(after, limit, &|| false).await?;
        Ok(page.map(|page| page.count))
    }
    async fn recover_page(
        &self,
        after: &mut Option<String>,
        limit: u32,
        stopped: &(dyn Fn() -> bool + Sync),
    ) -> Result<Option<Recovered>> {
        let mut next = after.clone();
        if next.is_none() {
            self.drives_are_complete(false);
            self.forget_staging().await?;
            self.finish_removals().await?;
        }
        let Some(channels) = self.states_page(&mut next, limit).await? else {
            self.drives_are_complete(true);
            return Ok(None);
        };
        self.list_drives(&channels).await?;
        let channels: Vec<_> = channels
            .iter()
            .map(|ch| (ch.storage_key(), ch.role, ch.id.clone(), ch.waits()))
            .collect();
        let keys: Vec<_> = channels.iter().map(|(key, ..)| key.as_str()).collect();
        // An earlier version stored a page as a whole.
        let pages = self.reactor.store().lookup(INBOX, &keys).await?;
        let pages: BTreeSet<_> = pages.into_iter().map(|page| page.key).collect();
        let waiting = channels
            .iter()
            .filter(|(key, .., waits)| *waits || pages.contains(key));
        let waiting = waiting.map(|(key, role, id, _)| (key, *role, id));
        let mut all = Recovered::default();
        for (key, role, id) in waiting {
            self.recover_channel(key, role, id, &mut all, stopped)
                .await?;
        }
        *after = next;
        Ok(Some(all))
    }
    /// The lock is free between small groups of documents. So neither an
    /// exchange nor the removal of the channel waits for all of them.
    async fn recover_channel(
        &self,
        key: &str,
        role: Role,
        id: &str,
        all: &mut Recovered,
        stopped: &(dyn Fn() -> bool + Sync),
    ) -> Result<()> {
        let (mut last, mut tries) = (None, 0);
        while !stopped() {
            let guard = self.lock(key).await;
            // Somebody can have removed it since the list was read.
            let Some(mut state) = self.maybe(role, id).await?.1 else {
                break;
            };
            self.timers.note(&state);
            let before = last.clone();
            let group = async {
                if last.is_none() {
                    all.count += usize::from(self.settle(&mut state, false).await?);
                }
                let (applied, more) = self.retry_at_start(&mut state, &mut last, stopped).await?;
                all.count += applied;
                // The retry can have made room for a stored page.
                if !more && self.crowds.has(key) && !stopped() {
                    self.crowds.forget(key);
                    all.count += usize::from(self.settle(&mut state, false).await?);
                }
                Ok(more)
            };
            match group.await {
                Ok(true) => {}
                Ok(false) => break,
                // Another server works at this channel. The store has nothing of
                // the last group.
                Err(error) if self.lost_race(&error) => {
                    drop(guard);
                    if !self.raced(&error, &mut tries).await {
                        break;
                    }
                    last = before;
                }
                Err(error) if ph_reactor::is_outage(&error) => return Err(error),
                Err(error) => {
                    all.busy |= quarantine::temporary(&error);
                    tracing::error!(
                        channel = %state.name,
                        id = %state.id,
                        role = ?state.role,
                        "the channel waits, because its stored operations cannot be applied: {}",
                        ph_wire::reason(&error)
                    );
                    break;
                }
            }
        }
        Ok(())
    }
}
