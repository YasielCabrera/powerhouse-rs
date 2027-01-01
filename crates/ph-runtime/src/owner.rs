//! The writer fence is applied at the store boundary so it covers all
//! Reactor, channel and processor transactions, including recovery work.
//!
//! The database checks the lease inside each commit. This side only decides
//! when to renew it, when to stop asking for commits, and whether the store is
//! still the same after an outage.
use crate::{
    Role,
    fleet::{self, Claim},
    lock::{Lock, Taken},
    records::Records,
    writer::Writer,
};
use anyhow::{Context, bail, ensure};
use async_trait::async_trait;
use ph_sdk::CancellationToken;
use ph_store::{
    AtOnce, Commit, Deleted, Entry, Event, Export, Import, Keys, Lease, Moved, Receipt, Record,
    Result, Scan, Share, Store, StoreError, Stream, TextVisitor, Visitor,
};
use std::{
    io::ErrorKind,
    path::PathBuf,
    sync::{
        Arc, Mutex, PoisonError, RwLock as State,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{Notify, RwLock, watch},
    task::JoinHandle,
    time::{Instant, sleep, timeout, timeout_at},
};

pub(crate) const NAME: &str = "runtime/writer";
/// The pause between two attempts to get a lease.
const RETRY: Duration = Duration::from_millis(500);
/// How long a process without a lease reads after it asked the store and found
/// that nobody else has it, see [`GuardedStore::alone`].
const ALONE: Duration = Duration::from_millis(1500);
/// Who takes the lease while another process has the lock waits for this time
/// before its first write. It is longer than [`ALONE`].
const HANDOVER: Duration = Duration::from_secs(2);
/// A record that nobody used for this time leaves the memory.
const UNUSED: Duration = Duration::from_secs(30);

/// Another process writes to the store. That is usually a running server.
#[derive(thiserror::Error, Debug)]
#[error("{0}")]
pub struct StoreInUse(pub(crate) String);

fn lost() -> StoreError {
    StoreError::LeaseLost(NAME.into())
}

/// Who has the lease. Another process shows this to its operator.
fn label() -> String {
    let named = |name| std::env::var(name).ok();
    let host = named("HOSTNAME")
        .or_else(|| named("COMPUTERNAME"))
        .or_else(|| std::fs::read_to_string("/proc/sys/kernel/hostname").ok())
        .map(|host| host.trim().chars().take(255).collect::<String>())
        .filter(|host| !host.is_empty());
    let on = host.map(|host| format!(" on {host}")).unwrap_or_default();
    let id = uuid::Uuid::new_v4();
    format!("Process {}{on} ({id})", std::process::id())
}

/// Where a store is.
pub(crate) struct Place {
    /// In the words of an operator.
    pub name: String,
    /// The file that its writer locks, if the store has such a file.
    pub lock: Option<PathBuf>,
}

/// The lock of a store. Without one, a start after a crash waits for the lease.
struct Door {
    file: Option<PathBuf>,
    lock: Option<Lock>,
    /// Another process has the lock, or can have it.
    busy: bool,
}
impl Door {
    /// Try to get the lock, if this process does not have it.
    fn knock(&mut self) {
        let Some(file) = self.file.as_ref().filter(|_| self.lock.is_none()) else {
            return;
        };
        let taken = Lock::take(file);
        self.busy = matches!(taken, Ok(Taken::Busy) | Err(_));
        match taken {
            Ok(Taken::Mine(lock)) => self.lock = Some(lock),
            Ok(Taken::Busy | Taken::Unknown) => {}
            Err(error) => {
                let file = file.display();
                match error.kind() {
                    ErrorKind::PermissionDenied => tracing::warn!(
                        "cannot open {file}: {error}. So the next start after a crash waits for the lease of this process. Give the file to the user of this process, or delete it while no process uses the store"
                    ),
                    _ => tracing::debug!("cannot lock {file}: {error}"),
                }
                self.file = None;
            }
        }
    }
    /// Give the lease of the last writer back, if the lock proves its end.
    async fn end_last(&self, store: &dyn Store, name: &str) -> Result<()> {
        let Some(gone) = self.lock.as_ref().and_then(Lock::last) else {
            return Ok(());
        };
        // Another writer can have followed it without the lock.
        let lease = store.lease(NAME).await?;
        let Some(lease) = lease.filter(|lease| lease.owner == gone) else {
            return Ok(());
        };
        tracing::info!("{gone} ended without giving {name} back, so this process takes it over");
        match store.release_lease(&lease).await {
            // It ended just now.
            Err(StoreError::LeaseLost(_)) => Ok(()),
            released => released,
        }
    }
}

/// Who else can write to the store at the same time.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Sharing {
    /// Nobody. The lease of the process is the one of the writer.
    One,
    /// Other instances. Each has a lease of its own, see [`fleet`], and this
    /// one has this role.
    Many(Role),
}

/// An uninterrupted time as the writer. An outage ends it, and the next one
/// does not wait for commits that this one left behind.
pub(crate) struct Term {
    /// The name of the lease.
    pub name: String,
    /// Commits share this lock. A renewal takes it alone, because it replaces
    /// the fence that a commit carries.
    lease: RwLock<Lease>,
    until: Mutex<End>,
    over: CancellationToken,
    /// Another writer can follow this term, so its records end with it.
    records: Option<Records>,
}
/// The end of a lease. The first clock stands still while a computer sleeps,
/// and an operator can change the second one.
#[derive(Clone, Copy)]
struct End(Instant, SystemTime);
impl End {
    /// A little before the end in the database. That one has whole
    /// milliseconds, and its clock can run faster than the ones here.
    fn after(ttl: Duration) -> Self {
        let time = ttl - ttl / 100 - Duration::from_millis(1);
        Self(Instant::now() + time, SystemTime::now() + time)
    }
    fn passed(self) -> bool {
        Instant::now() >= self.0 || SystemTime::now() >= self.1
    }
}
impl Term {
    fn new(lease: Lease, until: End, records: usize) -> Arc<Self> {
        Arc::new(Self {
            name: lease.name.clone(),
            lease: RwLock::new(lease),
            until: Mutex::new(until),
            over: CancellationToken::new(),
            records: Records::new(records),
        })
    }
    fn end(&self) -> End {
        *self.until.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Never later than the end that the database knows.
    fn until(&self) -> Instant {
        self.end().0
    }
    fn extend(&self, until: End) {
        *self.until.lock().unwrap_or_else(PoisonError::into_inner) = until;
    }
    pub fn valid(&self) -> bool {
        // An instance can come back under a new name at any time. So it may end
        // early, when only the time of the day says that it slept.
        let passed = match self.name == NAME {
            true => Instant::now() >= self.until(),
            false => self.end().passed(),
        };
        !self.over.is_cancelled() && !passed
    }
    /// The records in memory, while nobody else can change those in the store.
    fn records(&self) -> Option<&Records> {
        let records = self.records.as_ref()?;
        (!self.over.is_cancelled() && !self.end().passed()).then_some(records)
    }
}

pub(crate) struct GuardedStore {
    pub backend: Arc<dyn Store>,
    sharing: Sharing,
    /// How many terms there were.
    terms: AtomicU64,
    term: State<Option<Arc<Term>>>,
    /// A commit found that the lease is not valid.
    refused: Notify,
    /// Why the last renewal failed. None after one that succeeded.
    failed: Mutex<Option<String>>,
    /// The end of the reads without a lease. The last attempt to renew found the
    /// lease of this process in the store, and only the disk had no room.
    no_room: Mutex<Option<End>>,
    /// A commit failed, and it can still have reached the store.
    uncertain: AtomicBool,
    /// A commit got no answer since the last renewal. What this process has in
    /// memory can then be older than the store.
    unanswered: AtomicBool,
    /// The bytes of memory for the records of one term.
    records: usize,
    /// Set in a store that moved, see [`Store::moved_to`]. Another instance can
    /// close it, and the next commit of this one then finds out.
    moved: Mutex<Option<Arc<str>>>,
    /// It stays as long as something in this process can use the store.
    lock: Mutex<Option<Lock>>,
}
impl GuardedStore {
    fn moves(&self, to: Option<Arc<str>>) {
        *self.moved.lock().unwrap_or_else(PoisonError::into_inner) = to;
    }
    /// Remember why a renewal failed, or that it succeeded.
    /// `alone` counts from before the attempt.
    fn renewed(&self, alone: End, failed: Option<&StoreError>) {
        let full = |error: &&StoreError| matches!(error, StoreError::Unwritten(_));
        let full = failed.filter(full).is_some_and(StoreError::is_full);
        self.note_room(full.then_some(alone));
        if failed.is_none() {
            self.unanswered.store(false, Relaxed);
        }
        let failed = failed.map(ToString::to_string);
        *self.failed.lock().unwrap_or_else(PoisonError::into_inner) = failed;
    }
    /// No answer says less than an error before it.
    fn note_room(&self, full: Option<End>) {
        *self.no_room.lock().unwrap_or_else(PoisonError::into_inner) = full;
    }
    fn no_answer(&self) {
        self.note_room(None);
        let mut failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
        failed.get_or_insert_with(|| "no answer".into());
    }
    /// The error of a commit without a lease, with the reason if it is known.
    fn lost(&self) -> StoreError {
        let failed = self.failed.lock().unwrap_or_else(PoisonError::into_inner);
        match &*failed {
            Some(reason) => {
                StoreError::LeaseLost(format!("{NAME}. It could not be renewed: {reason}"))
            }
            None => lost(),
        }
    }
    pub fn term(&self) -> Option<Arc<Term>> {
        let term = self.term.read().unwrap_or_else(PoisonError::into_inner);
        term.clone()
    }
    /// Whether this process still knows that nobody else writes, although it has
    /// no lease. A moment ago the store had no other one, and only the disk had
    /// no room. Another process of this computer sees the lock, so it waits for
    /// [`HANDOVER`] before it writes. Several servers with one store have no lock.
    fn alone(&self) -> bool {
        let full = *self.no_room.lock().unwrap_or_else(PoisonError::into_inner);
        let lock = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.sharing == Sharing::One
            && lock.is_some()
            && full.is_some_and(|end| !end.passed())
            && !self.unanswered.load(Relaxed)
            && self.term().is_some()
    }
    /// The kind of the lease, for the log.
    fn lease(&self) -> &'static str {
        match self.sharing {
            Sharing::One => "writer",
            Sharing::Many(_) => "instance",
        }
    }
    async fn release(&self, lease: &Lease) -> Result<()> {
        // The next writer tries the lock before the lease.
        let lock = &self.lock;
        let lock = lock.lock().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(Err(error)) = lock.map(Lock::give_back) {
            tracing::debug!("could not give the lock of the store back: {error}");
        }
        match self.sharing {
            Sharing::One => self.backend.release_lease(lease).await,
            Sharing::Many(_) => fleet::leave(self.backend.as_ref(), lease).await,
        }
    }
    /// Wait until this process can write, at most for `limit`. A server that
    /// slept longer than its lease needs a moment for a new one.
    pub async fn back(&self, limit: Duration) -> bool {
        if self.writable() {
            return true;
        }
        self.refused.notify_one();
        let end = Instant::now() + limit;
        while Instant::now() < end {
            sleep(Duration::from_millis(5)).await;
            if self.writable() {
                return true;
            }
        }
        false
    }
    fn replace(&self, next: Option<Arc<Term>>) -> Option<Arc<Term>> {
        let mut term = self.term.write().unwrap_or_else(PoisonError::into_inner);
        self.terms.fetch_add(1, Relaxed);
        std::mem::replace(&mut *term, next)
    }
}

/// How long a start waits for another process, and what it does meanwhile.
#[derive(Default)]
pub(crate) struct Wait {
    pub time: Duration,
    pub started: Option<Box<dyn FnOnce() + Send>>,
}

/// Renews the lease, and takes it again after an outage.
struct Keeper {
    store: Arc<GuardedStore>,
    name: String,
    owner: String,
    /// The last revision of the writer lease that the database confirmed.
    fence: u64,
    ttl: Duration,
    cancel: CancellationToken,
    regained: watch::Sender<u64>,
    state: watch::Sender<Writer>,
}
/// A lease of this process, and the revision of the writer lease.
pub(crate) struct Held {
    pub lease: Lease,
    pub fence: u64,
}
impl From<Lease> for Held {
    fn from(lease: Lease) -> Self {
        let fence = lease.fence;
        Self { lease, fence }
    }
}
enum Renewal {
    Kept {
        /// The store did not answer for a moment, so other work can have failed.
        retried: bool,
    },
    /// The lease ended, and nobody knows yet who has the next one.
    Ended,
    Taken,
}
impl Keeper {
    fn ttl_ms(&self) -> u64 {
        self.ttl.as_millis() as u64
    }
    /// The next lease, or None if this process may not write to the store any
    /// more. A request that timed out can still have renewed the lease.
    async fn retake(&self) -> Result<Option<Held>> {
        let backend = &self.store.backend;
        let Some(found) = backend.lease(NAME).await? else {
            return Ok(None);
        };
        // A lower fence is an older copy of the store, without later writes.
        if found.owner != self.owner || found.fence < self.fence {
            return Ok(None);
        }
        // Both fail if another process had the lease since the first request.
        // The next attempt then finds its trace. So a record with this owner
        // always continues the lease of this process.
        match backend.renew_lease(&found, self.ttl_ms()).await {
            Err(StoreError::LeaseLost(_)) => backend.resume_lease(&found, self.ttl_ms()).await,
            renewed => renewed,
        }
        .map(|lease| Some(lease.into()))
    }
    /// Another instance took over the work of this one when its lease ended.
    /// So this one comes back under a new name.
    async fn rejoin(&self, role: Role) -> Result<Option<Held>> {
        let backend = self.store.backend.as_ref();
        let held = fleet::join(backend, &self.owner, self.ttl_ms(), role).await?;
        // The revision never goes back, except in an older copy of the store.
        Ok(Some(held).filter(|held| held.fence > self.fence))
    }
    fn report_taken(&self) {
        tracing::error!(
            "this process stops writing to {}, because another process could have written to it after the writer lease ended",
            self.name
        );
    }
    /// Commits wait during a renewal, and at most until the lease ends. A stop
    /// request must not interrupt a renewal, because the release needs its
    /// result.
    async fn renew(&mut self, term: &Term) -> Renewal {
        let until = term.until();
        let many = self.store.sharing != Sharing::One;
        if many && !term.valid() {
            return Renewal::Ended;
        }
        let mut held = None;
        let mut first = true;
        let mut answered = true;
        loop {
            // Commits wait for it, because a renewal can change the fence.
            let mut lease = match held.take() {
                Some(lease) => lease,
                None => match timeout_at(until, term.lease.write()).await {
                    Ok(lease) => lease,
                    Err(_) => return Renewal::Ended,
                },
            };
            let (asked, end) = (Instant::now(), End::after(self.ttl));
            let alone = End::after(ALONE);
            let limit = until.min(asked + self.ttl / 2);
            let attempt = async {
                let backend = self.store.backend.as_ref();
                match self.store.sharing {
                    Sharing::Many(_) => {
                        fleet::renew(backend, &lease, self.ttl_ms()).await.map(Some)
                    }
                    Sharing::One if first => {
                        let renewed = backend.renew_lease(&lease, self.ttl_ms()).await;
                        renewed.map(|lease| Some(lease.into()))
                    }
                    Sharing::One => self.retake().await,
                }
            };
            match timeout_at(limit, attempt).await {
                Ok(Ok(Some(next))) => {
                    self.fence = next.fence;
                    *lease = next.lease;
                    term.extend(end);
                    self.store.renewed(alone, None);
                    return Renewal::Kept { retried: !first };
                }
                Ok(Ok(None)) => return Renewal::Taken,
                // The others count this instance as dead, so it needs a new name.
                Ok(Err(StoreError::LeaseLost(_))) if many => return Renewal::Ended,
                Ok(Err(error)) => {
                    tracing::debug!("the writer lease was not renewed: {error}");
                    self.store.renewed(alone, Some(&error));
                    // If the store certainly has the lease from before, a commit
                    // can use it, or gets the same error at once.
                    answered &= matches!(error, StoreError::Unwritten(_));
                    held = (!answered).then_some(lease);
                }
                Err(_) => {
                    tracing::debug!("the renewal of the writer lease got no answer");
                    self.store.no_answer();
                    answered = false;
                    held = Some(lease);
                }
            }
            if !std::mem::take(&mut first) {
                sleep(RETRY).await;
            }
            if Instant::now() >= until || self.cancel.is_cancelled() {
                return Renewal::Ended;
            }
        }
    }
    /// Ask until the store answers.
    async fn recover(&mut self) -> Writer {
        let mut warned = Instant::now();
        loop {
            let (asked, end) = (Instant::now(), End::after(self.ttl));
            let alone = End::after(ALONE);
            let attempt = async {
                match self.store.sharing {
                    Sharing::One => self.retake().await,
                    Sharing::Many(role) => self.rejoin(role).await,
                }
            };
            let reason = match timeout_at(asked + self.ttl / 2, attempt).await {
                Ok(Ok(Some(next))) => {
                    self.fence = next.fence;
                    let term = Term::new(next.lease, end, self.store.records);
                    self.store.renewed(alone, None);
                    // The database refuses what the earlier term still sends.
                    if let Some(before) = self.store.replace(Some(term)) {
                        before.over.cancel();
                    }
                    return Writer::Ready;
                }
                Ok(Ok(None)) => {
                    self.report_taken();
                    return Writer::Taken;
                }
                // Another version changed the store. Waiting does not help.
                Ok(Err(
                    error @ (StoreError::Schema(_) | StoreError::Newer(_) | StoreError::Invalid(_)),
                )) => {
                    tracing::error!("this process cannot use {} any more: {error}", self.name);
                    return Writer::Broken;
                }
                Ok(Err(error)) => {
                    self.store.renewed(alone, Some(&error));
                    error.to_string()
                }
                Err(_) => {
                    self.store.no_answer();
                    "no answer".into()
                }
            };
            if !self.store.backend.healthy().await {
                tracing::error!("{} must be opened again: {reason}", self.name);
                return Writer::Broken;
            }
            if warned.elapsed() > Duration::from_secs(60) {
                warned = Instant::now();
                tracing::warn!("{} is still not available: {reason}", self.name);
            }
            sleep(RETRY).await;
        }
    }
    /// Another instance can close the store, or take the move back. True if this
    /// one has to go on with the work that waited.
    async fn reopened(&self) -> bool {
        let before = self.store.moved_to();
        if before.is_none() && self.store.shared().is_none() {
            return false;
        }
        let mark = timeout(self.ttl / 3, Moved::read(self.store.backend.as_ref())).await;
        let Ok(Ok(mark)) = mark else {
            return false;
        };
        let open = before.is_some() && mark.is_none();
        self.store.moves(mark.map(|mark| mark.to.into()));
        open
    }
    /// Give the lease back while the process still works, and write nothing more.
    async fn leave(&self) {
        if let Some(term) = self.store.replace(None) {
            term.over.cancel();
            let lease = term.lease.write().await;
            if let Err(error) = self.store.release(&lease).await {
                tracing::debug!("the lease of {} stays until its end: {error}", self.name);
            }
        }
        self.cancel.cancel();
    }
    async fn run(mut self, last: impl Future<Output = ()>) {
        let mut last = std::pin::pin!(last);
        // The platform stops such a server between two requests, so the end of
        // its lease is no news for the operator.
        let freezes = self.store.sharing == Sharing::Many(Role::Requests);
        let mut outages = 0;
        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => return,
                () = last.as_mut() => return self.leave().await,
                _ = sleep(self.ttl / 3) => {}
                _ = self.store.refused.notified() => {}
            }
            let Some(term) = self.store.term() else {
                return;
            };
            let state = match self.renew(&term).await {
                Renewal::Kept { retried } => {
                    if let Some(records) = &term.records {
                        records.forget_unused(UNUSED);
                    }
                    if self.reopened().await {
                        outages += 1;
                        self.regained.send_replace(outages);
                    }
                    // A short outage can end before the next renewal.
                    let uncertain = self.store.uncertain.swap(false, Relaxed);
                    if retried || uncertain {
                        outages += 1;
                        self.regained.send_replace(outages);
                    }
                    continue;
                }
                Renewal::Taken => {
                    self.report_taken();
                    Writer::Taken
                }
                Renewal::Ended if self.cancel.is_cancelled() => return,
                Renewal::Ended => {
                    let (lease, name) = (self.store.lease(), &self.name);
                    if freezes {
                        tracing::debug!("this server slept longer than its lease of {name}");
                    } else {
                        let reason = self.store.lost();
                        tracing::error!(
                            "the {lease} lease of {name} ended without a renewal ({reason}). This process refuses writes until it has a lease again"
                        );
                    }
                    // Commits that still wait for an answer end now.
                    term.over.cancel();
                    self.state.send_replace(Writer::Waiting);
                    let cancel = self.cancel.clone();
                    match cancel.run_until_cancelled(self.recover()).await {
                        Some(state) => state,
                        None => return,
                    }
                }
            };
            self.state.send_replace(state);
            if state != Writer::Ready {
                if let Some(term) = self.store.replace(None) {
                    term.over.cancel();
                }
                self.cancel.cancel();
                return;
            }
            if !freezes {
                tracing::warn!(
                    "the {} lease of {} is back, so writes continue",
                    self.store.lease(),
                    self.name
                );
            }
            self.store.uncertain.store(false, Relaxed);
            outages += 1;
            self.regained.send_replace(outages);
        }
    }
}

pub(crate) struct Owner {
    store: Arc<GuardedStore>,
    cancel: CancellationToken,
    regained: watch::Receiver<u64>,
    state: watch::Receiver<Writer>,
    renewal: Option<JoinHandle<()>>,
}
impl Owner {
    /// `records` is the memory for the records of the store, in bytes.
    pub(crate) async fn acquire(
        backend: Arc<dyn Store>,
        place: Place,
        ttl_ms: u64,
        records: usize,
        wait: Wait,
        sharing: Sharing,
    ) -> anyhow::Result<Self> {
        let last = crate::shutdown::last_moment();
        Self::acquire_until(last, backend, place, ttl_ms, records, wait, sharing).await
    }
    /// `last` comes when the lease must go back, whatever still runs.
    async fn acquire_until(
        last: impl Future<Output = ()> + Send + 'static,
        backend: Arc<dyn Store>,
        place: Place,
        ttl_ms: u64,
        records: usize,
        mut wait: Wait,
        sharing: Sharing,
    ) -> anyhow::Result<Self> {
        ensure!(
            (1000..=3_600_000).contains(&ttl_ms),
            "lease duration must be 1 second to 1 hour"
        );
        let ttl = Duration::from_millis(ttl_ms);
        let owner = label();
        let start = Instant::now();
        let mut seen = None;
        let Place { name, lock: file } = place;
        let mut door = Door {
            file,
            lock: None,
            busy: false,
        };
        let (held, until) = loop {
            if door.lock.is_none() {
                door.knock();
                let ended = door.end_last(backend.as_ref(), &name).await;
                ended.context("could not take the store over")?;
            }
            let until = End::after(ttl);
            let attempt = match sharing {
                Sharing::Many(role) => fleet::join(backend.as_ref(), &owner, ttl_ms, role).await,
                Sharing::One => {
                    let acquired = backend.acquire_lease(NAME, &owner, ttl_ms).await;
                    acquired.map(Held::from)
                }
            };
            match attempt {
                Ok(held) => break (held, until),
                Err(StoreError::Conflict(_)) => {}
                Err(error) => return Err(error).context("could not acquire the writer lease"),
            }
            let Some(held) = backend.lease(NAME).await? else {
                continue;
            };
            let left = backend.lease_left(&held).await?;
            if left.is_zero() {
                continue;
            }
            let left = left.as_millis().div_ceil(1000);
            let waited = start.elapsed();
            if waited >= wait.time {
                let after = match waited.as_secs() {
                    0 => String::new(),
                    n => format!(" after {n} seconds"),
                };
                bail!(StoreInUse(format!(
                    "could not acquire the writer lease of {name}{after}. {} has it. The lease ends in {left} seconds if that process does not renew it",
                    held.owner
                )));
            }
            if seen.as_ref() != Some(&held.owner) {
                tracing::warn!(
                    "waiting up to {} seconds for the writer lease of {name}. {} has it. The lease ends in {left} seconds if that process does not renew it",
                    (wait.time - waited).as_secs_f32().ceil(),
                    held.owner
                );
                seen = Some(held.owner);
            }
            if let Some(started) = wait.started.take() {
                started();
            }
            sleep(RETRY.min(wait.time - waited)).await;
        };
        // The last writer can have given both back since the look at the lock.
        door.knock();
        if let Some(Err(error)) = door.lock.as_ref().map(|lock| lock.sign(&owner)) {
            tracing::debug!("could not write to the lock of {name}: {error}");
        }
        let mark = Moved::read(backend.as_ref()).await?;
        if let Some(mark) = &mark {
            tracing::warn!(
                "{name} moved to {}, so this server only reads it. `ph-rs cloud move --give-up` takes the move back",
                mark.to
            );
        }
        let store = Arc::new(GuardedStore {
            moved: Mutex::new(mark.map(|mark| mark.to.into())),
            backend,
            sharing,
            terms: AtomicU64::new(0),
            term: State::new(None),
            refused: Notify::new(),
            failed: Mutex::new(None),
            no_room: Mutex::default(),
            uncertain: AtomicBool::new(false),
            unanswered: AtomicBool::new(false),
            records,
            lock: Mutex::new(door.lock),
        });
        let cancel = CancellationToken::new();
        let (regained, receiver) = watch::channel(0);
        let (state, current) = watch::channel(Writer::Ready);
        let keeper = Keeper {
            store: store.clone(),
            name,
            owner,
            fence: held.fence,
            ttl,
            cancel: cancel.clone(),
            regained,
            state,
        };
        store.replace(Some(Term::new(held.lease, until, records)));
        let renewal = tokio::spawn(Share::first().hold(keeper.run(last)));
        if door.busy {
            sleep(HANDOVER).await;
        }
        Ok(Self {
            store,
            cancel,
            regained: receiver,
            state: current,
            renewal: Some(renewal),
        })
    }
    pub(crate) fn store(&self) -> Arc<dyn Store> {
        self.store.clone()
    }
    pub(crate) fn guarded(&self) -> Arc<GuardedStore> {
        self.store.clone()
    }
    pub(crate) fn lost(&self) -> CancellationToken {
        self.cancel.clone()
    }
    pub(crate) fn regained(&self) -> watch::Receiver<u64> {
        self.regained.clone()
    }
    pub(crate) fn state(&self) -> watch::Receiver<Writer> {
        self.state.clone()
    }
    pub(crate) async fn close(mut self) -> Result<()> {
        self.cancel.cancel();
        if let Some(renewal) = self.renewal.take() {
            let _ = renewal.await;
        }
        let term = self.store.replace(None);
        if self.store.sharing != Sharing::One {
            // Nobody waits for the lease of an instance. If it ended already,
            // the others went on, and only its record is left.
            if let Some(term) = term
                && let Ok(lease) = timeout(RELEASE, term.lease.write()).await
                && let Err(error) = self.store.release(&lease).await
            {
                tracing::debug!("the lease of this server stays until its end: {error}");
            }
            return self.store.backend.close().await;
        }
        let released = match term.filter(|term| term.valid()) {
            // A commit without an answer can hold the lock until the end.
            Some(term) => match timeout_at(term.until(), term.lease.write()).await {
                Ok(lease) => self.store.release(&lease).await,
                Err(_) => Err(self.store.lost()),
            },
            None => Err(self.store.lost()),
        };
        released.and(self.store.backend.close().await)
    }
}
/// How long the end of an instance waits for a commit without an answer.
const RELEASE: Duration = Duration::from_secs(5);
impl Drop for Owner {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(task) = self.renewal.take() {
            task.abort();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let store = self.store.clone();
                let release = handle.spawn(async move {
                    if let Some(term) = store.replace(None) {
                        let lease = term.lease.write().await;
                        let _ = store.release(&lease).await;
                    }
                });
                let mut releases = RELEASES.lock().unwrap_or_else(PoisonError::into_inner);
                releases.retain(|task| !task.is_finished());
                releases.push(release);
            }
        }
    }
}
/// The leases of owners that ended without `close`, for example because their
/// start was given up.
static RELEASES: Mutex<Vec<JoinHandle<()>>> = Mutex::new(vec![]);
/// Wait until the store has these leases back. A process that ends earlier
/// leaves them until they run out.
pub(crate) async fn released() {
    /// A store that does not answer must not delay the end of the process.
    const LIMIT: Duration = Duration::from_secs(5);
    let releases = std::mem::take(&mut *RELEASES.lock().unwrap_or_else(PoisonError::into_inner));
    let end = Instant::now() + LIMIT;
    for release in releases {
        let _ = timeout_at(end, release).await;
    }
}
#[async_trait]
impl Store for GuardedStore {
    fn writable(&self) -> bool {
        self.term().is_some_and(|term| term.valid())
    }
    fn readable(&self) -> bool {
        self.writable() || self.alone()
    }
    fn outage(&self) -> Option<StoreError> {
        (!self.writable()).then(|| self.lost())
    }
    fn moved_to(&self) -> Option<Arc<str>> {
        let moved = self.moved.lock().unwrap_or_else(PoisonError::into_inner);
        moved.clone()
    }
    fn at_once(&self) -> Option<&dyn AtOnce> {
        self.backend.at_once()
    }
    fn space(&self) -> Option<ph_store::Space> {
        self.backend.space()
    }
    /// A move changes nothing that a reader sees, and it checks its rows itself.
    fn segments(&self) -> Option<&dyn ph_store::segments::Segments> {
        self.backend.segments()
    }
    fn shared(&self) -> Option<u64> {
        (self.sharing != Sharing::One).then(|| self.terms.load(Relaxed))
    }
    async fn healthy(&self) -> bool {
        self.backend.healthy().await
    }
    async fn leases(&self, prefix: &str) -> Result<Vec<Lease>> {
        self.backend.leases(prefix).await
    }
    async fn acquire_lease(&self, name: &str, owner: &str, ttl_ms: u64) -> Result<Lease> {
        if self.sharing == Sharing::One {
            return ph_store::acquire_lease(self, name, owner, ttl_ms).await;
        }
        let term = self.term().ok_or_else(lost)?;
        crate::fleet::free(self, name).await?;
        // The others can see whether this instance still lives.
        let owner = format!("{owner}@{}", term.name);
        ph_store::acquire_lease(self, name, &owner, ttl_ms).await
    }
    fn pool_stats(&self) -> Option<ph_store::PoolStats> {
        self.backend.pool_stats()
    }
    fn observe_pool(&self, observer: std::sync::Weak<dyn ph_store::PoolObserver>) {
        self.backend.observe_pool(observer)
    }
    async fn reclaim(&self, budget_ms: u64) -> Result<ph_store::Reclaim> {
        let now = self.backend.now_ms().await?;
        let term = self.term().ok_or_else(lost)?;
        let expiry = term.lease.read().await.expires_at_ms;
        // Never schedule an exclusive statement close to the renewal deadline.
        let budget = budget_ms.min(expiry.saturating_sub(now) / 3);
        if budget < 500 {
            return Ok(ph_store::Reclaim::Busy);
        }
        self.backend.reclaim(budget).await
    }
    async fn get(&self, ns: &str, key: &str) -> Result<Record> {
        let read = self.backend.get(ns, key);
        match self.term().as_deref().and_then(Term::records) {
            Some(records) => records.get(ns, key, read).await,
            None => read.await,
        }
    }
    async fn records(
        &self,
        names: &[(&str, &str)],
        purges: &[&str],
    ) -> Result<(Vec<Record>, Vec<bool>)> {
        self.backend.records(names, purges).await
    }
    async fn expect(&self, names: &[(&str, &str)], purges: &[&str]) -> Result<()> {
        // Each read of a local store is fast enough.
        if self.backend.at_once().is_some() {
            return Ok(());
        }
        let term = self.term();
        let Some(records) = term.as_deref().and_then(Term::records) else {
            return Ok(());
        };
        let read = async |names: &[(&str, &str)], purges: &[&str]| {
            self.backend.records(names, purges).await
        };
        records.expect(names, purges, read).await
    }
    async fn lookup(&self, ns: &str, keys: &[&str]) -> Result<Vec<Entry>> {
        let term = self.term();
        let Some(records) = term.as_deref().and_then(Term::records) else {
            return self.backend.lookup(ns, keys).await;
        };
        let read = |keys: Vec<String>| async move {
            let keys: Vec<_> = keys.iter().map(String::as_str).collect();
            self.backend.lookup(ns, &keys).await
        };
        records.lookup(ns, keys, read).await
    }
    async fn lookup_text(&self, ns: &str, keys: &[&str], each: TextVisitor<'_>) -> Result<()> {
        let backend = self.backend.as_ref();
        match self.term().as_deref().and_then(Term::records) {
            Some(records) => records.lookup_text(backend, ns, keys, each).await,
            None => backend.lookup_text(ns, keys, each).await,
        }
    }
    async fn scan(
        &self,
        ns: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Entry>> {
        self.backend.scan(ns, prefix, after, limit).await
    }
    async fn scans(&self, scans: &[Scan<'_>], limit: u32) -> Result<Vec<Vec<Entry>>> {
        self.backend.scans(scans, limit).await
    }
    async fn deleted(&self, ns: &str, after: Option<&str>, limit: u32) -> Result<Deleted> {
        self.backend.deleted(ns, after, limit).await
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        self.backend.visit(ranges, each).await
    }
    async fn visit_short(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> Result<()> {
        self.backend.visit_short(ranges, each).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Result<Vec<Event>> {
        self.backend.stream(stream, from, limit).await
    }
    async fn place(&self, stream: &Stream, index: u64, id: &str) -> Result<Option<u64>> {
        self.backend.place(stream, index, id).await
    }
    async fn has_operations(&self, id: &str, branch: &str, ids: &[String]) -> Result<bool> {
        self.backend.has_operations(id, branch, ids).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.backend.document(id, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Result<Vec<Event>> {
        self.backend.feed(after, limit).await
    }
    async fn collection(
        &self,
        ids: &[&str],
        branch: &str,
        after: u64,
        through: u64,
        limit: u32,
    ) -> Result<Vec<Event>> {
        self.backend
            .collection(ids, branch, after, through, limit)
            .await
    }
    async fn events_at(&self, ordinals: &[u64]) -> Result<Vec<Event>> {
        self.backend.events_at(ordinals).await
    }
    async fn head(&self) -> Result<u64> {
        self.backend.head().await
    }
    async fn is_purged(&self, id: &str) -> Result<bool> {
        let read = self.backend.is_purged(id);
        match self.term().as_deref().and_then(Term::records) {
            Some(records) => records.is_purged(id, read).await,
            None => read.await,
        }
    }
    async fn purge_rest(&self) -> Result<bool> {
        let term = self.term().filter(|term| term.valid());
        term.ok_or_else(|| self.lost())?;
        self.backend.purge_rest().await
    }
    async fn now_ms(&self) -> Result<u64> {
        self.backend.now_ms().await
    }
    async fn begin_export(&self) -> Result<Box<dyn Export + '_>> {
        self.backend.begin_export().await
    }
    async fn begin_import(&self) -> Result<Box<dyn Import + '_>> {
        Err(StoreError::Invalid(
            "restore requires an empty, offline database".into(),
        ))
    }
    async fn commit(&self, mut batch: Commit) -> Result<Receipt> {
        let term = self.term().filter(|term| term.valid());
        let term = term.ok_or_else(|| self.lost())?;
        let moves = batch.moves()?;
        let sent = AtomicBool::new(false);
        let write = async {
            // Hold it until the store answers. A renewal replaces the fence.
            let lease = timeout_at(term.until(), term.lease.read()).await;
            let lease = lease.map_err(|_| lost())?;
            batch.fence(&lease);
            // Work of a duty counts only while this instance has the duty.
            let claim = ph_rt::duty::Holder::now().turn::<Claim>();
            if let Some(claim) = &claim {
                claim.guard(&mut batch)?;
            }
            // Without a definite answer the records stay out of the memory.
            let writing = term.records.as_ref().map(|records| records.write(&batch));
            sent.store(true, Relaxed);
            let result = self.backend.commit(batch).await;
            let result = match &claim {
                Some(claim) => claim.check(result),
                None => result,
            };
            match (&result, writing) {
                (Ok(receipt), Some(writing)) => writing.done(receipt),
                (Err(StoreError::Backend(_)), _) | (_, None) => {}
                (Err(_), Some(writing)) => writing.refused(),
            }
            result
        };
        let result = tokio::select! {
            biased;
            result = write => result,
            // The store can have the commit already.
            _ = term.over.cancelled() => Err(match sent.load(Relaxed) {
                true => StoreError::Backend(
                    "the lease ended before the store answered a commit".into(),
                ),
                false => self.lost(),
            }),
        };
        match (&result, moves) {
            (Ok(_), Some(to)) => self.moves(to),
            (Err(StoreError::Moved(to)), _) => self.moves(Some(to.as_str().into())),
            _ => {}
        }
        match &result {
            // A computer that slept finds out here.
            Err(StoreError::LeaseLost(name)) if *name == term.name => self.refused.notify_one(),
            Err(error @ (StoreError::Backend(_) | StoreError::Unwritten(_))) => {
                self.uncertain.store(true, Relaxed);
                if matches!(error, StoreError::Backend(_)) {
                    self.unanswered.store(true, Relaxed);
                }
            }
            _ => {}
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_lease_goes_back_before_the_system_ends_the_process() -> anyhow::Result<()> {
        let backend: Arc<dyn Store> = Arc::new(ph_store::MemoryStore::default());
        let (tell, told) = tokio::sync::oneshot::channel::<()>();
        let last = async move {
            let _ = told.await;
        };
        let place = || Place {
            name: "a test".into(),
            lock: None,
        };
        let (wait, one) = (Wait::default(), Sharing::One);
        let owner = Owner::acquire_until(last, backend.clone(), place(), 60_000, 0, wait, one);
        let owner = owner.await?;
        let other = || Owner::acquire(backend.clone(), place(), 60_000, 0, Wait::default(), one);
        assert!(other().await.is_err());
        let _ = tell.send(());
        owner.lost().cancelled().await;
        assert!(!owner.store().writable());
        other().await?.close().await?;
        Ok(())
    }
}
