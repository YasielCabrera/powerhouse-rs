//! Several instances of a server that share one PostgreSQL.
//!
//! Each instance has a short lease under a name of its own, and each of its
//! commits is fenced by it. The guards of the commits protect the documents
//! between the instances. Together the instances hold the writer lease, so a
//! server that wants the store for itself waits, and so does an earlier version.
//!
//! Work without a request has one owner. The record of a duty names an
//! instance, and it counts as long as the lease of that instance lives. So an
//! idle duty costs no renewal of its own. A commit of the duty guards the
//! record, and one that comes too late changes nothing.
//!
//! Only the clock of the database decides whether a lease has ended. An
//! instance stops a little before that by its own timers.
use crate::{
    Role,
    owner::{GuardedStore, Held, NAME},
};
use anyhow::Result;
use ph_reactor::Reactor;
use ph_rt::duty::{CancellationToken, Pass, Turn, Turns};
use ph_store::{Commit, Lease, Receipt, Store, StoreError, changes, stored_lease};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, LazyLock, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{Notify, watch},
    time::{Instant, sleep},
};

/// The beginning of the names of the leases.
pub(crate) const INSTANCES: &str = "runtime/instance/";
/// The leases of servers that do no background work have this after it.
const REQUESTS: &str = "requests-";
/// Until when somebody counts as the one who does the background work, although
/// no server with a lease does it.
const WORKERS: &str = "runtime.workers";
const SEEN: &str = "seen";
/// How long the background work can do without a server.
pub(crate) const ABSENT: Duration = Duration::from_secs(60);
/// The owner of each duty. The key is its name.
const DUTIES: &str = "runtime.duties";
/// The beginning of the topics that call a duty of another instance.
pub(crate) const WAKE: &str = "duty/";
/// All instances use this name for the writer lease. A release with other stored
/// records waits until this group has ended, because it converts them.
static OWNER: LazyLock<String> = LazyLock::new(|| {
    format!(
        "A group of servers with node.instances \"many\" and stored records {}",
        ph_reactor::RECORDS_VERSION
    )
});
/// The longest lease of an instance. Another instance goes on with the work of
/// a dead one after this time and a few seconds.
pub(crate) const LEASE: Duration = Duration::from_secs(5);
/// The pause between two looks at the store while something happens there.
const BUSY: Duration = Duration::from_millis(250);
/// The pause when nothing happens, and between two looks at the duties.
const IDLE: Duration = Duration::from_secs(2);
/// The next look comes this long after the lease of a dead instance.
const MARGIN: Duration = Duration::from_millis(50);
/// A store without commits for this time is idle.
const QUIET: Duration = Duration::from_secs(10);
/// The lease of an instance that was killed stays for this time. It says that
/// somebody did the background work, see [`has_worker`]. The instance itself
/// comes back under a new name.
const KEPT: Duration = ABSENT.saturating_mul(2);
/// A start warns if its clock differs more than this from the database.
const CLOCKS: Duration = Duration::from_secs(1);
/// How far the clock of the database can be from an earlier one.
const APART: Duration = Duration::from_secs(5);
/// How often a lease is written again when another instance was faster.
const TRIES: usize = 64;

/// Add the common hold of the writer lease to a batch, at least until `end`.
/// The result is the next revision of that lease.
async fn hold(store: &dyn Store, batch: &mut Commit, now: u64, end: u64) -> ph_store::Result<u64> {
    let (revision, writer) = stored_lease(store, NAME).await?;
    match writer {
        Some(writer) if writer.expires_at_ms > now => {
            if writer.owner != *OWNER {
                if !store.lease_left(&writer).await?.is_zero() {
                    return Err(StoreError::Conflict(format!("active lease {NAME}")));
                }
                // The clock was wrong. The caller reads it again.
                store.release_lease(&writer).await?;
                return Err(StoreError::LeaseLost(NAME.into()));
            }
            // A clock that was wrong can have written any other end.
            let last = now + LEASE.saturating_add(APART).as_millis() as u64;
            batch
                .renew(&writer, end.max(writer.expires_at_ms.min(last)))
                .lease_length(&writer, LEASE.as_millis() as u64);
        }
        _ => {
            let writer = Lease {
                name: NAME.into(),
                owner: OWNER.clone(),
                fence: revision + 1,
                expires_at_ms: end,
            };
            let length = LEASE.as_millis() as u64;
            batch.acquire(&writer).lease_length(&writer, length);
        }
    }
    Ok(revision + 1)
}
/// Whether another instance changed the writer lease since it was read.
fn raced(error: &StoreError) -> bool {
    match error {
        StoreError::LeaseLost(name) => name == NAME,
        StoreError::Conflict(at) => at.ends_with(NAME) && !at.starts_with("active"),
        _ => false,
    }
}

/// How far a clock was from `now` at least, if it told the other two times
/// before and after the question. A slow answer is no difference.
fn apart(before: SystemTime, now: u64, after: SystemTime) -> Duration {
    let now = SystemTime::UNIX_EPOCH + Duration::from_millis(now);
    let early = before.duration_since(now).unwrap_or_default();
    early.max(now.duration_since(after).unwrap_or_default())
}

/// Become one of the instances, with a new name.
pub(crate) async fn join(
    store: &dyn Store,
    owner: &str,
    ttl: u64,
    role: Role,
) -> ph_store::Result<Held> {
    let kind = match role {
        Role::Requests => REQUESTS,
        Role::All | Role::Background => "",
    };
    let name = format!("{INSTANCES}{kind}{}", uuid::Uuid::new_v4());
    for attempt in 0..TRIES {
        let asked = SystemTime::now();
        let now = store.now_ms().await?;
        let apart = apart(asked, now, SystemTime::now());
        if attempt == 0 && apart > CLOCKS {
            tracing::warn!(
                "the clock of this server and the clock of the database are {} ms apart. Servers with one database must agree within 5 seconds, or new edits can sort before earlier ones",
                apart.as_millis()
            );
        }
        let lease = Lease {
            name: name.clone(),
            owner: owner.into(),
            fence: 1,
            expires_at_ms: now + ttl,
        };
        let mut batch = Commit::default();
        batch.acquire(&lease);
        let fence = match hold(store, &mut batch, now, now + ttl).await {
            Err(error) if raced(&error) => continue,
            held => held?,
        };
        match store.commit(batch).await {
            Err(error) if raced(&error) => {}
            // The batch reached a busy database after the end of this lease,
            // and changed nothing.
            Err(StoreError::LeaseLost(lost)) if lost == name => {}
            result => return result.map(|_| Held { lease, fence }),
        }
    }
    Err(StoreError::Backend(
        "the writer lease changes all the time".into(),
    ))
}
/// Go on as this instance. An earlier attempt without an answer can have
/// reached the store, so the lease is read again.
pub(crate) async fn renew(store: &dyn Store, lease: &Lease, ttl: u64) -> ph_store::Result<Held> {
    for _ in 0..TRIES {
        let now = store.now_ms().await?;
        let found = store.lease(&lease.name).await?;
        let found = found.filter(|found| found.owner == lease.owner && found.fence >= lease.fence);
        let found = found.ok_or_else(|| StoreError::LeaseLost(lease.name.clone()))?;
        let mut batch = Commit::default();
        batch.renew(&found, now + ttl);
        let fence = match hold(store, &mut batch, now, now + ttl).await {
            Err(error) if raced(&error) => continue,
            held => held?,
        };
        match store.commit(batch).await {
            Err(error) if raced(&error) => {}
            result => {
                result?;
                let lease = Lease {
                    fence: found.fence + 1,
                    expires_at_ms: now + ttl,
                    ..found
                };
                return Ok(Held { lease, fence });
            }
        }
    }
    Err(StoreError::Backend(
        "the writer lease changes all the time".into(),
    ))
}
/// End this instance. The last one also gives the writer lease back.
pub(crate) async fn leave(store: &dyn Store, lease: &Lease) -> ph_store::Result<()> {
    let (_, writer) = stored_lease(store, NAME).await?;
    let now = store.now_ms().await?;
    let mut batch = Commit::default();
    // A platform starts and stops servers all day.
    batch.retire(lease);
    if works(&lease.name) {
        note_worker(&mut batch, now, ABSENT);
    }
    store.commit(batch).await?;
    let others = store.leases(INSTANCES).await?;
    if others.iter().all(|other| left(other, now).is_zero())
        && let Some(writer) = writer.filter(|writer| writer.owner == *OWNER)
    {
        // It fails if another instance joined since the first line.
        let _ = store.release_lease(&writer).await;
    }
    Ok(())
}

/// The time until the lease of an instance ends, also after the clock of the
/// database was wrong.
fn left(lease: &Lease, now: u64) -> Duration {
    ph_store::lease_left(lease, LEASE.as_millis() as u64, now)
}
/// Whether an instance with this name does background work.
fn works(name: &str) -> bool {
    let name = name.strip_prefix(INSTANCES);
    name.is_some_and(|name| !name.starts_with(REQUESTS))
}
/// The background work was in good hands until now, and can wait for `time`.
pub(crate) fn note_worker(batch: &mut Commit, now: u64, time: Duration) {
    let until = now + time.as_millis() as u64;
    batch.put(WORKERS, SEEN, json!({"until":until}));
}
/// Whether a server did background work in the last minute.
pub(crate) async fn has_worker(store: &dyn Store) -> ph_store::Result<bool> {
    let now = store.now_ms().await?;
    let leases = store.leases(INSTANCES).await?;
    let absent = ABSENT.as_millis() as u64;
    let alive = |lease: &Lease| {
        let ended = lease.expires_at_ms <= now && lease.expires_at_ms + absent > now;
        works(&lease.name) && (ended || !left(lease, now).is_zero())
    };
    if leases.iter().any(alive) {
        return Ok(true);
    }
    let seen = store.get(WORKERS, SEEN).await?.value;
    Ok(seen.is_some_and(|seen| seen["until"].as_u64() > Some(now)))
}

/// End a lease whose instance has ended. The name of the instance is the last
/// part of its owner, see `GuardedStore::acquire_lease`. Without this, the work
/// of a dead instance would wait until each of its leases runs out.
pub(crate) async fn free(store: &GuardedStore, name: &str) -> ph_store::Result<()> {
    let backend = &store.backend;
    let Some(lease) = backend.lease(name).await? else {
        return Ok(());
    };
    // The time before the lease of the instance. So one that had ended did end.
    let now = backend.now_ms().await?;
    let owner = lease.owner.rsplit_once('@').map(|(_, instance)| instance);
    let Some(instance) = owner.filter(|_| lease.expires_at_ms > now) else {
        return Ok(());
    };
    if !instance.starts_with(INSTANCES) {
        return Ok(());
    }
    let mut batch = Commit::default();
    match backend.lease(instance).await? {
        Some(alive) if !left(&alive, now).is_zero() => return Ok(()),
        Some(ended) => {
            batch.unchanged(&ended);
        }
        // It gave its lease back, and no other one gets the same name.
        None => {}
    }
    batch.release(&lease);
    match store.commit(batch).await {
        // Somebody was faster, and the caller sees who has the lease now.
        Err(StoreError::Conflict(_) | StoreError::LeaseLost(_)) => Ok(()),
        ended => ended.map(|_| ()),
    }
}

tokio::task_local! {
    /// The duty that this task works for.
    pub(crate) static CLAIM: Arc<Claim>;
}
/// This instance has a duty.
pub(crate) struct Claim {
    duty: String,
    /// The name of the lease of this instance.
    instance: String,
    revision: u64,
    over: CancellationToken,
    woken: Notify,
    used: AtomicBool,
}
impl Claim {
    pub fn is_over(&self) -> bool {
        self.over.is_cancelled()
    }
    fn lost(&self) -> StoreError {
        self.over.cancel();
        StoreError::LeaseLost(format!("the duty {}", self.duty))
    }
    pub fn guard(&self, batch: &mut Commit) -> ph_store::Result<()> {
        if self.over.is_cancelled() {
            return Err(self.lost());
        }
        batch.guard(DUTIES, &self.duty, self.revision);
        Ok(())
    }
    /// A conflict about the duty is no reason to try the commit again.
    pub fn check(&self, result: ph_store::Result<Receipt>) -> ph_store::Result<Receipt> {
        match result {
            Err(StoreError::Conflict(at)) if at == format!("{DUTIES}/{}", self.duty) => {
                Err(self.lost())
            }
            result => result,
        }
    }
}

#[derive(Default)]
struct State {
    /// The duties that wait for their turn here.
    wanted: BTreeMap<String, usize>,
    held: BTreeMap<String, Arc<Claim>>,
    /// Duties with the revision of a record that still names this instance.
    left: Vec<(String, u64)>,
    /// The revisions of the topics at the last look.
    topics: BTreeMap<String, u64>,
    head: u64,
}
/// This instance among the others.
pub(crate) struct Fleet {
    store: Arc<GuardedStore>,
    state: Mutex<State>,
    /// Goes up when `held` changed.
    turns: watch::Sender<u64>,
    look: Notify,
}
/// A duty that waits. It no longer does when this is dropped.
struct Wanted<'a>(&'a Fleet, &'a str);
impl<'a> Wanted<'a> {
    fn new(fleet: &'a Fleet, duty: &'a str) -> Self {
        *fleet.state().wanted.entry(duty.into()).or_default() += 1;
        fleet.look.notify_one();
        Self(fleet, duty)
    }
}
impl Drop for Wanted<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state();
        if let Some(count) = state.wanted.get_mut(self.1) {
            *count -= 1;
            if *count == 0 {
                state.wanted.remove(self.1);
            }
        }
    }
}

impl Fleet {
    pub fn new(store: Arc<GuardedStore>) -> Arc<Self> {
        Arc::new(Self {
            store,
            state: Mutex::default(),
            turns: watch::Sender::default(),
            look: Notify::new(),
        })
    }
    pub fn store(&self) -> &Arc<GuardedStore> {
        &self.store
    }
    /// Take these duties now, except those of a living instance. The caller
    /// gives each one back, and calls this for one job at a time.
    pub async fn claim(&self, duties: &[String]) -> Result<BTreeMap<String, Arc<Claim>>> {
        let _wanted: Vec<_> = duties.iter().map(|duty| Wanted::new(self, duty)).collect();
        self.look_at_duties().await?;
        let state = self.state();
        let held = duties.iter().filter_map(|duty| {
            let claim = state.held.get(duty)?;
            claim.used.store(true, SeqCst);
            Some((duty.clone(), claim.clone()))
        });
        Ok(held.collect())
    }
    /// When a server that only answers requests stops to block one of these
    /// duties. It had them in a call, and can have ended in it. None if no such
    /// server has one of them.
    pub async fn blocked(&self, duties: &[&str]) -> Result<Option<u64>> {
        let backend = &self.store.backend;
        let rows = backend.lookup(DUTIES, duties).await?;
        let instances = backend.leases(INSTANCES).await?;
        let now = backend.now_ms().await?;
        let ends = rows.iter().filter_map(|row| {
            let owner = |lease: &&Lease| row.value["instance"] == lease.name;
            let owner = instances.iter().find(owner)?;
            let end = now + left(owner, now).as_millis() as u64;
            (!works(&owner.name)).then_some(end.min(owner.expires_at_ms))
        });
        Ok(ends.min())
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn drop_claims(&self, lost: impl Fn(&Claim) -> bool) {
        self.state().held.retain(|_, claim| {
            let lost = lost(claim) || claim.over.is_cancelled();
            if lost {
                claim.over.cancel();
            }
            !lost
        });
    }
    /// Compare the duties of this instance with their records, and take those
    /// that no living instance has. The result is the time until the next look.
    async fn look_at_duties(&self) -> Result<Duration> {
        let mut next = IDLE;
        let term = self.store.term().filter(|term| term.valid());
        let Some(term) = term else {
            self.drop_claims(|_| true);
            return Ok(next);
        };
        self.drop_claims(|claim| claim.instance != term.name);
        let wanted: BTreeSet<_> = self.state().wanted.keys().cloned().collect();
        let backend = &self.store.backend;
        // The time before the leases. So one that had ended did end.
        let now = backend.now_ms().await?;
        let mut rows = BTreeMap::new();
        let mut after = None;
        loop {
            let page = backend.scan(DUTIES, "", after.as_deref(), 256).await?;
            let last = page.len() < 256;
            after = page.last().map(|row| row.key.clone());
            rows.extend(
                page.into_iter()
                    .map(|row| (row.key, (row.revision, row.value))),
            );
            if last {
                break;
            }
        }
        self.drop_claims(|claim| {
            let row = rows.get(&claim.duty);
            row.is_none_or(|(revision, _)| *revision != claim.revision)
        });
        let instances = backend.leases(INSTANCES).await?;
        for dead in &instances {
            if dead.expires_at_ms.saturating_add(KEPT.as_millis() as u64) < now {
                let mut batch = Commit::default();
                match self.store.commit(batch.retire(dead).clone()).await {
                    // Another instance did it.
                    Err(error) if error.is_conflict() => {}
                    result => drop(result?),
                }
            }
        }
        let free: Vec<_> = {
            let state = self.state();
            wanted
                .into_iter()
                .filter(|duty| !state.held.contains_key(duty))
                .collect()
        };
        for duty in free {
            let mut batch = Commit::default();
            let revision = match rows.get(&duty) {
                Some((revision, row)) => {
                    let owner = instances.iter().find(|lease| row["instance"] == lease.name);
                    if let Some(owner) = owner.filter(|owner| owner.name != term.name) {
                        // Only a dead instance has so little time left.
                        let left = left(owner, now);
                        if !left.is_zero() {
                            next = next.min(left + MARGIN);
                            continue;
                        }
                        batch.unchanged(owner);
                    }
                    *revision
                }
                None => {
                    let row = backend.get(DUTIES, &duty).await?;
                    if row.value.is_some() {
                        // Another instance took it after the rows were read.
                        continue;
                    }
                    row.revision
                }
            };
            let row = json!({"instance":term.name,"since":now});
            batch.guard(DUTIES, &duty, revision).put(DUTIES, &duty, row);
            match self.store.commit(batch).await {
                Ok(receipt) => {
                    tracing::debug!(duty, "this instance runs the duty now");
                    let claim = Claim {
                        duty: duty.clone(),
                        instance: term.name.clone(),
                        revision: receipt.revisions[0],
                        over: CancellationToken::new(),
                        woken: Notify::new(),
                        used: AtomicBool::new(false),
                    };
                    self.state().held.insert(duty, Arc::new(claim));
                    self.turns.send_modify(|count| *count += 1);
                }
                // Another instance was faster.
                Err(error) if error.is_conflict() => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(next)
    }
    /// Give everything back that nobody here uses or waits for.
    async fn tidy(&self) {
        let (spare, left) = {
            let mut state = self.state();
            let spare = state.held.values().filter(|claim| {
                !claim.used.load(SeqCst) && !state.wanted.contains_key(&claim.duty)
            });
            let spare: Vec<_> = spare.cloned().collect();
            (spare, std::mem::take(&mut state.left))
        };
        for claim in spare {
            self.give_back(&claim, Commit::default()).await;
        }
        for (duty, revision) in left {
            self.erase(Commit::default(), duty, revision).await;
        }
    }
    /// Without an answer the record stays, and the next [`Fleet::tidy`] tries it
    /// again. `last` is what the duty still has to store.
    pub async fn give_back(&self, claim: &Claim, last: Commit) {
        claim.over.cancel();
        self.state()
            .held
            .retain(|_, held| !std::ptr::eq(&**held, claim));
        self.erase(last, claim.duty.clone(), claim.revision).await;
    }
    async fn erase(&self, mut batch: Commit, duty: String, revision: u64) {
        batch.guard(DUTIES, &duty, revision).delete(DUTIES, &duty);
        match self.store.commit(batch).await {
            Ok(_) => {}
            // Somebody has it now, or an earlier attempt worked.
            Err(error) if error.is_conflict() => {}
            Err(error) => {
                tracing::debug!(duty, "the duty was not given back: {error}");
                self.state().left.push((duty, revision));
            }
        }
    }
    /// Look at what the other instances did. True if there was something.
    async fn listen(&self, reactor: &Reactor) -> Result<bool> {
        let backend = &self.store.backend;
        let mut topics = BTreeMap::new();
        let mut after = None;
        loop {
            let page = backend.scan(changes::NAMESPACE, "", after.as_deref(), 256);
            let page = page.await?;
            let last = page.len() < 256;
            after = page.last().map(|row| row.key.clone());
            topics.extend(page.into_iter().map(|row| (row.key, row.revision)));
            if last {
                break;
            }
        }
        let head = backend.head().await?;
        let news = {
            let state = self.state();
            for (topic, revision) in &topics {
                if state.topics.get(topic) != Some(revision)
                    && let Some(duty) = topic.strip_prefix(WAKE)
                    && let Some(claim) = state.held.get(duty)
                {
                    claim.woken.notify_one();
                }
            }
            state.head != head || state.topics != topics
        };
        if news {
            // Work without a request asks for the rights in memory.
            reactor.renew().await?;
            reactor.growth().tell();
            // After an error the next look finds the same news.
            let mut state = self.state();
            state.topics = topics;
            state.head = head;
        }
        reactor.report_news(Some(head)).await?;
        Ok(news)
    }
    /// Look after the news until `stop`, and also after the duties if this
    /// instance `works` in the background.
    pub async fn run(self: Arc<Self>, reactor: Reactor, works: bool, stop: CancellationToken) {
        let mut own = reactor.growth().listen();
        let mut duties = Instant::now();
        let mut busy = Instant::now();
        loop {
            self.tidy().await;
            if !works {
                duties = Instant::now() + IDLE;
            } else if Instant::now() >= duties {
                duties = Instant::now() + IDLE;
                match self.look_at_duties().await {
                    Ok(next) => duties = Instant::now() + next,
                    Err(error) => {
                        tracing::debug!("the duties of the instances were not read: {error:#}");
                    }
                }
            }
            match self.listen(&reactor).await {
                Ok(true) => busy = Instant::now(),
                Ok(false) => {}
                Err(error) => tracing::debug!("the other instances were not heard: {error:#}"),
            }
            // The news of this look is no reason for the next one.
            own.mark_unchanged();
            let pace = match busy.elapsed() < QUIET {
                true => BUSY,
                false => IDLE,
            };
            let pause = sleep(pace.min(duties.saturating_duration_since(Instant::now())));
            tokio::pin!(pause);
            loop {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => return,
                    () = self.look.notified() => {
                        duties = Instant::now();
                        break;
                    }
                    () = &mut pause => break,
                    _ = own.changed() => {
                        // A commit of this instance. Its subscribers wait for it.
                        busy = Instant::now();
                        if let Err(error) = reactor.report_news(None).await {
                            tracing::debug!("the log was not read: {error:#}");
                        }
                        if pace == IDLE {
                            break;
                        }
                    }
                }
            }
        }
    }
}

/// The turns of the duties, see `Changes::share`.
pub(crate) struct Shared(pub Arc<Fleet>);
#[ph_rt::async_trait]
impl Turns for Shared {
    async fn take(&self, duty: &str) -> Arc<dyn Turn> {
        let mut turns = self.0.turns.subscribe();
        let _wanted = Wanted::new(&self.0, duty);
        loop {
            turns.mark_unchanged();
            let claim = self.0.state().held.get(duty).cloned();
            if let Some(claim) = claim.filter(|claim| !claim.over.is_cancelled()) {
                claim.used.store(true, SeqCst);
                return Arc::new(Mine(claim, self.0.clone()));
            }
            // The sender lives as long as `self`.
            let _ = turns.changed().await;
        }
    }
    async fn wake(&self, duty: &str) {
        let mut batch = Commit::default();
        batch.put(changes::NAMESPACE, format!("{WAKE}{duty}"), Value::Null);
        if let Err(error) = self.0.store.commit(batch).await {
            tracing::debug!(duty, "the duty was not called: {error}");
        }
    }
}
struct Mine(Arc<Claim>, Arc<Fleet>);
#[ph_rt::async_trait]
impl Turn for Mine {
    fn over(&self) -> CancellationToken {
        self.0.over.clone()
    }
    fn pass<'a>(&'a self, work: Pass<'a>) -> Pass<'a> {
        Box::pin(CLAIM.scope(self.0.clone(), work))
    }
    async fn woken(&self) {
        self.0.woken.notified().await
    }
    async fn give_back(&self) {
        self.1.give_back(&self.0, Commit::default()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_store::{Entry, Event, Keys, MemoryStore, Record, Result, Snapshot, Stream, Visitor};

    /// A commit gets here ten seconds after the first look at the clock.
    #[derive(Default)]
    struct Busy(MemoryStore, AtomicBool);
    #[ph_rt::async_trait]
    impl Store for Busy {
        async fn now_ms(&self) -> Result<u64> {
            let late = if self.1.swap(true, SeqCst) { 0 } else { 10_000 };
            Ok(self.0.now_ms().await? - late)
        }
        async fn get(&self, namespace: &str, key: &str) -> Result<Record> {
            self.0.get(namespace, key).await
        }
        async fn commit(&self, batch: Commit) -> Result<Receipt> {
            self.0.commit(batch).await
        }
        async fn scan(&self, _: &str, _: &str, _: Option<&str>, _: u32) -> Result<Vec<Entry>> {
            unimplemented!()
        }
        async fn visit(&self, _: &[Keys<'_>], _: Visitor<'_>) -> Result<()> {
            unimplemented!()
        }
        async fn stream(&self, _: &Stream, _: u64, _: u32) -> Result<Vec<Event>> {
            unimplemented!()
        }
        async fn document(&self, _: &str, _: &str, _: u64, _: u32) -> Result<Vec<Event>> {
            unimplemented!()
        }
        async fn feed(&self, _: u64, _: u32) -> Result<Vec<Event>> {
            unimplemented!()
        }
        async fn head(&self) -> Result<u64> {
            unimplemented!()
        }
        async fn is_purged(&self, _: &str) -> Result<bool> {
            unimplemented!()
        }
        async fn export(&self) -> Result<Snapshot> {
            unimplemented!()
        }
        async fn restore(&self, _: Snapshot) -> Result<()> {
            unimplemented!()
        }
    }

    #[test]
    fn a_slow_answer_does_not_look_like_another_clock() {
        let at = |ms| SystemTime::UNIX_EPOCH + Duration::from_millis(ms);
        let told = |now| apart(at(10_000), now, at(14_000)).as_millis();
        assert_eq!(
            [7_000, 10_000, 14_000, 16_000].map(told),
            [3_000, 0, 0, 2_000]
        );
    }

    #[tokio::test]
    async fn an_instance_starts_on_a_busy_database() -> Result<()> {
        let store = Busy::default();
        let ttl = LEASE.as_millis() as u64;
        let held = join(&store, "a server", ttl, Role::All).await?;
        assert_eq!(store.0.lease(&held.lease.name).await?, Some(held.lease));
        Ok(())
    }
    /// A server for itself crashed while the clock was a day ahead.
    #[tokio::test]
    async fn an_instance_starts_after_a_lease_with_a_wrong_clock() -> Result<()> {
        let store = MemoryStore::default();
        let writer = Lease {
            name: NAME.into(),
            owner: "a crashed server".into(),
            fence: 1,
            expires_at_ms: store.now_ms().await? + 86_400_000,
        };
        let mut batch = Commit::default();
        batch.acquire(&writer).lease_length(&writer, 100);
        store.commit(batch).await?;
        let ttl = LEASE.as_millis() as u64;
        let join = || join(&store, "a server", ttl, Role::All);
        assert!(matches!(join().await, Err(StoreError::Conflict(_))));
        tokio::time::sleep(Duration::from_millis(100)).await;
        let held = join().await?;
        assert_eq!(
            store.lease(NAME).await?.map(|now| now.fence),
            Some(held.fence)
        );
        assert!(has_worker(&store).await?);
        Ok(())
    }
}
