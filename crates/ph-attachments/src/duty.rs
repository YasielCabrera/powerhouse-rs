//! The clean-up of the attachments in passes: what reservations and unfinished
//! uploads left behind, and the files that no document uses.
use crate::{
    Pending, RESERVATION, Service,
    claims::CLAIMS,
    orders::ORDERS,
    places::Strays,
    unused::{Removal, Start},
};
use anyhow::Result;
use ph_rt::duty::{Budget, Duty, Next};
use ph_sdk::Fault;
use ph_store::{Commit, Damage, Entry, lookup_around, scan_around};
use ph_wire::parse_millis;
use serde::de::DeserializeOwned;
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{
            AtomicI64,
            Ordering::{Relaxed, SeqCst},
        },
    },
    time::Duration,
};
use tokio::sync::Notify;

/// Between two sweeps, in milliseconds.
const SHORTEST: i64 = 60_000;
/// Uploads that lost their reservation are found without a time of their own.
const LONGEST: i64 = 60 * 60_000;
const PAGE: u32 = 512;
/// The records of an upload. Each key has a new name, so no key returns.
const OF_UPLOADS: &[&str] = &[
    RESERVATION,
    CLAIMS,
    ORDERS,
    #[cfg(feature = "s3")]
    crate::s3::direct::CLEANUP,
];
/// The clocks of two servers, or of a server and its storage, can differ.
const MARGIN: Duration = Duration::from_secs(60);
/// Something else has to end first, such as the removal of another server or
/// the move of a drive. Files can be closed until then.
const SOON: Duration = Duration::from_secs(60);

/// When the next sweep is due, by the clock of the store.
#[derive(Clone, Default)]
pub(crate) struct Due(Arc<(AtomicI64, Notify)>);
impl Due {
    /// A reservation of this process ends at this time.
    pub fn expires(&self, at: i64, now: i64) {
        let at = at.max(now.saturating_add(SHORTEST));
        if self.0.0.fetch_min(at, SeqCst) > at {
            self.0.1.notify_one();
        }
    }
    pub fn at_once(&self) {
        self.0.0.store(0, SeqCst);
        self.0.1.notify_one();
    }
}

/// A sweep on its way.
#[derive(Default)]
struct Sweep {
    step: Step,
    after: Option<String>,
    /// The earliest time at which something else has to go.
    soonest: Option<i64>,
    count: usize,
}
#[derive(Default, PartialEq)]
enum Step {
    #[default]
    Reservations,
    Claims,
    Incoming,
    Orders,
    Leaving,
    Staging,
    /// The keys of [`OF_UPLOADS`] that an earlier version left.
    Keys(usize),
    Done,
}
/// What one page of a list needs next.
pub(crate) struct Page {
    /// Where the next page begins, or nothing after the last one.
    pub after: Option<String>,
    pub soonest: Option<i64>,
}

impl Service {
    /// Remove expired reservations, and what unfinished uploads left behind.
    pub async fn sweep(&self) -> Result<usize> {
        let mut sweep = Sweep::default();
        while sweep.step != Step::Done {
            self.sweep_some(&mut sweep, PAGE).await?;
        }
        Ok(sweep.count)
    }
    async fn sweep_some(&self, sweep: &mut Sweep, rows: u32) -> Result<()> {
        let now = self.reactor.store().now_ms().await? as i64;
        let after = sweep.after.take();
        let (page, next) = match sweep.step {
            Step::Reservations => {
                let page = self.sweep_reservations(now, after, rows, &mut sweep.count);
                (page.await?, Step::Claims)
            }
            Step::Claims => {
                let page = self.sweep_claims(now, after, rows).await?;
                (page, Step::Incoming)
            }
            Step::Incoming => {
                let page = self.sweep_incoming(now, after, rows).await?;
                let next = match self.own_names {
                    true => Step::Orders,
                    false => Step::Staging,
                };
                (page, next)
            }
            Step::Orders => (self.sweep_orders(after, rows).await?, Step::Leaving),
            Step::Leaving => (self.sweep_leaving(now, after, rows).await?, Step::Staging),
            Step::Keys(index) => match OF_UPLOADS.get(index) {
                Some(namespace) => {
                    let page = self.forget_keys(namespace, after, rows).await?;
                    (page, Step::Keys(index + 1))
                }
                None => (Page::LAST, Step::Done),
            },
            Step::Staging | Step::Done => {
                let next = self.sweep_unfinished().await;
                let next = next.and_then(|next| i64::try_from(next.as_millis()).ok());
                let page = Page {
                    soonest: next.map(|next| now.saturating_add(next)),
                    ..Page::LAST
                };
                (page, Step::Keys(0))
            }
        };
        sweep.soonest = earlier(sweep.soonest, page.soonest);
        match page.after {
            None => sweep.step = next,
            after => sweep.after = after,
        }
        Ok(())
    }
    /// Forget the deleted records among the next ones of this number.
    async fn forget_keys(&self, namespace: &str, after: Option<String>, rows: u32) -> Result<Page> {
        let store = self.reactor.store();
        let found = store.deleted(namespace, after.as_deref(), rows).await?;
        if !found.keys.is_empty() {
            let mut batch = Commit::default();
            for (key, revision) in found.keys {
                batch
                    .guard(namespace, &key, revision)
                    .forget(namespace, key);
            }
            match store.commit(batch).await {
                // Another server had the same turn.
                Err(error) if error.is_conflict() => {}
                result => {
                    result?;
                }
            }
        }
        Ok(Page {
            after: found.next,
            soonest: None,
        })
    }
    /// Remove what no upload has written to for longer than a reservation or a
    /// check lasts. Returns the time until the next of them has to go. A failure is no
    /// reason to stop other maintenance.
    async fn sweep_unfinished(&self) -> Option<Duration> {
        let age = Duration::from_secs(self.ttl_seconds.into());
        #[cfg(feature = "s3")]
        let age = match self.direct {
            // The copy of an upload that a server checks is there too.
            Some(_) => age.max(crate::s3::direct::check_time(self.max_bytes)),
            None => age,
        };
        let age = age.saturating_add(MARGIN);
        match self.blobs.remove_unfinished(age).await {
            Ok(removed) => {
                if removed.files > 0 {
                    tracing::info!(files = removed.files, "removed unfinished uploads");
                }
                return removed.next;
            }
            Err(error) if !self.staging_failed.swap(true, Relaxed) => {
                tracing::warn!(
                    "unfinished uploads were not removed: {}",
                    ph_wire::reason(&error)
                );
            }
            Err(_) => {}
        }
        None
    }
    async fn sweep_incoming(&self, now: i64, after: Option<String>, rows: u32) -> Result<Page> {
        #[cfg(feature = "s3")]
        if self.direct.is_some() {
            return self.cleanup_incoming(now, after, rows).await;
        }
        let _ = (now, after, rows);
        Ok(Page::LAST)
    }
    /// The records of a page that somebody can read. The log names the others,
    /// and they stay.
    pub(crate) async fn sound<T: DeserializeOwned>(
        &self,
        namespace: &str,
        after: Option<String>,
        rows: u32,
    ) -> Result<(Vec<(Entry, T)>, Page)> {
        let store = self.reactor.store().as_ref();
        let found = scan_around(store, namespace, "", after.as_deref(), rows).await?;
        let mut damaged = found.damaged;
        let mut page = Vec::with_capacity(found.entries.len());
        for row in found.entries {
            match serde_json::from_value(row.value.clone()) {
                Ok(value) => page.push((row, value)),
                Err(_) => damaged.push(Damage::new(namespace, &row.key, row.revision)),
            }
        }
        damaged
            .iter()
            .for_each(|damage| self.reactor.leave_out(damage));
        let after = found.next;
        let soonest = None;
        Ok((page, Page { after, soonest }))
    }
    /// Those of these reservations that the store has. Nobody knows what a
    /// damaged one still needs, so it counts.
    pub(crate) async fn still_open(&self, ids: &[&str]) -> Result<BTreeSet<String>> {
        let store = self.reactor.store().as_ref();
        let (found, damaged) = lookup_around(store, RESERVATION, ids).await?;
        let found = found.into_iter().map(|row| row.key);
        Ok(found
            .chain(damaged.into_iter().map(|row| row.key))
            .collect())
    }
    async fn sweep_reservations(
        &self,
        now: i64,
        after: Option<String>,
        rows: u32,
        count: &mut usize,
    ) -> Result<Page> {
        let store = self.reactor.store();
        let (page, mut result) = self.sound(RESERVATION, after, rows).await?;
        self.claim_page(&page).await?;
        for (record, pending) in page {
            let pending: Pending = pending;
            #[cfg(feature = "s3")]
            if pending.direct && self.direct.is_some() {
                let finished = self.finish_direct(&pending, record.revision).await?;
                if finished.is_some() {
                    *count += 1;
                    continue;
                }
                // Nobody tells this server about the end of such an upload.
                result.soonest = Some(now);
                // The check of another server decides, also after the end of
                // the reservation.
                if pending.is_checked(now) {
                    continue;
                }
            }
            let expires = parse_millis(&pending.reservation.expires_at_utc)?;
            if expires > now {
                result.soonest = earlier(result.soonest, Some(expires));
                continue;
            }
            let mut commit = Commit::default();
            commit.guard(RESERVATION, &record.key, record.revision);
            pending.remove(&mut commit);
            match store.commit(commit).await {
                Err(e) if e.is_conflict() => result.soonest = Some(now),
                Err(e) => return Err(e.into()),
                Ok(_) => *count += 1,
            }
        }
        Ok(result)
    }
    /// The clean-up, for the background of a server.
    pub fn duties(&self) -> Vec<Arc<dyn Duty>> {
        let mut duties: Vec<Arc<dyn Duty>> = vec![
            Arc::new(Sweeper {
                service: self.clone(),
                sweep: Mutex::default(),
            }),
            Arc::new(Unused {
                service: self.clone(),
                removal: Mutex::default(),
            }),
        ];
        duties.push(Arc::new(Index(self.clone())));
        if self.own_names {
            duties.push(Arc::new(Strays::new(self.clone())));
        }
        duties
    }
}

impl Page {
    pub const LAST: Self = Self {
        after: None,
        soonest: None,
    };
}
pub(crate) fn earlier(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    a.into_iter().chain(b).min()
}
fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

struct Sweeper {
    service: Service,
    sweep: Mutex<Swept>,
}
#[derive(Default)]
enum Swept {
    /// Also after an error, so that the next pass begins again.
    #[default]
    Never,
    Partly(Sweep),
    Whole,
}
#[ph_rt::async_trait]
impl Duty for Sweeper {
    fn name(&self) -> &str {
        "powerhouse/attachments"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let store = self.service.reactor.store();
        let (due, _) = &*self.service.due.0;
        let now = store.now_ms().await? as i64;
        let place = std::mem::take(&mut *lock(&self.sweep));
        let mut sweep = match place {
            Swept::Partly(sweep) => sweep,
            Swept::Whole if now < due.load(SeqCst) => {
                *lock(&self.sweep) = Swept::Whole;
                return Ok(after(due.load(SeqCst) - now));
            }
            Swept::Whole | Swept::Never => {
                // A reservation during the sweep notes its time here.
                due.store(i64::MAX, SeqCst);
                Sweep::default()
            }
        };
        while sweep.step != Step::Done {
            let rows = budget.page(PAGE);
            self.service.sweep_some(&mut sweep, rows).await?;
            budget.item();
            budget.rows(rows as usize);
            if budget.spent() && sweep.step != Step::Done {
                *lock(&self.sweep) = Swept::Partly(sweep);
                return Ok(Next::Now);
            }
        }
        let now = store.now_ms().await? as i64;
        let soonest = sweep.soonest.unwrap_or(i64::MAX);
        due.fetch_min(soonest.clamp(now + SHORTEST, now + LONGEST), SeqCst);
        *lock(&self.sweep) = Swept::Whole;
        Ok(after(due.load(SeqCst) - now))
    }
    async fn woken(&self) {
        self.service.due.0.1.notified().await
    }
}
fn after(millis: i64) -> Next {
    Next::after(Duration::from_millis(millis.max(0).unsigned_abs()))
}

/// Reads the log for the index of the files, so that no request has to read the
/// history of an old document.
struct Index(Service);
#[ph_rt::async_trait]
impl Duty for Index {
    fn name(&self) -> &str {
        "powerhouse/attachments/index"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        loop {
            let rows = self.0.files.page(budget.page(256));
            match self.0.files.advance(rows).await {
                Ok(true) => {}
                Ok(false) => return Ok(Next::after(Unused::INTERVAL)),
                Err(error) if Fault::DRIVE_MOVING.caused(&error) => return Ok(Next::after(SOON)),
                Err(error) => return Err(error),
            }
            budget.item();
            budget.rows(rows as usize);
            if budget.spent() {
                return Ok(Next::Now);
            }
        }
    }
}

struct Unused {
    service: Service,
    /// It holds a lease, so nobody else begins between two passes.
    removal: Mutex<Option<Removal>>,
}
impl Unused {
    const INTERVAL: Duration = Duration::from_secs(60 * 60);

    async fn remove(&self, budget: &Budget) -> Result<Next> {
        let removal = lock(&self.removal).take();
        let mut removal = match removal {
            Some(removal) => removal,
            None => match self.service.start_removal().await? {
                Start::Nothing => return Ok(Next::after(Self::INTERVAL)),
                Start::Elsewhere => return Ok(Next::after(SOON)),
                Start::Begun(removal) => removal,
            },
        };
        loop {
            let done = match self.service.remove_some(&mut removal, budget).await {
                Ok(done) => done,
                Err(error) => {
                    let _ = self.service.end_removal(&removal).await;
                    return Err(error);
                }
            };
            if done {
                self.service.end_removal(&removal).await?;
                return Ok(Next::after(Self::INTERVAL));
            }
            if budget.spent() {
                *lock(&self.removal) = Some(removal);
                return Ok(Next::Now);
            }
        }
    }
}
#[ph_rt::async_trait]
impl Duty for Unused {
    fn name(&self) -> &str {
        "powerhouse/attachments/unused"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        self.remove(budget).await.or_else(|error| {
            let reason = ph_wire::reason(&error);
            tracing::warn!("unused attachments were not removed: {reason}");
            let is_moving = Fault::DRIVE_MOVING.caused(&error);
            let wait = if is_moving { SOON } else { Self::INTERVAL };
            Ok(Next::after(wait))
        })
    }
    async fn woken(&self) {
        self.service.erased.notified().await
    }
    async fn close(&self) -> Result<()> {
        let removal = lock(&self.removal).take();
        if let Some(removal) = removal {
            self.service.end_removal(&removal).await?;
        }
        Ok(())
    }
}
