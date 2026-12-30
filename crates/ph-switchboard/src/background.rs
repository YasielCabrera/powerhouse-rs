use crate::remotes::RemoteDrives;
use anyhow::{Context, Result};
use ph_api::Lagging;
use ph_attachments::Service;
use ph_extensions::{CancellationToken, Duties, Runner, Task};
use ph_rt::{
    duty::{self, Budget, Changes, Duty, Next},
    time::SystemTime,
};
use ph_runtime::{DriveLink, Peer, PeerSession};
use ph_sync::{Round, Silence, SyncManager, Transport};
use std::{
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use tokio::sync::{Semaphore, SemaphorePermit, watch};

/// The longest pause of a quiet peer on a host that can sleep.
const IDLE: Duration = Duration::from_secs(60);
/// The exchanges with other servers at the same time on such a host.
const EXCHANGES: usize = 4;

/// Finishes what an outage of the store interrupted.
pub(crate) struct Resume {
    pub host: ph_api::Host,
    pub packages: crate::packages::Packages,
    pub regained: watch::Receiver<u64>,
}
#[ph_rt::async_trait]
impl Task for Resume {
    fn name(&self) -> &str {
        "powerhouse/store-outages"
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        // After a failure the supervisor runs this again, and the clone still
        // has the outage that it did not finish.
        let mut regained = self.regained.clone();
        while let Some(Ok(())) = stop.run_until_cancelled(regained.changed()).await {
            self.host.resume().await?;
            if let Err(error) = self.packages.follow().await {
                // The next change of a package tries it again.
                tracing::warn!("the packages of the store are not in each object: {error:#}");
            }
        }
        Ok(())
    }
}

/// Goes on with what the channels of peers left at the end of the last server:
/// a page that arrived, and the documents that wait for a model or an access.
/// A channel that a peer uses first resumes its page by itself. Where the host
/// has little memory, this also applies each large push, one step at a time.
pub(crate) struct Channels {
    sync: ph_sync::SyncManager,
    /// The last channel, or `None` at the end.
    place: tokio::sync::Mutex<Option<Option<String>>>,
}
impl Channels {
    pub fn new(sync: ph_sync::SyncManager) -> Self {
        let place = tokio::sync::Mutex::new(Some(None));
        Self { sync, place }
    }
}
#[ph_rt::async_trait]
impl Duty for Channels {
    fn name(&self) -> &str {
        "powerhouse/channels"
    }
    async fn woken(&self) {
        self.sync.step_waits().await;
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let mut place = self.place.lock().await;
        while let Some(after) = &mut *place {
            let rows = budget.page(512);
            let page = self.sync.recover_channels_page(after, rows).await?;
            if page.is_none() {
                *place = None;
                break;
            }
            budget.item();
            budget.rows(rows as usize);
            if budget.spent() {
                return Ok(Next::Now);
            }
        }
        while let Some(rows) = self.sync.apply_step().await? {
            budget.item();
            budget.rows(rows);
            if budget.spent() {
                return Ok(Next::Now);
            }
        }
        Ok(Next::Change(self.sync.next_step()))
    }
}

/// Removes the channels of clients that are gone for long.
pub(crate) struct Silent {
    pub sync: SyncManager,
    pub age: Duration,
    /// How long an erasure waits for the peers.
    pub grace: Duration,
    /// It knows which erasures did not end.
    pub privacy: Option<ph_privacy::Privacy>,
    /// The place in this round.
    pub place: tokio::sync::Mutex<Option<Round>>,
}
/// The pause between two rounds.
const ROUND: Duration = Duration::from_secs(24 * 60 * 60);

#[ph_rt::async_trait]
impl Duty for Silent {
    fn name(&self) -> &str {
        "powerhouse/silent-channels"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let mut place = self.place.lock().await;
        let silence = Silence {
            age: self.age,
            grace: self.grace,
            erasing: match &self.privacy {
                Some(privacy) => privacy.erasing().await?,
                None => Default::default(),
            },
        };
        loop {
            let rows = budget.page(128);
            let page = self.sync.forget_silent_page(&silence, &mut place, rows);
            let Some(page) = page.await? else {
                return Ok(Next::after(ROUND));
            };
            budget.item();
            budget.rows(page.rows);
            if budget.spent() {
                return Ok(Next::Now);
            }
        }
    }
}

/// Asks again about the signers that the sign-in service could not name. Each
/// process does this for the channels that it wrote.
pub(crate) struct Unchecked(pub SyncManager);
#[ph_rt::async_trait]
impl Duty for Unchecked {
    fn name(&self) -> &str {
        "powerhouse/unchecked-signers"
    }
    fn place(&self) -> duty::Place {
        duty::Place::Process
    }
    async fn woken(&self) {
        self.0.retry_waits().await;
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        while let Some(documents) = self.0.retry_step().await? {
            budget.item();
            budget.rows(documents);
            if budget.spent() {
                return Ok(Next::Now);
            }
        }
        Ok(Next::Change(self.0.next_retry()))
    }
}

/// A processor with fewer entries left is not worth a word. It needs less than
/// a second for them, and on a busy server there are always some.
const FEW: u64 = 1000;

/// The processors that have much to catch up, or that fail.
pub(crate) async fn lagging(reactor: ph_sdk::Reactor, runners: Vec<Runner>) -> Vec<Lagging> {
    let Ok(head) = reactor.store().head().await else {
        return vec![];
    };
    let mut found = vec![];
    for runner in runners {
        let processor = runner.name().to_owned();
        let Ok(records) = runner.records().await else {
            // For example, its checkpoint is from another revision of it.
            let entries = head;
            let failing = true;
            found.push(Lagging {
                processor,
                entries,
                failing,
            });
            continue;
        };
        let lowest = records.iter().map(|r| r.ordinal).min();
        let entries = head.saturating_sub(lowest.unwrap_or_default());
        let failing = records.iter().any(|r| r.error.is_some());
        if entries > FEW || entries > 0 && failing {
            found.push(Lagging {
                processor,
                entries,
                failing,
            });
        }
    }
    found
}

/// What all followers of this server share.
#[derive(Clone)]
pub(crate) struct Followers {
    sync: SyncManager,
    attachments: Option<Service>,
    changes: Changes,
    /// How long a quiet peer can wait, if its settings do not tell.
    idle: Option<Duration>,
    /// A place for each exchange that can run at once.
    places: Option<Arc<Semaphore>>,
}
impl Followers {
    /// `sleeps` is a host that pays for each moment in which it is awake, and
    /// that can have only a few open connections.
    pub fn new(
        sync: &SyncManager,
        attachments: Option<&Service>,
        changes: &Changes,
        sleeps: bool,
    ) -> Self {
        Self {
            sync: sync.clone(),
            attachments: attachments.cloned(),
            changes: changes.clone(),
            idle: sleeps.then_some(IDLE),
            places: sleeps.then(|| Arc::new(Semaphore::new(EXCHANGES))),
        }
    }
    /// The task that follows a peer. A peer that needs a token gives its
    /// session.
    pub async fn follow(&self, peer: &Peer, session: Option<PeerSession>) -> Result<Duties> {
        let session = match session {
            Some(session) => session,
            None => peer.anonymous_session(&self.sync, self.attachments.as_ref())?,
        };
        let source = Transport::source(&session.transport);
        self.sync.register(&session.remote, source).await?;
        let interval = Duration::from_millis(peer.interval_ms);
        let idle = peer.idle_ms.map(Duration::from_millis).or(self.idle);
        let follower = Follower {
            sync: self.sync.clone(),
            session,
            interval,
            idle: idle.unwrap_or_default().max(interval),
            places: self.places.clone(),
            last: Mutex::default(),
        };
        Ok(Duties::one(follower, &self.changes))
    }
    /// Wait for a place. None if the host stops first.
    async fn place<'a>(places: Option<&'a Semaphore>, budget: &Budget) -> Option<Place<'a>> {
        let Some(places) = places else {
            return Some(None);
        };
        let place = budget.stop().run_until_cancelled(places.acquire()).await?;
        Some(place.ok())
    }
}
/// A host that never sleeps has no limit and gives none.
type Place<'a> = Option<SemaphorePermit<'a>>;

/// The time from the last exchange to the next one, in the time of the day.
#[derive(Clone, Copy)]
struct Pause {
    from: SystemTime,
    to: SystemTime,
}
struct Follower {
    sync: SyncManager,
    session: PeerSession,
    interval: Duration,
    /// At least the interval.
    idle: Duration,
    places: Option<Arc<Semaphore>>,
    last: Mutex<Option<Pause>>,
}
impl Follower {
    /// When the next exchange is, if not now. An edit for the peer ends the
    /// pause, but many edits in a row share one exchange. A change of the time
    /// costs a row, so it stays the same for all of them.
    async fn rest(&self) -> Result<Option<Next>> {
        let last = *self.last.lock().unwrap_or_else(PoisonError::into_inner);
        let now = SystemTime::now();
        let Some(pause) = last.filter(|pause| (pause.from..pause.to).contains(&now)) else {
            return Ok(None);
        };
        if !self.sync.has_news(&self.session.remote).await? {
            return Ok(Some(Next::Change(Some(pause.to))));
        }
        let soon = pause.from + self.interval;
        Ok((now < soon).then_some(Next::At(soon)))
    }
}
#[ph_rt::async_trait]
impl Duty for Follower {
    fn name(&self) -> &str {
        &self.session.remote.name
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        if let Some(next) = self.rest().await? {
            return Ok(next);
        }
        let Some(_place) = Followers::place(self.places.as_deref(), budget).await else {
            return Ok(Next::Now);
        };
        // An exchange that fails must not leave the retry in the old pause.
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = None;
        let limit = Duration::from_secs(60);
        let report = self.session.sync_within(limit, budget).await?;
        tracing::debug!(channel=%self.session.remote.id,pushed=report.pushed,applied=report.applied,pending=report.pending,attachments_pending=report.attachments.pending,attachments_failed=report.attachments.failed,"replication cycle");
        if report.paused {
            return Ok(Next::Now);
        }
        // The time since the last change is in the store. So the pause doubles
        // also when the host forgets everything between two exchanges.
        let from = SystemTime::now();
        let files = match report.attachments.next_at {
            _ if report.transferring => Duration::ZERO,
            Some(at) => (SystemTime::UNIX_EPOCH + Duration::from_millis(at))
                .duration_since(from)
                .unwrap_or_default(),
            None => self.idle,
        };
        let pause = report.quiet.min(files).clamp(self.interval, self.idle);
        let to = from + pause;
        *self.last.lock().unwrap_or_else(PoisonError::into_inner) = Some(Pause { from, to });
        Ok(match self.idle > self.interval {
            true => Next::Change(Some(to)),
            false => Next::At(to),
        })
    }
    async fn close(&self) -> Result<()> {
        self.session.stop().await;
        Ok(())
    }
}

/// Asks the server of a declared drive for its ID and its address. The start
/// does not wait for it, because that server can be away.
pub(crate) struct Discovery {
    name: String,
    link: DriveLink,
    remotes: Arc<RemoteDrives>,
    places: Option<Arc<Semaphore>>,
}
impl Discovery {
    pub fn new(link: DriveLink, remotes: &Arc<RemoteDrives>, followers: &Followers) -> Self {
        Self {
            name: format!("powerhouse/drive-links/{}", link.slug),
            link,
            remotes: remotes.clone(),
            places: followers.places.clone(),
        }
    }
}
#[ph_rt::async_trait]
impl Duty for Discovery {
    fn name(&self) -> &str {
        &self.name
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        // The next start knows the drive and does not have this duty.
        const DONE: Next = Next::Change(None);
        if self.remotes.has(&self.link).await {
            return Ok(DONE);
        }
        let Some(_place) = Followers::place(self.places.as_deref(), budget).await else {
            return Ok(Next::Now);
        };
        let peer = match self.link.known().await? {
            Some(peer) => peer,
            None => {
                let answer = budget.stop().run_until_cancelled(self.link.ask()).await;
                let Some(answer) = answer else {
                    return Ok(Next::Now);
                };
                let slug = &self.link.slug;
                let waits = || format!("the drive {slug} waits for its server");
                self.link.keep(answer.with_context(waits)?).await?
            }
        };
        self.remotes.adopt(&self.link, peer).await?;
        Ok(DONE)
    }
}
