//! Work that nobody asks for with a request, such as the deletion of old rows
//! or the next poll of another server.
//!
//! A program that runs all the time gives such work an endless loop. A
//! serverless host cannot, because it sleeps between two requests. There
//! somebody has to call the work, and has to know when. So each kind of work is
//! a [`Duty`]: it does one limited [`pass`](Duty::pass), and then says when it
//! is due again. [`run`] makes the endless loop of a native program from it.
//!
//! # Rules for a duty
//!
//! - A pass can end anywhere, because the host can end at any time. What it did
//!   is in the store, and the rest is still there for the next pass. A place in
//!   a long list may be only in memory, if beginning again does no harm.
//! - Count the work with the [`Budget`]. Its end time alone is not enough,
//!   because the clock of a Worker stands still while code runs.
//! - Each pass does at least one step, also with the smallest budget. Look at
//!   [`Budget::spent`] after a step, not before the first one.
//! - Nobody drops a pass in the middle. When the host stops, it cancels
//!   [`Budget::stop`]. The pass then ends at the next good place, never inside
//!   a commit.
//! - A pass can come too early, too late or twice.
//! - Several processes can share one store. Then only one of them runs the
//!   duty at a time, see [`Turns`]. A duty that looks after the process itself
//!   says so with [`Duty::place`].
use crate::{
    async_trait,
    time::{Duration, Instant, SystemTime, sleep},
    yield_now,
};
use anyhow::Result;
use std::{
    any::Any,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};
use tokio::sync::watch;
pub use tokio_util::sync::CancellationToken;

/// One kind of work without a request.
#[async_trait]
pub trait Duty: Send + Sync + 'static {
    /// The name for the log and the operator. It stays the same after a
    /// restart, so a host can store the next time of the duty under it.
    fn name(&self) -> &str;
    /// Do some of the work that is due, and say when to come back. After an
    /// error the host waits a little and tries again.
    async fn pass(&self, budget: &Budget) -> Result<Next>;
    /// Ends when something in this process made work, such as a command of an
    /// operator. The next pass is then due at once. The news must not get lost
    /// if nobody waits here at that moment, and the wait can be given up.
    async fn woken(&self) {
        std::future::pending().await
    }
    /// Work can go on after the pass that began it, such as the run of a
    /// workflow. This waits until some of it ended, so that another pass has
    /// something to do. After `stop` it waits until all of it is at a place
    /// where another process can go on. False if nothing goes on any more.
    ///
    /// Only a host that can freeze after its last pass needs this.
    async fn settle(&self, _stop: &CancellationToken) -> bool {
        false
    }
    /// The host begins no pass for now: another process has the duty, the store
    /// is closed, or a call that ran it ended. What the duty keeps in memory
    /// for the next pass can go.
    fn idle(&self) {}
    /// The host stops the duty. Another pass can only follow if the host begins
    /// again.
    async fn close(&self) -> Result<()> {
        Ok(())
    }
    /// Whether the duty itself stops work that ends the program again and again.
    /// A host sets every other duty aside then, for a longer time each time.
    fn gives_up(&self) -> bool {
        false
    }
    /// Whether the duty only reads the store. Any other one stops while the
    /// store is closed, see [`Changes::closed_when`].
    fn only_reads(&self) -> bool {
        false
    }
    /// Where the duty runs when several processes share one store.
    fn place(&self) -> Place {
        Place::Store
    }
}

/// Which processes run a duty, see [`Duty::place`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    /// One process for all of them, because the work is in the store.
    Store,
    /// Each process, because the work is in its memory or on its disk.
    Process,
}

/// Decides which process runs a duty when several of them share one store.
#[async_trait]
pub trait Turns: Send + Sync + 'static {
    /// Waits until it is the turn of this process, and gives up when nobody
    /// waits any more.
    async fn take(&self, duty: &str) -> Arc<dyn Turn>;
    /// Something here made work for a duty that another process runs.
    async fn wake(&self, duty: &str);
}
/// What a pass is on this platform.
#[cfg(not(target_arch = "wasm32"))]
pub type Pass<'a> = futures::future::BoxFuture<'a, Result<Next>>;
/// What a pass is on this platform. In a browser it stays on one thread.
#[cfg(target_arch = "wasm32")]
pub type Pass<'a> = futures::future::LocalBoxFuture<'a, Result<Next>>;
/// The time in which this process runs one duty.
#[async_trait]
pub trait Turn: Send + Sync + 'static {
    /// Cancelled when another process can have the duty. A pass that still runs
    /// then can commit nothing more.
    fn over(&self) -> CancellationToken;
    /// Runs one pass, so that its commits count only during this turn.
    fn pass<'a>(&'a self, work: Pass<'a>) -> Pass<'a>;
    /// Ends when another process called [`Turns::wake`] for the duty.
    async fn woken(&self);
    /// Another process can have the duty at once.
    async fn give_back(&self);
}

tokio::task_local! {
    static HOLDER: Holder;
}
/// The turn that some work belongs to. The store of the host looks at it, and
/// takes no commit of a turn that is over.
///
/// It belongs to the task. A task that another one spawns has none, and its
/// commits then count without the turn. So each task that writes for its caller
/// gets it with [`Holder::now`] and [`Holder::hold`]. A task that does the work of
/// others, such as their accepted writes, must not have it.
#[derive(Clone, Default)]
pub struct Holder(Option<Arc<dyn Any + Send + Sync>>);
impl Holder {
    /// What the host knows about the turn.
    pub fn of<T: Any + Send + Sync>(turn: Arc<T>) -> Self {
        Self(Some(turn))
    }
    /// That of this task.
    pub fn now() -> Self {
        HOLDER.try_with(Clone::clone).unwrap_or_default()
    }
    /// What the host gave to [`Holder::of`].
    pub fn turn<T: Any + Send + Sync>(self) -> Option<Arc<T>> {
        self.0?.downcast().ok()
    }
    /// Do this work for the turn.
    pub fn hold<F: Future>(self, work: F) -> impl Future<Output = F::Output> {
        HOLDER.scope(self, work)
    }
}

/// When a duty is due again. [`Duty::woken`] can always be earlier.
///
/// The times are times of the day, because an [`Instant`] begins again when a
/// serverless host wakes up. They stay good after a restart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Next {
    /// More work is there already.
    Now,
    /// At this time.
    At(SystemTime),
    /// After the next commit that adds to the log of the store, or at this time
    /// if it is earlier. The host owns the store, so it knows about each commit
    /// without a task that waits for it.
    Change(Option<SystemTime>),
}
impl Next {
    /// After this time, counted from now.
    pub fn after(time: Duration) -> Self {
        Self::At(later(time))
    }
    /// After the next commit, but not later than this, counted from now.
    pub fn change_within(time: Duration) -> Self {
        Self::Change(Some(later(time)))
    }
    /// The time at which the duty is due without a commit.
    pub fn at(self) -> Option<SystemTime> {
        match self {
            Self::Now => Some(SystemTime::UNIX_EPOCH),
            Self::At(at) => Some(at),
            Self::Change(at) => at,
        }
    }
    /// The earlier of both, for a duty with two kinds of work.
    #[must_use]
    pub fn or(self, other: Self) -> Self {
        let at = match (self.at(), other.at()) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        match (self, other) {
            (Self::Now, _) | (_, Self::Now) => Self::Now,
            (Self::At(a), Self::At(b)) => Self::At(a.min(b)),
            _ => Self::Change(at),
        }
    }
}
fn later(time: Duration) -> SystemTime {
    let now = SystemTime::now();
    // The longest time that both hosts can add.
    now.checked_add(time)
        .unwrap_or(now + Duration::from_secs(100 * 365 * 24 * 60 * 60))
}

/// The beginning of a wait that can be long.
///
/// The clock of the timers stands still while the computer sleeps, and somebody
/// can set the time of the day back. So a wait is over as soon as it has passed
/// on one of both.
#[derive(Clone, Copy, Debug)]
pub struct Moment {
    timers: Instant,
    day: SystemTime,
}
impl Moment {
    /// A wait begins.
    pub fn now() -> Self {
        Self {
            timers: Instant::now(),
            day: SystemTime::now(),
        }
    }
    /// What is left of a wait that began here.
    pub fn rest(&self, wait: Duration) -> Duration {
        rest(wait, self.timers.elapsed(), self.day, SystemTime::now())
    }
}
/// What is left of a wait after `timers` on the clock of the timers. `began` and
/// `now` are times of the day.
fn rest(wait: Duration, timers: Duration, began: SystemTime, now: SystemTime) -> Duration {
    let day = now.duration_since(began).unwrap_or_default();
    wait.saturating_sub(timers.max(day))
}
/// The longest sleep before another look at the time of the day.
const PART: Duration = Duration::from_secs(15);
/// Ends when it is `at`.
async fn due(at: SystemTime) {
    let began = Moment::now();
    let wait = at.duration_since(began.day).unwrap_or_default();
    loop {
        let rest = began.rest(wait);
        if rest.is_zero() {
            return;
        }
        sleep(rest.min(PART)).await;
    }
}

/// How much one pass may do. The work counts itself here.
#[derive(Debug)]
pub struct Budget {
    items: Arc<AtomicU64>,
    rows: Arc<AtomicU64>,
    end: Option<Instant>,
    stop: CancellationToken,
}
impl Budget {
    /// So many items, such as documents or runs, and so many rows of the store.
    pub fn new(items: u64, rows: u64) -> Self {
        Self {
            items: Arc::new(items.into()),
            rows: Arc::new(rows.into()),
            end: None,
            stop: CancellationToken::new(),
        }
    }
    /// Only [`Budget::stop`] ends such a pass. For a host that runs each duty in
    /// a task of its own.
    pub fn unlimited() -> Self {
        Self::new(u64::MAX, u64::MAX)
    }
    /// Also end at this time. In a Worker this works only together with the
    /// other limits.
    #[must_use]
    pub fn until(mut self, end: Instant) -> Self {
        self.end = Some(end);
        self
    }
    /// The same budget, which ends at the latest after this time. Both count the
    /// work together.
    #[must_use]
    pub fn within(&self, time: Duration) -> Self {
        let end = Instant::now() + time;
        let end = self.end.map_or(end, |known| known.min(end));
        self.ended_by(self.stop.clone()).until(end)
    }
    /// End when the host cancels this.
    #[must_use]
    pub fn stopped_by(mut self, stop: CancellationToken) -> Self {
        self.stop = stop;
        self
    }
    /// The same budget with another token for its end, such as a child of
    /// [`Budget::stop`]. Both count the work together.
    #[must_use]
    pub fn ended_by(&self, stop: CancellationToken) -> Self {
        Self {
            items: self.items.clone(),
            rows: self.rows.clone(),
            end: self.end,
            stop,
        }
    }
    /// One item is done.
    pub fn item(&self) {
        take(&self.items, 1);
    }
    /// So many rows were read or written.
    pub fn rows(&self, count: usize) {
        take(&self.rows, count as u64);
    }
    /// The rows to ask for in one read: at most `most`, and at least one.
    pub fn page(&self, most: u32) -> u32 {
        let left = u32::try_from(self.rows.load(Relaxed)).unwrap_or(u32::MAX);
        most.min(left).max(1)
    }
    /// The items to begin with at once: at most `most`, and at least one.
    pub fn batch(&self, most: usize) -> usize {
        let left = usize::try_from(self.items.load(Relaxed)).unwrap_or(usize::MAX);
        most.min(left).max(1)
    }
    /// Whether the pass has to end. If work is left, the duty returns
    /// [`Next::Now`].
    pub fn spent(&self) -> bool {
        self.items.load(Relaxed) == 0
            || self.rows.load(Relaxed) == 0
            || self.end.is_some_and(|end| Instant::now() >= end)
            || self.stop.is_cancelled()
    }
    /// Cancelled when the host stops. A long wait inside a pass ends with it.
    pub fn stop(&self) -> &CancellationToken {
        &self.stop
    }
}
fn take(from: &AtomicU64, count: u64) {
    let _ = from.try_update(Relaxed, Relaxed, |left| {
        (left != u64::MAX).then(|| left.saturating_sub(count))
    });
}

/// Run several duties that belong together. If one fails, the others end after
/// their pass, and the caller begins again with all of them.
pub async fn run_all(
    duties: &[Arc<dyn Duty>],
    changes: &Changes,
    stop: &CancellationToken,
) -> Result<()> {
    let stop = stop.child_token();
    let all = duties.iter().map(|duty| async {
        let ended = run(&**duty, changes, &stop).await;
        if ended.is_err() {
            stop.cancel();
        }
        ended
    });
    futures::future::join_all(all).await.into_iter().collect()
}

/// Tells the duties of this process that the log of the store grew. All clones
/// are the same.
#[derive(Clone, Default)]
pub struct Changes {
    news: watch::Sender<()>,
    turns: Arc<OnceLock<Arc<dyn Turns>>>,
    closed: Arc<OnceLock<Box<dyn Fn() -> bool + Send + Sync>>>,
}
impl std::fmt::Debug for Changes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let shared = self.turns.get().is_some();
        f.debug_struct("Changes").field("shared", &shared).finish()
    }
}
impl Changes {
    /// Call this after each commit that adds to the log.
    pub fn tell(&self) {
        self.news.send_replace(());
    }
    /// Sees each change from now on. Several of them count as one.
    pub fn listen(&self) -> watch::Receiver<()> {
        self.news.subscribe()
    }
    /// Other processes work with the same store, and `turns` decides who runs a
    /// duty. Call this before the first duty runs. Only the first call counts.
    pub fn share(&self, turns: Arc<dyn Turns>) {
        let _ = self.turns.set(turns);
    }
    /// The store refuses every change while this is true, so no duty begins a
    /// pass that writes. Only the first call counts.
    pub fn closed_when(&self, closed: impl Fn() -> bool + Send + Sync + 'static) {
        let _ = self.closed.set(Box::new(closed));
    }
    /// Whether the store refuses every change now.
    pub fn are_closed(&self) -> bool {
        self.closed.get().is_some_and(|closed| closed())
    }
    /// Whether this duty has to wait until the store takes changes again.
    pub fn holds(&self, duty: &dyn Duty) -> bool {
        self.are_closed() && !duty.only_reads()
    }
}
/// The pause before another look at a closed store.
const CLOSED: Duration = Duration::from_secs(5);

/// Run passes with these budgets until no more work is there already.
pub async fn settle(duty: &dyn Duty, budget: impl Fn() -> Budget) -> Result<Next> {
    loop {
        let next = duty.pass(&budget()).await?;
        if next != Next::Now {
            return Ok(next);
        }
        yield_now().await;
    }
}

/// Run a duty until `stop`: sleep until it is due, and wake up earlier when
/// something happens. An error ends this, and the caller decides when to begin
/// again.
///
/// A program with an open store and nothing else to pay for runs each duty like
/// this, in a task of its own. So a long pass holds up no other duty.
///
/// If other processes share the store, this waits for the turn of this one.
pub async fn run(duty: &dyn Duty, changes: &Changes, stop: &CancellationToken) -> Result<()> {
    let shared = changes.turns.get();
    match shared.filter(|_| duty.place() == Place::Store) {
        Some(turns) => run_in_turn(duty, changes, stop, &**turns).await?,
        None => run_here(duty, changes, stop, None).await?,
    }
    duty.close().await
}
async fn run_in_turn(
    duty: &dyn Duty,
    changes: &Changes,
    stop: &CancellationToken,
    turns: &dyn Turns,
) -> Result<()> {
    // Each call is a commit, and a duty can have a reason to run all the time.
    const PAUSE: Duration = Duration::from_millis(250);
    let mut called: Option<Instant> = None;
    while !stop.is_cancelled() {
        if changes.holds(duty) {
            stop.run_until_cancelled(sleep(CLOSED)).await;
            continue;
        }
        let woken = async {
            if let Some(called) = called {
                sleep(PAUSE.saturating_sub(called.elapsed())).await;
            }
            duty.woken().await
        };
        let turn = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            turn = turns.take(duty.name()) => turn,
            () = woken => {
                turns.wake(duty.name()).await;
                called = Some(Instant::now());
                continue;
            }
        };
        let (over, end) = (turn.over(), stop.child_token());
        let work = run_here(duty, changes, &end, Some(&*turn));
        tokio::pin!(work);
        let ended = tokio::select! {
            biased;
            ended = &mut work => ended,
            () = over.cancelled() => {
                end.cancel();
                work.await
            }
        };
        duty.idle();
        // Without the turn the store refuses what the pass still had to write.
        // The next turn does it.
        if !over.is_cancelled() {
            turn.give_back().await;
            return ended;
        }
    }
    Ok(())
}
async fn run_here(
    duty: &dyn Duty,
    changes: &Changes,
    stop: &CancellationToken,
    turn: Option<&dyn Turn>,
) -> Result<()> {
    let mut news = changes.listen();
    while !stop.is_cancelled() {
        if changes.holds(duty) {
            duty.idle();
            stop.run_until_cancelled(sleep(CLOSED)).await;
            continue;
        }
        let budget = Budget::unlimited().stopped_by(stop.clone());
        let pass = match turn {
            Some(turn) => turn.pass(duty.pass(&budget)).await,
            None => duty.pass(&budget).await,
        };
        let next = match pass {
            Err(_) if stop.is_cancelled() => break,
            next => next?,
        };
        if next == Next::Now {
            yield_now().await;
            continue;
        }
        let at = next.at();
        let called = async {
            match turn {
                Some(turn) => turn.woken().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = stop.cancelled() => {}
            () = duty.woken() => {}
            () = called => {}
            Ok(()) = news.changed(), if matches!(next, Next::Change(_)) => {}
            () = due(at.unwrap_or(SystemTime::UNIX_EPOCH)), if at.is_some() => {}
        }
        // A change from now on is news after the next pass. After `Now` this is
        // not reached, because a pass goes on with what the last one read.
        news.mark_unchanged();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_part_of_a_budget_counts_with_the_whole_one() {
        const HOUR: Duration = Duration::from_secs(3600);
        let whole = Budget::new(2, u64::MAX);
        whole.within(HOUR).item();
        assert!(whole.within(Duration::ZERO).spent() && !whole.spent());
        whole.within(HOUR).item();
        assert!(whole.spent());
        // It does not go on after the end of the whole one.
        let ended = Budget::unlimited().until(Instant::now());
        assert!(ended.within(HOUR).spent());
        let stopped = Budget::unlimited();
        let part = stopped.within(HOUR);
        stopped.stop().cancel();
        assert!(part.spent());
    }

    #[test]
    fn a_wait_ends_on_the_clock_that_is_first() {
        const HOUR: Duration = Duration::from_secs(3600);
        let (minute, began) = (HOUR / 60, SystemTime::now());
        // Both clocks go on.
        assert_eq!(rest(8 * HOUR, HOUR, began, began + HOUR), 7 * HOUR);
        // The computer slept, or somebody set the time of the day forward.
        let morning = began + 7 * HOUR;
        assert_eq!(rest(8 * HOUR, HOUR, began, morning), HOUR);
        assert!(rest(8 * HOUR, HOUR, began, morning + HOUR).is_zero());
        // Somebody set it back.
        assert_eq!(rest(2 * minute, minute, began, began - HOUR), minute);
        assert!(rest(minute, minute, began, began - HOUR).is_zero());
    }
}
