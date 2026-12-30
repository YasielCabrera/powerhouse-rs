//! Who gets the next executor.
//!
//! The caller with the fewest executors is next, and equal ones take turns. So
//! a caller with many edits waits for itself, and has all executors if nobody
//! else needs one. The jobs of one caller keep the order in which they came.
//!
//! Edits often end together, because they share a flush. The next ones of their
//! callers come a moment later, and must not find that one caller has taken all
//! executors meanwhile. So for [`BACK`] an executor stays free for a caller that
//! just had one, if it came back in this time before. That is for at most half of
//! the executors, and a caller has a quarter of them in spite of it.
//!
//! Nobody waits without an end. An executor counts as [`AHEAD`] turns. So a
//! caller with a job that runs for minutes gets its next one after that many
//! turns, and one more for each other caller that waits then.
use ph_rt::time::Instant;
use ph_store::Share;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::sync::oneshot;

/// So many turns of others pass a caller for each executor that it has.
const AHEAD: u64 = 16;
/// The time in which a caller usually comes back with its next edit.
const BACK: Duration = Duration::from_millis(100);
/// What an edit that waits needs besides its actions, such as its task.
const EDIT: usize = 16 * 1024;

/// For whom a job runs. It is the caller of [`Share`]. The work of the server
/// itself has no name, and is one more caller.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Caller(Option<Arc<str>>);
impl Caller {
    pub fn now() -> Self {
        Self(Share::now().caller())
    }
    #[cfg(test)]
    pub fn named(name: &str) -> Self {
        Self(Some(name.into()))
    }
}

/// The right to run a job. Dropping it lets the next one in.
pub(crate) struct Executor {
    all: Arc<Executors>,
    caller: Caller,
}
impl Executor {
    pub fn caller(&self) -> &Caller {
        &self.caller
    }
}
impl Drop for Executor {
    fn drop(&mut self) {
        self.all.state().leave(&self.caller);
        self.all.let_in();
    }
}

type Teller = oneshot::Sender<Executor>;
#[derive(Default)]
struct Line {
    used: usize,
    /// The turn in which it got its last executor, or came here.
    last: u64,
    waits: VecDeque<Teller>,
    /// So many of these go before the others.
    first: usize,
    /// When it gave back an executor, or no longer waited for one.
    left: Option<Instant>,
    /// Whether it came within [`BACK`] after that.
    is_quick: bool,
    /// The memory of its edits that wait in no queue.
    bytes: usize,
}
struct State {
    limit: usize,
    free: usize,
    turns: u64,
    lines: BTreeMap<Caller, Line>,
    /// That of all lines.
    bytes: usize,
    /// Whether a task looks again when an executor no longer stays free.
    has_timer: bool,
}
impl Line {
    /// The rest of the time in which this caller can come back.
    fn rest(&self) -> Option<Duration> {
        BACK.checked_sub(self.left?.elapsed())
            .filter(|rest| !rest.is_zero())
    }
    /// The same, if its next edit probably comes now.
    fn comes_back(&self) -> Option<Duration> {
        let is_away = self.used == 0 && self.waits.is_empty();
        self.rest().filter(|_| is_away && self.is_quick)
    }
    /// The turn in which nobody goes before it any more.
    fn due(&self) -> u64 {
        self.last + self.used as u64 * AHEAD
    }
    /// Whether it can have one more executor, if `kept` stay free for others.
    fn fits(&self, free: usize, limit: usize, turns: u64, kept: usize) -> bool {
        let own = self.used < (limit / 4).max(1);
        free > kept || free > 0 && (own || self.due() <= turns)
    }
}
impl State {
    /// How many executors stay free for others than this caller.
    fn kept(&self, caller: Option<&Caller>) -> usize {
        let others = self.lines.iter().filter(|(name, _)| Some(*name) != caller);
        let back = others.filter(|(_, line)| line.comes_back().is_some());
        back.count().min(self.limit / 2)
    }
    fn line(&mut self, caller: &Caller) -> &mut Line {
        let new = Line {
            last: self.turns,
            ..Line::default()
        };
        self.lines.entry(caller.clone()).or_insert(new)
    }
    fn enter(&mut self, caller: &Caller) {
        self.free -= 1;
        self.turns += 1;
        let turn = self.turns;
        let line = self.line(caller);
        line.used += 1;
        line.last = turn;
    }
    fn leave(&mut self, caller: &Caller) {
        self.free += 1;
        let line = self.line(caller);
        line.used -= 1;
        line.left = Some(Instant::now());
    }
    fn ask(&mut self, caller: &Caller) -> &mut Line {
        let line = self.line(caller);
        line.is_quick = line.rest().is_some();
        line
    }
    /// All who come in now. They have their executors already.
    fn next(&mut self, keeps: bool) -> Vec<(Caller, Teller)> {
        let mut next = vec![];
        if self.free == 0 {
            return next;
        }
        self.lines.retain(|_, line| {
            line.used > 0 || line.bytes > 0 || !line.waits.is_empty() || line.rest().is_some()
        });
        // Nobody of these waits, so it stays the same below.
        let kept = if keeps { self.kept(None) } else { 0 };
        loop {
            let waiting = self.lines.iter_mut();
            let waiting = waiting.filter(|(_, line)| !line.waits.is_empty());
            let (free, limit, turns) = (self.free, self.limit, self.turns);
            let ready = waiting.filter(|(_, line)| line.fits(free, limit, turns, kept));
            let Some((caller, line)) = ready.min_by_key(|(_, line)| line.due()) else {
                return next;
            };
            // Those who went away stay in the line until their turn.
            let mut live = std::iter::from_fn(|| {
                line.first = line.first.saturating_sub(1);
                line.waits.pop_front()
            });
            if let Some(teller) = live.find(|teller| !teller.is_closed()) {
                let caller = caller.clone();
                self.enter(&caller);
                next.push((caller, teller));
            }
        }
    }
    /// When to look again, if somebody waits although an executor is free. That
    /// one stayed free for others. If their time ended since then, it is now.
    fn again(&self) -> Option<Duration> {
        let waits = self.free > 0 && self.lines.values().any(|line| !line.waits.is_empty());
        let rest = self.lines.values().filter_map(Line::comes_back);
        waits.then(|| rest.min().unwrap_or_default())
    }
}

pub(crate) struct Executors {
    limit: usize,
    /// For the edits that wait in no queue. One caller can have half of it.
    memory: usize,
    state: Mutex<State>,
}
impl Executors {
    pub fn new(limit: usize, memory: usize) -> Arc<Self> {
        let state = State {
            limit,
            free: limit,
            turns: 0,
            lines: BTreeMap::new(),
            bytes: 0,
            has_timer: false,
        };
        Arc::new(Self {
            limit,
            memory,
            state: Mutex::new(state),
        })
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub fn active(&self) -> usize {
        self.limit - self.state().free
    }
    /// The jobs that wait now.
    pub fn waiting(&self) -> usize {
        let state = self.state();
        let waits = state.lines.values().flat_map(|line| &line.waits);
        waits.filter(|teller| !teller.is_closed()).count()
    }
    /// Give the free executors to those who wait. If some stay free for others,
    /// one task looks again after that time.
    fn let_in(self: &Arc<Self>) {
        if let Some(rest) = self.give(false) {
            let timer = Timer(self.clone());
            ph_rt::spawn(async move {
                let mut rest = Some(rest);
                while let Some(time) = rest {
                    ph_rt::time::sleep(time).await;
                    rest = timer.0.give(true);
                }
            });
        }
    }
    /// The result is when to look again, if nobody else does it.
    fn give(self: &Arc<Self>, is_timer: bool) -> Option<Duration> {
        let mut state = self.state();
        // Without a runtime there is no timer, so no executor stays free.
        let next = state.next(ph_rt::in_runtime());
        let again = state.again().filter(|_| is_timer || !state.has_timer);
        if is_timer || again.is_some() {
            state.has_timer = again.is_some();
        }
        drop(state);
        // The executor of somebody who just went away comes back at once.
        for (caller, teller) in next {
            let all = self.clone();
            drop(teller.send(Executor { all, caller }));
        }
        again
    }
    /// An executor, if this caller can have one now. It does not pass its own
    /// jobs, and the others that wait cannot have it.
    pub fn now(self: &Arc<Self>, caller: &Caller) -> Option<Executor> {
        let mut state = self.state();
        let kept = state.kept(Some(caller));
        let (free, limit, turns) = (state.free, state.limit, state.turns);
        let line = state.ask(caller);
        let fits = line.waits.is_empty() && line.fits(free, limit, turns, kept);
        fits.then(|| {
            state.enter(caller);
            Executor {
                all: self.clone(),
                caller: caller.clone(),
            }
        })
    }
    /// The next executor for this caller. Dropping this leaves the line. A job
    /// that others wait for, because it has places that they need, is `first`
    /// among those of its caller.
    pub async fn turn(self: &Arc<Self>, caller: &Caller, first: bool) -> Executor {
        loop {
            if let Some(executor) = self.now(caller) {
                return executor;
            }
            let (teller, told) = oneshot::channel();
            {
                let mut state = self.state();
                let line = state.ask(caller);
                if first {
                    line.waits.insert(line.first, teller);
                    line.first += 1;
                } else {
                    line.waits.push_back(teller);
                }
            }
            // Somebody can have left since the look above.
            self.let_in();
            // Nobody drops the teller of somebody who still waits.
            if let Ok(executor) = told.await {
                return executor;
            }
        }
    }
    /// The same for an edit of this size that is in no queue. None if it did not
    /// get one in this time, or if too many such edits wait already.
    pub async fn turn_within(
        self: &Arc<Self>,
        limit: Duration,
        caller: &Caller,
        size: usize,
    ) -> Option<Executor> {
        let _memory = self.memory(caller, size)?;
        let turn = self.turn(caller, false);
        let turn = ph_rt::time::timeout(limit, turn).await.ok();
        if turn.is_none() {
            // The edit comes back from the store, and keeps the turn of its caller.
            self.state().line(caller).left = Some(Instant::now());
        }
        turn
    }
    /// The memory of an edit of this size that waits in no queue, until this is
    /// dropped. None if too many wait already.
    pub fn memory<'a>(&'a self, caller: &'a Caller, size: usize) -> Option<Memory<'a>> {
        let bytes = size.saturating_add(EDIT);
        let mut state = self.state();
        let own = state.lines.get(caller).map_or(0, |line| line.bytes);
        let fits = |used: usize, limit: usize| used.saturating_add(bytes) <= limit;
        if !fits(own, self.memory / 2) || !fits(state.bytes, self.memory) {
            return None;
        }
        state.bytes += bytes;
        state.line(caller).bytes += bytes;
        Some(Memory {
            all: self,
            caller,
            bytes,
        })
    }
}
/// Its runtime can end before it. Then the next one who looks starts another.
struct Timer(Arc<Executors>);
impl Drop for Timer {
    fn drop(&mut self) {
        self.0.state().has_timer = false;
    }
}
pub(crate) struct Memory<'a> {
    all: &'a Executors,
    caller: &'a Caller,
    bytes: usize,
}
impl Drop for Memory<'_> {
    fn drop(&mut self) {
        let mut state = self.all.state();
        state.bytes -= self.bytes;
        state.line(self.caller).bytes -= self.bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        pin::Pin,
        task::{Context, Poll, Waker},
    };

    type Waiting = Pin<Box<dyn Future<Output = Executor>>>;
    fn caller(name: &str) -> Caller {
        Caller::named(name)
    }
    fn wait(all: &Arc<Executors>, name: &str, first: bool) -> Waiting {
        let (all, caller) = (all.clone(), caller(name));
        Box::pin(async move { all.turn(&caller, first).await })
    }
    fn poll<T>(waiting: &mut Pin<Box<impl Future<Output = T> + ?Sized>>) -> Option<T> {
        let mut context = Context::from_waker(Waker::noop());
        match waiting.as_mut().poll(&mut context) {
            Poll::Ready(value) => Some(value),
            Poll::Pending => None,
        }
    }
    /// Those who wait, in their order.
    struct Lines(Arc<Executors>, Vec<(&'static str, Waiting)>);
    impl Lines {
        fn ask(&mut self, name: &'static str, first: bool) {
            let mut waiting = wait(&self.0, name, first);
            assert!(poll(&mut waiting).is_none());
            self.1.push((name, waiting));
        }
        /// The one who came in now.
        fn next(&mut self) -> Option<(&'static str, Executor)> {
            let mut waits = self.1.iter_mut().enumerate();
            let (n, executor) = waits.find_map(|(n, (_, wait))| Some((n, poll(wait)?)))?;
            Some((self.1.remove(n).0, executor))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_time_that_ends_between_two_looks_is_not_lost() {
        let all = Executors::new(2, 0);
        // The second one comes back fast, so an executor stays free for it.
        let _held = all.now(&caller("a")).unwrap();
        for _ in 0..2 {
            drop(all.now(&caller("b")).unwrap());
        }
        let (teller, _told) = oneshot::channel();
        all.state().ask(&caller("a")).waits.push_back(teller);
        assert!(all.state().next(true).is_empty());
        tokio::time::advance(BACK).await;
        assert_eq!(all.state().again(), Some(Duration::ZERO));
        assert_eq!(all.state().next(true).len(), 1);
        assert_eq!(all.state().again(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn the_caller_with_the_fewest_executors_is_next() {
        let all = Executors::new(3, 0);
        // One caller alone has all of them.
        let mut held: Vec<_> = (0..3).filter_map(|_| all.now(&caller("a"))).collect();
        assert_eq!((held.len(), all.active()), (3, 3));
        assert!(all.now(&caller("b")).is_none());
        let mut lines = Lines(all.clone(), vec![]);
        for name in ["a", "a", "b", "b", "c"] {
            lines.ask(name, false);
        }
        let mut order = vec![];
        for _ in 0..5 {
            held.remove(0);
            let (name, executor) = lines.next().unwrap();
            assert!(lines.next().is_none());
            order.push(name);
            held.push(executor);
        }
        assert_eq!(order, ["b", "c", "a", "b", "a"]);
        held.clear();
        assert_eq!(all.active(), 0);
        tokio::time::advance(BACK).await;
        assert!(all.state().next(true).is_empty());
        assert!(all.state().lines.is_empty());
    }

    /// Takes an executor and gives it back, twice in a short time.
    fn hurry(all: &Arc<Executors>, name: &str) {
        for _ in 0..2 {
            drop(all.now(&caller(name)).unwrap());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_executor_stays_free_for_a_caller_that_comes_back() {
        let all = Executors::new(8, 0);
        let now = |name: &str| all.now(&caller(name));
        for name in ["b", "c", "d", "e", "f", "g"] {
            hurry(&all, name);
        }
        // At most half of them, however many callers can come back.
        let mut held: Vec<_> = std::iter::from_fn(|| now("a")).collect();
        assert_eq!(held.len(), 4);
        let mut lines = Lines(all.clone(), vec![]);
        for _ in 0..3 {
            lines.ask("a", false);
        }
        assert_eq!(all.waiting(), 3);
        let back = [now("b").unwrap(), now("c").unwrap()];
        // The others do not come back, and nothing else happens meanwhile.
        tokio::time::sleep(BACK / 2).await;
        assert!(lines.next().is_none());
        tokio::time::sleep(BACK / 2 + Duration::from_millis(2)).await;
        held.extend([lines.next().unwrap().1, lines.next().unwrap().1]);
        assert!(lines.next().is_none());
        drop((held, back));
        tokio::time::sleep(BACK).await;
        assert!(!all.state().has_timer);
    }

    /// Many callers with one edit each do not come back.
    #[tokio::test(start_paused = true)]
    async fn no_executor_stays_free_after_the_first_edit_of_a_caller() {
        let all = Executors::new(8, 0);
        for n in 0..100 {
            drop(all.now(&caller(&n.to_string())).unwrap());
        }
        let held: Vec<_> = std::iter::from_fn(|| all.now(&caller("a"))).collect();
        assert_eq!(held.len(), 8);
    }

    /// Another caller comes back again and again.
    #[tokio::test(start_paused = true)]
    async fn an_executor_does_not_stay_free_for_ever() {
        let all = Executors::new(2, 0);
        hurry(&all, "b");
        let mut held = all.now(&caller("b"));
        let _long = all.now(&caller("a")).unwrap();
        let mut lines = Lines(all.clone(), vec![]);
        lines.ask("a", false);
        let mut turns = 0;
        let found = loop {
            drop(held.take());
            if let Some((name, _)) = lines.next() {
                break name;
            }
            held = Some(all.now(&caller("b")).unwrap());
            turns += 1;
            assert!(turns <= AHEAD);
        };
        assert_eq!(found, "a");
        assert!(turns > AHEAD / 2, "{turns}");
    }

    /// Nobody wakes them for nothing.
    #[tokio::test(start_paused = true)]
    async fn many_jobs_that_wait_cost_nothing() {
        #[derive(Default)]
        struct Count(std::sync::atomic::AtomicUsize);
        impl std::task::Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let all = Executors::new(1, 0);
        let held = all.now(&caller("a"));
        let count = Arc::new(Count::default());
        let waker = Waker::from(count.clone());
        let mut waits: Vec<_> = (0..10_000).map(|_| wait(&all, "a", false)).collect();
        for waiting in &mut waits {
            let first = waiting.as_mut().poll(&mut Context::from_waker(&waker));
            assert!(first.is_pending());
        }
        tokio::time::sleep(BACK * 100).await;
        let wakes = || count.0.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!((wakes(), all.waiting()), (0, 10_000));
        drop(held);
        assert_eq!((wakes(), all.waiting()), (1, 9_999));
    }

    /// One job of `a` never ends, and there always is somebody with none.
    #[tokio::test(start_paused = true)]
    async fn a_caller_with_a_long_job_still_gets_its_turn() {
        let all = Executors::new(2, 0);
        let _long = all.now(&caller("a")).unwrap();
        let mut held = all.now(&caller("b")).unwrap();
        let mut lines = Lines(all, vec![]);
        for name in ["a", "b", "c", "d"] {
            lines.ask(name, false);
        }
        let mut turns = vec![];
        for _ in 0..100 {
            drop(held);
            let (name, executor) = lines.next().unwrap();
            lines.ask(name, false);
            turns.push(name);
            held = executor;
        }
        let of = |name| turns.iter().filter(|turn| **turn == name).count();
        assert!((4..=7).contains(&of("a")), "{turns:?}");
        for name in ["b", "c", "d"] {
            assert!(of(name) >= 30, "{turns:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_job_that_others_wait_for_is_the_first_of_its_caller() {
        let all = Executors::new(1, 0);
        let held = all.now(&caller("a")).unwrap();
        let mut lines = Lines(all, vec![]);
        for (name, first) in [("a", false), ("a", true), ("a", true), ("b", false)] {
            lines.ask(name, first);
        }
        let mut next = |n: usize| poll(&mut lines.1[n].1);
        drop(held);
        // The other caller has a turn too. The ones that others wait for keep their
        // order, and the one that came first is last.
        for n in [1, 3, 2] {
            assert!(next(0).is_none());
            drop(next(n).unwrap());
        }
        assert!(next(0).is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_caller_that_goes_away_loses_no_executor() {
        let all = Executors::new(1, 0);
        let held = all.now(&caller("a")).unwrap();
        let gone = wait(&all, "a", false);
        let mut lines = Lines(all.clone(), vec![]);
        for name in ["b", "c"] {
            lines.ask(name, false);
        }
        // One before it came, one that has its executor and does not know.
        drop(gone);
        drop(held);
        drop(lines.1.remove(0));
        drop(lines.next().unwrap());
        assert_eq!(all.active(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn an_edit_waits_only_for_a_short_time_and_with_little_memory() {
        const LIMIT: Duration = Duration::from_secs(1);
        let all = Executors::new(1, 8 * EDIT);
        let (a, b, c) = (caller("a"), caller("b"), caller("c"));
        let held = all.now(&a).unwrap();
        assert!(all.turn_within(LIMIT, &a, 0).await.is_none());
        // Half of the memory is for one caller.
        assert!(all.turn_within(LIMIT, &a, 4 * EDIT).await.is_none());
        let mut first = Box::pin(all.turn_within(LIMIT, &a, 3 * EDIT));
        assert!(poll(&mut first).is_none());
        let mut full = Box::pin(all.turn_within(LIMIT, &a, 0));
        assert!(poll(&mut full).unwrap().is_none());
        let mut second = Box::pin(all.turn_within(LIMIT, &b, 3 * EDIT));
        assert!(poll(&mut second).is_none());
        let mut third = Box::pin(all.turn_within(LIMIT, &c, 0));
        assert!(poll(&mut third).unwrap().is_none());
        // One that waited too long keeps the turn of its caller for a moment.
        assert!(all.state().line(&a).left.is_some());
        drop(held);
        assert!(first.await.is_some());
        assert!(second.await.is_some());
        let state = all.state();
        assert_eq!((state.bytes, state.free), (0, 1));
    }
}
