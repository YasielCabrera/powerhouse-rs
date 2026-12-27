//! The work that no request asks for. It runs after a request and when the
//! alarm of the object comes, each time up to a limit.
//!
//! An object that waits for a timer cannot sleep, so nothing here waits for
//! the time at which a duty is due. [`Work::settle`] tells when that is, and
//! the alarm then calls it again. The store has these times, so a start does
//! not run every duty.
use anyhow::Result;
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use ph_rt::{
    duty::{Budget, CancellationToken, Changes, Duty, Next},
    time::{Duration, SystemTime, UNIX_EPOCH, sleep},
};
use ph_sdk::Reactor;
use ph_store::{Commit, Store};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::watch::Receiver;

/// What one pass may do: documents, runs or files, and rows of the store.
const ITEMS: u64 = 100;
const ROWS: u64 = 2_000;
/// The passes of one duty in one round. More work waits for the next alarm.
const PASSES: usize = 100;
/// The time for all duties in one round. A pass that waits for another server
/// then ends too.
const TIME: Duration = Duration::from_secs(30);
/// The pause after an error. It doubles with each further one.
const PAUSE: Duration = Duration::from_secs(10);
const LONGEST_PAUSE: Duration = Duration::from_secs(60 * 60);
/// The pause of a duty that ended the program again and again. It doubles too.
const ASIDE: Duration = Duration::from_secs(60 * 60);
const LONGEST_ASIDE: Duration = Duration::from_secs(24 * 60 * 60);
/// How often to look for work that nobody tells about.
const LOOK: Duration = Duration::from_secs(1);
/// The next round for work that did not get done in this one.
const AGAIN: Duration = Duration::from_secs(1);

const NAMESPACE: &str = "runtime.duties";
const KEY: &str = "state";

/// What the store has about the duties.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct Times {
    /// An alarm began a round which did not end yet, or work of a duty goes on
    /// after its pass.
    working: bool,
    duties: BTreeMap<String, Time>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct Time {
    /// Milliseconds since 1970. Without it, the duty waits for a commit, and
    /// has to look once after each start.
    #[serde(skip_serializing_if = "Option::is_none")]
    at: Option<u64>,
    /// Errors in a row.
    #[serde(skip_serializing_if = "none")]
    failures: u32,
    /// How often it was set aside in a row.
    #[serde(skip_serializing_if = "none")]
    crashes: u32,
}
fn none(count: &u32) -> bool {
    *count == 0
}
fn millis(at: SystemTime) -> u64 {
    let time = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(time.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}
/// Double the pause for each one after the first.
fn pause(first: Duration, longest: Duration, count: u32) -> Duration {
    let factor = 1_u32
        .checked_shl(count.saturating_sub(1))
        .unwrap_or(u32::MAX);
    first.saturating_mul(factor).min(longest)
}
async fn stored(store: &dyn Store) -> Result<Times> {
    let value = store.get(NAMESPACE, KEY).await?.value;
    Ok(value
        .map(serde_json::from_value)
        .transpose()?
        .unwrap_or_default())
}
/// Whether the last run of the program ended in the middle of an alarm.
pub async fn was_cut(store: &dyn Store) -> Result<bool> {
    Ok(stored(store).await?.working)
}

/// A duty and its place.
struct Turn {
    duty: Arc<dyn Duty>,
    next: Next,
    /// The log grew since the last pass began.
    grew: bool,
    running: bool,
    /// In this round.
    passes: usize,
    failures: u32,
    crashes: u32,
}
impl Turn {
    fn new(duty: Arc<dyn Duty>, times: &Times) -> Self {
        let time = times.duties.get(duty.name()).cloned().unwrap_or_default();
        let at = |at| Next::At(UNIX_EPOCH + Duration::from_millis(at));
        Self {
            duty,
            next: time.at.map_or(Next::Now, at),
            grew: false,
            running: false,
            passes: 0,
            failures: time.failures,
            crashes: time.crashes,
        }
    }
    /// What becomes due after `began` waits for the alarm. Otherwise a duty with
    /// a short pause would keep the object awake.
    fn is_due(&self, began: SystemTime) -> bool {
        self.is_free() && self.has_work(began)
    }
    fn is_free(&self) -> bool {
        !self.running && self.passes < PASSES
    }
    fn has_work(&self, began: SystemTime) -> bool {
        let due = self.next.at().is_some_and(|at| at <= began);
        // Nothing wakes a duty that ended the program.
        let woken = || self.crashes == 0 && self.duty.woken().now_or_never().is_some();
        due || matches!(self.next, Next::Change(_)) && self.grew || woken()
    }
    /// Begin a pass. It gives back the duty, and when it is due again.
    fn begin(
        &mut self,
        stop: &CancellationToken,
        reactor: &Reactor,
    ) -> impl Future<Output = Ended> + use<> {
        (self.running, self.grew) = (true, false);
        self.passes += 1;
        let (duty, reactor) = (self.duty.clone(), reactor.clone());
        let stop = stop.clone();
        async move {
            let work = passes(duty.as_ref(), reactor.is_careful(), &stop);
            let next = reactor.watch_duty(duty.name(), work).await.flatten();
            if let Err(error) = &next
                && !stop.is_cancelled()
            {
                tracing::warn!(duty = duty.name(), "background work failed: {error:#}");
            }
            let cut = next.is_err() && stop.is_cancelled();
            (duty, next.ok(), cut)
        }
    }
    fn end(&mut self, next: Option<Next>, cut: bool) {
        self.running = false;
        self.next = match next {
            Some(next) => {
                (self.failures, self.crashes) = (0, 0);
                next
            }
            // The end of the round is no error of the duty.
            None if cut => Next::after(PAUSE),
            None => {
                self.failures = self.failures.saturating_add(1);
                Next::after(pause(PAUSE, LONGEST_PAUSE, self.failures))
            }
        };
    }
    fn time(&self) -> Time {
        let at = match self.next {
            Next::At(at) => Some(millis(at)),
            Next::Now | Next::Change(_) => None,
        };
        Time {
            at,
            failures: self.failures,
            crashes: self.crashes,
        }
    }
    /// When it is due without a commit.
    fn due(&self) -> Option<SystemTime> {
        if matches!(self.next, Next::Change(_)) && self.grew {
            return Next::Now.at();
        }
        self.next.at()
    }
}
/// Run a pass. In careful mode this also waits for the work that goes on after
/// it, and runs the passes that follow. If that work ends the program, the next
/// start then knows the duty.
async fn passes(duty: &dyn Duty, careful: bool, stop: &CancellationToken) -> Result<Next> {
    loop {
        let budget = Budget::new(ITEMS, ROWS).stopped_by(stop.clone());
        let next = duty.pass(&budget).await?;
        if !careful {
            return Ok(next);
        }
        let mut rest = duty.settle(stop);
        match rest.as_mut().now_or_never() {
            Some(false) => return Ok(next),
            Some(true) => {}
            None => {
                if !rest.await {
                    // It stopped in the middle.
                    return Ok(Next::Now);
                }
            }
        }
    }
}
/// The duty, when it is due again if it did not fail, and whether it failed
/// only because the round ended.
type Ended = (Arc<dyn Duty>, Option<Next>, bool);

/// All duties of a server.
pub struct Work {
    duties: Box<dyn Fn() -> Vec<Arc<dyn Duty>>>,
    turns: Vec<Turn>,
    /// `duties` gives another list now.
    news: Receiver<()>,
    /// The log of the store grew.
    growth: Receiver<()>,
    reactor: Reactor,
    times: Times,
    /// The store has these.
    stored: Times,
}
impl Work {
    pub async fn open(
        duties: impl Fn() -> Vec<Arc<dyn Duty>> + 'static,
        news: &Changes,
        reactor: Reactor,
    ) -> Result<Self> {
        let (news, growth) = (news.listen(), reactor.growth().listen());
        let stored = stored(reactor.store().as_ref()).await?;
        let mut times = stored.clone();
        let first = duties();
        let gives_up = |name: &String| {
            let duty = first.iter().find(|duty| duty.name() == name);
            duty.is_some_and(|duty| duty.gives_up())
        };
        let mut aside = reactor.take_set_aside();
        aside.retain(|name| !gives_up(name));
        for name in &aside {
            let time = times.duties.entry(name.clone()).or_default();
            time.crashes = time.crashes.saturating_add(1);
            let wait = pause(ASIDE, LONGEST_ASIDE, time.crashes);
            time.at = Next::after(wait).at().map(millis);
        }
        let turn = |duty| Turn::new(duty, &times);
        let mut work = Self {
            turns: first.into_iter().map(turn).collect(),
            duties: Box::new(duties),
            news,
            growth,
            reactor,
            times,
            stored,
        };
        // Another duty can end the program in the first round.
        if !aside.is_empty() {
            work.save().await?;
        }
        Ok(work)
    }
    /// An alarm begins a round. If the program ends in the middle, the next
    /// start knows that it was not idle.
    pub async fn begin_alarm(&mut self) -> Result<()> {
        // The times of a new duty must not get lost.
        self.look();
        self.times.working = true;
        self.save().await
    }
    /// Whether no duty has work that goes on after its pass.
    pub fn rests(&self) -> bool {
        !self.times.working
    }
    /// Run the duties that are due until none is, or until a limit. They run
    /// side by side, so that one which waits for another server holds up no
    /// other. As long as `busy`, a job runs, and duties can become due at its
    /// end. The same holds for work of a duty that goes on after its pass, but
    /// the limit does not end it. The answer is the time of the next round in
    /// milliseconds since 1970, or none if only a commit can bring work.
    pub async fn settle(&mut self, busy: impl Fn() -> bool) -> Option<u64> {
        let done = self.round(&busy).await;
        // The end of the program would now cut a step of a workflow, for example.
        let (stop, turns) = (CancellationToken::new(), &self.turns);
        let more = |turn: &Turn| turn.duty.settle(&stop).now_or_never() != Some(false);
        let goes_on = turns.iter().any(more);
        if done
            && !goes_on
            && let Err(error) = self.reactor.settled().await
        {
            tracing::warn!("the notes about earlier crashes stay: {error:#}");
        }
        self.times.working = goes_on;
        if let Err(error) = self.save().await {
            tracing::warn!("the times of the background work are not stored: {error:#}");
        }
        let holds = |turn: &&Turn| !self.reactor.growth().holds(&*turn.duty);
        let due = self.turns.iter().filter(holds).filter_map(Turn::due).min();
        let again = millis(Next::after(AGAIN).at().unwrap_or(UNIX_EPOCH));
        match due.map(millis) {
            // A job goes on, for example with its next attempt.
            _ if goes_on || busy() => Some(again),
            // The round used its budget.
            Some(at) if !done || at == 0 => Some(at.max(again)),
            None if !done => Some(again),
            due => due,
        }
    }
    /// Whether nothing was left to do.
    async fn round(&mut self, busy: &impl Fn() -> bool) -> bool {
        let began = SystemTime::now();
        let stop = CancellationToken::new();
        let mut running = FuturesUnordered::new();
        let mut end = std::pin::pin!(sleep(TIME));
        for turn in &mut self.turns {
            turn.passes = 0;
        }
        let mut goes_on = false;
        loop {
            self.look();
            let reactor = &self.reactor;
            if !stop.is_cancelled() {
                // Then the object is awake anyway.
                let began = if goes_on { SystemTime::now() } else { began };
                // The notes for the next start must name one duty, and not all.
                let most = match reactor.is_careful() {
                    true => 1_usize.saturating_sub(running.len()),
                    false => usize::MAX,
                };
                let holds = |turn: &Turn| reactor.growth().holds(&*turn.duty);
                let due = self.turns.iter_mut();
                let due = due.filter(|turn| turn.is_due(began) && !holds(turn));
                running.extend(due.take(most).map(|turn| turn.begin(&stop, reactor)));
            }
            // In careful mode, the pass itself waits for this work.
            let waits = !stop.is_cancelled() && (running.is_empty() || !reactor.is_careful());
            let mut rests = FuturesUnordered::new();
            let mut ended = false;
            for turn in self.turns.iter_mut().filter(|turn| waits && turn.is_free()) {
                let (duty, stop) = (turn.duty.clone(), &stop);
                let mut rest = async move { (duty.settle(stop).await, duty) }.boxed_local();
                match rest.as_mut().now_or_never() {
                    Some((true, _)) => (turn.next, ended) = (Next::Now, true),
                    Some(_) => {}
                    None => rests.push(rest),
                }
            }
            if ended {
                continue;
            }
            goes_on = !rests.is_empty();
            if running.is_empty() && (stop.is_cancelled() || !goes_on && !busy()) {
                return !stop.is_cancelled();
            }
            // A clone leaves the news to `look`.
            let mut growth = self.growth.clone();
            tokio::select! {
                Some((duty, next, cut)) = running.next() => {
                    let turn = self.turns.iter_mut().find(|turn| Arc::ptr_eq(&turn.duty, &duty));
                    // Without a turn, the server does not have this duty any more.
                    if let Some(turn) = turn {
                        turn.end(next, cut);
                    }
                }
                Some((true, duty)) = rests.next() => {
                    let turn = self.turns.iter_mut().find(|turn| Arc::ptr_eq(&turn.duty, &duty));
                    if let Some(turn) = turn {
                        turn.next = Next::Now;
                    }
                }
                Ok(()) = growth.changed() => {}
                () = &mut end, if !stop.is_cancelled() => stop.cancel(),
                () = sleep(LOOK) => {}
            }
        }
    }
    /// Store the times if a duty has another one.
    async fn save(&mut self) -> Result<()> {
        let kept = self
            .turns
            .iter()
            .map(|turn| (turn.duty.name(), turn.time()));
        let kept: BTreeMap<_, _> = kept.map(|(name, time)| (name.to_owned(), time)).collect();
        // A duty that ended the program can come into the list later.
        self.times
            .duties
            .retain(|name, time| time.crashes > 0 && !kept.contains_key(name));
        self.times.duties.extend(kept);
        self.times.duties.retain(|_, time| *time != Time::default());
        if self.times == self.stored {
            return Ok(());
        }
        let mut batch = Commit::default();
        batch.put(NAMESPACE, KEY, json!(self.times));
        self.reactor.store().commit(batch).await?;
        self.stored = self.times.clone();
        Ok(())
    }
    /// Take the news about the list and the log.
    fn look(&mut self) {
        if changed(&mut self.news) {
            let mut old = std::mem::take(&mut self.turns);
            let turn = |duty| {
                let same = old.iter().position(|turn| Arc::ptr_eq(&turn.duty, &duty));
                same.map_or_else(|| Turn::new(duty, &self.times), |at| old.swap_remove(at))
            };
            self.turns = (self.duties)().into_iter().map(turn).collect();
        }
        if changed(&mut self.growth) {
            for turn in &mut self.turns {
                turn.grew = true;
            }
        }
    }
}
/// Whether there was news. It counts once.
fn changed(news: &mut Receiver<()>) -> bool {
    let changed = news.has_changed().unwrap_or(false);
    news.mark_unchanged();
    changed
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use anyhow::{Context, bail};
    use ph_sdk::{
        Registry,
        reactor::{Ending, Restarts},
    };
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };

    /// Gives these answers, the last one again and again.
    struct Script {
        name: &'static str,
        answers: Mutex<Vec<Option<Next>>>,
        passes: AtomicUsize,
    }
    impl Script {
        fn new(name: &'static str, answers: &[Option<Next>]) -> Arc<Self> {
            let mut answers = answers.to_vec();
            answers.reverse();
            Arc::new(Self {
                name,
                answers: Mutex::new(answers),
                passes: AtomicUsize::new(0),
            })
        }
        fn passes(&self) -> usize {
            self.passes.load(SeqCst)
        }
    }
    #[ph_rt::async_trait]
    impl Duty for Script {
        fn name(&self) -> &str {
            self.name
        }
        async fn pass(&self, _: &Budget) -> Result<Next> {
            self.passes.fetch_add(1, SeqCst);
            let mut answers = self.answers.lock().unwrap();
            let answer = match answers.len() {
                1 => answers[0],
                _ => answers.pop().unwrap(),
            };
            match answer {
                Some(next) => Ok(next),
                None => bail!("no luck"),
            }
        }
    }
    const HOUR: Duration = Duration::from_secs(3600);
    fn reactor() -> Reactor {
        Reactor::memory(Registry::new()).unwrap()
    }
    async fn work(duties: &[Arc<Script>], reactor: &Reactor) -> Work {
        let duties = duties.to_vec();
        let all = move || duties.iter().map(|duty| duty.clone() as _).collect();
        Work::open(all, &Changes::default(), reactor.clone())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_duty_runs_after_a_start_and_then_when_it_is_due() {
        let reactor = reactor();
        let later = Script::new("later", &[Some(Next::Now), Some(Next::after(HOUR))]);
        let change = Script::new("change", &[Some(Next::Change(None))]);
        let mut work = work(&[later.clone(), change.clone()], &reactor).await;
        work.settle(|| false).await;
        assert_eq!((later.passes(), change.passes()), (2, 1));
        work.settle(|| false).await;
        assert_eq!((later.passes(), change.passes()), (2, 1));
        reactor.growth().tell();
        work.settle(|| false).await;
        assert_eq!((later.passes(), change.passes()), (2, 2));
    }

    #[tokio::test]
    async fn endless_work_stops_at_the_limit() {
        let endless = Script::new("endless", &[Some(Next::Now)]);
        let mut work = work(std::slice::from_ref(&endless), &reactor()).await;
        work.settle(|| false).await;
        assert_eq!(endless.passes(), PASSES);
        work.settle(|| false).await;
        assert_eq!(endless.passes(), 2 * PASSES);
    }

    /// Waits for a server that never answers, and is due again soon.
    struct Silent(AtomicUsize);
    #[ph_rt::async_trait]
    impl Duty for Silent {
        fn name(&self) -> &str {
            "silent"
        }
        async fn pass(&self, budget: &Budget) -> Result<Next> {
            self.0.fetch_add(1, SeqCst);
            let answer = budget.stop().run_until_cancelled(tokio::time::sleep(HOUR));
            answer.await.context("stopped")?;
            Ok(Next::Now)
        }
    }
    #[tokio::test(start_paused = true)]
    async fn a_duty_that_waits_holds_up_no_other_and_ends_at_the_limit() {
        let silent = Arc::new(Silent(AtomicUsize::new(0)));
        let quick = Script::new("quick", &[Some(Next::Change(None))]);
        let reactor = reactor();
        let (one, two) = (silent.clone(), quick.clone());
        let all = move || vec![one.clone() as Arc<dyn Duty>, two.clone()];
        let mut work = Work::open(all, &Changes::default(), reactor.clone())
            .await
            .unwrap();
        let began = tokio::time::Instant::now();
        let edit = async {
            tokio::time::sleep(LOOK / 2).await;
            assert_eq!(quick.passes(), 1);
            reactor.growth().tell();
            tokio::time::sleep(LOOK / 2).await;
            assert_eq!(quick.passes(), 2);
        };
        tokio::join!(work.settle(|| false), edit);
        assert_eq!(began.elapsed(), TIME);
        assert_eq!(silent.0.load(SeqCst), 1);
    }

    /// Takes this time, and is due again after the other.
    struct Slow(Duration, Duration, AtomicUsize);
    #[ph_rt::async_trait]
    impl Duty for Slow {
        fn name(&self) -> &str {
            "slow"
        }
        async fn pass(&self, _: &Budget) -> Result<Next> {
            tokio::time::sleep(self.0).await;
            self.2.fetch_add(1, SeqCst);
            Ok(Next::after(self.1))
        }
    }
    #[tokio::test]
    async fn what_becomes_due_later_waits_for_the_next_round() {
        const SOON: Duration = Duration::from_millis(5);
        let soon = Arc::new(Slow(Duration::ZERO, SOON, AtomicUsize::new(0)));
        let slow = Arc::new(Slow(10 * SOON, HOUR, AtomicUsize::new(0)));
        let (one, two) = (soon.clone(), slow.clone());
        let all = move || vec![one.clone() as Arc<dyn Duty>, two.clone()];
        let mut work = Work::open(all, &Changes::default(), reactor())
            .await
            .unwrap();
        work.settle(|| false).await;
        assert_eq!((soon.2.load(SeqCst), slow.2.load(SeqCst)), (1, 1));
        work.settle(|| false).await;
        assert_eq!((soon.2.load(SeqCst), slow.2.load(SeqCst)), (2, 1));
    }

    #[tokio::test]
    async fn a_failure_holds_up_no_other_duty() {
        let broken = Script::new("broken", &[None]);
        let fine = Script::new("fine", &[Some(Next::Now), None]);
        let mut work = work(&[broken.clone(), fine.clone()], &reactor()).await;
        work.settle(|| false).await;
        assert_eq!((broken.passes(), fine.passes()), (1, 2));
    }

    #[tokio::test(start_paused = true)]
    async fn the_end_of_a_job_is_news() {
        let reactor = reactor();
        let change = Script::new("change", &[Some(Next::Change(None))]);
        let mut work = work(std::slice::from_ref(&change), &reactor).await;
        let running = Arc::new(AtomicUsize::new(1));
        let job = async {
            tokio::time::sleep(3 * LOOK).await;
            running.store(0, SeqCst);
            reactor.growth().tell();
        };
        tokio::join!(work.settle(|| running.load(SeqCst) == 1), job);
        assert_eq!(change.passes(), 2);
        // One that never ends does not keep the host awake.
        let next = far(work.settle(|| true).await);
        assert_eq!(change.passes(), 2);
        // It goes on soon, although nothing else is due for a long time.
        assert!(next <= 2 * AGAIN, "{next:?}");
    }

    /// Its pass begins work that goes on for this time.
    struct Long(Duration, Mutex<Option<tokio::time::Instant>>);
    impl Long {
        fn new(time: Duration) -> Arc<Self> {
            Arc::new(Self(time, Mutex::default()))
        }
    }
    #[ph_rt::async_trait]
    impl Duty for Long {
        fn name(&self) -> &str {
            "long"
        }
        async fn pass(&self, _: &Budget) -> Result<Next> {
            let mut end = self.1.lock().unwrap();
            match *end {
                Some(at) if at <= tokio::time::Instant::now() => *end = None,
                Some(_) => {}
                None => *end = Some(tokio::time::Instant::now() + self.0),
            }
            Ok(Next::Change(None))
        }
        async fn settle(&self, stop: &CancellationToken) -> bool {
            let end = *self.1.lock().unwrap();
            let Some(end) = end else {
                return false;
            };
            tokio::time::sleep_until(end).await;
            !stop.is_cancelled()
        }
    }
    #[tokio::test(start_paused = true)]
    async fn a_round_stays_for_work_that_goes_on_after_its_pass() {
        let reactor = reactor();
        let store = reactor.store().as_ref();
        let quick = Script::new("quick", &[Some(Next::Change(None))]);
        for (time, cut) in [(3 * LOOK, false), (2 * TIME, true)] {
            let (one, two) = (Long::new(time), quick.clone());
            let all = move || vec![one.clone() as Arc<dyn Duty>, two.clone()];
            let mut work = Work::open(all, &Changes::default(), reactor.clone())
                .await
                .unwrap();
            let began = tokio::time::Instant::now();
            let next = work.settle(|| false).await;
            assert_eq!(began.elapsed(), time.min(TIME));
            // The next start must know what was cut.
            assert_eq!(was_cut(store).await.unwrap(), cut);
            match cut {
                true => assert!(far(next) <= 2 * AGAIN, "{next:?}"),
                false => assert_eq!(next, None),
            }
        }
    }

    #[tokio::test]
    async fn a_new_duty_begins_and_the_others_keep_their_place() {
        let news = Changes::default();
        let old = Script::new("old", &[Some(Next::after(HOUR))]);
        let new = Script::new("new", &[Some(Next::after(HOUR))]);
        let list = Arc::new(Mutex::new(vec![old.clone() as Arc<dyn Duty>]));
        let given = list.clone();
        let mut work = Work::open(move || given.lock().unwrap().clone(), &news, reactor())
            .await
            .unwrap();
        work.settle(|| false).await;
        list.lock().unwrap().push(new.clone());
        news.tell();
        work.settle(|| false).await;
        assert_eq!((old.passes(), new.passes()), (1, 1));
    }

    fn far(next: Option<u64>) -> Duration {
        let at = UNIX_EPOCH + Duration::from_millis(next.unwrap());
        at.duration_since(SystemTime::now()).unwrap_or_default()
    }
    #[tokio::test]
    async fn the_next_round_is_when_the_first_duty_is_due() {
        let reactor = reactor();
        let change = Script::new("change", &[Some(Next::Change(None))]);
        let mut idle = work(std::slice::from_ref(&change), &reactor).await;
        assert_eq!(idle.settle(|| false).await, None);
        let hourly = Script::new("hourly", &[Some(Next::after(HOUR))]);
        let mut hours = work(&[change.clone(), hourly], &reactor).await;
        let next = far(hours.settle(|| false).await);
        assert!(next + Duration::from_secs(60) > HOUR, "{next:?}");
        // Work without an end does not take all time.
        let endless = Script::new("endless", &[Some(Next::Now)]);
        let mut endless = work(&[change, endless], &reactor).await;
        let next = far(endless.settle(|| false).await);
        assert!(!next.is_zero() && next <= 2 * AGAIN, "{next:?}");
    }

    #[tokio::test]
    async fn a_start_runs_only_what_is_due() {
        let reactor = reactor();
        let hourly = || Script::new("hourly", &[Some(Next::after(HOUR))]);
        let change = || Script::new("change", &[Some(Next::Change(None))]);
        let first = hourly();
        work(std::slice::from_ref(&first), &reactor)
            .await
            .settle(|| false)
            .await;
        let again = hourly();
        work(std::slice::from_ref(&again), &reactor)
            .await
            .settle(|| false)
            .await;
        assert_eq!((first.passes(), again.passes()), (1, 0));
        // Nobody knows whether the last run saw each commit.
        for _ in 0..2 {
            let duty = change();
            work(std::slice::from_ref(&duty), &reactor)
                .await
                .settle(|| false)
                .await;
            assert_eq!(duty.passes(), 1);
        }
    }

    #[tokio::test]
    async fn the_pause_of_a_failure_grows_over_starts() {
        let reactor = reactor();
        let broken = Script::new("broken", &[None]);
        for expected in [PAUSE, 2 * PAUSE, 4 * PAUSE] {
            let mut work = work(std::slice::from_ref(&broken), &reactor).await;
            // The pause is over.
            work.turns[0].next = Next::Now;
            let next = far(work.settle(|| false).await);
            assert!(next < expected + LOOK && next > expected / 2, "{next:?}");
        }
        assert_eq!(pause(PAUSE, LONGEST_PAUSE, 1), PAUSE);
        assert_eq!(pause(PAUSE, LONGEST_PAUSE, 99), LONGEST_PAUSE);
    }

    #[tokio::test]
    async fn an_end_inside_an_alarm_leaves_a_sign() {
        let reactor = reactor();
        let store = reactor.store().as_ref();
        let duty = Script::new("duty", &[Some(Next::Change(None))]);
        let mut work = work(std::slice::from_ref(&duty), &reactor).await;
        assert!(!was_cut(store).await.unwrap());
        work.begin_alarm().await.unwrap();
        assert!(was_cut(store).await.unwrap());
        work.settle(|| false).await;
        assert!(!was_cut(store).await.unwrap());
        // A round that changes no time writes nothing.
        let revision = store.get(NAMESPACE, KEY).await.unwrap().revision;
        work.settle(|| false).await;
        assert_eq!(store.get(NAMESPACE, KEY).await.unwrap().revision, revision);
    }

    /// Counts its tries, as the maintenance of a store does.
    struct Own(AtomicUsize);
    #[ph_rt::async_trait]
    impl Duty for Own {
        fn name(&self) -> &str {
            "own"
        }
        async fn pass(&self, _: &Budget) -> Result<Next> {
            self.0.fetch_add(1, SeqCst);
            Ok(Next::Change(None))
        }
        fn gives_up(&self) -> bool {
            true
        }
    }

    /// The runs of a program that a duty ended each time.
    #[derive(Default)]
    struct Crashed(Arc<Mutex<Option<String>>>);
    #[ph_rt::async_trait]
    impl Restarts for Crashed {
        fn last(&self) -> Ending {
            Ending::Crash {
                reason: "no luck".into(),
                work: self.0.lock().unwrap().clone(),
            }
        }
        async fn flush(&self) -> Result<()> {
            Ok(())
        }
        fn runs(&self, work: Option<&str>) {
            // Nothing that the test does between two runs of `bad` counts.
            if let Some(work) = work {
                *self.0.lock().unwrap() = Some(work.into());
            }
        }
    }
    #[tokio::test]
    async fn a_duty_that_ends_the_program_waits_and_the_others_run() {
        let store: Arc<dyn Store> = Arc::new(ph_store::MemoryStore::default());
        let last = Arc::new(Mutex::new(None));
        let start = async || {
            let builder = Reactor::builder(Registry::new()).store(store.clone());
            let host = Arc::new(Crashed(last.clone()));
            let reactor = builder.restarts(host).build().unwrap();
            reactor.recover().await.unwrap();
            reactor
        };
        for _ in 0..3 {
            let reactor = start().await;
            let mut crash = std::pin::pin!(reactor.watch_duty("bad", std::future::pending::<()>()));
            assert!(crash.as_mut().now_or_never().is_none());
        }
        let reactor = start().await;
        let bad = Script::new("bad", &[Some(Next::Now)]);
        let fine = Arc::new(Slow(Duration::ZERO, HOUR, AtomicUsize::new(0)));
        // The bad one comes into the list after the start.
        let list = Arc::new(Mutex::new(vec![fine.clone() as Arc<dyn Duty>]));
        let (all, news) = (list.clone(), Changes::default());
        let all = move || all.lock().unwrap().clone();
        let mut work = Work::open(all, &news, reactor).await.unwrap();
        list.lock().unwrap().push(bad.clone());
        news.tell();
        // The pause is in the store before the first round.
        let time = &stored(store.as_ref()).await.unwrap().duties["bad"];
        assert_eq!(time.crashes, 1);
        assert!(time.at.is_some());
        let next = far(work.settle(|| false).await);
        assert_eq!((bad.passes(), fine.2.load(SeqCst)), (0, 1));
        assert!(next < ASIDE + LOOK && next > ASIDE / 2, "{next:?}");

        // One that counts its own tries goes on at once.
        for _ in 0..3 {
            let reactor = start().await;
            *last.lock().unwrap() = Some("nothing".into());
            let mut crash = std::pin::pin!(reactor.watch_duty("own", std::future::pending::<()>()));
            assert!(crash.as_mut().now_or_never().is_none());
        }
        let own = Arc::new(Own(AtomicUsize::new(0)));
        let all = { own.clone() };
        let all = move || vec![all.clone() as Arc<dyn Duty>];
        let mut work = Work::open(all, &news, start().await).await.unwrap();
        assert_eq!(work.settle(|| false).await, None);
        assert_eq!(own.0.load(SeqCst), 1);
        assert!(
            !stored(store.as_ref())
                .await
                .unwrap()
                .duties
                .contains_key("own")
        );

        // Work after a pass is to blame too, and stays the only one.
        for _ in 0..2 {
            let reactor = start().await;
            *last.lock().unwrap() = Some("nothing".into());
            let mut crash = std::pin::pin!(reactor.watch_duty("bad", std::future::pending::<()>()));
            assert!(crash.as_mut().now_or_never().is_none());
        }
        let reactor = start().await;
        assert!(reactor.is_careful());
        let (long, quick) = (Long::new(HOUR), Script::new("quick", &[Some(Next::Now)]));
        let (one, two) = (long.clone(), quick.clone());
        let all = move || vec![one.clone() as Arc<dyn Duty>, two.clone()];
        let mut work = Work::open(all, &Changes::default(), reactor.clone())
            .await
            .unwrap();
        let mut round = std::pin::pin!(work.settle(|| false));
        assert!(round.as_mut().now_or_never().is_none());
        *last.lock().unwrap() = None;
        let run = reactor.watch_rest("long", async {});
        run.now_or_never().unwrap();
        assert_eq!(last.lock().unwrap().as_deref(), Some("duty long"));
        assert_eq!(quick.passes(), 0);
    }
}
