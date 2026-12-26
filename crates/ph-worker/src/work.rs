//! The work that no request asks for, after a request and for a limited time.
//!
//! An object that waits for a timer cannot sleep, so nothing here waits for
//! the time at which a duty is due. A duty whose time comes while nobody sends
//! a request runs after the next one.
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use ph_rt::{
    duty::{Budget, CancellationToken, Changes, Duty, Next},
    time::{Duration, SystemTime, sleep},
};
use std::sync::Arc;
use tokio::sync::watch::Receiver;

/// What one pass may do: documents, runs or files, and rows of the store.
const ITEMS: u64 = 100;
const ROWS: u64 = 2_000;
/// The passes of one duty after one request. More work waits for the next one.
const PASSES: usize = 100;
/// The time for all duties after one request. A pass that waits for another
/// server then ends too.
const TIME: Duration = Duration::from_secs(30);
/// The pause after an error.
const PAUSE: Duration = Duration::from_secs(10);
/// How often to look for work that nobody tells about.
const LOOK: Duration = Duration::from_secs(1);

/// A duty and its place.
struct Turn {
    duty: Arc<dyn Duty>,
    next: Next,
    /// The log grew since the last pass began.
    grew: bool,
    running: bool,
    /// Since the last request.
    passes: usize,
}
impl Turn {
    fn new(duty: Arc<dyn Duty>) -> Self {
        Self {
            duty,
            next: Next::Now,
            grew: false,
            running: false,
            passes: 0,
        }
    }
    /// What becomes due after `began` waits for the next request. Otherwise a
    /// duty with a short pause would keep the object awake.
    fn is_due(&self, began: SystemTime) -> bool {
        !self.running
            && self.passes < PASSES
            && (matches!(self.next, Next::Change(_)) && self.grew
                || self.next.at().is_some_and(|at| at <= began)
                || self.duty.woken().now_or_never().is_some())
    }
    /// Begin a pass. It gives back the duty, and when it is due again.
    fn begin(&mut self, stop: &CancellationToken) -> impl Future<Output = Ended> + use<> {
        (self.running, self.grew) = (true, false);
        self.passes += 1;
        let duty = self.duty.clone();
        let budget = Budget::new(ITEMS, ROWS).stopped_by(stop.clone());
        async move {
            let next = duty.pass(&budget).await.unwrap_or_else(|error| {
                if !budget.stop().is_cancelled() {
                    tracing::warn!(duty = duty.name(), "background work failed: {error:#}");
                }
                Next::after(PAUSE)
            });
            (duty, next)
        }
    }
}
type Ended = (Arc<dyn Duty>, Next);

/// All duties of a server.
pub struct Work {
    duties: Box<dyn Fn() -> Vec<Arc<dyn Duty>>>,
    turns: Vec<Turn>,
    /// `duties` gives another list now.
    news: Receiver<()>,
    /// The log of the store grew.
    growth: Receiver<()>,
}
impl Work {
    pub fn new(
        duties: impl Fn() -> Vec<Arc<dyn Duty>> + 'static,
        news: &Changes,
        growth: &Changes,
    ) -> Self {
        let (news, growth) = (news.listen(), growth.listen());
        Self {
            turns: duties().into_iter().map(Turn::new).collect(),
            duties: Box::new(duties),
            news,
            growth,
        }
    }
    /// Run the duties that are due until none is, or until a limit. They run
    /// side by side, so that one which waits for another server holds up no
    /// other. As long as `busy`, a job runs, and duties can become due at its
    /// end.
    pub async fn settle(&mut self, busy: impl Fn() -> bool) {
        let began = SystemTime::now();
        let stop = CancellationToken::new();
        let mut running = FuturesUnordered::new();
        let mut end = std::pin::pin!(sleep(TIME));
        for turn in &mut self.turns {
            turn.passes = 0;
        }
        loop {
            self.look();
            if !stop.is_cancelled() {
                let due = self.turns.iter_mut().filter(|turn| turn.is_due(began));
                running.extend(due.map(|turn| turn.begin(&stop)));
            }
            if running.is_empty() && (stop.is_cancelled() || !busy()) {
                return;
            }
            // A clone leaves the news to `look`.
            let mut growth = self.growth.clone();
            tokio::select! {
                Some((duty, next)) = running.next() => {
                    let turn = self.turns.iter_mut().find(|turn| Arc::ptr_eq(&turn.duty, &duty));
                    // Without a turn, the server does not have this duty any more.
                    if let Some(turn) = turn {
                        (turn.running, turn.next) = (false, next);
                    }
                }
                Ok(()) = growth.changed() => {}
                () = &mut end, if !stop.is_cancelled() => stop.cancel(),
                () = sleep(LOOK) => {}
            }
        }
    }
    /// Take the news about the list and the log.
    fn look(&mut self) {
        if changed(&mut self.news) {
            let mut old = std::mem::take(&mut self.turns);
            let turn = |duty| {
                let same = old.iter().position(|turn| Arc::ptr_eq(&turn.duty, &duty));
                same.map_or_else(|| Turn::new(duty), |at| old.swap_remove(at))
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
    use anyhow::{Context, Result, bail};
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };

    /// Gives these answers, the last one again and again.
    struct Script {
        answers: Mutex<Vec<Option<Next>>>,
        passes: AtomicUsize,
    }
    impl Script {
        fn new(answers: &[Option<Next>]) -> Arc<Self> {
            let mut answers = answers.to_vec();
            answers.reverse();
            Arc::new(Self {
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
            "script"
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
    fn work(duties: &[Arc<Script>], growth: &Changes) -> Work {
        let duties = duties.to_vec();
        let all = move || duties.iter().map(|duty| duty.clone() as _).collect();
        Work::new(all, &Changes::default(), growth)
    }

    #[tokio::test]
    async fn a_duty_runs_after_a_start_and_then_when_it_is_due() {
        let growth = Changes::default();
        let later = Script::new(&[Some(Next::Now), Some(Next::after(HOUR))]);
        let change = Script::new(&[Some(Next::Change(None))]);
        let mut work = work(&[later.clone(), change.clone()], &growth);
        work.settle(|| false).await;
        assert_eq!((later.passes(), change.passes()), (2, 1));
        work.settle(|| false).await;
        assert_eq!((later.passes(), change.passes()), (2, 1));
        growth.tell();
        work.settle(|| false).await;
        assert_eq!((later.passes(), change.passes()), (2, 2));
    }

    #[tokio::test]
    async fn endless_work_stops_at_the_limit() {
        let endless = Script::new(&[Some(Next::Now)]);
        let mut work = work(std::slice::from_ref(&endless), &Changes::default());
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
        let quick = Script::new(&[Some(Next::Change(None))]);
        let growth = Changes::default();
        let (one, two) = (silent.clone(), quick.clone());
        let all = move || vec![one.clone() as Arc<dyn Duty>, two.clone()];
        let mut work = Work::new(all, &Changes::default(), &growth);
        let began = tokio::time::Instant::now();
        let edit = async {
            tokio::time::sleep(LOOK / 2).await;
            assert_eq!(quick.passes(), 1);
            growth.tell();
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
    async fn what_becomes_due_later_waits_for_the_next_request() {
        const SOON: Duration = Duration::from_millis(5);
        let soon = Arc::new(Slow(Duration::ZERO, SOON, AtomicUsize::new(0)));
        let slow = Arc::new(Slow(10 * SOON, HOUR, AtomicUsize::new(0)));
        let (one, two) = (soon.clone(), slow.clone());
        let all = move || vec![one.clone() as Arc<dyn Duty>, two.clone()];
        let mut work = Work::new(all, &Changes::default(), &Changes::default());
        work.settle(|| false).await;
        assert_eq!((soon.2.load(SeqCst), slow.2.load(SeqCst)), (1, 1));
        work.settle(|| false).await;
        assert_eq!((soon.2.load(SeqCst), slow.2.load(SeqCst)), (2, 1));
    }

    #[tokio::test]
    async fn a_failure_holds_up_no_other_duty() {
        let (broken, fine) = (Script::new(&[None]), Script::new(&[Some(Next::Now), None]));
        let mut work = work(&[broken.clone(), fine.clone()], &Changes::default());
        work.settle(|| false).await;
        assert_eq!((broken.passes(), fine.passes()), (1, 2));
    }

    #[tokio::test(start_paused = true)]
    async fn the_end_of_a_job_is_news() {
        let growth = Changes::default();
        let change = Script::new(&[Some(Next::Change(None))]);
        let mut work = work(std::slice::from_ref(&change), &growth);
        let running = Arc::new(AtomicUsize::new(1));
        let job = async {
            tokio::time::sleep(3 * LOOK).await;
            running.store(0, SeqCst);
            growth.tell();
        };
        tokio::join!(work.settle(|| running.load(SeqCst) == 1), job);
        assert_eq!(change.passes(), 2);
        // One that never ends does not keep the host awake.
        work.settle(|| true).await;
        assert_eq!(change.passes(), 2);
    }

    #[tokio::test]
    async fn a_new_duty_begins_and_the_others_keep_their_place() {
        let (news, growth) = (Changes::default(), Changes::default());
        let old = Script::new(&[Some(Next::after(HOUR))]);
        let new = Script::new(&[Some(Next::after(HOUR))]);
        let list = Arc::new(Mutex::new(vec![old.clone() as Arc<dyn Duty>]));
        let given = list.clone();
        let mut work = Work::new(move || given.lock().unwrap().clone(), &news, &growth);
        work.settle(|| false).await;
        list.lock().unwrap().push(new.clone());
        news.tell();
        work.settle(|| false).await;
        assert_eq!((old.passes(), new.passes()), (1, 1));
    }
}
