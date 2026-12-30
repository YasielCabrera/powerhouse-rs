//! Duties, their budget and the loop of a program that runs all the time.
//! `hosts.mjs` runs these tests as WebAssembly too.
use anyhow::{Result, bail};
use ph_rt::{
    async_trait,
    duty::{Budget, CancellationToken, Changes, Duty, Next, Pass, Place, Turn, Turns, run},
    spawn,
    time::{Duration, Instant, SystemTime, sleep, timeout},
};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};
use tokio::sync::Notify;
#[cfg(not(target_arch = "wasm32"))]
use tokio::test;
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

const SOON: Duration = Duration::from_secs(20);

/// Answers with the next of these, and then waits for a change.
#[derive(Default)]
struct Script {
    answers: Mutex<Vec<Next>>,
    passes: AtomicUsize,
    done: Notify,
    wake: Notify,
    fails: AtomicBool,
    closed: AtomicBool,
    idle: AtomicUsize,
}
#[async_trait]
impl Duty for Script {
    fn name(&self) -> &str {
        "script"
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        assert!(!budget.spent());
        self.passes.fetch_add(1, SeqCst);
        self.done.notify_one();
        if self.fails.load(SeqCst) {
            bail!("no")
        }
        Ok(self
            .answers
            .lock()
            .unwrap()
            .pop()
            .unwrap_or(Next::Change(None)))
    }
    async fn woken(&self) {
        self.wake.notified().await
    }
    fn idle(&self) {
        self.idle.fetch_add(1, SeqCst);
    }
    async fn close(&self) -> Result<()> {
        self.closed.store(true, SeqCst);
        Ok(())
    }
}
impl Script {
    async fn reaches(&self, passes: usize) {
        let wait = async {
            while self.passes.load(SeqCst) < passes {
                self.done.notified().await;
            }
        };
        timeout(SOON, wait).await.expect("another pass");
        // And no more than that.
        sleep(Duration::from_millis(30)).await;
        assert_eq!(self.passes.load(SeqCst), passes);
    }
}

#[test]
async fn a_duty_runs_when_it_is_due_and_after_each_kind_of_news() {
    let duty = Arc::new(Script::default());
    let first = [Next::Now, Next::after(Duration::from_millis(5)), Next::Now];
    duty.answers.lock().unwrap().extend(first);
    let (changes, stop) = (Changes::default(), CancellationToken::new());
    let task = spawn({
        let (duty, changes, stop) = (duty.clone(), changes.clone(), stop.clone());
        async move { run(&*duty, &changes, &stop).await }
    });
    // The three answers, and then it waits for a change.
    duty.reaches(4).await;
    changes.tell();
    duty.reaches(5).await;
    duty.wake.notify_one();
    duty.reaches(6).await;
    // Only a duty that asks for it hears about changes.
    let hour = Next::after(Duration::from_secs(3600));
    duty.answers.lock().unwrap().push(hour);
    duty.wake.notify_one();
    duty.reaches(7).await;
    changes.tell();
    duty.reaches(7).await;
    assert!(!duty.closed.load(SeqCst));
    stop.cancel();
    timeout(SOON, task).await.unwrap().unwrap().unwrap();
    assert!(duty.closed.load(SeqCst));
}

/// A long wait is many short ones, and only the last of them ends in a pass.
#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(start_paused = true)]
async fn a_long_wait_ends_in_one_pass() {
    let duty = Arc::new(Script::default());
    let long = Next::after(Duration::from_secs(100));
    duty.answers.lock().unwrap().push(long);
    let (changes, stop) = (Changes::default(), CancellationToken::new());
    let task = spawn({
        let (duty, stop) = (duty.clone(), stop.clone());
        async move { run(&*duty, &changes, &stop).await }
    });
    sleep(Duration::from_secs(95)).await;
    assert_eq!(duty.passes.load(SeqCst), 1);
    sleep(Duration::from_secs(10)).await;
    assert_eq!(duty.passes.load(SeqCst), 2);
    stop.cancel();
    task.await.unwrap().unwrap();
}

#[test]
async fn a_change_during_a_pass_is_not_lost() {
    /// Something changes the store during its first pass. The second one goes on
    /// with what the first one read.
    struct Busy(Changes, Script);
    #[async_trait]
    impl Duty for Busy {
        fn name(&self) -> &str {
            "busy"
        }
        async fn pass(&self, budget: &Budget) -> Result<Next> {
            if self.1.passes.load(SeqCst) == 0 {
                self.0.tell();
            }
            self.1.pass(budget).await
        }
    }
    let changes = Changes::default();
    let duty = Arc::new(Busy(changes.clone(), Script::default()));
    duty.1.answers.lock().unwrap().push(Next::Now);
    let stop = CancellationToken::new();
    let task = spawn({
        let (duty, stop) = (duty.clone(), stop.clone());
        async move { run(&*duty, &changes, &stop).await }
    });
    duty.1.reaches(3).await;
    stop.cancel();
    timeout(SOON, task).await.unwrap().unwrap().unwrap();
}

#[test]
async fn an_error_reaches_the_caller() {
    let duty = Script::default();
    duty.fails.store(true, SeqCst);
    let stop = CancellationToken::new();
    let failed = run(&duty, &Changes::default(), &stop).await;
    assert_eq!(failed.unwrap_err().to_string(), "no");
    assert!(!duty.closed.load(SeqCst));
}

#[test]
async fn each_limit_of_a_budget_ends_a_pass() {
    let budget = Budget::new(1, 100);
    assert_eq!((budget.page(256), budget.page(8)), (100, 8));
    budget.rows(99);
    assert!(!budget.spent());
    assert_eq!(budget.page(256), 1);
    budget.rows(5);
    assert!(budget.spent());
    // A page has at least one row, so that a pass gets on.
    assert_eq!(budget.page(256), 1);

    let budget = Budget::new(1, 100);
    budget.item();
    assert!(budget.spent());

    assert!(Budget::unlimited().until(Instant::now()).spent());
    let stop = CancellationToken::new();
    let budget = Budget::unlimited().stopped_by(stop.clone());
    budget.item();
    budget.rows(usize::MAX);
    assert!(!budget.spent());
    stop.cancel();
    assert!(budget.spent());
}

#[test]
async fn the_earlier_of_two_times_wins() {
    let (one, two) = (SystemTime::UNIX_EPOCH, SystemTime::now());
    let (at, change) = (Next::At, |at| Next::Change(at));
    assert_eq!(at(one).or(at(two)), at(one));
    assert_eq!(at(one).or(Next::Now), Next::Now);
    assert_eq!(at(two).or(change(None)), change(Some(two)));
    assert_eq!(change(Some(two)).or(change(Some(one))), change(Some(one)));
    assert_eq!(change(None).or(change(None)).at(), None);
    assert!(matches!(Next::after(Duration::MAX), Next::At(at) if at > two));
}

/// One process at a time has the turn. `now` is the one of this test.
#[derive(Default)]
struct Row {
    now: Mutex<Option<Arc<Mine>>>,
    free: Notify,
    called: Mutex<Vec<String>>,
}
#[derive(Default)]
struct Mine {
    over: CancellationToken,
    woken: Notify,
    passes: AtomicUsize,
    returned: AtomicBool,
}
#[async_trait]
impl Turns for Row {
    async fn take(&self, _: &str) -> Arc<dyn Turn> {
        loop {
            if let Some(turn) = self.now.lock().unwrap().take() {
                return turn;
            }
            self.free.notified().await;
        }
    }
    async fn wake(&self, duty: &str) {
        self.called.lock().unwrap().push(duty.into());
    }
}
#[async_trait]
impl Turn for Mine {
    fn over(&self) -> CancellationToken {
        self.over.clone()
    }
    fn pass<'a>(&'a self, work: Pass<'a>) -> Pass<'a> {
        self.passes.fetch_add(1, SeqCst);
        work
    }
    async fn woken(&self) {
        self.woken.notified().await
    }
    async fn give_back(&self) {
        self.returned.store(true, SeqCst);
    }
}
impl Row {
    fn next(&self) -> Arc<Mine> {
        let turn = Arc::new(Mine::default());
        *self.now.lock().unwrap() = Some(turn.clone());
        self.free.notify_one();
        turn
    }
}

#[test]
async fn a_duty_of_the_store_runs_only_in_its_turn() {
    let (duty, row) = (Arc::new(Script::default()), Arc::new(Row::default()));
    let (changes, stop) = (Changes::default(), CancellationToken::new());
    changes.share(row.clone());
    let running = spawn({
        let (duty, stop) = (duty.clone(), stop.clone());
        let changes = changes.clone();
        async move { run(&*duty, &changes, &stop).await }
    });
    // Work that arises here belongs to the process that has the turn.
    duty.wake.notify_one();
    timeout(SOON, async {
        while row.called.lock().unwrap().is_empty() {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(*row.called.lock().unwrap(), ["script"]);
    changes.tell();
    assert_eq!(duty.passes.load(SeqCst), 0);

    let first = row.next();
    duty.reaches(1).await;
    first.woken.notify_one();
    duty.reaches(2).await;
    assert_eq!(first.passes.load(SeqCst), 2);
    assert_eq!(duty.idle.load(SeqCst), 0);
    first.over.cancel();
    let second = row.next();
    duty.reaches(3).await;
    assert_eq!(duty.idle.load(SeqCst), 1);
    assert_eq!(second.passes.load(SeqCst), 1);
    assert!(!duty.closed.load(SeqCst));

    stop.cancel();
    timeout(SOON, running).await.unwrap().unwrap().unwrap();
    assert!(duty.closed.load(SeqCst));
    // The other process had taken the first one.
    assert!(!first.returned.load(SeqCst));
    assert!(second.returned.load(SeqCst));
}

#[test]
async fn a_duty_of_the_process_asks_for_no_turn() {
    struct Here(AtomicBool);
    #[async_trait]
    impl Duty for Here {
        fn name(&self) -> &str {
            "here"
        }
        fn place(&self) -> Place {
            Place::Process
        }
        async fn pass(&self, _: &Budget) -> Result<Next> {
            self.0.store(true, SeqCst);
            bail!("enough")
        }
    }
    let changes = Changes::default();
    changes.share(Arc::new(Row::default()));
    let duty = Here(AtomicBool::new(false));
    let ended = timeout(SOON, run(&duty, &changes, &CancellationToken::new())).await;
    assert!(ended.unwrap().is_err());
    assert!(duty.0.load(SeqCst));
}

#[test]
async fn a_duty_is_idle_while_the_store_is_closed() {
    let duty = Arc::new(Script::default());
    let (changes, stop) = (Changes::default(), CancellationToken::new());
    changes.closed_when(|| true);
    let task = spawn({
        let (duty, stop) = (duty.clone(), stop.clone());
        async move { run(&*duty, &changes, &stop).await }
    });
    let idle = async {
        while duty.idle.load(SeqCst) == 0 {
            sleep(Duration::from_millis(1)).await;
        }
    };
    timeout(SOON, idle).await.expect("it hears of the pause");
    assert_eq!(duty.passes.load(SeqCst), 0);
    stop.cancel();
    timeout(SOON, task).await.unwrap().unwrap().unwrap();
}

/// Each call of another process is a commit.
#[test]
async fn a_duty_that_always_has_a_reason_does_not_call_all_the_time() {
    struct Eager;
    #[async_trait]
    impl Duty for Eager {
        fn name(&self) -> &str {
            "eager"
        }
        async fn pass(&self, _: &Budget) -> Result<Next> {
            Ok(Next::Change(None))
        }
        async fn woken(&self) {}
    }
    let (row, changes) = (Arc::new(Row::default()), Changes::default());
    changes.share(row.clone());
    let begin = Instant::now();
    let stop = CancellationToken::new();
    let _ = timeout(Duration::from_millis(600), run(&Eager, &changes, &stop)).await;
    let most = 1 + begin.elapsed().as_millis() as usize / 250;
    let calls = row.called.lock().unwrap().len();
    assert!((1..=most).contains(&calls), "{calls} calls");
}
