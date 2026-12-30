//! The same promises on both hosts. `hosts.mjs` runs these tests as
//! WebAssembly in Node.
use futures::FutureExt;
use ph_rt::{
    Joint,
    duty::Holder,
    finish, in_runtime, spawn, spawn_blocking,
    time::{
        Duration, Instant, MissedTickBehavior, SystemTime, UNIX_EPOCH, interval, interval_at,
        sleep, sleep_until, timeout,
    },
    yield_now,
};
use std::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
};
use tokio::sync::Notify;
#[cfg(not(target_arch = "wasm32"))]
use tokio::test;
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}
/// A route of a server needs such a future on both hosts.
fn send<F: Future + Send>(future: F) -> F {
    future
}

#[test]
async fn a_task_goes_on_without_its_handle() {
    assert!(in_runtime());
    let done = Arc::new(AtomicBool::new(false));
    let flag = done.clone();
    drop(spawn(async move {
        sleep(ms(5)).await;
        flag.store(true, SeqCst);
    }));
    assert!(!done.load(SeqCst));
    timeout(Duration::from_secs(10), async {
        while !done.load(SeqCst) {
            sleep(ms(1)).await;
        }
    })
    .await
    .expect("the task ended");
}

/// A look that waits for a turn before each result, and counts how often it began.
#[derive(Clone, Default)]
struct Slow {
    began: Arc<AtomicUsize>,
    turn: Arc<Notify>,
}
impl Slow {
    async fn look(
        self,
        ends: fn(usize) -> Result<Arc<usize>, String>,
    ) -> Result<Arc<usize>, String> {
        let n = self.began.fetch_add(1, SeqCst) + 1;
        self.turn.notified().await;
        ends(n)
    }
}

#[test]
async fn callers_share_a_look_and_can_leave_it() {
    let (slow, joint) = (Slow::default(), Joint::default());
    let ask = |least: usize| {
        let look = || slow.clone().look(|n| Ok(Arc::new(n)));
        send(joint.ask(move |n: &Arc<usize>| **n >= least, look))
    };
    // The one that started it leaves.
    assert!(ask(1).now_or_never().is_none());
    let mut old = Box::pin(futures::future::join(ask(1), ask(1)));
    let mut new = Box::pin(futures::future::join(ask(2), ask(2)));
    assert!((&mut old).now_or_never().is_none());
    assert!((&mut new).now_or_never().is_none());
    slow.turn.notify_one();
    let (one, other) = old.await;
    let one = one.unwrap().unwrap();
    assert_eq!((*one, *other.unwrap().unwrap()), (1, 1));
    // The first look began too early for these. They share the next one.
    assert!((&mut new).now_or_never().is_none());
    slow.turn.notify_one();
    let (first, second) = new.await;
    assert_eq!(
        (*first.unwrap().unwrap(), *second.unwrap().unwrap()),
        (2, 2)
    );
    assert_eq!(slow.began.load(SeqCst), 2);
    // Nobody else has the result.
    assert_eq!(Arc::strong_count(&one), 1);
}

#[test]
async fn an_error_of_a_look_reaches_its_callers_and_does_not_stay() {
    let (slow, joint) = (Slow::default(), Joint::default());
    let ask = || {
        let ends = |n| match n {
            1 | 2 => Err(format!("error {n}")),
            n => Ok(Arc::new(n)),
        };
        let slow = slow.clone();
        joint.ask(|_: &Arc<usize>| true, move || slow.clone().look(ends))
    };
    let mut first = Box::pin(ask());
    assert!((&mut first).now_or_never().is_none());
    let mut later = Box::pin(futures::future::join(ask(), ask()));
    assert!((&mut later).now_or_never().is_none());
    slow.turn.notify_one();
    assert_eq!(first.await.unwrap(), Err("error 1".into()));
    // These asked after that one began, so they try it again, once for both.
    assert!((&mut later).now_or_never().is_none());
    slow.turn.notify_one();
    let (one, other) = later.await;
    assert_eq!(one.unwrap(), Err("error 2".into()));
    assert_eq!(other.unwrap(), Err("error 2".into()));
    slow.turn.notify_one();
    assert_eq!(ask().await.unwrap(), Ok(Arc::new(3)));
}

/// On WebAssembly a panic ends the program.
#[cfg(not(target_arch = "wasm32"))]
#[test]
async fn a_look_that_panics_does_not_leave_its_callers_waiting() {
    let (slow, joint) = (Slow::default(), Joint::default());
    let ask = || {
        let ends = |n| match n {
            1 => panic!("the look fails"),
            n => Ok(Arc::new(n)),
        };
        let slow = slow.clone();
        joint.ask(|_: &Arc<usize>| true, move || slow.clone().look(ends))
    };
    let mut first = Box::pin(ask());
    assert!((&mut first).now_or_never().is_none());
    let mut later = Box::pin(ask());
    assert!((&mut later).now_or_never().is_none());
    slow.turn.notify_one();
    assert!(first.await.is_err());
    slow.turn.notify_one();
    assert_eq!(later.await.unwrap(), Ok(Arc::new(2)));
}

#[test]
async fn begun_work_ends_although_its_caller_goes_away() {
    let count = Arc::new(AtomicUsize::new(0));
    let gates = [(); 2].map(|()| Arc::new(Notify::new()));
    let work = || {
        let (count, [first, second]) = (count.clone(), gates.clone());
        let turn = Holder::of(Arc::new(1_usize));
        send(finish(|begun| {
            turn.hold(async move {
                first.notified().await;
                begun.note();
                second.notified().await;
                // It still belongs to the turn of its caller.
                let turn = Holder::now().turn::<usize>().unwrap();
                count.fetch_add(*turn, SeqCst)
            })
        }))
    };
    let open = |gate: usize| gates[gate].notify_one();
    let ended = async |all| {
        while count.load(SeqCst) < all {
            sleep(ms(1)).await;
        }
    };
    open(0);
    open(1);
    assert_eq!(work().await, 0);
    // This one still waits, so it ends with its caller.
    let mut waiting = work();
    assert!((&mut waiting).now_or_never().is_none());
    drop(waiting);
    assert_eq!(Arc::strong_count(&count), 1);

    open(0);
    let mut begun = work();
    assert!((&mut begun).now_or_never().is_none());
    drop(begun);
    open(1);
    timeout(ms(20_000), ended(2)).await.unwrap();
    assert!(Holder::now().turn::<usize>().is_none());
}

#[test]
async fn a_task_and_blocking_work_give_their_result() {
    let task = async {
        yield_now().await;
        let sum = spawn_blocking(|| 1 + 2).await.unwrap();
        let mut task = spawn(async move { sum * 2 });
        assert!(!task.is_finished());
        while !task.is_finished() {
            ph_rt::yield_now().await;
        }
        (&mut task).await.unwrap()
    };
    assert_eq!(send(task).await, 6);
}

/// Rc and values of JavaScript stay in one thread.
#[cfg(target_arch = "wasm32")]
#[test]
async fn work_that_is_not_send_can_be_awaited_in_a_route() {
    use std::rc::Rc;
    let route = async {
        spawn(async {
            let value = Rc::new(20);
            sleep(ms(1)).await;
            *value + 1
        })
        .await
        .unwrap()
    };
    assert_eq!(send(route).await, 21);
}

#[test]
async fn another_task_and_a_timer_run_while_one_yields() {
    let steps = Arc::new(AtomicUsize::new(0));
    let other = steps.clone();
    let task = spawn(async move {
        for _ in 0..3 {
            other.fetch_add(1, SeqCst);
            yield_now().await;
        }
    });
    // A yield that only goes on with the same turn would never let the timer run.
    let rang = Arc::new(AtomicBool::new(false));
    let bell = rang.clone();
    spawn(async move {
        sleep(ms(20)).await;
        bell.store(true, SeqCst);
    });
    let start = Instant::now();
    while !rang.load(SeqCst) {
        assert!(start.elapsed() < Duration::from_secs(10));
        yield_now().await;
    }
    task.await.unwrap();
    assert_eq!(steps.load(SeqCst), 3);
}

#[test]
async fn a_timer_is_never_early() {
    let start = Instant::now();
    sleep(ms(20)).await;
    // The clock of a browser can be a little coarser than its timers.
    assert!(start.elapsed() >= ms(19), "{:?}", start.elapsed());
    sleep_until(start).await;
    sleep_until(start + ms(40)).await;
    assert!(start.elapsed() >= ms(39), "{:?}", start.elapsed());
}

/// `setTimeout` keeps the milliseconds in 32 bits, and fires at once above them.
#[test]
async fn a_very_long_timer_does_not_fire_at_once() {
    for long in [ms(1 << 31), ms((1 << 32) + 1), Duration::MAX] {
        assert!(timeout(ms(20), sleep(long)).await.is_err(), "{long:?}");
    }
}

#[test]
async fn work_ends_at_its_limit_and_keeps_its_result_before() {
    let late = timeout(ms(5), std::future::pending::<()>()).await;
    assert_eq!(late.unwrap_err().to_string(), "deadline has elapsed");
    assert_eq!(timeout(Duration::ZERO, async { 7 }).await.unwrap(), 7);
    let timer = send(timeout(Duration::from_secs(60), sleep(ms(1))));
    timer.await.unwrap();
}

#[test]
async fn a_limit_counts_from_its_call() {
    let limit = timeout(ms(500), std::future::pending::<()>());
    sleep(ms(500)).await;
    let start = Instant::now();
    assert!(limit.await.is_err());
    assert!(start.elapsed() < ms(400), "{:?}", start.elapsed());
}

#[test]
async fn an_interval_ticks_now_and_then_keeps_its_rhythm() {
    let period = ms(100);
    let mut ticks = interval(period);
    let first = ticks.tick().await;
    assert_eq!(ticks.tick().await - first, period);

    let start = Instant::now();
    sleep(ms(250)).await;
    let mut burst = interval_at(start, period);
    for n in 0..3 {
        assert_eq!(burst.tick().await, start + period * n);
    }

    let mut skip = interval_at(start, period);
    skip.set_missed_tick_behavior(MissedTickBehavior::Skip);
    assert_eq!(skip.tick().await, start);
    let next = skip.tick().await;
    let since = (next - start).as_micros();
    assert!(next >= start + period * 3, "{since}");
    // Tokio rounds down to a whole millisecond in some versions.
    let off = since % period.as_micros();
    assert!(!(1_000..=99_000).contains(&off), "{since}");

    let mut delay = interval_at(start, period);
    delay.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let now = Instant::now();
    delay.tick().await;
    assert!(delay.tick().await >= now + period);
}

#[test]
async fn a_dropped_tick_is_not_lost() {
    let start = Instant::now() + ms(500);
    let mut ticks = interval_at(start, ms(1000));
    assert!(timeout(ms(1), ticks.tick()).await.is_err());
    assert_eq!(ticks.tick().await, start);
}

#[test]
async fn the_time_of_the_day_is_known() {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    assert!(now > Duration::from_secs(1_700_000_000));
}

#[ph_rt::async_trait]
trait Count {
    async fn next(&self) -> usize;
    async fn twice(&self) -> usize {
        self.next().await;
        self.next().await
    }
}
struct Shared(AtomicUsize);
#[ph_rt::async_trait]
impl Count for Shared {
    async fn next(&self) -> usize {
        // On the native host this future must be `Send`, and on WebAssembly
        // it need not be.
        #[cfg(target_arch = "wasm32")]
        let _local = std::rc::Rc::new(());
        yield_now().await;
        self.0.fetch_add(1, SeqCst) + 1
    }
}
#[test]
async fn a_trait_with_async_functions_works_on_both_hosts() {
    let count: Arc<dyn Count + Send + Sync> = Arc::new(Shared(AtomicUsize::new(0)));
    let task = spawn(async move { count.twice().await });
    assert_eq!(task.await.unwrap(), 2);
}

/// The present thread runs it on WebAssembly. A native one can be another.
#[test]
async fn blocking_work_runs_before_the_answer() {
    thread_local!(static HERE: Cell<bool> = const { Cell::new(false) });
    HERE.set(true);
    let here = spawn_blocking(|| HERE.get()).await.unwrap();
    assert_eq!(here, cfg!(target_arch = "wasm32"));
}
