//! The event loop of JavaScript behind the names of Tokio.
use std::{
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::sync::oneshot;

/// A task ended without a result. This never happens on WebAssembly, because a
/// panic ends the program.
#[derive(Debug)]
pub struct JoinError(());
impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the task ended without a result")
    }
}
impl std::error::Error for JoinError {}

/// Waits for the result of a task. The task goes on without it.
#[derive(Debug)]
pub struct JoinHandle<T>(oneshot::Receiver<T>);
impl<T> JoinHandle<T> {
    /// Whether the result is there, or was taken.
    pub fn is_finished(&self) -> bool {
        !self.0.is_empty() || self.0.is_terminated()
    }
}
impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let result = Pin::new(&mut self.0).poll(cx);
        result.map_err(|_| JoinError(()))
    }
}

/// Starts a task that goes on also when nobody waits for it.
pub fn spawn<F>(work: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let (tx, rx) = oneshot::channel();
    wasm_bindgen_futures::spawn_local(async move {
        let _ = tx.send(work.await);
    });
    JoinHandle(rx)
}

/// Makes work usable in a future that must be `Send`, without a task of its
/// own. The work ends when nobody waits for it any more.
pub fn sendable<F: Future>(work: F) -> impl Future<Output = F::Output> + Send {
    // There is one thread, so the wrapper never sees another one.
    let mut work = send_wrapper::SendWrapper::new(Box::pin(work));
    std::future::poll_fn(move |cx| work.as_mut().poll(cx))
}

/// Runs the work now, before this function returns.
pub fn spawn_blocking<T: 'static>(work: impl FnOnce() -> T + 'static) -> JoinHandle<T> {
    let (tx, rx) = oneshot::channel();
    let _ = tx.send(work());
    JoinHandle(rx)
}

/// Whether [`spawn`] works here. On the native host this is the case inside a
/// Tokio runtime, and in a Worker always.
pub fn in_runtime() -> bool {
    true
}

/// Gives other tasks, timers, new requests and answers a turn.
///
/// Only a timer does this in a Worker. After a promise or a `MessageChannel`
/// the same turn goes on. Browsers let nested timers wait for 4 ms, and the
/// store of a Worker writes to its disk at each turn, so do not call it for
/// each item.
pub async fn yield_now() {
    time::sleep(time::Duration::ZERO).await
}

pub mod time {
    use super::*;
    use gloo_timers::future::TimeoutFuture;
    use send_wrapper::SendWrapper;
    pub use std::time::Duration;
    pub use web_time::{Instant, SystemTime, UNIX_EPOCH};

    /// `setTimeout` fires at once for a longer time.
    const LONGEST: u32 = i32::MAX as u32;

    /// Ends after a time. Without it the timer is cancelled.
    #[derive(Debug)]
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct Sleep {
        timer: Option<SendWrapper<TimeoutFuture>>,
        /// The milliseconds after this timer.
        rest: u128,
    }
    impl Sleep {
        /// Like Tokio, a part of a millisecond counts as a whole one.
        fn new(time: Duration) -> Self {
            Self::start(time.as_nanos().div_ceil(1_000_000))
        }
        fn start(ms: u128) -> Self {
            let now = u32::try_from(ms).map_or(LONGEST, |ms| ms.min(LONGEST));
            Self {
                timer: Some(SendWrapper::new(TimeoutFuture::new(now))),
                rest: ms - u128::from(now),
            }
        }
    }
    impl Future for Sleep {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            while let Some(timer) = &mut self.timer {
                std::task::ready!(Pin::new(&mut **timer).poll(cx));
                match self.rest {
                    0 => self.timer = None,
                    rest => *self = Self::start(rest),
                }
            }
            Poll::Ready(())
        }
    }

    /// Ends after `time`.
    pub fn sleep(time: Duration) -> Sleep {
        Sleep::new(time)
    }
    /// Ends at `at`, or at once if it is over.
    pub fn sleep_until(at: Instant) -> Sleep {
        sleep(at.saturating_duration_since(Instant::now()))
    }

    /// The work took longer than its limit.
    #[derive(Debug, PartialEq, Eq)]
    pub struct Elapsed(());
    impl fmt::Display for Elapsed {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("deadline has elapsed")
        }
    }
    impl std::error::Error for Elapsed {}

    /// Work with a limit. A type with a name, because the compiler cannot tell
    /// whether a future without one is `Send` in some async traits.
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct Timeout<F> {
        limit: Sleep,
        work: Pin<Box<F>>,
    }
    impl<F: Future> Future for Timeout<F> {
        type Output = Result<F::Output, Elapsed>;
        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if let Poll::Ready(done) = self.work.as_mut().poll(cx) {
                return Poll::Ready(Ok(done));
            }
            Pin::new(&mut self.limit)
                .poll(cx)
                .map(|()| Err(Elapsed(())))
        }
    }
    /// Stops the work after `limit`. Work without a pause cannot be stopped.
    /// The time starts now, and not when somebody waits for the result.
    pub fn timeout<F: IntoFuture>(limit: Duration, work: F) -> Timeout<F::IntoFuture> {
        Timeout {
            limit: sleep(limit),
            work: Box::pin(work.into_future()),
        }
    }

    /// What an [`Interval`] does after it was late.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub enum MissedTickBehavior {
        /// Give the missed ticks at once.
        #[default]
        Burst,
        /// Wait a whole period from now.
        Delay,
        /// Leave the missed ticks out and keep the rhythm.
        Skip,
    }

    /// Ticks with the same period.
    #[derive(Debug)]
    pub struct Interval {
        next: Instant,
        period: Duration,
        missed: MissedTickBehavior,
    }
    impl Interval {
        /// Waits for the next tick, and gives the time it was due. Another
        /// call goes on with the same tick if this one is dropped.
        pub async fn tick(&mut self) -> Instant {
            let due = self.next;
            sleep_until(due).await;
            let late = Instant::now().saturating_duration_since(due);
            // Tokio, too, accepts this much.
            self.next = due
                + match self.missed {
                    _ if late <= Duration::from_millis(5) => self.period,
                    MissedTickBehavior::Burst => self.period,
                    MissedTickBehavior::Delay => late + self.period,
                    MissedTickBehavior::Skip => {
                        let over = (late.as_nanos() % self.period.as_nanos()) as u64;
                        late + self.period - Duration::from_nanos(over)
                    }
                };
            due
        }
        /// Decides about ticks that nobody waited for in time.
        pub fn set_missed_tick_behavior(&mut self, missed: MissedTickBehavior) {
            self.missed = missed;
        }
    }
    /// Ticks at `start`, and then after each `period`, which cannot be zero.
    pub fn interval_at(start: Instant, period: Duration) -> Interval {
        assert!(!period.is_zero(), "`period` must be non-zero.");
        Interval {
            next: start,
            period,
            missed: MissedTickBehavior::default(),
        }
    }
    /// Ticks now, and then after each `period`, which cannot be zero.
    pub fn interval(period: Duration) -> Interval {
        interval_at(Instant::now(), period)
    }
}
