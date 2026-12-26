pub use tokio::task::{JoinError, JoinHandle, spawn, spawn_blocking, yield_now};

/// Whether [`spawn`] works here. On the native host this is the case inside a
/// Tokio runtime, and in a Worker always.
pub fn in_runtime() -> bool {
    tokio::runtime::Handle::try_current().is_ok()
}

// Only what the other host has too.
pub mod time {
    pub use std::time::{SystemTime, UNIX_EPOCH};
    pub use tokio::time::{
        Instant, Interval, MissedTickBehavior, Sleep, error::Elapsed, interval, interval_at, sleep,
        sleep_until, timeout,
    };
}
