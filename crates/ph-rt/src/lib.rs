//! Tasks, timers and the clock for code that runs on two hosts: a native
//! program, and WebAssembly in a browser or a serverless Worker.
//!
//! On the native host each item is the one of Tokio with the same name, so it
//! costs nothing. WebAssembly has no Tokio runtime, and `std::time::Instant`
//! panics there. The same names then use the event loop of JavaScript.
//!
//! What does not need a runtime stays with Tokio on both hosts: `tokio::sync`,
//! `select!`, `join!` and `pin!`.
//!
//! # `Send`
//!
//! All futures of this crate are `Send` on both hosts, so code that must be
//! `Send`, such as a route of a server, can wait for them. Two things ask for
//! less on WebAssembly, where a value of JavaScript is not `Send` and there is
//! only one thread:
//!
//! - [`spawn`] and [`spawn_blocking`] take work that is not `Send`. The
//!   [`JoinHandle`] is `Send` if the result is. So `spawn(work).await` makes
//!   such work usable in a future that must be `Send`. [`sendable`] does this
//!   without a task.
//! - [`macro@async_trait`] declares a trait with async functions whose futures
//!   are `Send` on the native host only.
//!
//! # WebAssembly in a Worker
//!
//! - The clock stands still while code runs. It moves when the program waits
//!   for a timer or an answer. Never decide by time how long to work. Count
//!   items or bytes, and then call [`yield_now`].
//! - `Instant` begins at zero when the program starts, so `Instant::now()`
//!   minus a duration can panic. Use `checked_sub`.
//! - A panic in a task ends the whole program. A [`JoinError`] can therefore
//!   never happen there. On the native host it tells about a panic.
//! - A task has no `abort` there. Stop it with a cancellation token.
//! - There are no threads, so [`spawn_blocking`] runs the work at once, and
//!   everything else waits for it.
#![warn(missing_docs)]
// The attribute names this crate, so that it also works here.
extern crate self as ph_rt;

pub use ph_rt_macros::async_trait;

pub mod duty;
mod finish;
pub use finish::{Begun, Finishing, finish};
mod joint;
pub use joint::{Joint, Stopped, Work};

/// For the attribute only.
#[doc(hidden)]
pub mod __private {
    pub use async_trait::async_trait;
}

#[cfg(not(target_arch = "wasm32"))]
mod native;
#[cfg(not(target_arch = "wasm32"))]
use native as host;
#[cfg(target_arch = "wasm32")]
mod worker;
#[cfg(target_arch = "wasm32")]
use worker as host;

pub use host::{JoinError, JoinHandle, in_runtime, sendable, spawn, spawn_blocking, yield_now};

/// Timers and the clock.
///
/// `Instant` is the clock of the timers, so a native test that stops the time
/// of Tokio also stops it. `SystemTime` is the time of the day.
pub mod time {
    pub use super::host::time::*;
    pub use std::time::Duration;
}
