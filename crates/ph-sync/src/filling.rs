//! Whether an empty page is the end of what the peer has.
//!
//! A TypeScript server answers `touchChannel` before it looks for the
//! operations of the channel, and then adds them in parts of 500. A poll
//! between two parts has no operation and no `hasMore`, like the last one. Its
//! own client does not see this, because it never stops to ask. A Rust server
//! reads the operations for each poll, and tells with `readsAhead` that it is one.
use ph_rt::time::Instant;
use ph_wire::{Envelope, parse_millis};
use std::time::Duration;

/// The answers have to stay empty for so much longer than the server needed for
/// one part until now.
const QUIET: Duration = Duration::from_millis(500);
/// The longest wait, also for a channel without any operation. A drive has at
/// least its own ones, so the server does not have it, or needs long. Or the
/// channel has a filter that nothing in the drive matches.
const LONGEST: Duration = Duration::from_secs(5);
/// So many answers in a row have to be empty. A busy server answers late.
const ANSWERS: u32 = 3;

#[derive(Clone)]
pub(crate) struct Filling {
    /// The time here, in milliseconds since 1970.
    began: i64,
    /// The last time that operations came.
    since: Instant,
    /// The empty answers after that.
    empty: u32,
    /// The longest time that the server needed for its next part.
    gap: Duration,
}
impl Filling {
    pub(crate) fn new(now: i64) -> Self {
        Self {
            began: now,
            since: Instant::now(),
            empty: 0,
            gap: Duration::ZERO,
        }
    }
    /// An answer came. Call [`Filling::stored`] when its operations are stored.
    pub(crate) fn hear(&mut self, rows: usize) {
        match rows {
            0 => self.empty += 1,
            _ => self.gap = self.gap.max(self.since.elapsed()),
        }
    }
    pub(crate) fn stored(&mut self) {
        self.since = Instant::now();
        self.empty = 0;
    }
    /// Whether the page has an operation from before the exchange. Edits that
    /// others make meanwhile could go on for ever.
    pub(crate) fn is_older(&self, page: &[Envelope]) -> bool {
        let made = |time: &str| parse_millis(time).unwrap_or(i64::MAX);
        let mut rows = page.iter().flat_map(Envelope::rows);
        rows.any(|row| made(&row.operation.timestamp_utc_ms) < self.began)
    }
    /// How long to wait before the next question, or `None` at the end. The
    /// server owes something to a channel that is `new`.
    pub(crate) fn wait(&self, new: bool, timeout: Duration) -> Option<Duration> {
        // The exchange fails when nothing moves for the whole time.
        let longest = LONGEST.min(timeout / 3);
        let quiet = match new {
            true => longest,
            false => (self.gap + QUIET).min(longest),
        };
        let ended = self.since.elapsed() >= quiet && self.empty >= ANSWERS;
        (!ended).then(|| Duration::from_millis(10 << self.empty.min(4)))
    }
}
