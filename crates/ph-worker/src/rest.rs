//! What an object does before it sleeps: it keeps its counters, and sends its
//! metrics, traces and error reports.
//!
//! Nothing here sets an alarm or waits without news. An object that waits for a
//! timer cannot sleep, so the last write and the last request come soon after
//! the work, and an object that nobody uses sleeps as it does without them.
use ph_rt::time::{Duration, Instant};

/// After this time without work, the object may be about to sleep. The platform
/// counts its ten seconds from the end of this pause, so a longer one costs more
/// than the row that it saves.
const QUIET: Duration = Duration::from_secs(1);
/// The same for an object that gets a request every few seconds. It does not
/// sleep between them, and would write one row for each.
const BUSY: Duration = Duration::from_secs(5);
/// So many short pauses in one period show that the object is not about to sleep.
const SHORT: u8 = 3;

/// When to do something that collects news.
#[derive(Clone, Copy, Debug, Default)]
pub struct Pace {
    last: Option<Instant>,
    /// The begin of the present period, and how often it was done since then.
    period: Option<(Instant, u8)>,
}
impl Pace {
    /// How long to wait, if the object worked last at `worked`. The first time
    /// in a program does not wait, because the program can be a short one.
    pub fn wait(&self, every: Duration, worked: Instant, now: Instant) -> Duration {
        let Some(last) = self.last else {
            return Duration::ZERO;
        };
        let often = self
            .period
            .is_some_and(|(began, times)| times > SHORT && now < began + every);
        let quiet = if often { BUSY } else { QUIET };
        let due = (last + every).min(worked + quiet);
        due.saturating_duration_since(now)
    }
    pub fn done(&mut self, every: Duration, now: Instant) {
        self.last = Some(now);
        self.period = match self.period {
            Some((began, times)) if now < began + every => Some((began, times.saturating_add(1))),
            _ => Some((now, 1)),
        };
    }
}

#[cfg(target_arch = "wasm32")]
pub use platform::{Rest, Vitals, limit_notice};
#[cfg(target_arch = "wasm32")]
mod platform {
    use super::Pace;
    use crate::alarm::{Armed, Timer};
    use anyhow::{Context, Result};
    use ph_rt::time::{Duration, Instant, sleep};
    use ph_sdk::Reactor;
    use ph_store::{
        Space, Store,
        embedded::{Cell, EmbeddedStore, Param, Sql},
    };
    use ph_store_object::ObjectDatabase;
    use ph_switchboard::{Number, Reports, Totals};
    use serde::{Deserialize, Serialize};
    use std::{
        cell,
        sync::{Arc, OnceLock},
    };
    use tokio::sync::Notify;

    /// How often the counters are written while the object works.
    const KEEP: Duration = Duration::from_secs(60);

    /// The counters of all programs of this object. They have a table of their
    /// own, and not a place in the store, because each commit of the store sets
    /// the alarm, and because no copy of the store needs them.
    #[derive(Clone, Default, Serialize, Deserialize)]
    #[serde(default)]
    struct Kept {
        totals: Totals,
        starts: u64,
        /// The starts that only gave memory back.
        renewals: u64,
        written: u64,
        /// Of the last alarm, in milliseconds.
        delay: u64,
    }

    /// The numbers of the object.
    pub struct Vitals {
        store: Arc<EmbeddedStore<Armed>>,
        timer: Arc<Timer>,
        /// What the earlier programs counted, with this start.
        earlier: Kept,
        pub reactor: OnceLock<Reactor>,
    }
    impl Vitals {
        /// `renewed` if the last program ended itself to give its memory back.
        pub fn open(
            store: Arc<EmbeddedStore<Armed>>,
            timer: Arc<Timer>,
            renewed: bool,
        ) -> Result<Self> {
            let sql = store.sql();
            sql.run(
                "CREATE TABLE IF NOT EXISTS ph_worker_counts(
                   id INTEGER PRIMARY KEY CHECK(id = 1), text TEXT NOT NULL)",
                &[],
            )?;
            let rows = sql.run("SELECT text FROM ph_worker_counts", &[])?;
            let mut earlier = match rows.first().and_then(|row| row.first()) {
                // Counters are no reason for a server not to start.
                Some(Cell::Text(text)) => serde_json::from_str(text).unwrap_or_else(|error| {
                    tracing::warn!("the counters begin again at zero: {error}");
                    Kept::default()
                }),
                _ => Kept::default(),
            };
            earlier.starts += 1;
            earlier.renewals += u64::from(renewed);
            timer.restore_delay(earlier.delay);
            Ok(Self {
                store,
                timer,
                earlier,
                reactor: OnceLock::new(),
            })
        }
        pub fn totals(&self) -> &Totals {
            &self.earlier.totals
        }
        /// Each change of the alarm is a row too.
        fn written(&self) -> u64 {
            let rows = self.store.sql().database.rows();
            self.earlier.written + rows.written + self.timer.orders()
        }
        pub fn numbers(&self) -> Vec<Number> {
            let careful = self.reactor.get().is_some_and(Reactor::is_careful);
            let number = |name, help, counts, value| Number {
                name,
                help,
                counts,
                value,
            };
            let size = self.store.sql().database.size() as f64;
            vec![
                number(
                    "powerhouse_database_size_bytes",
                    "The size of the database of the object",
                    false,
                    size,
                ),
                number(
                    "powerhouse_database_limit_bytes",
                    "The largest size that the platform allows",
                    false,
                    ObjectDatabase::LIMIT as f64,
                ),
                number(
                    "powerhouse_database_rows_written",
                    "Rows that the platform charges for",
                    true,
                    self.written() as f64,
                ),
                number(
                    "powerhouse_starts",
                    "Starts of the server, also after each sleep",
                    true,
                    self.earlier.starts as f64,
                ),
                number(
                    "powerhouse_memory_restarts",
                    "Starts because the server before held too much memory",
                    true,
                    self.earlier.renewals as f64,
                ),
                number(
                    "powerhouse_alarm_delay_seconds",
                    "How late the last alarm of the object came",
                    false,
                    self.timer.delay() as f64 / 1000.,
                ),
                number(
                    "powerhouse_careful",
                    "1 while the server runs one job at a time after a crash",
                    false,
                    f64::from(u8::from(careful)),
                ),
            ]
        }
        /// Store this start, for a program that perhaps cannot do it later.
        pub fn begin(&self) {
            self.keep(self.totals());
        }
        /// An error is no reason for a server to stop.
        fn keep(&self, totals: &Totals) {
            if let Err(error) = self.write(totals) {
                tracing::warn!("the counters of the server are not stored: {error:#}");
            }
        }
        fn write(&self, totals: &Totals) -> Result<()> {
            let kept = Kept {
                totals: totals.clone(),
                starts: self.earlier.starts,
                renewals: self.earlier.renewals,
                // With the row of this write.
                written: self.written() + 1,
                delay: self.timer.delay(),
            };
            let text = serde_json::to_string(&kept)?;
            let write = self.store.sql().run(
                "INSERT INTO ph_worker_counts(id, text) VALUES (1, $1)
                 ON CONFLICT(id) DO UPDATE SET text = excluded.text",
                &[Param::Text(text.as_str().into())],
            );
            write.map(drop).context("the counters")
        }
    }

    /// A line for `/ready` when the database is nearly full.
    pub fn limit_notice(store: &EmbeddedStore<Armed>) -> Option<String> {
        let space = store.space()?;
        let gigabytes = |bytes| bytes as f64 / 1e9;
        space.is_over(Space::HIGH).then(|| {
            let full = match space.is_over(Space::FULL) {
                true => ", so it takes no new documents",
                false => "",
            };
            let bucket = match store.segments() {
                Some(_) => "",
                None => {
                    " The deployment has no R2 bucket with the binding PH_ATTACHMENTS, so all old operations stay in the database. Add one, and they move there."
                }
            };
            format!(
                "the database has {:.1} GB, and the platform allows {:.0} GB{full}.{bucket} Erase documents, or use another PH_SWITCHBOARD_NAME for new ones",
                gigabytes(space.used),
                gigabytes(space.limit),
            )
        })
    }

    pub struct Rest {
        reports: Reports,
        vitals: Arc<Vitals>,
        state: cell::RefCell<State>,
        /// Ends the pause of the one call that waits.
        news: Notify,
    }
    struct State {
        waits: bool,
        /// Nothing waits for a quiet moment.
        hurries: bool,
        worked: Instant,
        kept: Pace,
        /// What the table has, and the written rows after that write.
        stored: Option<(Totals, u64)>,
        sent: Pace,
    }
    impl Rest {
        pub fn new(reports: Reports, vitals: Arc<Vitals>) -> Self {
            Self {
                reports,
                vitals,
                state: cell::RefCell::new(State {
                    waits: false,
                    hurries: false,
                    worked: Instant::now(),
                    kept: Pace::default(),
                    stored: None,
                    sent: Pace::default(),
                }),
                news: Notify::new(),
            }
        }
        /// Whether a call of [`Rest::begin`] still has something to do.
        pub fn waits(&self) -> bool {
            self.state.borrow().waits
        }
        /// End the pause of the call that waits, if there is one.
        pub fn hurry(&self) {
            let mut state = self.state.borrow_mut();
            if state.waits {
                state.hurries = true;
                self.news.notify_one();
            }
        }
        /// Call this after each piece of work. One call waits for all others.
        pub async fn begin(&self) {
            {
                let mut state = self.state.borrow_mut();
                state.worked = Instant::now();
                if std::mem::replace(&mut state.waits, true) {
                    self.news.notify_one();
                    return;
                }
            }
            loop {
                self.reports.send_events().await;
                let telemetry = self.send().await;
                // The last, because a request can end while the data leaves.
                let counters = self.keep();
                let Some(wait) = [counters, telemetry].into_iter().flatten().min() else {
                    // A failure can come while the last data leaves.
                    if self.reports.has_events() {
                        continue;
                    }
                    break;
                };
                tokio::select! {
                    () = sleep(wait) => {}
                    () = self.news.notified() => {}
                }
            }
            let mut state = self.state.borrow_mut();
            state.waits = false;
            state.hurries = false;
        }
        /// Write the counters if it is time. Gives how long new values wait.
        fn keep(&self) -> Option<Duration> {
            if !self.reports.needs_numbers() {
                return None;
            }
            // Without `/metrics`, the earlier values stay for a later start.
            let totals = self.reports.totals();
            let totals = totals.unwrap_or_else(|| self.vitals.totals().clone());
            let mut state = self.state.borrow_mut();
            let now = (totals, self.vitals.written());
            if state.stored.as_ref() == Some(&now) {
                return None;
            }
            let time = Instant::now();
            let wait = state.kept.wait(KEEP, state.worked, time);
            if !wait.is_zero() && !state.hurries {
                return Some(wait);
            }
            state.kept.done(KEEP, time);
            self.vitals.keep(&now.0);
            // After an error too, or an object without a free row never sleeps.
            state.stored = Some((now.0, self.vitals.written()));
            None
        }
        /// The same for the metrics and traces.
        async fn send(&self) -> Option<Duration> {
            let every = self.reports.telemetry_waits()?;
            {
                let mut state = self.state.borrow_mut();
                let time = Instant::now();
                let wait = state.sent.wait(every, state.worked, time);
                if !wait.is_zero() && !state.hurries {
                    return Some(wait);
                }
                state.sent.done(every, time);
            }
            self.reports.send_telemetry().await;
            // More can have happened meanwhile, and the next turn looks.
            self.reports
                .telemetry_waits()
                .map(|every| every.min(super::QUIET))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const MINUTE: Duration = Duration::from_secs(60);
    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn it_waits_for_quiet_but_never_longer_than_its_time() {
        let start = Instant::now();
        let mut pace = Pace::default();
        assert_eq!(pace.wait(MINUTE, start, start), Duration::ZERO);
        pace.done(MINUTE, start);
        assert_eq!(pace.wait(MINUTE, start, start), QUIET);
        // Each piece of work begins the quiet time again.
        let worked = start + 4 * SECOND;
        assert_eq!(pace.wait(MINUTE, worked, worked + SECOND / 2), SECOND / 2);
        let busy = start + MINUTE;
        assert_eq!(pace.wait(MINUTE, busy, busy), Duration::ZERO);
        assert_eq!(pace.wait(MINUTE, busy, busy - SECOND / 2), SECOND / 2);
        assert_eq!(pace.wait(SECOND / 2, start, start), SECOND / 2);
    }
    #[test]
    fn an_object_with_a_request_every_few_seconds_waits_longer() {
        let start = Instant::now();
        let mut pace = Pace::default();
        for n in 0..4 {
            let now = start + n * 2 * SECOND;
            assert!(pace.wait(MINUTE, now, now) <= QUIET);
            pace.done(MINUTE, now);
        }
        let now = start + 8 * SECOND;
        assert_eq!(pace.wait(MINUTE, now, now), BUSY);
        // The next minute begins again.
        let later = start + MINUTE + SECOND;
        pace.done(MINUTE, later);
        assert_eq!(pace.wait(MINUTE, later, later), QUIET);
    }
}
