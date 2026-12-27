//! The one alarm of the object. The platform wakes the object at its time,
//! also after the program or the machine ended.
//!
//! Each commit makes sure that an alarm comes soon. The database does this in
//! the same turn, so the platform stores both or none, wherever the work comes
//! from. After the work, the alarm moves to the time of the next duty, or goes
//! away. Each change costs a written row, so an alarm that is good enough stays.

/// After a commit, somebody looks after the work within this time, even if the
/// program ends now.
const SOON: u64 = 5_000;
/// The next alarm while one is running. It only comes if the program ends.
const SAFE: u64 = 10_000;
/// The platform can be late by a minute. An alarm that is older got lost.
const LATE: u64 = 60_000;
/// Duties can be earlier by this time than they asked for, to save a row.
const CLOSE: u64 = 500;

/// What to tell the platform. The times are milliseconds since 1970.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    Keep,
    Set(u64),
    Delete,
}
/// The time of an alarm, or none.
pub type Alarm = Option<u64>;

/// `set` is good if it comes, and not later than this.
fn by(set: Alarm, latest: u64, now: u64) -> Order {
    match set {
        Some(at) if at <= latest && at + LATE > now => Order::Keep,
        _ => Order::Set(latest),
    }
}
/// A commit made work. If the program is `working` already, it looks for more
/// at the end, and the alarm of [`at_alarm`] is good enough.
pub fn at_commit(set: Alarm, working: bool, now: u64) -> Order {
    match set {
        Some(at) if working && (now..=now + SAFE).contains(&at) => Order::Keep,
        _ => by(set, now + SOON, now),
    }
}
/// An alarm came, and its work begins.
pub fn at_alarm(now: u64) -> Order {
    Order::Set(now + SAFE)
}
/// No work is due before `next`.
pub fn at_rest(set: Alarm, next: Alarm, now: u64) -> Order {
    match (set, next) {
        (None, None) => Order::Keep,
        (Some(_), None) => Order::Delete,
        (Some(at), Some(next)) if at + CLOSE < next.max(now) => Order::Set(next.max(now)),
        (_, Some(next)) => by(set, next.max(now), now),
    }
}

#[cfg(target_arch = "wasm32")]
pub use platform::{Armed, Timer};
#[cfg(target_arch = "wasm32")]
mod platform {
    use super::{Order, at_alarm, at_commit, at_rest};
    use anyhow::{Result, anyhow};
    use js_sys::{Date, Promise};
    use ph_store::embedded::{Cell, Param, Sql};
    use ph_store_object::{DurableObjectStorage, ObjectDatabase};
    use send_wrapper::SendWrapper;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    };
    use wasm_bindgen::prelude::*;
    use wasm_bindgen_futures::JsFuture;

    #[wasm_bindgen]
    extern "C" {
        type Storage;
        #[wasm_bindgen(method, catch, js_name = setAlarm)]
        fn set_alarm(this: &Storage, at: f64) -> std::result::Result<JsValue, JsValue>;
        #[wasm_bindgen(method, catch, js_name = deleteAlarm)]
        fn delete_alarm(this: &Storage) -> std::result::Result<JsValue, JsValue>;
        #[wasm_bindgen(method, catch)]
        fn sync(this: &Storage) -> std::result::Result<Promise, JsValue>;
    }
    fn now() -> u64 {
        Date::now() as u64
    }

    /// The alarm of the platform. This program is the only one that changes it.
    pub struct Timer {
        storage: SendWrapper<Storage>,
        /// 0 without an alarm.
        at: AtomicU64,
        /// Between an alarm and the end of its work.
        working: AtomicBool,
        orders: AtomicU64,
        /// How late the last alarm came, in milliseconds.
        delay: AtomicU64,
    }
    impl Timer {
        /// `at` is the alarm that the object has now.
        pub fn new(storage: &DurableObjectStorage, at: Option<f64>) -> Arc<Self> {
            let storage: &JsValue = storage.as_ref();
            Arc::new(Self {
                storage: SendWrapper::new(storage.clone().unchecked_into()),
                at: AtomicU64::new(at.unwrap_or_default() as u64),
                working: AtomicBool::new(false),
                orders: AtomicU64::new(0),
                delay: AtomicU64::new(0),
            })
        }
        /// The changes of the alarm. Each costs a written row.
        pub fn orders(&self) -> u64 {
            self.orders.load(Relaxed)
        }
        fn give(&self, order: Order) {
            // The platform keeps the order of these calls, and an answer
            // leaves only when both are safe. Nobody has to wait here.
            let (at, done) = match order {
                Order::Keep => return,
                Order::Set(at) => (at, self.storage.set_alarm(at as f64)),
                Order::Delete => (0, self.storage.delete_alarm()),
            };
            self.orders.fetch_add(1, Relaxed);
            match done {
                Ok(_) => self.at.store(at, Relaxed),
                // The next commit tries again.
                Err(error) => tracing::error!("the alarm did not change: {error:?}"),
            }
        }
        fn set(&self) -> super::Alarm {
            Some(self.at.load(Relaxed)).filter(|at| *at > 0)
        }
        pub fn commit(&self) {
            let working = self.working.load(Relaxed);
            self.give(at_commit(self.set(), working, now()));
        }
        pub fn delay(&self) -> u64 {
            self.delay.load(Relaxed)
        }
        /// An earlier program saw this delay.
        pub fn restore_delay(&self, delay: u64) {
            self.delay.store(delay, Relaxed);
        }
        /// The platform forgets an alarm when it comes. `planned` is the time
        /// that it had, if the platform tells it.
        pub fn came(&self, planned: Option<f64>) {
            if let Some(at) = planned.map(|at| at as u64).or_else(|| self.set()) {
                self.restore_delay(now().saturating_sub(at));
            }
            self.working.store(true, Relaxed);
            self.give(at_alarm(now()));
        }
        pub fn rest(&self, next: super::Alarm) {
            self.working.store(false, Relaxed);
            self.give(at_rest(self.set(), next, now()));
        }
        /// Wait until all writes and the alarm are on the disk.
        pub async fn flush(&self) -> Result<()> {
            let failed = |e: JsValue| anyhow!("the storage did not confirm its writes: {e:?}");
            let done = self.storage.sync().map_err(failed)?;
            let done = SendWrapper::new(JsFuture::from(done));
            done.await.map(drop).map_err(failed)
        }
    }

    /// The database, which sets the alarm with each commit.
    pub struct Armed {
        pub database: ObjectDatabase,
        pub timer: Arc<Timer>,
    }
    impl Sql for Armed {
        fn run(&self, text: &str, params: &[Param<'_>]) -> ph_store::Result<Vec<Vec<Cell>>> {
            self.database.run(text, params)
        }
        fn transaction(
            &self,
            work: &mut dyn FnMut() -> ph_store::Result<()>,
        ) -> ph_store::Result<()> {
            let before = self.database.rows().written;
            self.database.transaction(work)?;
            if self.database.rows().written > before {
                self.timer.commit();
            }
            Ok(())
        }
        fn now_ms(&self) -> u64 {
            self.database.now_ms()
        }
        fn space(&self) -> Option<ph_store::Space> {
            self.database.space()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const NOW: u64 = 1_000_000;

    #[test]
    fn a_commit_keeps_an_earlier_alarm_and_repairs_a_lost_one() {
        let soon = Order::Set(NOW + SOON);
        assert_eq!(at_commit(None, false, NOW), soon);
        assert_eq!(at_commit(Some(NOW + 2 * SOON), false, NOW), soon);
        assert_eq!(at_commit(Some(NOW + SOON - 1), false, NOW), Order::Keep);
        // This one is only late.
        assert_eq!(at_commit(Some(NOW - 1_000), false, NOW), Order::Keep);
        assert_eq!(at_commit(Some(NOW - LATE), false, NOW), soon);
    }

    #[test]
    fn the_work_of_an_alarm_keeps_the_alarm_behind_it() {
        let Order::Set(safe) = at_alarm(NOW) else {
            panic!("no alarm follows")
        };
        assert_eq!(at_commit(Some(safe), true, NOW), Order::Keep);
        assert_eq!(at_commit(None, true, NOW), Order::Set(NOW + SOON));
        // Much later, the end of the program needs an alarm that comes.
        let now = safe + 1;
        assert_eq!(at_commit(Some(safe), true, now), Order::Keep);
        let now = safe + LATE;
        assert_eq!(at_commit(Some(safe), true, now), Order::Set(now + SOON));
    }

    #[test]
    fn the_alarm_rests_at_the_next_duty() {
        let hour = NOW + 3_600_000;
        assert_eq!(at_rest(None, None, NOW), Order::Keep);
        assert_eq!(at_rest(Some(NOW + SOON), None, NOW), Order::Delete);
        for set in [None, Some(NOW + SOON), Some(hour + 1_000), Some(NOW - LATE)] {
            assert_eq!(at_rest(set, Some(hour), NOW), Order::Set(hour), "{set:?}");
        }
        for set in [hour, hour - CLOSE] {
            assert_eq!(at_rest(Some(set), Some(hour), NOW), Order::Keep);
        }
        // What is due already comes at once.
        assert_eq!(at_rest(None, Some(5), NOW), Order::Set(NOW));
    }
}
