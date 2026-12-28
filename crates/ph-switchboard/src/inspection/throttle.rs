//! How often one caller may ask for a check that reads many documents.
use anyhow::Result;
use ph_api::Refusal;
use ph_rt::time::Instant;
use std::{
    collections::HashMap,
    sync::{Mutex, PoisonError},
    time::Duration,
};

const MAX_CALLERS: usize = 10_000;
const MINUTE: Duration = Duration::from_secs(60);

/// Each caller has a number of calls that comes back with the time. The
/// callers that nobody saw for the longest time start again with all of them.
pub(super) struct Throttle {
    calls: u32,
    /// When a caller has all calls again.
    full: Mutex<HashMap<String, Instant>>,
}
impl Throttle {
    pub fn new(calls: u32) -> Self {
        let full = Mutex::default();
        Self { calls, full }
    }
    /// Take one call of the caller, or say when there is one.
    pub fn charge(&self, caller: String, now: Instant) -> Result<()> {
        let one = MINUTE / self.calls;
        let mut all = self.full.lock().unwrap_or_else(PoisonError::into_inner);
        let full = all.get(&caller).map_or(now, |full| (*full).max(now));
        let used = full.duration_since(now) + one;
        // The division can lose less than one nanosecond for each call.
        if let Some(wait) = used.checked_sub(one * self.calls)
            && !wait.is_zero()
        {
            let text = "Too many inspection reads; retry later".into();
            return Err(Refusal::too_many_requests(text, wait).into());
        }
        all.insert(caller, full + one);
        if all.len() > MAX_CALLERS {
            all.retain(|_, full| *full > now);
            let oldest = all.iter().min_by_key(|(_, full)| **full);
            let oldest = oldest.map(|(caller, _)| caller.clone());
            if let Some(caller) = oldest.filter(|_| all.len() > MAX_CALLERS) {
                all.remove(&caller);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wait(throttle: &Throttle, caller: &str, now: Instant) -> Option<u64> {
        let error = throttle.charge(caller.into(), now).err()?;
        let refusal = Refusal::of(&error);
        assert_eq!(refusal.code(), "TOO_MANY_REQUESTS");
        refusal.extensions()["retryAfterMs"].as_u64()
    }

    #[test]
    fn a_caller_waits_until_a_call_comes_back() {
        let (throttle, start) = (Throttle::new(6), Instant::now());
        for _ in 0..6 {
            assert_eq!(wait(&throttle, "a", start), None);
        }
        assert_eq!(wait(&throttle, "a", start), Some(10_000));
        assert_eq!(wait(&throttle, "b", start), None);
        let later = start + Duration::from_secs(10);
        assert_eq!(wait(&throttle, "a", later), None);
        assert_eq!(wait(&throttle, "a", later), Some(10_000));
    }

    #[test]
    fn a_caller_that_waits_exactly_this_time_is_admitted() {
        for calls in [1, 5, 7, 59, 1000] {
            let (throttle, start) = (Throttle::new(calls), Instant::now());
            for _ in 0..calls {
                assert_eq!(wait(&throttle, "a", start), None);
            }
            let later = start + Duration::from_millis(3);
            let after = wait(&throttle, "a", later).unwrap();
            assert_eq!(
                wait(&throttle, "a", later + Duration::from_millis(after)),
                None
            );
        }
    }

    #[test]
    fn the_number_of_callers_in_memory_has_a_limit() {
        let (throttle, start) = (Throttle::new(1), Instant::now());
        for caller in 0..=MAX_CALLERS {
            let now = start + Duration::from_micros(caller as u64);
            assert_eq!(wait(&throttle, &caller.to_string(), now), None);
        }
        assert_eq!(throttle.full.lock().unwrap().len(), MAX_CALLERS);
        let now = start + Duration::from_secs(1);
        assert_eq!(wait(&throttle, "0", now), None);
        assert!(wait(&throttle, &MAX_CALLERS.to_string(), now).is_some());
    }
}
