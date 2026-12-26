//! Reader-visible processor timing. The 60 second window stores aggregate
//! counters, never effects, document identifiers or input payloads.
use crate::{Value, json, records::Failure};
use ph_rt::time::{Instant, SystemTime, UNIX_EPOCH};
use serde::Serialize;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
};

/// The window has 12 buckets of 5 seconds, as in TypeScript.
const BUCKET_MS: u64 = 5_000;
const BUCKETS: u64 = 12;

pub(crate) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
#[derive(Default, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct Counters {
    batches: u64,
    ops_delivered: u64,
    ops_scanned: u64,
    ops_matched: u64,
    pages: u64,
    handler_ms: f64,
    max_batch_ms: f64,
    read_ms: f64,
    lookup_ms: f64,
    fill_ms: f64,
    slot_wait_ms: f64,
    pause_ms: f64,
    errors: u64,
}
impl Counters {
    fn add(&mut self, v: &Self) {
        self.batches += v.batches;
        self.ops_delivered += v.ops_delivered;
        self.ops_scanned += v.ops_scanned;
        self.ops_matched += v.ops_matched;
        self.pages += v.pages;
        self.handler_ms += v.handler_ms;
        self.max_batch_ms = self.max_batch_ms.max(v.max_batch_ms);
        self.read_ms += v.read_ms;
        self.lookup_ms += v.lookup_ms;
        self.fill_ms += v.fill_ms;
        self.slot_wait_ms += v.slot_wait_ms;
        self.pause_ms += v.pause_ms;
        self.errors += v.errors;
    }
}
#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct Horizon {
    live: Counters,
    replay: Counters,
    ordinals_advanced: u64,
    busy_ms: f64,
}
impl Horizon {
    fn add(&mut self, h: &Self) {
        self.live.add(&h.live);
        self.replay.add(&h.replay);
        self.ordinals_advanced += h.ordinals_advanced;
        self.busy_ms += h.busy_ms;
    }
}

pub(crate) struct Measurement {
    start: Instant,
    c: Counters,
    types: BTreeMap<String, (usize, f64)>,
    pub from: u64,
    pub to: u64,
    pub replay: bool,
}
impl Measurement {
    pub fn elapsed(&self) -> std::time::Duration {
        self.start.elapsed()
    }
    pub fn new(replay: bool, wait: f64) -> Self {
        Self {
            start: Instant::now(),
            from: 0,
            to: 0,
            replay,
            c: Counters {
                slot_wait_ms: wait,
                ..Default::default()
            },
            types: BTreeMap::new(),
        }
    }
    pub fn read(&mut self, start: Instant, count: usize) {
        self.c.pages += 1;
        self.c.ops_scanned += count as u64;
        self.c.read_ms += start.elapsed().as_secs_f64() * 1000.0;
    }
    /// One handler call with the document type of each operation in it.
    pub fn processed(&mut self, types: &[impl AsRef<str>], start: Instant, ok: bool) {
        let elapsed = start.elapsed().as_secs_f64() * 1000.0;
        self.c.batches += 1;
        self.c.ops_matched += types.len() as u64;
        self.c.ops_delivered += if ok { types.len() as u64 } else { 0 };
        self.c.handler_ms += elapsed;
        self.c.max_batch_ms = self.c.max_batch_ms.max(elapsed);
        for ty in types {
            let totals = self.types.entry(ty.as_ref().to_owned()).or_default();
            totals.0 += 1;
            totals.1 += elapsed / types.len() as f64;
        }
    }
}

#[derive(Default)]
struct State {
    since: u64,
    total: Horizon,
    recent: VecDeque<(u64, Horizon)>,
    types: BTreeMap<String, (usize, f64)>,
    last_batch: Option<Value>,
    last_error: Option<Failure>,
    run_from: u64,
}
impl State {
    /// Drop what left the window.
    fn sweep(&mut self, at: u64) {
        let now = at / BUCKET_MS;
        let old = |(place, _): &mut (u64, Horizon)| now.saturating_sub(*place) >= BUCKETS;
        while self.recent.pop_front_if(old).is_some() {}
        if self.recent.is_empty() {
            self.recent = VecDeque::new();
        }
    }
}
#[derive(Default, Clone)]
pub(crate) struct Timing(Arc<Mutex<State>>);
impl Timing {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn restart(&self, from: u64) {
        let mut s = self.state();
        s.run_from = from;
        s.last_error = None;
    }
    pub fn failure(&self) -> Option<Failure> {
        self.state().last_error.clone()
    }
    pub fn run_from(&self) -> u64 {
        self.state().run_from
    }
    /// Returns true if this error is not the one already known, so that a
    /// retry loop reports it once.
    pub fn fail(&self, message: String) -> bool {
        let mut s = self.state();
        let new = s.last_error.as_ref().is_none_or(|e| e.message != message);
        s.last_error = Some(Failure {
            message,
            at_ms: now(),
        });
        new
    }
    pub fn record(&self, mut m: Measurement, ok: bool) {
        let mut s = self.state();
        let at = now();
        if s.since == 0 {
            s.since = at
        }
        if !ok {
            m.c.errors += 1;
        } else {
            s.last_error = None
        }
        let elapsed = m.start.elapsed().as_secs_f64() * 1000.0;
        if m.c.batches > 0 {
            s.last_batch = Some(
                json!({"atUtcMs":at,"path":if m.replay{"replay"}else{"live"},"ops":m.c.ops_delivered,
                "ms":elapsed,"fromOrdinal":m.from,"toOrdinal":m.to}),
            );
        }
        for (ty, (ops, ms)) in m.types {
            let v = s.types.entry(ty).or_default();
            v.0 += ops;
            v.1 += ms;
        }
        let mut h = Horizon {
            ordinals_advanced: m.to.saturating_sub(m.from),
            busy_ms: elapsed,
            ..Default::default()
        };
        if m.replay {
            h.replay = m.c
        } else {
            h.live = m.c
        }
        s.total.add(&h);
        let place = at / BUCKET_MS;
        s.sweep(at);
        if let Some((last, bucket)) = s.recent.back_mut()
            && *last == place
        {
            bucket.add(&h)
        } else {
            s.recent.push_back((place, h))
        }
    }
    /// A processor without work must not keep the buckets of its last minute.
    pub fn sweep(&self) {
        self.state().sweep(now());
    }
    #[cfg(test)]
    fn sweep_at(&self, at: u64) -> usize {
        let mut state = self.state();
        state.sweep(at);
        state.recent.len()
    }
    pub fn snapshot(&self, name: &str, ordinal: u64, head: u64) -> Value {
        let mut state = self.state();
        let at = now();
        state.sweep(at);
        let mut w = Horizon::default();
        for (_, bucket) in &state.recent {
            w.add(bucket);
        }
        let secs = (at.saturating_sub(state.since) as f64 / 1000.0).clamp(1.0, 60.0);
        let ops = (w.live.ops_delivered + w.replay.ops_delivered) as f64 / secs;
        let rate = w.ordinals_advanced as f64 / secs;
        let lag = head.saturating_sub(ordinal);
        let phase = if lag == 0 { "live" } else { "catching-up" };
        let types = state
            .types
            .iter()
            .map(|(ty, (n, ms))| json!({"documentType":ty,"ops":n,"handlerMs":ms}))
            .collect::<Vec<_>>();
        json!({"processorId":name,"name":name,"factoryId":name,"driveId":"","driveLabel":"","phase":phase,
            "lastOrdinal":ordinal,"queueDepth":{"tasks":u64::from(lag>0),"ops":lag},"ordinalsBehind":lag,
            "opsPerSecond":ops,"ordinalsPerSecond":rate,"etaMs":(rate>0.0).then(||lag as f64*1000.0/rate),
            "sinceUtcMs":(state.since>0).then_some(state.since),"total":state.total,"window":w,"windowMs":60000,
            "lastBatch":state.last_batch,"byDocumentType":types,"runFrom":state.run_from,
            "lastErrorTimestampUtcMs":state.last_error.as_ref().map(|e| e.at_ms)})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quiet_processor_keeps_no_buckets() {
        let timing = Timing::default();
        let start = now();
        for _ in 0..100 {
            let mut work = Measurement::new(false, 0.);
            work.processed(&["lab/sprint"], work.start, true);
            timing.record(work, true);
        }
        let end = now();
        assert!((1..=2 + (end - start) / BUCKET_MS).contains(&(timing.sweep_at(end) as u64)));
        let seen = timing.snapshot("p", 1, 1);
        assert_eq!(seen["window"]["live"]["opsDelivered"], 100);
        assert_eq!(timing.sweep_at(end + 60_000), 0);
        // The totals stay.
        let seen = timing.snapshot("p", 1, 1);
        assert_eq!(seen["window"]["live"]["opsDelivered"], 0);
        assert_eq!(seen["total"]["live"]["opsDelivered"], 100);
    }
}
