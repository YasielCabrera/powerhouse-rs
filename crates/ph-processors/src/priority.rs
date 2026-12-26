//! The portable part of the Switchboard backfill controller. A host may feed
//! its own latency samples or run this controller as a supervised task.
use crate::{CancellationToken, Task, Value, json};
use anyhow::{Result, ensure};
use ph_rt::async_trait;
use ph_rt::time::Instant;
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Load {
    pub requests: usize,
    pub p95_latency_ms: f64,
    pub event_loop_delay_ms: f64,
    pub idle_for_ms: u64,
}
#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    pub slots: usize,
    pub page_size: u32,
    pub pause_ms: u64,
    pub give_way: &'static str,
}
impl Settings {
    pub fn at(level: usize) -> Result<Self> {
        let (slots, page_size, pause_ms, give_way) = match level {
            0 => (0, 0, 0, "stop"),
            1 => (1, 100, 50, "pause"),
            2 => (1, 250, 20, "pause"),
            3 => (2, 250, 10, "pause"),
            4 => (3, 500, 0, "yield"),
            5 => (4, 500, 0, "yield"),
            6 => (6, 1000, 0, "yield"),
            7 => (8, 2000, 0, "none"),
            _ => anyhow::bail!(Fault::BAD_USER_INPUT.because("priority must be between 0 and 7")),
        };
        Ok(Self {
            slots,
            page_size,
            pause_ms,
            give_way,
        })
    }
}
struct State {
    level: usize,
    fixed: bool,
    reason: String,
    calm: usize,
    idle: usize,
    cooldown: usize,
    sample: Option<Load>,
    recent: VecDeque<(Instant, f64)>,
    last: Instant,
    active: usize,
}
impl Default for State {
    fn default() -> Self {
        Self {
            level: 4,
            fixed: false,
            reason: "starting".into(),
            calm: 0,
            idle: 0,
            cooldown: 0,
            sample: None,
            recent: VecDeque::new(),
            last: Instant::now(),
            active: 0,
        }
    }
}
impl State {
    fn observe(&mut self, sample: Load) {
        if self.fixed {
            return;
        }
        self.sample = Some(sample);
        self.cooldown = self.cooldown.saturating_sub(1);
        let Load {
            requests,
            p95_latency_ms: latency,
            event_loop_delay_ms: delay,
            idle_for_ms: idle,
        } = sample;
        if latency > 250.0 || delay > 100.0 {
            self.calm = 0;
            self.idle = 0;
            let reason = if latency > 250.0 {
                format!("pressure: p95 {} ms", latency.round())
            } else {
                format!("pressure: loop delay {} ms", delay.round())
            };
            if self.cooldown > 0 {
                self.reason = format!("{reason}, cooling down");
                return;
            }
            self.cooldown = 5;
            self.level = self.level.saturating_sub(2).max(1);
            self.reason = reason;
        } else if requests > 0 && latency < 125.0 && delay < 50.0 {
            self.idle = 0;
            self.level = self.level.min(5);
            self.calm += 1;
            if self.calm >= 5 {
                self.calm = 0;
                self.level = (self.level + 1).min(5)
            }
            self.reason = "busy, healthy".into();
        } else if requests == 0 && idle >= 10_000 {
            self.calm = 0;
            self.idle += 1;
            if self.idle >= 2 {
                self.idle = 0;
                self.level = (self.level + 1).min(6)
            }
            self.reason = format!("idle {} s", idle / 1000);
        } else {
            self.calm = 0;
            self.idle = 0;
            self.reason = "holding".into();
        }
    }
}
#[derive(Clone, Default)]
pub struct Priority {
    state: Arc<Mutex<State>>,
    changed: Arc<watch::Sender<()>>,
}

pub(crate) struct Slot {
    controller: Priority,
    pub settings: Settings,
}
impl Drop for Slot {
    fn drop(&mut self) {
        self.controller.state().active -= 1;
        self.controller.changed.send_replace(());
    }
}
impl Priority {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn set(&self, mode: &str, level: Option<usize>) -> Result<()> {
        let fixed = mode == "fixed";
        ensure!(
            matches!((mode, level), ("fixed", Some(0..=7)) | ("dynamic", None)),
            Fault::BAD_USER_INPUT.because("invalid catch-up priority")
        );
        let mut state = self.state();
        *state = State {
            level: level.unwrap_or(4),
            fixed,
            active: state.active,
            reason: if fixed { "fixed" } else { "starting" }.into(),
            ..Default::default()
        };
        drop(state);
        self.changed.send_replace(());
        Ok(())
    }
    pub fn status(&self) -> Value {
        let state = self.state();
        json!({"mode":if state.fixed{"fixed"}else{"dynamic"},"level":state.level,
            "settings":Settings::at(state.level).expect("checked level"),"reason":state.reason,"sample":state.sample})
    }
    pub fn tick(&self, sample: Load) {
        self.state().observe(sample);
        self.changed.send_replace(());
    }
    pub fn request(&self, elapsed: Duration) {
        let mut state = self.state();
        if state.fixed {
            return;
        }
        let now = Instant::now();
        state.last = now;
        if state.recent.len() >= 16_384 {
            state.recent.pop_front();
        }
        state
            .recent
            .push_back((now, elapsed.as_secs_f64() * 1000.0));
    }
    fn sample(&self, delay: Duration) -> Load {
        let mut state = self.state();
        while state
            .recent
            .front()
            .is_some_and(|(t, _)| t.elapsed() > Duration::from_secs(5))
        {
            state.recent.pop_front();
        }
        let mut values: Vec<_> = state.recent.iter().map(|(_, v)| *v).collect();
        let idle_for_ms = state.last.elapsed().as_millis() as u64;
        drop(state);
        let requests = values.len();
        let p95 = if requests > 0 {
            *values
                .select_nth_unstable_by((requests * 95).div_ceil(100) - 1, f64::total_cmp)
                .1
        } else {
            0.0
        };
        Load {
            requests,
            p95_latency_ms: p95,
            event_loop_delay_ms: delay.as_secs_f64() * 1000.0,
            idle_for_ms,
        }
    }
    /// A permit covers a single page and is taken before the store lease. None
    /// if no slot is free. `changes` then tells when to ask again.
    pub(crate) fn slot(&self) -> Option<Slot> {
        let mut state = self.state();
        let settings = Settings::at(state.level).expect("checked level");
        if state.active >= settings.slots {
            return None;
        }
        state.active += 1;
        Some(Slot {
            settings,
            controller: self.clone(),
        })
    }
    pub(crate) fn has_slot(&self) -> bool {
        let state = self.state();
        state.active < Settings::at(state.level).expect("checked level").slots
    }
    /// Sees each slot that gets free and each new level from now on.
    pub(crate) fn changes(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }
}
/// No duty, because this work is only good for a native server: it measures how
/// late the timers of the process are, and nothing of it is due in a server
/// without requests.
#[async_trait]
impl Task for Priority {
    fn name(&self) -> &str {
        "switchboard.catch-up"
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        loop {
            let start = Instant::now();
            let tick = Duration::from_secs(1);
            tokio::select! {
                _=stop.cancelled()=>return Ok(()),
                _=ph_rt::time::sleep(tick)=>self.tick(self.sample(start.elapsed().saturating_sub(tick)))
            }
        }
    }
}
