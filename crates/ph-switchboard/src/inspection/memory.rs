//! Native RSS sampling. We deliberately do not report OS memory as a V8 heap.
use super::*;
use ph_rt::duty::{Budget, Duty, Next, Place};
use ph_wire::Fault;
use std::{collections::VecDeque, io::Write, path::PathBuf};
use tokio::sync::Notify;

/// The resident and the virtual memory of this process in bytes. None on a host
/// that does not tell it.
pub(super) fn process_memory() -> Option<(usize, usize)> {
    #[cfg(feature = "native")]
    return memory_stats::memory_stats().map(|stats| (stats.physical_mem, stats.virtual_mem));
    #[cfg(not(feature = "native"))]
    None
}

#[derive(Clone)]
pub struct Memory {
    inner: Arc<Mutex<State>>,
    wake: Arc<Notify>,
    directory: Option<PathBuf>,
    reactor: ph_sdk::Reactor,
}
struct State {
    enabled: bool,
    interval: u64,
    outputs: Vec<String>,
    samples: VecDeque<(i64, Value)>,
    started: Option<String>,
    version: u64,
    sink: Option<Sink>,
}
struct Sink {
    file: std::fs::File,
    path: PathBuf,
    bytes: u64,
}
impl Sink {
    fn open(dir: Option<&PathBuf>) -> Result<Self> {
        let dir = dir.context("file telemetry requires a data directory")?;
        #[cfg(feature = "native")]
        ph_identity::private::create_folder(dir)?;
        let path = dir.join(format!("rss-{}.jsonl", uuid::Uuid::new_v4()));
        Ok(Self {
            #[cfg(feature = "native")]
            file: ph_identity::private::create_file(&path)?,
            #[cfg(not(feature = "native"))]
            file: std::fs::File::create_new(&path)?,
            path,
            bytes: 0,
        })
    }
    fn write(&mut self, v: &Value) -> Result<()> {
        let line = serde_json::to_vec(v)?;
        if self.bytes + line.len() as u64 > 8 * 1024 * 1024 {
            use std::io::Seek;
            self.file.set_len(0)?;
            self.file.rewind()?;
            self.bytes = 0;
        }
        self.file.write_all(&line)?;
        self.file.write_all(b"\n")?;
        self.bytes += line.len() as u64 + 1;
        Ok(())
    }
}
impl Memory {
    pub fn new(config: &Config, reactor: ph_sdk::Reactor) -> Self {
        let directory = (!config.node.memory).then(|| config.node.data_dir.join("telemetry"));
        Self {
            inner: Arc::new(Mutex::new(State {
                enabled: false,
                interval: 5000,
                outputs: vec!["memory".into()],
                samples: VecDeque::new(),
                started: None,
                version: 0,
                sink: None,
            })),
            wake: Default::default(),
            directory,
            reactor,
        }
    }
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn configure(&self, args: &Value) -> Result<()> {
        let enabled = args["enabled"].as_bool().context(Fault::BAD_USER_INPUT)?;
        ensure!(
            !enabled || process_memory().is_some(),
            Fault::BAD_USER_INPUT.because("this server cannot tell the memory of its process, so it has no memory telemetry. Look at the numbers of its platform")
        );
        let mut s = self.state();
        let interval = if args["intervalMs"].is_null() {
            s.interval
        } else {
            args["intervalMs"].as_u64().context(Fault::BAD_USER_INPUT)?
        };
        ensure!(
            (100..=3_600_000).contains(&interval),
            Fault::BAD_USER_INPUT.because("telemetry interval is out of range")
        );
        let outputs: Vec<String> = if args["outputs"].is_null() {
            s.outputs.clone()
        } else {
            serde_json::from_value(args["outputs"].clone())?
        };
        ensure!(
            outputs.len() <= 3
                && outputs
                    .iter()
                    .all(|v| matches!(v.as_str(), "memory" | "file" | "console")),
            Fault::BAD_USER_INPUT.because("invalid telemetry output")
        );
        if outputs.iter().any(|v| v == "file") && enabled && s.sink.is_none() {
            s.sink = Some(Sink::open(self.directory.as_ref())?);
        }
        if enabled && !s.enabled {
            s.started = Some(ph_wire::timestamp());
            s.samples.clear();
        }
        s.enabled = enabled;
        s.interval = interval;
        s.outputs = outputs;
        s.version += 1;
        drop(s);
        self.wake.notify_one();
        Ok(())
    }
    pub fn read(&self, args: &Value) -> Result<Value> {
        let s = self.state();
        let since = args["sinceIso"]
            .as_str()
            .map(ph_wire::parse_millis)
            .transpose()?
            .unwrap_or(0);
        let limit = if args["limit"].is_null() {
            100
        } else {
            args["limit"].as_u64().context(Fault::BAD_USER_INPUT)?
        };
        let mut samples = s
            .samples
            .iter()
            .rev()
            .filter(|(t, _)| *t >= since)
            .take(limit.min(1024) as usize)
            .map(|(_, v)| v)
            .collect::<Vec<_>>();
        samples.reverse();
        let summary = if let (Some((start, first)), Some((end, last))) =
            (s.samples.front(), s.samples.back())
            && end > start
        {
            let change = last["rss"].as_f64().unwrap_or_default()
                - first["rss"].as_f64().unwrap_or_default();
            let minutes = (end - start) as f64 / 60_000.;
            json!({"windowMin":minutes,"rssMbPerMin":change/1048576./minutes,
                "topGauges":[],"gauges":[],"runtime":"rust"})
        } else {
            Value::Null
        };
        let path = s
            .sink
            .as_ref()
            .filter(|_| s.enabled && s.outputs.iter().any(|v| v == "file"))
            .map(|sink| &sink.path);
        Ok(
            json!({"enabled":s.enabled,"intervalMs":s.interval,"consoleIntervalMs":s.interval,
            "outputs":s.outputs,"file":path,"startedAt":s.started,"summary":summary,"samples":samples}),
        )
    }
    async fn sample(&self, version: u64) -> Result<()> {
        let (physical, virtual_mem) = ph_rt::spawn_blocking(process_memory)
            .await?
            .context("native memory unavailable")?;
        let head = self.reactor.store().head().await?;
        let time = ph_wire::timestamp();
        let t = ph_wire::parse_millis(&time)?;
        let mut s = self.state();
        if s.version != version || !s.enabled {
            return Ok(());
        }
        let up = s
            .started
            .as_deref()
            .map(ph_wire::parse_millis)
            .transpose()?
            .unwrap_or(t);
        let value = json!({"t":time,"up":(t-up) as f64/1000.0,"runtime":"rust","rss":physical,
            "virtualMem":virtual_mem,"gauges":{"reactor":{"head":head}},"workers":{}});
        if s.outputs.iter().any(|v| v == "console") {
            tracing::info!(sample=%value,"memory");
        }
        if s.outputs.iter().any(|v| v == "file")
            && let Some(sink) = s.sink.as_mut()
        {
            sink.write(&value)?;
        }
        if s.samples.len() >= 1024 {
            s.samples.pop_front();
        }
        s.samples.push_back((t, value));
        Ok(())
    }
}
#[ph_rt::async_trait]
impl Duty for Memory {
    fn name(&self) -> &str {
        "switchboard.memory"
    }
    fn place(&self) -> Place {
        Place::Process
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        let (enabled, interval, version) = {
            let s = self.state();
            (s.enabled, s.interval, s.version)
        };
        if !enabled {
            // An operator wakes it.
            return Ok(Next::Change(None));
        }
        self.sample(version).await?;
        budget.item();
        Ok(Next::after(Duration::from_millis(interval)))
    }
    async fn woken(&self) {
        self.wake.notified().await
    }
}
