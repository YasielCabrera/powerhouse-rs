//! What the window needs: `scripts/desktop-measure.mjs` starts the app with
//! `--measure` and reads one JSON object from each line of its output.
use crate::{Workspace, egui::*, workspace::Command};
use anyhow::Result;
use futures::{StreamExt, TryStreamExt, stream};
use ph_sdk::{Action, Creation, Relationship};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Time for the work that follows a start, such as the first layout.
const SETTLE: Duration = Duration::from_secs(5);
const SCROLLED: usize = 300;
/// The time from one frame of the scroll to the next one, as on a display with
/// 120 frames in a second. A window that nobody sees draws without a pause, and
/// then the graphics driver keeps a buffer for each frame that still waits.
const FRAME: Duration = Duration::from_millis(8);
/// The system can take unused memory back in this time.
const REST: Duration = Duration::from_secs(10);

fn print(event: &str, mut fields: Value) {
    fields["event"] = event.into();
    println!("{fields}");
}
fn now() -> f64 {
    let time = SystemTime::now().duration_since(UNIX_EPOCH);
    time.unwrap_or_default().as_secs_f64() * 1000.
}

/// The data of a profile that is measured.
pub enum Fill {
    /// A drive with this number of documents.
    Drive(usize),
    /// A document with this number of operations.
    History(usize),
}

/// Create a drive with this number of documents and open it. The documents
/// are real and signed. They join the drive in large groups.
pub(crate) async fn fill(ws: &mut Workspace, documents: usize) -> Result<()> {
    let client = ws.runtime.client.clone();
    let drive = client.create_named(ph_drive::DRIVE, "Large drive").await?;
    let source = drive.key();
    let models = [ph_examples::SPRINT, ph_examples::LEDGER];
    let children: Vec<Relationship> = stream::iter(0..documents)
        .map(|i| {
            let options = Creation {
                name: format!("Document {:05}", i + 1),
                ..Default::default()
            };
            let (client, source, model) = (&client, &source, models[i % models.len()]);
            async move {
                let doc = client.create(model, options).await?.document().await?;
                let mut edge = Relationship::new(source, &doc.header.id, ph_drive::CHILD);
                edge.metadata = Some(ph_drive::metadata(model, None));
                anyhow::Ok(edge)
            }
        })
        .buffered(32)
        .try_collect()
        .await?;
    for group in children.chunks(500) {
        let actions = group.iter().map(|edge| edge.action("ADD_RELATIONSHIP"));
        let job = client.execute(&source, actions.collect()).await?;
        job.readable().await?.ensure_applied()?;
    }
    ws.apply(Command::Location {
        drive: Some(source),
        folder: None,
    })
    .await
}

/// Create a document with this number of signed operations and open it.
pub(crate) async fn fill_history(ws: &mut Workspace, operations: usize) -> Result<()> {
    let client = ws.runtime.client.clone();
    let doc = client
        .create_named(ph_examples::SPRINT, "Long history")
        .await?;
    let key = doc.key();
    let mut left = 0..operations;
    while !left.is_empty() {
        let goals = left.by_ref().take(500);
        let goals = goals.map(|i| Action::new("SET_GOAL", json!({"goal": format!("Goal {i}")})));
        let job = client.execute(&key, goals.collect()).await?;
        job.readable().await?.ensure_applied()?;
    }
    ws.apply(Command::Select(key)).await
}

#[derive(Default)]
struct Shared {
    frames: AtomicU64,
    scroll: AtomicBool,
}
pub(crate) struct Measure {
    idle: Duration,
    shared: Arc<Shared>,
    scrolled: Vec<f32>,
    history: bool,
}
impl Measure {
    pub(crate) fn new(idle: Duration) -> Self {
        Self {
            idle,
            shared: Arc::default(),
            scrolled: vec![],
            history: false,
        }
    }
    /// The person at this computer can still move the pointer over the window.
    pub(crate) fn inject(&mut self, input: &mut RawInput) {
        let mut events = vec![];
        if self.shared.scroll.load(SeqCst) {
            let area = input.screen_rect.map_or(pos2(600., 400.), |r| r.center());
            events.push(Event::PointerMoved(area));
            events.push(Event::MouseWheel {
                unit: MouseWheelUnit::Point,
                delta: vec2(0., -60.),
                phase: TouchPhase::Move,
                source: MouseWheelSource::Wheel,
                modifiers: Modifiers::NONE,
            });
        }
        crate::smoke::drive_test_input(input, &mut events);
    }
    /// `history` is the time until the first rows of a history.
    pub(crate) fn step(&mut self, ctx: &Context, frame: &eframe::Frame, history: Option<Duration>) {
        if let Some(took) = history.filter(|_| !self.history) {
            self.history = true;
            print("history", json!({"ms": took.as_secs_f64() * 1000.}));
        }
        match self.shared.frames.fetch_add(1, SeqCst) {
            0 => return ctx.request_repaint(),
            // The first frame is on the screen.
            1 => {
                print("usable", json!({"at": now()}));
                let (ctx, shared, idle) = (ctx.clone(), self.shared.clone(), self.idle);
                std::thread::spawn(move || {
                    if let Err(error) = watch(&shared, idle) {
                        eprintln!("The measuring stopped: {error:#}");
                        std::process::exit(1);
                    }
                    ctx.request_repaint();
                });
            }
            _ => {}
        }
        if !self.shared.scroll.load(SeqCst) {
            return;
        }
        // This is the time of the frame before this one.
        self.scrolled.extend(frame.info().cpu_usage);
        if self.scrolled.len() <= SCROLLED {
            return ctx.request_repaint_after(FRAME);
        }
        self.shared.scroll.store(false, SeqCst);
        self.scrolled.remove(0);
        self.scrolled.sort_by(f32::total_cmp);
        let at = |part: f32| self.scrolled[((SCROLLED - 1) as f32 * part) as usize] * 1000.;
        let memory = usage().map(|usage| usage.memory).unwrap_or_default();
        print(
            "scroll",
            json!({"median": at(0.5), "p95": at(0.95), "max": at(1.), "memory": memory}),
        );
        let ctx = ctx.clone();
        std::thread::spawn(move || {
            std::thread::sleep(REST);
            let memory = usage().map(|usage| usage.memory).unwrap_or_default();
            print("rested", json!({"memory": memory}));
            ctx.send_viewport_cmd(ViewportCommand::Close);
        });
    }
}
fn watch(shared: &Shared, idle: Duration) -> Result<()> {
    std::thread::sleep(SETTLE);
    let before = usage()?;
    let frames = shared.frames.load(SeqCst);
    print("started", json!({"memory": before.memory}));
    std::thread::sleep(idle);
    let after = usage()?;
    print(
        "idle",
        json!({
            "seconds": idle.as_secs_f64(),
            "frames": shared.frames.load(SeqCst) - frames,
            "processor": (after.processor - before.processor).as_secs_f64(),
            "memory": after.memory,
        }),
    );
    shared.scroll.store(true, SeqCst);
    Ok(())
}

/// What this process alone uses now.
struct Usage {
    /// Bytes that no other process can share, also when the system compressed
    /// them or moved them to a disk.
    memory: u64,
    /// The time of all threads since the start.
    processor: Duration,
}
#[cfg(unix)]
fn usage() -> Result<Usage> {
    use anyhow::Context as _;
    // SAFETY: a zeroed value is valid, and the system fills the whole of it.
    let times = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        anyhow::ensure!(
            libc::getrusage(libc::RUSAGE_SELF, &mut usage) == 0,
            std::io::Error::last_os_error()
        );
        usage
    };
    let time = |value: libc::timeval| {
        Duration::from_secs(value.tv_sec as u64) + Duration::from_micros(value.tv_usec as u64)
    };
    Ok(Usage {
        memory: private_memory().context("cannot read the memory of this process")?,
        processor: time(times.ru_utime) + time(times.ru_stime),
    })
}
/// The number that the Activity Monitor shows.
#[cfg(target_os = "macos")]
fn private_memory() -> Option<u64> {
    // SAFETY: the buffer has the type that belongs to this version.
    unsafe {
        let mut info: libc::rusage_info_v4 = std::mem::zeroed();
        let buffer = (&raw mut info).cast();
        let result = libc::proc_pid_rusage(
            std::process::id() as libc::c_int,
            libc::RUSAGE_INFO_V4,
            buffer,
        );
        (result == 0).then_some(info.ri_phys_footprint)
    }
}
#[cfg(all(unix, not(target_os = "macos")))]
fn private_memory() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let field = |name: &str| {
        let line = status.lines().find_map(|line| line.strip_prefix(name))?;
        line.split_whitespace().next()?.parse::<u64>().ok()
    };
    Some((field("RssAnon:")? + field("RssShmem:")? + field("VmSwap:")?) * 1024)
}
#[cfg(windows)]
fn usage() -> Result<Usage> {
    use windows_sys::Win32::{
        Foundation::FILETIME,
        System::{
            ProcessStatus::{
                K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS, PROCESS_MEMORY_COUNTERS_EX,
            },
            Threading::{GetCurrentProcess, GetProcessTimes},
        },
    };
    // SAFETY: zeroed values are valid, and each size belongs to its buffer.
    let (counters, kernel, user) = unsafe {
        let process = GetCurrentProcess();
        let mut counters: PROCESS_MEMORY_COUNTERS_EX = std::mem::zeroed();
        let size = size_of_val(&counters) as u32;
        let buffer = (&raw mut counters).cast::<PROCESS_MEMORY_COUNTERS>();
        let mut times: [FILETIME; 4] = std::mem::zeroed();
        let [created, ended, kernel, user] = &mut times;
        anyhow::ensure!(
            K32GetProcessMemoryInfo(process, buffer, size) != 0
                && GetProcessTimes(process, created, ended, kernel, user) != 0,
            std::io::Error::last_os_error()
        );
        (counters, times[2], times[3])
    };
    let time = |value: FILETIME| {
        let steps = u64::from(value.dwHighDateTime) << 32 | u64::from(value.dwLowDateTime);
        Duration::from_nanos(steps * 100)
    };
    Ok(Usage {
        memory: counters.PrivateUsage as u64,
        processor: time(kernel) + time(user),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_runtime::{Config, Runtime};

    #[test]
    fn the_numbers_of_this_process_grow_with_its_work() {
        let before = usage().unwrap();
        let block = vec![1u8; 64 << 20];
        let sum: u64 = block.iter().map(|byte| u64::from(*byte)).sum();
        assert_eq!(sum, 64 << 20);
        let after = usage().unwrap();
        assert!(after.memory > before.memory + (32 << 20));
        assert!(after.processor >= before.processor);
        drop(block);
    }

    #[tokio::test]
    async fn a_filled_drive_opens_with_its_documents() {
        let runtime = Runtime::open(Config::in_memory()).await.unwrap();
        let mut ws = Workspace::open(runtime).await.unwrap();
        fill(&mut ws, 40).await.unwrap();
        let view = ws.snapshot().await.unwrap();
        assert_eq!(view.visible.len(), 40);
        assert_eq!(view.visible[39].title, "Document 00040");
        assert!(view.prefs.drive.is_some());
        fill_history(&mut ws, 1200).await.unwrap();
        let doc = ws.snapshot().await.unwrap().selected.unwrap();
        assert_eq!(doc.revisions["global"], 1200);
        assert_eq!(doc.state["global"]["goal"], "Goal 1199");
        ws.close().await.unwrap();
    }
}
