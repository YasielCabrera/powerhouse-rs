//! Runs the bundle of a document model in QuickJS, with limits.
//!
//! The server links this crate. A host that cannot link C code runs the same
//! crate as a WebAssembly module of its own, from `examples/quickjs.rs`. So a
//! model has the same engine, and gives the same answers, in both.
//!
//! The engine has no modules, files, network and timers. Its clock stands at
//! the time that the host gives with each call.
#[cfg(target_arch = "wasm32")]
pub mod blocks;
mod heap;
mod search;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use heap::Heap;
use rquickjs::{CatchResultExt, Context, Ctx, FromJs, Function, Runtime};
use sha2::Digest;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
#[cfg(not(target_arch = "wasm32"))]
use std::time::{Duration, Instant};

/// The engine asks after so many loops and calls whether it has to stop.
const STEP: u64 = 10_000;
/// The work of one small allocation. With it, a loop that builds texts or objects
/// ends about as soon as one that only calls functions.
const ALLOCATION: u64 = 20;
/// After so much work of allocations, a call with a time asks for it.
const LOOK: u64 = 65_536;

/// How long one call may run.
#[derive(Clone, Copy, Debug)]
pub enum Budget {
    #[cfg(not(target_arch = "wasm32"))]
    Time(Duration),
    /// For a host whose clock stands still while code runs. A loop, a call and
    /// an attempt of a regular expression count as 1, and an allocation as
    /// [`ALLOCATION`] or more, because functions of the engine do more work at
    /// once. In WebAssembly their loops count too, see `src/blocks.rs`.
    Work(u64),
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub budget: Budget,
    pub heap_bytes: usize,
    pub stack_bytes: usize,
}

/// Why a call has no answer. The engine is then not usable any more.
#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    OutOfMemory,
    /// The budget is used up.
    Interrupted,
    /// JavaScript threw this, or the bundle is not one of a model.
    Broken(String),
}
type Result<T> = std::result::Result<T, Failure>;

fn broken(error: impl std::fmt::Display) -> Failure {
    Failure::Broken(error.to_string())
}

/// Stops the code when the budget of a call is used up.
#[derive(Clone)]
struct Watch {
    budget: Budget,
    #[cfg(not(target_arch = "wasm32"))]
    started: Instant,
    /// The end of the call, in milliseconds or work.
    end: Arc<AtomicU64>,
    work: Arc<AtomicU64>,
    /// Whether a function had to stop. JavaScript can catch this and go on, so
    /// the answer means nothing.
    stopped: Arc<AtomicBool>,
}
impl Watch {
    fn new(budget: Budget) -> Self {
        Self {
            budget,
            #[cfg(not(target_arch = "wasm32"))]
            started: Instant::now(),
            end: Arc::default(),
            work: Arc::default(),
            stopped: Arc::default(),
        }
    }
    fn now(&self) -> u64 {
        match self.budget {
            #[cfg(not(target_arch = "wasm32"))]
            Budget::Time(_) => self.started.elapsed().as_millis() as u64,
            Budget::Work(_) => self.work.load(Ordering::Relaxed),
        }
    }
    fn begin(&self) {
        let end = self.now().saturating_add(match self.budget {
            #[cfg(not(target_arch = "wasm32"))]
            Budget::Time(time) => u64::try_from(time.as_millis()).unwrap_or(u64::MAX),
            Budget::Work(work) => work,
        });
        self.end.store(end, Ordering::Relaxed);
        self.stopped.store(false, Ordering::Relaxed);
        #[cfg(target_arch = "wasm32")]
        blocks::allow(match self.budget {
            Budget::Work(work) => work.saturating_mul(blocks::IN_A_STEP),
        });
    }
    /// Outside of a call nothing may end the engine.
    fn end(&self) {
        #[cfg(target_arch = "wasm32")]
        blocks::allow(u64::MAX);
    }
    fn is_over(&self) -> bool {
        self.now() >= self.end.load(Ordering::Relaxed)
    }
    /// Whether a function has to stop, although the engine did not ask yet.
    fn stops(&self) -> bool {
        let stops = !self.counts() && self.is_over();
        if stops {
            self.stopped.store(true, Ordering::Relaxed);
        }
        stops
    }
    /// Whether the code may allocate this block. A loop over long texts uses up
    /// its budget long before the engine asks again.
    fn allocates(&self, size: usize) -> bool {
        // Somebody has to fill the bytes too.
        let work = ALLOCATION + size as u64 / 8;
        let before = self.work.fetch_add(work, Ordering::Relaxed);
        if self.counts() {
            return !self.is_over();
        }
        // The clock costs as much as a small allocation.
        before / LOOK == (before + work) / LOOK || !self.stops()
    }
    fn counts(&self) -> bool {
        matches!(self.budget, Budget::Work(_))
    }
    /// The engine asks this again and again while code runs.
    fn step(&self) -> bool {
        self.work.fetch_add(STEP, Ordering::Relaxed);
        self.is_over()
    }
}

/// One bundle that is loaded.
pub struct Session {
    context: Context,
    watch: Watch,
    exhausted: Arc<AtomicBool>,
}

impl Session {
    /// Load a bundle of `bundle.mjs`. It gives the descriptions of the models
    /// as JSON too. `random` fills a buffer with random bytes.
    pub fn start(
        bundle: &str,
        limits: Limits,
        random: fn(&mut [u8]) -> bool,
    ) -> Result<(Self, String)> {
        let exhausted = Arc::new(AtomicBool::new(false));
        let watch = Watch::new(limits.budget);
        watch.begin();
        let heap = Heap::new(limits.heap_bytes, exhausted.clone(), watch.clone());
        let runtime = Runtime::new_with_alloc(heap).map_err(broken)?;
        runtime.set_max_stack_size(limits.stack_bytes);
        let interrupt = watch.clone();
        runtime.set_interrupt_handler(Some(Box::new(move || interrupt.step())));
        let context = Context::full(&runtime).map_err(broken)?;
        let watched = watch.clone();
        let session = Self {
            context,
            watch,
            exhausted,
        };
        let descriptions = session.run(|ctx| {
            primitives(&ctx, random).catch(&ctx).map_err(broken)?;
            evaluate::<()>(&ctx, include_str!("prelude.js"))?;
            search::define(&ctx, &watched, limits.heap_bytes)
                .catch(&ctx)
                .map_err(broken)?;
            evaluate::<()>(&ctx, include_str!("methods.js"))?;
            evaluate::<()>(&ctx, bundle)?;
            evaluate(&ctx, "PowerhouseCodeFirst.descriptions")
        })?;
        Ok((session, descriptions))
    }

    /// Give the bundle one request as JSON, and get its answer. `time` is what
    /// the clock of the model shows, in milliseconds since 1970.
    pub fn call(&self, request: &str, time: f64) -> Result<String> {
        self.run(|ctx| {
            let set: Function = evaluate(&ctx, "PowerhouseClock")?;
            set.call::<_, ()>((time,)).catch(&ctx).map_err(broken)?;
            let call: Function = evaluate(&ctx, "PowerhouseCodeFirst.call")?;
            call.call((request,)).catch(&ctx).map_err(broken)
        })
    }

    fn run<T>(&self, work: impl FnOnce(Ctx) -> Result<T>) -> Result<T> {
        self.watch.begin();
        self.exhausted.store(false, Ordering::Relaxed);
        let answer = self.context.with(work);
        self.watch.end();
        // JavaScript can catch this one and go on, so the answer means nothing.
        if self.exhausted.load(Ordering::Relaxed) {
            return Err(Failure::OutOfMemory);
        }
        let unsure = answer.is_err() || self.watch.counts();
        if self.watch.stopped.load(Ordering::Relaxed) || unsure && self.watch.is_over() {
            return Err(Failure::Interrupted);
        }
        answer
    }
}

fn evaluate<'js, T: FromJs<'js>>(ctx: &Ctx<'js>, source: &str) -> Result<T> {
    ctx.eval(source).catch(ctx).map_err(broken)
}

/// What `prelude.js` needs from outside of JavaScript.
fn primitives(ctx: &Ctx, random: fn(&mut [u8]) -> bool) -> rquickjs::Result<()> {
    let failed = |what| rquickjs::Error::new_from_js_message("host", "bytes", what);
    let fill = move |bytes: &mut [u8]| match random(bytes) {
        true => Ok(()),
        false => Err(failed("no random numbers")),
    };
    let globals = ctx.globals();
    globals.set(
        "uuid",
        Function::new(ctx.clone(), move || {
            let mut bytes = [0; 16];
            fill(&mut bytes)?;
            rquickjs::Result::Ok(uuid(bytes))
        })?,
    )?;
    globals.set(
        "randomBytes",
        Function::new(ctx.clone(), move |len: u32| {
            let mut bytes = vec![0; len.min(65536) as usize];
            fill(&mut bytes)?;
            rquickjs::Result::Ok(bytes)
        })?,
    )?;
    globals.set(
        "utf8",
        Function::new(ctx.clone(), |text: String| text.into_bytes())?,
    )?;
    globals.set(
        "fromUtf8",
        Function::new(ctx.clone(), |bytes: Vec<u8>| {
            String::from_utf8_lossy(&bytes).into_owned()
        })?,
    )?;
    globals.set(
        "btoa",
        Function::new(ctx.clone(), |text: String| {
            STANDARD.encode(text.chars().map(|c| c as u8).collect::<Vec<_>>())
        })?,
    )?;
    globals.set(
        "digest",
        Function::new(
            ctx.clone(),
            |algorithm: String, bytes: Vec<u8>| match algorithm.as_str() {
                "sha1" => Some(sha1::Sha1::digest(bytes).to_vec()),
                "sha256" => Some(sha2::Sha256::digest(bytes).to_vec()),
                "sha384" => Some(sha2::Sha384::digest(bytes).to_vec()),
                "sha512" => Some(sha2::Sha512::digest(bytes).to_vec()),
                _ => None,
            },
        )?,
    )
}

/// A UUID of version 4. The crate `uuid` would import functions of a browser.
fn uuid(mut bytes: [u8; 16]) -> String {
    bytes[6] = bytes[6] & 0x0f | 0x40;
    bytes[8] = bytes[8] & 0x3f | 0x80;
    let mut text = format!("{:032x}", u128::from_be_bytes(bytes));
    for at in [20, 16, 12, 8] {
        text.insert(at, '-');
    }
    text
}

/// Random bytes of the system.
#[cfg(not(target_arch = "wasm32"))]
pub fn system_random(bytes: &mut [u8]) -> bool {
    getrandom::fill(bytes).is_ok()
}
