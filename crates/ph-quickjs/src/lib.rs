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
use rquickjs::{CatchResultExt, Context, Ctx, FromJs, Function, Persistent, Runtime, qjs};
use sha2::Digest;
use std::ffi::{c_int, c_void};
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
/// More bytes than the engine asks for to make an error. It takes small blocks
/// from pages of 4 KB, and can need a new page for each part of the error.
const ERROR: u64 = 32 * 1024;
/// The most bytes for such errors in one call. Code that goes on after a stop
/// can keep what it gets.
const ERRORS: u64 = 1024 * 1024;
/// So many stops use up the steps of the engine, for each one that does not. That
/// takes about as long as some hundred steps that drop an error.
const ROW: u64 = 64;

/// The stack of a call. A small function can call itself at least 1,000 times in
/// it on each system, and 250 times through `forEach`, `map` or `reduce`. The
/// engine measures its stack and does not count calls, and one of them needs
/// about 1 KB, but 5 KB in the code that the compiler of Microsoft writes.
#[cfg(not(target_arch = "wasm32"))]
pub const STACK: usize = if cfg!(windows) { 6 << 20 } else { 1280 << 10 };
/// What the code below and above the engine needs next to its stack.
#[cfg(not(target_arch = "wasm32"))]
const AROUND: usize = 256 << 10;

/// Threads of a server have 2 MiB, and another host can have less. So a call
/// takes a new stack until it ends if this thread has not enough left.
fn with_stack<T>(bytes: usize, work: impl FnOnce() -> T) -> T {
    #[cfg(not(target_arch = "wasm32"))]
    return stacker::maybe_grow(bytes + AROUND, bytes + 2 * AROUND, work);
    #[cfg(target_arch = "wasm32")]
    {
        let _ = bytes;
        work()
    }
}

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
    /// See `STACK`. The thread does not need this much.
    pub stack_bytes: usize,
}

/// Why a call has no answer. The engine is then not usable any more.
#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    OutOfMemory,
    /// The budget is used up. A next call has no `Error.prepareStackTrace`.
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
    /// The end of the call, in nanoseconds or work.
    end: Arc<AtomicU64>,
    work: Arc<AtomicU64>,
    /// Whether a function had to stop. JavaScript can catch this and go on, so
    /// the answer means nothing.
    stopped: Arc<AtomicBool>,
    /// Whether the engine had to end the call.
    ending: Arc<AtomicBool>,
    /// The bytes that the engine still gets for the error of this stop.
    grant: Arc<AtomicU64>,
    /// The bytes that are left for all stops of the call.
    grants: Arc<AtomicU64>,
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
            ending: Arc::default(),
            grant: Arc::default(),
            grants: Arc::default(),
        }
    }
    fn now(&self) -> u64 {
        match self.budget {
            #[cfg(not(target_arch = "wasm32"))]
            Budget::Time(_) => self.started.elapsed().as_nanos() as u64,
            Budget::Work(_) => self.work.load(Ordering::Relaxed),
        }
    }
    /// The budget of a whole call.
    fn whole(&self) -> u64 {
        match self.budget {
            #[cfg(not(target_arch = "wasm32"))]
            Budget::Time(time) => u64::try_from(time.as_nanos()).unwrap_or(u64::MAX),
            Budget::Work(work) => work,
        }
    }
    /// Begin a call that has this part of the budget.
    fn begin(&self, part: f64) {
        let budget = (self.whole() as f64 * part) as u64;
        let end = self.now().saturating_add(budget);
        self.end.store(end, Ordering::Relaxed);
        self.stopped.store(false, Ordering::Relaxed);
        self.ending.store(false, Ordering::Relaxed);
        self.grant.store(0, Ordering::Relaxed);
        self.grants.store(ERRORS, Ordering::Relaxed);
        #[cfg(target_arch = "wasm32")]
        blocks::allow(budget.saturating_mul(blocks::IN_A_STEP));
    }
    /// The part of the budget that the call did not use.
    fn left(&self) -> f64 {
        let end = self.end.load(Ordering::Relaxed);
        let left = end.saturating_sub(self.now());
        #[cfg(target_arch = "wasm32")]
        let left = left.min(blocks::left() / blocks::IN_A_STEP);
        left as f64 / self.whole().max(1) as f64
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
        // Somebody has to fill the bytes too. The engine takes pages of 4 KB for its
        // small blocks, and gives one back when it is empty. So a loop can take a
        // page for each object or for none, which is luck and about as fast.
        let work = ALLOCATION + (size as u64).saturating_sub(4096) / 8;
        let before = self.work.fetch_add(work, Ordering::Relaxed);
        if self.counts() {
            return !self.is_over();
        }
        // The rest of the call only has to end, and code that catches the error
        // would go on until the engine asks.
        if self.stopped.load(Ordering::Relaxed) {
            return false;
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
        let over = self.is_over();
        if over {
            self.ending.store(true, Ordering::Relaxed);
            let grant = ERROR.min(self.grants.load(Ordering::Relaxed));
            self.grant.store(grant, Ordering::Relaxed);
        }
        over
    }
    /// Whether this block is for the error of a stop. The engine asks for that
    /// one first, before other code runs. Code that goes on can use what is left,
    /// so there is an end for all stops together. Without memory for the error,
    /// the engine throws `null`, which JavaScript can catch. The call ends then
    /// too, see `Engine::end`, but only after more of its code.
    fn grants(&self, size: usize) -> bool {
        let size = size as u64;
        let grant = self.grant.load(Ordering::Relaxed);
        if size > grant {
            return false;
        }
        self.grant.store(grant - size, Ordering::Relaxed);
        self.grants.fetch_sub(size, Ordering::Relaxed);
        true
    }
}

/// What answers the engine when it asks whether it has to stop.
struct Engine {
    watch: Watch,
    context: *mut qjs::JSContext,
    /// See `Engine::end`.
    last: qjs::JSValue,
    /// Keeps `last`.
    _last: Persistent<Function<'static>>,
    /// Whether `last` runs. The engine can ask in it too.
    ending: AtomicBool,
    /// How many rows are over, and the stops in this one.
    rows: AtomicU64,
    stops: AtomicU64,
}
// SAFETY: a session is the only owner of its engine, and moves with all of it.
// One thread at a time uses a session.
unsafe impl Send for Engine {}
unsafe impl Sync for Engine {}
impl Engine {
    /// The engine asks this from now on, until the session goes.
    fn watch(ctx: &Ctx, watch: Watch) -> rquickjs::Result<Arc<Self>> {
        let last = "(() => {
            const { set } = Object.getOwnPropertyDescriptor(Error, 'prepareStackTrace');
            const error = Object.defineProperty({ __proto__: null }, 'prepare', { set });
            return (turns) => {
                error.prepare = undefined;
                do {} while (--turns);
            };
        })()";
        let last: Function = ctx.eval(last)?;
        let engine = Arc::new(Self {
            watch,
            context: ctx.as_raw().as_ptr(),
            last: last.as_raw(),
            _last: Persistent::save(ctx, last),
            ending: AtomicBool::default(),
            rows: AtomicU64::default(),
            stops: AtomicU64::default(),
        });
        // SAFETY: the session keeps the value at this place until it takes the
        // question back.
        unsafe {
            let runtime = qjs::JS_GetRuntime(ctx.as_raw().as_ptr());
            let state = Arc::as_ptr(&engine).cast_mut().cast();
            qjs::JS_SetInterruptHandler(runtime, Some(Self::asked), state);
        }
        Ok(engine)
    }
    unsafe extern "C" fn asked(_: *mut qjs::JSContext, state: *mut c_void) -> c_int {
        // SAFETY: `watch` gave this pointer, and nobody has a `&mut` of it.
        let engine = unsafe { &*state.cast::<Self>() };
        // A regular expression asks without a new count, so `end` gets here too.
        if engine.ending.load(Ordering::Relaxed) || !engine.watch.step() {
            return 0;
        }
        engine.ending.store(true, Ordering::Relaxed);
        engine.end();
        engine.ending.store(false, Ordering::Relaxed);
        1
    }
    /// JavaScript cannot catch the error of a stop, but some parts of the engine
    /// drop it and go on, such as `using`, the `return` of an iterator and
    /// `Error.prepareStackTrace`. So from the first stop on:
    ///
    /// - No other function starts, because each one has a full stack.
    /// - The engine asks again at the next step, and not after [`STEP`] of them.
    ///   Each loop has a step where it goes back, so it cannot go back.
    ///
    /// What runs already can only go on to the end of its own code then. But to use
    /// up the steps takes time, and a function of the engine can drop an error for
    /// each item of a long list. So after a row of [`ROW`] stops, one does not do
    /// it. Each row and its pause are twice as long as the ones before, so one row
    /// is longer than all code that is left.
    fn end(&self) {
        let rows = self.rows.load(Ordering::Relaxed);
        let stops = self.stops.fetch_add(1, Ordering::Relaxed);
        let pause = 1 << rows.min(32);
        let row = ROW * pause;
        if stops + 1 == row + pause {
            self.rows.store(rows + 1, Ordering::Relaxed);
            self.stops.store(0, Ordering::Relaxed);
        }
        // The call of `last` and the one of `set` are a step too, and one is left.
        let turns = if stops < row { STEP - 3 } else { 1 };
        // SAFETY: the engine asks from a call in this context, the only one of the
        // session, so both live. The function needs a stack for itself. It sets a
        // count and frees the old `prepareStackTrace` with all that only this one
        // holds. A free runs no JavaScript, and `build_backtrace` has a reference of
        // its own.
        unsafe {
            let runtime = qjs::JS_GetRuntime(self.context);
            qjs::JS_SetMaxStackSize(runtime, 0);
            let mut turns = qjs::JS_MKVAL(qjs::JS_TAG_INT, turns as i32);
            qjs::JS_Call(self.context, self.last, qjs::JS_UNDEFINED, 1, &mut turns);
            qjs::JS_SetMaxStackSize(runtime, 1);
        }
    }
    /// A next call begins with a short row.
    fn begin(&self, part: f64) {
        self.rows.store(0, Ordering::Relaxed);
        self.stops.store(0, Ordering::Relaxed);
        self.watch.begin(part);
    }
}

/// One bundle that is loaded.
pub struct Session {
    /// This goes before the context does.
    engine: Arc<Engine>,
    context: Context,
    exhausted: Arc<AtomicBool>,
    stack_bytes: usize,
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
        watch.begin(1.0);
        let heap = Heap::new(limits.heap_bytes, exhausted.clone(), watch.clone());
        let runtime = Runtime::new_with_alloc(heap).map_err(broken)?;
        runtime.set_max_stack_size(limits.stack_bytes);
        let context = Context::full(&runtime).map_err(broken)?;
        let engine = context
            .with(|ctx| Engine::watch(&ctx, watch.clone()))
            .map_err(broken)?;
        let session = Self {
            engine,
            context,
            exhausted,
            stack_bytes: limits.stack_bytes,
        };
        let descriptions = session.run(&mut 1.0, |ctx| {
            primitives(&ctx, random).catch(&ctx).map_err(broken)?;
            evaluate::<()>(&ctx, include_str!("prelude.js"))?;
            search::define(&ctx, &watch, limits.heap_bytes)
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
        self.call_within(request, time, &mut 1.0)
    }

    /// As `call`, for several calls that share the budget of one. `left` is the
    /// part of it for this call, from 1 to 0, and then what the call left over.
    pub fn call_within(&self, request: &str, time: f64, left: &mut f64) -> Result<String> {
        self.run(left, |ctx| {
            let set: Function = evaluate(&ctx, "PowerhouseClock")?;
            set.call::<_, ()>((time,)).catch(&ctx).map_err(broken)?;
            let call: Function = evaluate(&ctx, "PowerhouseCodeFirst.call")?;
            call.call((request,)).catch(&ctx).map_err(broken)
        })
    }

    fn run<T>(&self, left: &mut f64, work: impl FnOnce(Ctx) -> Result<T>) -> Result<T> {
        let watch = &self.engine.watch;
        self.engine.begin(*left);
        self.exhausted.store(false, Ordering::Relaxed);
        let runtime = self.context.runtime();
        runtime.set_max_stack_size(self.stack_bytes);
        let answer = with_stack(self.stack_bytes, || self.context.with(work));
        *left = watch.left();
        watch.end();
        // JavaScript can catch this one and go on, so the answer means nothing.
        if self.exhausted.load(Ordering::Relaxed) {
            return Err(Failure::OutOfMemory);
        }
        // Some functions of the engine drop the error that ended the call.
        if watch.ending.load(Ordering::Relaxed) {
            return Err(Failure::Interrupted);
        }
        let unsure = answer.is_err() || watch.counts();
        if watch.stopped.load(Ordering::Relaxed) || unsure && watch.is_over() {
            return Err(Failure::Interrupted);
        }
        answer
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.context.runtime().set_interrupt_handler(None);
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The questions of the engine in a call with this code, the rows of
    /// `Engine::end` that are over, and the stops in the last one.
    fn asks(body: &str) -> [u64; 3] {
        let bundle =
            format!("globalThis.PowerhouseCodeFirst = {{descriptions: '[]', call() {{ {body} }}}}");
        let limits = Limits {
            budget: Budget::Work(10_000_000),
            heap_bytes: 64 << 20,
            stack_bytes: STACK,
        };
        let (session, _) = Session::start(&bundle, limits, system_random).unwrap();
        let count = |count: &AtomicU64| count.load(Ordering::Relaxed);
        let before = count(&session.engine.watch.work);
        let _ = session.call("{}", 0.0);
        let asks = (count(&session.engine.watch.work) - before) / STEP;
        [
            asks,
            count(&session.engine.rows),
            count(&session.engine.stops),
        ]
    }

    /// `STEP` has to be the number in the engine. With another one, a stop leaves
    /// more than one step, or the call counts wrong.
    #[test]
    fn the_engine_asks_at_each_step_after_a_stop() {
        let turns = |count| format!("let turns = {count}; do {{}} while (--turns);");
        assert_eq!(asks(&turns(5_000_000)), [500, 0, 0]);
        // The engine drops the error of each of these functions.
        let stops = |count| {
            let [_, rows, stops] = asks(&format!(
                "const stack = new DisposableStack();
                for (let i = 0; i < {count}; i++) stack.defer(() => {{ for (;;); }});
                stack.dispose();"
            ));
            [rows, stops]
        };
        // The last stop ends the call.
        assert_eq!(stops(60), [0, 61]);
        // A pause is one count of the engine, however many errors it drops.
        assert_eq!([stops(64), stops(10_000)], [[1, 0]; 2]);
        assert_eq!(stops(10_065), [1, 5]);
    }
}
