use crate::host::{Engine, Fault, Host};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use ph_model::{Model, ModelError, Result, Value, limit};
use rquickjs::{
    CatchResultExt, Context, Function, Runtime,
    allocator::{Allocator, RustAllocator},
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct QuickJsOptions {
    pub timeout: Duration,
    pub max_heap_bytes: usize,
    pub max_stack_bytes: usize,
    pub max_frame_bytes: usize,
    pub max_bundle_bytes: usize,
}

impl Default for QuickJsOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(2),
            max_heap_bytes: 64 * 1024 * 1024,
            max_stack_bytes: 512 * 1024,
            max_frame_bytes: 8 * 1024 * 1024,
            max_bundle_bytes: 16 * 1024 * 1024,
        }
    }
}

fn failure(error: impl std::fmt::Display) -> ModelError {
    ModelError::Host(format!("QuickJS: {error}"))
}

/// Enforces the heap limit and records when a request reached it. JavaScript
/// can catch the failure, and the engine may report it as a thrown `null`, so
/// the exception alone does not tell it from a reducer's own.
struct Heap {
    used: usize,
    limit: usize,
    exhausted: Arc<AtomicBool>,
}

impl Heap {
    /// Allocate when `size` more bytes fit, and count the bytes really used.
    fn grow(&mut self, size: usize, allocate: impl FnOnce() -> *mut u8) -> *mut u8 {
        let fits = self
            .used
            .checked_add(size)
            .is_some_and(|total| total <= self.limit);
        let block = if fits {
            allocate()
        } else {
            std::ptr::null_mut()
        };
        if block.is_null() {
            self.exhausted.store(true, Ordering::Relaxed);
        } else {
            // SAFETY: `RustAllocator` returned this block just now.
            self.used += unsafe { RustAllocator::usable_size(block) };
        }
        block
    }
}

// SAFETY: every block comes from `RustAllocator` and returns to it unchanged.
unsafe impl Allocator for Heap {
    fn alloc(&mut self, size: usize) -> *mut u8 {
        self.grow(size, || RustAllocator.alloc(size))
    }
    fn calloc(&mut self, count: usize, size: usize) -> *mut u8 {
        let total = count.saturating_mul(size);
        self.grow(total, || RustAllocator.calloc(count, size))
    }
    unsafe fn dealloc(&mut self, block: *mut u8) {
        unsafe {
            self.used -= RustAllocator::usable_size(block);
            RustAllocator.dealloc(block);
        }
    }
    unsafe fn realloc(&mut self, block: *mut u8, size: usize) -> *mut u8 {
        let before = unsafe { RustAllocator::usable_size(block) };
        self.used -= before;
        let moved = self.grow(size, || unsafe { RustAllocator.realloc(block, size) });
        if moved.is_null() {
            // The old block is still in use.
            self.used += before;
        }
        moved
    }
    unsafe fn usable_size(block: *mut u8) -> usize {
        unsafe { RustAllocator::usable_size(block) }
    }
}

struct Session {
    context: Context,
    started: Instant,
    deadline: Arc<AtomicU64>,
    exhausted: Arc<AtomicBool>,
    timeout: u64,
    max_frame: usize,
    max_heap: usize,
}

impl Engine for Session {
    fn exchange(&mut self, request: &mut Value) -> std::result::Result<Value, Fault> {
        let too_large = |what: &str, size: usize| {
            let what = format!("QuickJS: {what} of {size} bytes is too large");
            Fault::Refused(limit(what, "maxMessageBytes", self.max_frame))
        };
        let line = request.to_string();
        if line.len() > self.max_frame {
            return Err(too_large("a call", line.len()));
        }
        let clock = || self.started.elapsed().as_millis() as u64;
        let deadline = clock().saturating_add(self.timeout);
        self.deadline.store(deadline, Ordering::Relaxed);
        self.exhausted.store(false, Ordering::Relaxed);
        let answer = self.context.with(|ctx| -> Result<String> {
            let call: Function = ctx
                .eval("PowerhouseCodeFirst.call")
                .catch(&ctx)
                .map_err(failure)?;
            call.call((line,)).catch(&ctx).map_err(failure)
        });
        let broken = |error: &dyn std::fmt::Display| Fault::Broken(format!("QuickJS: {error}"));
        if self.exhausted.load(Ordering::Relaxed) {
            let megabytes = format!("{} MB", self.max_heap >> 20);
            let cause = limit("QuickJS: out of memory", "workerMemoryMb", megabytes);
            return Err(Fault::OutOfMemory(cause));
        }
        if answer.is_err() && clock() >= deadline {
            let seconds = format!("{} seconds", self.timeout as f64 / 1000.);
            let late = limit("QuickJS: the model timed out", "callSeconds", seconds);
            return Err(Fault::TimedOut(late));
        }
        let answer = answer.map_err(|error| match error {
            ModelError::Host(cause) => Fault::Broken(cause),
            other => broken(&other),
        })?;
        if answer.len() > self.max_frame {
            return Err(too_large("an answer", answer.len()));
        }
        serde_json::from_str(&answer).map_err(|error| broken(&error))
    }
}

impl QuickJsOptions {
    /// Load a trusted synchronous bundle produced by `bundle.mjs`. There is
    /// no module loader, filesystem, network, or event loop in this runtime.
    pub fn load(&self, bundle: &str) -> Result<Vec<Model>> {
        let (options, bundle) = (self.clone(), bundle.to_owned());
        let start = move || options.start(&bundle);
        super::host_models(Host::new(start()?, start).shared(None)?)
    }

    fn start(&self, bundle: &str) -> Result<(Session, Value)> {
        let timeout = u64::try_from(self.timeout.as_millis()).map_err(failure)?;
        if timeout == 0
            || self.max_heap_bytes == 0
            || self.max_stack_bytes == 0
            || self.max_frame_bytes == 0
        {
            return Err(ModelError::Invalid(
                "invalid QuickJS resource limits".into(),
            ));
        }
        if bundle.len() > self.max_bundle_bytes {
            return Err(failure("bundle size limit exceeded"));
        }
        let exhausted = Arc::new(AtomicBool::new(false));
        let runtime = Runtime::new_with_alloc(Heap {
            used: 0,
            limit: self.max_heap_bytes,
            exhausted: exhausted.clone(),
        })
        .map_err(failure)?;
        runtime.set_max_stack_size(self.max_stack_bytes);
        let started = Instant::now();
        let deadline = Arc::new(AtomicU64::new(timeout));
        let interrupt = deadline.clone();
        runtime.set_interrupt_handler(Some(Box::new(move || {
            started.elapsed().as_millis() >= u128::from(interrupt.load(Ordering::Relaxed))
        })));
        let context = Context::full(&runtime).map_err(failure)?;
        let descriptions = context.with(|ctx| -> Result<String> {
            let globals = ctx.globals();
            globals
                .set(
                    "uuid",
                    Function::new(ctx.clone(), || Uuid::new_v4().to_string()).map_err(failure)?,
                )
                .map_err(failure)?;
            globals
                .set(
                    "utf8",
                    Function::new(ctx.clone(), |text: String| text.into_bytes())
                        .map_err(failure)?,
                )
                .map_err(failure)?;
            globals
                .set(
                    "randomBytes",
                    Function::new(ctx.clone(), |len: u32| -> rquickjs::Result<Vec<u8>> {
                        let mut bytes = vec![0u8; len.min(65536) as usize];
                        getrandom::fill(&mut bytes).map_err(|e| {
                            rquickjs::Error::new_from_js_message("entropy", "bytes", e.to_string())
                        })?;
                        Ok(bytes)
                    })
                    .map_err(failure)?,
                )
                .map_err(failure)?;
            globals
                .set(
                    "btoa",
                    Function::new(ctx.clone(), |text: String| {
                        STANDARD.encode(text.chars().map(|c| c as u8).collect::<Vec<_>>())
                    })
                    .map_err(failure)?,
                )
                .map_err(failure)?;
            ctx.eval::<(), _>(include_str!("../quickjs.mjs"))
                .catch(&ctx)
                .map_err(failure)?;
            ctx.eval::<(), _>(bundle).catch(&ctx).map_err(failure)?;
            ctx.eval("PowerhouseCodeFirst.descriptions")
                .catch(&ctx)
                .map_err(failure)
        });
        let descriptions = descriptions.map_err(|error| {
            if exhausted.load(Ordering::Relaxed) {
                let megabytes = format!("{} MB", self.max_heap_bytes >> 20);
                ModelError::Host(limit("QuickJS: out of memory", "workerMemoryMb", megabytes))
            } else if started.elapsed() >= self.timeout {
                let seconds = format!("{} seconds", self.timeout.as_secs_f64());
                let late = "QuickJS: the start of the model was interrupted";
                ModelError::Host(limit(late, "callSeconds", seconds))
            } else {
                error
            }
        })?;
        if descriptions.len() > self.max_frame_bytes {
            return Err(failure("response exceeds frame limit"));
        }
        let models = serde_json::from_str(&descriptions).map_err(failure)?;
        let session = Session {
            context,
            started,
            deadline,
            exhausted,
            timeout,
            max_frame: self.max_frame_bytes,
            max_heap: self.max_heap_bytes,
        };
        Ok((session, models))
    }
}

pub fn load_bundle(bundle: &str) -> Result<Vec<Model>> {
    QuickJsOptions::default().load(bundle)
}
