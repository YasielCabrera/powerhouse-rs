//! QuickJS runs a bundle of `bundle.mjs`. A program that links C code has the
//! engine inside. Another one, such as a Worker, starts it as a WebAssembly
//! module of its own and gives it as [`QuickJsModule`].
use crate::host::{Engine, Fault, Host};
use ph_model::{Allowance, Model, ModelError, Result, Value, limit};
#[cfg(not(target_arch = "wasm32"))]
use ph_quickjs::{Budget, Failure, Limits, STACK, Session};
use std::{sync::Arc, time::Duration};

/// The work of one second, for an engine that cannot measure the time.
const WORK_PER_SECOND: u64 = 20_000_000;

/// A module of `ph-quickjs`. Each instance runs one bundle.
pub trait QuickJsModule: Send + Sync {
    fn instance(&self) -> std::result::Result<Box<dyn QuickJsInstance>, String>;
}

/// The functions of `ph-quickjs/examples/quickjs.rs`. An error says that the
/// instance ended. It gets no other call then.
pub trait QuickJsInstance: Send {
    fn start(
        &mut self,
        bundle: &[u8],
        work: u64,
        heap_bytes: usize,
        stack_bytes: usize,
    ) -> std::result::Result<QuickJsAnswer, String>;
    /// `time` is what the clock of the model shows, in milliseconds since 1970.
    /// `left` is the part of the work for this call, from 1 to 0, and after an
    /// answer what is left of it.
    fn call(
        &mut self,
        request: &[u8],
        time: f64,
        left: &mut f64,
    ) -> std::result::Result<QuickJsAnswer, String>;
}

/// The status of a call, and its answer or the reason of the failure. The
/// module has the statuses 0 to 3. With 4 the host says that it ended the
/// instance to make room, and that another one can do the same call.
pub struct QuickJsAnswer {
    pub status: u32,
    pub text: Vec<u8>,
}

/// The stack of the engine in WebAssembly, for the depth that `ph_quickjs::STACK`
/// promises. The host has a stack of its own for the same calls, which JavaScript
/// cannot change. That one ends the engine when it is full, so this one must be
/// full first.
#[cfg(target_arch = "wasm32")]
const STACK: usize = 512 * 1024;

#[derive(Clone)]
pub struct QuickJsOptions {
    pub timeout: Duration,
    pub max_heap_bytes: usize,
    /// How deep functions can call each other. The size for the same depth
    /// depends on the system, so change it only for a reason.
    pub max_stack_bytes: usize,
    pub max_frame_bytes: usize,
    pub max_bundle_bytes: usize,
    /// Use this module instead of the engine in the program. In WebAssembly
    /// there is no other one.
    pub module: Option<Arc<dyn QuickJsModule>>,
}

impl std::fmt::Debug for QuickJsOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QuickJsOptions")
            .field("timeout", &self.timeout)
            .field("max_heap_bytes", &self.max_heap_bytes)
            .field("max_stack_bytes", &self.max_stack_bytes)
            .field("max_frame_bytes", &self.max_frame_bytes)
            .field("max_bundle_bytes", &self.max_bundle_bytes)
            .finish_non_exhaustive()
    }
}

impl Default for QuickJsOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(2),
            max_heap_bytes: 64 * 1024 * 1024,
            max_stack_bytes: STACK,
            max_frame_bytes: 8 * 1024 * 1024,
            max_bundle_bytes: 16 * 1024 * 1024,
            module: None,
        }
    }
}

enum Running {
    #[cfg(not(target_arch = "wasm32"))]
    Linked(Session),
    Module(Box<dyn QuickJsInstance>),
}

struct Loaded {
    running: Running,
    options: QuickJsOptions,
}

impl QuickJsOptions {
    fn out_of_memory(&self) -> Fault {
        let megabytes = format!("{} MB", self.max_heap_bytes >> 20);
        let cause = limit("QuickJS: out of memory", "workerMemoryMb", megabytes);
        Fault::OutOfMemory(cause)
    }
    fn interrupted(&self, what: &str) -> Fault {
        let seconds = format!("{} seconds", self.timeout.as_secs_f64());
        Fault::TimedOut(limit(what, "callSeconds", seconds))
    }
    #[cfg(not(target_arch = "wasm32"))]
    fn failed(&self, failure: Failure, late: &str) -> Fault {
        match failure {
            Failure::OutOfMemory => self.out_of_memory(),
            Failure::Interrupted => self.interrupted(late),
            Failure::Broken(reason) => Fault::Broken(format!("QuickJS: {reason}")),
        }
    }
    fn answered(
        &self,
        answer: std::result::Result<QuickJsAnswer, String>,
        late: &str,
    ) -> std::result::Result<Vec<u8>, Fault> {
        let QuickJsAnswer { status, text } = answer
            .map_err(|reason| Fault::Broken(format!("QuickJS: the engine ended: {reason}")))?;
        match status {
            0 => Ok(text),
            1 => Err(self.out_of_memory()),
            2 => Err(self.interrupted(late)),
            // The host ended this engine to make room. The next one goes on.
            4 => Err(Fault::Exited(String::new())),
            _ => Err(Fault::Broken(format!(
                "QuickJS: {}",
                String::from_utf8_lossy(&text)
            ))),
        }
    }

    /// Load a trusted synchronous bundle produced by `bundle.mjs`. There is
    /// no module loader, filesystem, network, or event loop in this runtime.
    pub fn load(&self, bundle: &str) -> Result<Vec<Model>> {
        let (options, bundle) = (self.clone(), bundle.to_owned());
        let start = move || options.start(&bundle);
        super::host_models(Host::new(start()?, start).shared(None)?)
    }

    fn start(&self, bundle: &str) -> Result<(Loaded, Value)> {
        let limits = [
            self.max_heap_bytes,
            self.max_stack_bytes,
            self.max_frame_bytes,
        ];
        if self.timeout.as_millis() == 0 || limits.contains(&0) {
            return Err(ModelError::Invalid(
                "invalid QuickJS resource limits".into(),
            ));
        }
        if bundle.len() > self.max_bundle_bytes {
            return Err(failure("bundle size limit exceeded"));
        }
        // A start is never a decision of a reducer, and nobody calls it again.
        let (running, descriptions) = self
            .run(bundle)
            .map_err(|fault| ModelError::Host(fault.cause().to_owned()))?;
        if descriptions.len() > self.max_frame_bytes {
            return Err(failure("response exceeds frame limit"));
        }
        let models = serde_json::from_slice(&descriptions).map_err(failure)?;
        let options = self.clone();
        Ok((Loaded { running, options }, models))
    }

    fn run(&self, bundle: &str) -> std::result::Result<(Running, Vec<u8>), Fault> {
        const LATE: &str = "QuickJS: the start of the model was interrupted";
        if let Some(module) = &self.module {
            let mut instance = module
                .instance()
                .map_err(|reason| Fault::Broken(format!("QuickJS: {reason}")))?;
            let work = self.timeout.as_secs_f64() * WORK_PER_SECOND as f64;
            let (heap, stack) = (self.max_heap_bytes, self.max_stack_bytes);
            let answer = instance.start(bundle.as_bytes(), work as u64, heap, stack);
            let descriptions = self.answered(answer, LATE)?;
            return Ok((Running::Module(instance), descriptions));
        }
        #[cfg(target_arch = "wasm32")]
        return Err(Fault::Broken("QuickJS: this program has no engine".into()));
        #[cfg(not(target_arch = "wasm32"))]
        {
            let limits = Limits {
                budget: Budget::Time(self.timeout),
                heap_bytes: self.max_heap_bytes,
                stack_bytes: self.max_stack_bytes,
            };
            let (session, descriptions) = Session::start(bundle, limits, ph_quickjs::system_random)
                .map_err(|failure| self.failed(failure, LATE))?;
            Ok((Running::Linked(session), descriptions.into_bytes()))
        }
    }
}

fn failure(error: impl std::fmt::Display) -> ModelError {
    ModelError::Host(format!("QuickJS: {error}"))
}

/// The clock of the model during this call. It is the time of the action. The
/// check of an input has no action yet, so it has the present time.
fn time(request: &Value) -> f64 {
    let Some(action) = request.get("action") else {
        let now = web_time::SystemTime::now().duration_since(web_time::UNIX_EPOCH);
        return now.map_or(0.0, |now| now.as_millis() as f64);
    };
    let time = action["timestampUtcMs"].as_str().unwrap_or_default();
    let date = ph_wire::parse_millis(time);
    // The cases of models have only the number.
    date.or_else(|_| time.parse()).unwrap_or_default() as f64
}

impl Engine for Loaded {
    fn exchange(
        &mut self,
        request: &mut Value,
        allowance: &Allowance,
    ) -> std::result::Result<Value, Fault> {
        const LATE: &str = "QuickJS: the model timed out";
        let max = self.options.max_frame_bytes;
        let too_large = |what: &str, size: usize| {
            let what = format!("QuickJS: {what} of {size} bytes is too large");
            Fault::Refused(limit(what, "maxMessageBytes", max))
        };
        let line = request.to_string();
        if line.len() > max {
            return Err(too_large("a call", line.len()));
        }
        let time = time(request);
        let mut left = allowance.left();
        // A short call could end before the engine asks for the time.
        if left == 0.0 {
            return Err(self.options.interrupted(LATE));
        }
        let answer = match &mut self.running {
            #[cfg(not(target_arch = "wasm32"))]
            Running::Linked(session) => session
                .call_within(&line, time, &mut left)
                .map(String::into_bytes)
                .map_err(|failure| self.options.failed(failure, LATE))?,
            Running::Module(instance) => {
                let answer = instance.call(line.as_bytes(), time, &mut left);
                self.options.answered(answer, LATE)?
            }
        };
        allowance.keep(left);
        if answer.len() > max {
            return Err(too_large("an answer", answer.len()));
        }
        serde_json::from_slice(&answer).map_err(|error| Fault::Broken(format!("QuickJS: {error}")))
    }
}

pub fn load_bundle(bundle: &str) -> Result<Vec<Model>> {
    QuickJsOptions::default().load(bundle)
}
