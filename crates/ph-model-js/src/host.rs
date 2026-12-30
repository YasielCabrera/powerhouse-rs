//! The rules that every JavaScript host shares: which failures belong to a
//! reducer, and when a host needs a new engine.
use crate::batch::{Chain, edit};
use ph_model::{Allowance, DomainError, Edit, ModelError, Result, Value};
use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError, Weak},
    time::Duration,
};
use web_time::Instant;

const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);
/// `/ready` stays green while a host recovers from a short problem.
const REPORTED_FAILURES: u32 = 3;

/// Read the answer of `runtime.mjs`. An answered request, even a failed one,
/// leaves the engine usable. The reducer rejected the action when the kind is
/// `domain` or `invalid`, and replay stores that on the operation. Any other
/// failure belongs to the host and fails the job.
pub fn decode_reply(mut reply: Value) -> Result<Value> {
    if let Some(error) = reply.get("error") {
        let text = |field: &str| error[field].as_str().unwrap_or_default().to_owned();
        let message = text("message");
        return Err(match error["kind"].as_str() {
            Some("domain") => DomainError::new(text("code"), message).into(),
            Some("invalid") => ModelError::Invalid(message),
            _ => ModelError::Host(message),
        });
    }
    reply
        .get_mut("value")
        .map(Value::take)
        .ok_or_else(|| ModelError::Host("the model returned no value".into()))
}

/// A request without an answer.
pub(crate) enum Fault {
    /// Too large. The engine is still in step with the host.
    Refused(String),
    /// The answer is too large, so the rest of it is still in the pipe.
    Overflow(String),
    /// The engine ended before it answered.
    Exited(String),
    OutOfMemory(String),
    TimedOut(String),
    /// The engine sent a frame that cannot be read.
    Broken(String),
}

impl Fault {
    pub fn cause(&self) -> &str {
        match self {
            Self::Refused(cause)
            | Self::Overflow(cause)
            | Self::Exited(cause)
            | Self::OutOfMemory(cause)
            | Self::TimedOut(cause)
            | Self::Broken(cause) => cause,
        }
    }
    /// Whether a new engine can answer the same request. An engine that ended
    /// while it was idle did not see it. Earlier requests can have filled the
    /// memory of an engine that is not new.
    fn is_of_engine(&self) -> bool {
        matches!(self, Self::Exited(_) | Self::OutOfMemory(_))
    }
}
/// The same input always reaches a size limit, and a new engine without enough
/// memory. The other failures can go away.
impl From<Fault> for ModelError {
    fn from(fault: Fault) -> Self {
        match fault {
            Fault::Refused(cause) | Fault::Overflow(cause) | Fault::OutOfMemory(cause) => {
                Self::Host(cause)
            }
            Fault::TimedOut(cause) => Self::TimedOut(cause),
            Fault::Exited(cause) | Fault::Broken(cause) => Self::Stopped(cause),
        }
    }
}

pub(crate) trait Engine: Send + Sized {
    /// Return the reply to one request, whether or not it holds an error. The
    /// request has the part of the time of a call that `allowance` says.
    fn exchange(
        &mut self,
        request: &mut Value,
        allowance: &Allowance,
    ) -> std::result::Result<Value, Fault>;
    /// Whether it can reduce a chain.
    const CHAINS: bool = false;
    /// Add the answers to the first steps of a chain, at least to one. After a
    /// fault, the ones that arrived are right, and the next step is the cause.
    fn chain(&mut self, _: &Chain, _: &mut Vec<Value>) -> std::result::Result<(), Fault> {
        Err(Fault::Refused("this engine takes no chain".into()))
    }
}

/// Start an engine and list its models.
type Start<E> = dyn Fn() -> Result<(E, Value)> + Send + Sync;

/// Runs one model package and replaces its engine after a fault.
pub(crate) struct Host<E> {
    start: Box<Start<E>>,
    models: Value,
    names: String,
    slot: Mutex<Slot<E>>,
    down: Mutex<Option<String>>,
    crashed: Option<Box<dyn Fn() + Send + Sync>>,
    idle: Option<(Duration, Weak<Self>)>,
}

struct Slot<E> {
    engine: Option<E>,
    /// The end of the last call.
    used: Instant,
    /// Whether a thread waits until the engine is idle.
    watched: bool,
    /// Why there is no engine. Empty if it stopped because nobody used it.
    cause: String,
    failures: u32,
    retry_at: Option<Instant>,
}

impl<E: Engine + 'static> Host<E> {
    /// `restart` repeats the checks that the caller made before this start.
    pub fn new(
        first: (E, Value),
        restart: impl Fn() -> Result<(E, Value)> + Send + Sync + 'static,
    ) -> Self {
        let (engine, models) = first;
        let mut names = models
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|model| model["definition"]["model"]["documentType"].as_str())
            .collect::<Vec<_>>();
        names.sort_unstable();
        names.dedup();
        Self {
            start: Box::new(restart),
            names: names.join(", "),
            models,
            slot: Mutex::new(Slot {
                engine: Some(engine),
                used: Instant::now(),
                watched: false,
                cause: String::new(),
                failures: 0,
                retry_at: None,
            }),
            down: Mutex::new(None),
            crashed: None,
            idle: None,
        }
    }
    /// End the engine when it had no call for so long. The next call starts it
    /// again.
    pub fn shared(mut self, idle: Option<Duration>) -> Result<Arc<Self>> {
        let host = Arc::new_cyclic(|host| {
            self.idle = idle.map(|idle| (idle, host.clone()));
            self
        });
        host.watch(&mut host.slot.lock().unwrap_or_else(PoisonError::into_inner))?;
        Ok(host)
    }
    /// One thread sleeps until the engine can end, and then ends too. A host
    /// without an engine has none.
    fn watch(&self, slot: &mut Slot<E>) -> Result<()> {
        let Some((idle, host)) = self.idle.clone().filter(|_| !slot.watched) else {
            return Ok(());
        };
        let run = move || {
            let mut wait = idle;
            loop {
                std::thread::sleep(wait);
                let Some(host) = host.upgrade() else { return };
                let mut slot = host.slot.lock().unwrap_or_else(PoisonError::into_inner);
                wait = idle.saturating_sub(slot.used.elapsed());
                if slot.engine.is_some() && wait.is_zero() {
                    slot.engine = None;
                    slot.cause.clear();
                }
                if slot.engine.is_none() {
                    slot.watched = false;
                    return;
                }
            }
        };
        std::thread::Builder::new()
            .name("ph-model-idle".into())
            .spawn(run)
            .map_err(|error| ModelError::Host(error.to_string()))?;
        slot.watched = true;
        Ok(())
    }
    pub fn on_crash(&mut self, report: impl Fn() + Send + Sync + 'static) {
        self.crashed = Some(Box::new(report));
    }

    pub fn models(&self) -> &Value {
        &self.models
    }

    pub fn call(&self, mut request: Value, allowance: &Allowance) -> Result<Value> {
        let exchange = |engine: &mut E| Ok((engine.exchange(&mut request, allowance)?, None));
        let (reply, _) = self.run(exchange)?;
        decode_reply(reply)
    }

    /// The answers to the first steps of a chain, or the error of the host for
    /// the next step. None if the message is too large. A single call can be
    /// smaller, or says so.
    pub fn chain(&self, chain: &Chain) -> Vec<Result<Edit>> {
        let mut refused = false;
        let answers = self.run(|engine| {
            let mut answers = vec![];
            let fault = engine.chain(chain, &mut answers).err();
            refused = matches!(fault, Some(Fault::Refused(_)));
            match fault {
                Some(fault) if answers.is_empty() => Err(fault),
                fault => Ok((answers, fault)),
            }
        });
        let (answers, fault) = match answers {
            Ok(answers) => answers,
            Err(_) if refused => return vec![],
            Err(error) => return vec![Err(error)],
        };
        let mut edits: Vec<_> = answers.into_iter().map(edit).collect();
        // Another engine can do this step, and the next chain begins with it.
        if let Some(fault) = fault.filter(|fault| !fault.is_of_engine()) {
            edits.push(Err(fault.into()));
        }
        edits
    }

    /// Work with an engine. A fault beside a result ends the engine too.
    fn run<T>(
        &self,
        mut work: impl FnMut(&mut E) -> std::result::Result<(T, Option<Fault>), Fault>,
    ) -> Result<(T, Option<Fault>)> {
        // A panic cannot leave a wrong answer behind: the next reply would
        // carry another id, which is a fault.
        let mut slot = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        let mut reported = false;
        loop {
            let fresh = slot.engine.is_none();
            let engine = self.engine(&mut slot)?;
            let (result, fault) = match work(engine) {
                Ok((result, None)) => {
                    slot.used = Instant::now();
                    return Ok((result, None));
                }
                Ok((result, Some(fault))) => (Some(result), fault),
                Err(fault) => (None, fault),
            };
            if matches!(fault, Fault::Refused(_)) {
                return Err(fault.into());
            }
            slot.engine = None;
            slot.cause = fault.cause().to_owned();
            // A second engine that ends on the same request is not another crash.
            if let Some(report) = self.crashed.as_ref().filter(|_| !reported) {
                report();
                reported = true;
            }
            if let Some(result) = result {
                return Ok((result, Some(fault)));
            }
            // One that ends right after its start ended because of the request.
            if fresh || !fault.is_of_engine() {
                return Err(fault.into());
            }
        }
    }

    fn engine<'a>(&self, slot: &'a mut Slot<E>) -> Result<&'a mut E> {
        if slot.engine.is_none() {
            slot.engine = Some(self.restart(slot)?);
            slot.used = Instant::now();
            self.watch(slot)?;
        }
        slot.engine
            .as_mut()
            .ok_or_else(|| ModelError::Host("missing engine".into()))
    }

    fn restart(&self, slot: &mut Slot<E>) -> Result<E> {
        let now = Instant::now();
        if let Some(wait) = slot
            .retry_at
            .and_then(|at| at.checked_duration_since(now))
            .filter(|wait| !wait.is_zero())
        {
            return Err(self.stopped(wait));
        }
        let started = (self.start)().and_then(|(engine, models)| {
            if models != self.models {
                return Err(ModelError::Invalid("the package changed".into()));
            }
            Ok(engine)
        });
        match started {
            Ok(engine) => {
                if slot.cause.is_empty() {
                    tracing::debug!(model = %self.names, "started the idle model host");
                } else {
                    tracing::warn!(model = %self.names, cause = %slot.cause, "restarted the model host");
                }
                slot.failures = 0;
                slot.retry_at = None;
                *self.down() = None;
                Ok(engine)
            }
            Err(error) => {
                tracing::error!(model = %self.names, cause = %slot.cause, %error, "could not restart the model host");
                let delay = Duration::from_secs(1 << slot.failures.min(6)).min(MAX_RETRY_DELAY);
                slot.failures += 1;
                slot.retry_at = Some(Instant::now() + delay);
                slot.cause = error.to_string();
                if slot.failures >= REPORTED_FAILURES {
                    *self.down() = Some(slot.cause.clone());
                }
                Err(self.stopped(delay))
            }
        }
    }

    /// No failed start is a decision of the reducer, whatever its own error
    /// says, so replay must not store it. Callers can be remote. The log has
    /// the cause, which can name local files.
    fn stopped(&self, wait: Duration) -> ModelError {
        ModelError::Restarting(format!(
            "the host of {} did not restart, next attempt in {} s",
            self.names,
            wait.as_secs_f64().ceil()
        ))
    }

    fn down(&self) -> MutexGuard<'_, Option<String>> {
        self.down.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Why the model stays unavailable, if it does. A server that reports this
    /// gets no more calls, so the check itself makes the next attempt.
    pub fn unavailable(&self) -> Option<String> {
        let slot = match self.slot.try_lock() {
            Ok(slot) => Some(slot),
            Err(TryLockError::Poisoned(slot)) => Some(slot.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        };
        if let Some(mut slot) = slot
            && slot.failures > 0
        {
            // A failure is logged and kept in `down`.
            let _ = self.engine(&mut slot);
        }
        self.down().clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_model::json;
    use std::sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    };

    /// Ends as soon as it gets a request, like a process that was killed.
    struct Stopped;
    impl Engine for Stopped {
        fn exchange(&mut self, _: &mut Value, _: &Allowance) -> std::result::Result<Value, Fault> {
            Err(Fault::Exited("stopped".into()))
        }
    }

    #[test]
    fn repeated_failed_starts_wait_longer_and_make_the_model_unavailable() {
        let broken = Arc::new(AtomicU32::new(4));
        let starts = Arc::new(AtomicU32::new(0));
        let (left, count) = (broken.clone(), starts.clone());
        let models = json!([{"definition":{"model":{"documentType":"lab/a"}}}]);
        let listed = models.clone();
        let host = Host::new((Stopped, models), move || {
            count.fetch_add(1, Ordering::Relaxed);
            left.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .map_or_else(
                    |_| Ok((Stopped, listed.clone())),
                    |_| Err(ModelError::Host("no node".into())),
                )
        });
        let due = || {
            let mut slot = host.slot.lock().unwrap();
            let wait = slot.retry_at.unwrap() - Instant::now();
            slot.retry_at = None;
            wait.as_secs_f64().ceil() as u64
        };
        assert_eq!(host.unavailable(), None);
        assert_eq!(starts.load(Ordering::Relaxed), 0);
        assert!(host.call(json!({}), &Allowance::default()).is_err());
        assert_eq!(host.unavailable(), None);
        // The next attempt has to wait. Only the log has the cause.
        let error = host.call(json!({}), &Allowance::default()).unwrap_err();
        assert!(
            matches!(&error, ModelError::Restarting(m) if m.contains("lab/a") && !m.contains("no node")),
            "{error}"
        );
        assert_eq!(starts.load(Ordering::Relaxed), 1);
        assert_eq!(due(), 1);
        assert_eq!(host.unavailable(), None);
        assert_eq!(due(), 2);
        assert!(host.unavailable().unwrap().contains("no node"));
        assert_eq!(due(), 4);
        assert!(host.unavailable().is_some());
        assert_eq!(due(), 8);
        // Asking is enough to recover. A server that is not ready gets no calls.
        assert_eq!(host.unavailable(), None);
        assert_eq!(starts.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn a_request_that_ends_two_engines_is_one_crash() {
        let mut host = Host::new((Stopped, json!([1])), || Ok((Stopped, json!([1]))));
        let crashes = Arc::new(AtomicU32::new(0));
        let count = crashes.clone();
        host.on_crash(move || {
            count.fetch_add(1, Ordering::Relaxed);
        });
        for expected in 1..=2 {
            assert!(matches!(
                host.call(json!({}), &Allowance::default()),
                Err(ModelError::Stopped(_))
            ));
            assert_eq!(crashes.load(Ordering::Relaxed), expected);
        }
    }

    /// Answers one step of each chain, and then has a fault.
    struct Partly(fn(String) -> Fault);
    impl Engine for Partly {
        fn exchange(&mut self, _: &mut Value, _: &Allowance) -> std::result::Result<Value, Fault> {
            Err(self.0("stopped".into()))
        }
        fn chain(&mut self, _: &Chain, to: &mut Vec<Value>) -> std::result::Result<(), Fault> {
            to.push(json!({}));
            Err(self.0("stopped".into()))
        }
    }

    #[test]
    fn a_fault_in_a_chain_belongs_to_the_next_step() {
        let chain = Chain {
            text: "{}".into(),
            steps: 2,
        };
        for (fault, answers) in [
            (Fault::TimedOut as fn(String) -> Fault, 2),
            (Fault::Broken, 2),
            // The next chain begins with the step, on another engine.
            (Fault::Exited, 1),
            (Fault::OutOfMemory, 1),
        ] {
            let host = Host::new((Partly(fault), json!([])), move || {
                Ok((Partly(fault), json!([])))
            });
            let edits = host.chain(&chain);
            assert_eq!(edits.len(), answers);
            assert_eq!(edits[0], Ok(Edit::default()));
            assert!(edits[1..].iter().all(Result::is_err));
            assert!(host.slot.lock().unwrap().engine.is_none());
        }
    }

    #[test]
    fn a_changed_package_never_replaces_the_loaded_one() {
        let host = Host::new((Stopped, json!([1])), || Ok((Stopped, json!([2]))));
        let error = host.call(json!({}), &Allowance::default()).unwrap_err();
        assert!(matches!(error, ModelError::Restarting(_)), "{error:?}");
        assert_eq!(host.slot.lock().unwrap().cause, "the package changed");
    }
}
