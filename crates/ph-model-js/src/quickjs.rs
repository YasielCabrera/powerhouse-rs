use base64::{Engine as _, engine::general_purpose::STANDARD};
use ph_model::{DomainError, Model, ModelError, Result, Value};
use rquickjs::{CatchResultExt, Context, Function, Runtime};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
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

fn parse(text: &str, max: usize) -> Result<Value> {
    if text.len() > max {
        return Err(failure("response exceeds frame limit"));
    }
    serde_json::from_str(text).map_err(failure)
}

impl QuickJsOptions {
    /// Load a trusted synchronous bundle produced by `bundle.mjs`. There is
    /// no module loader, filesystem, network, or event loop in this runtime.
    pub fn load(&self, bundle: &str) -> Result<Vec<Model>> {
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
        let runtime = Runtime::new().map_err(failure)?;
        runtime.set_memory_limit(self.max_heap_bytes);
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
        })?;
        let max = self.max_frame_bytes;
        let session = Mutex::new(Some(context));
        super::bind(parse(&descriptions, max)?, move |request| {
            let line = serde_json::to_string(&request).map_err(failure)?;
            if line.len() > max {
                return Err(failure("request exceeds frame limit"));
            }
            let mut slot = session
                .lock()
                .map_err(|_| failure("worker lock poisoned"))?;
            let context = slot
                .as_ref()
                .ok_or_else(|| failure("worker no longer available"))?;
            deadline.store(
                (started.elapsed().as_millis() as u64).saturating_add(timeout),
                Ordering::Relaxed,
            );
            let result = context.with(|ctx| -> Result<Value> {
                let call: Function = ctx
                    .eval("PowerhouseCodeFirst.call")
                    .catch(&ctx)
                    .map_err(failure)?;
                let answer: String = call.call((line,)).catch(&ctx).map_err(failure)?;
                let packet = parse(&answer, max)?;
                match (packet.get("value"), packet.get("error")) {
                    (Some(v), None) if !v.is_null() => Ok(v.clone()),
                    (None, Some(error)) => {
                        let message = error["message"]
                            .as_str()
                            .ok_or_else(|| failure("invalid error response"))?;
                        Err(match error["kind"].as_str() {
                            Some("domain") => DomainError::new(
                                error["code"]
                                    .as_str()
                                    .ok_or_else(|| failure("invalid domain error"))?,
                                message,
                            )
                            .into(),
                            Some("invalid") => ModelError::Invalid(message.into()),
                            _ => failure(message),
                        })
                    }
                    _ => Err(failure("invalid response")),
                }
            });
            if matches!(result, Err(ModelError::Host(_))) {
                *slot = None;
            }
            result
        })
    }
}

pub fn load_bundle(bundle: &str) -> Result<Vec<Model>> {
    QuickJsOptions::default().load(bundle)
}
