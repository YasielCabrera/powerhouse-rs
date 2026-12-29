//! Import-free JSON ABI for a code-first model or a package of models.
//!
//! The guest owns a single buffer. Call `prepare(len)`, write the request at
//! the returned pointer, call `run()` to get the response length, then copy
//! bytes from `output()`. Refresh memory views after every guest call.
//!
//! A host uses a new instance for each request, so that no value stays between
//! two operations. `warm()` builds the models. A host calls it in one instance
//! and starts each other one with a copy of its memory. This is right only for
//! a guest whose globals and tables have their first values again after each
//! call. In a Rust guest, the stack pointer is the only global that changes.
//!
//! `chain()` is like `run()` for the requests of [`Chain`], which reduce many
//! actions without the whole state in each request. One instance keeps the
//! states and runs no code of the model. Each action runs in another instance, with a copy
//! of that memory. So a reducer finds its statics as in a new instance.
use crate::{Change, Model, ModelError, Registry, Result, Transition, Value, catch_host, json};
use std::collections::BTreeMap;

/// The version of the functions that a WebAssembly model exports.
pub const ABI_VERSION: u32 = 1;

/// The states that a guest keeps for the actions of one document.
#[derive(Default)]
pub struct Chain {
    index: usize,
    states: BTreeMap<String, Value>,
}

impl Chain {
    /// Runs one exchange of `chain()`, as [`exchange`] does for `run()`.
    pub fn exchange(&mut self, models: Result<&[Model]>, bytes: &[u8]) -> Vec<u8> {
        answer(|| {
            let mut request: Value = parse(bytes)?;
            self.invoke(models?, &mut request)
        })
    }

    fn invoke(&mut self, models: &[Model], request: &mut Value) -> Result<Value> {
        let missing = || ModelError::Invalid("missing scope".into());
        match request["method"].as_str() {
            Some("states") => {
                self.index = model_index(models, request)?;
                let Value::Object(states) = request["states"].take() else {
                    return Err(ModelError::Invalid("missing states".into()));
                };
                self.states = states.into_iter().collect();
            }
            Some("check") => {
                let model = models.get(self.index).ok_or_else(missing)?;
                // What `run` does with the whole state, and `reduce` does not.
                // A host that uses `run` for single calls asks how much fuel
                // and memory this needs.
                for (scope, state) in std::mem::take(&mut self.states) {
                    model.check_kept(&scope, &state)?;
                    let next = json!(Transition::new(state.clone()));
                    model.check_kept(&scope, &next["state"])?;
                    std::hint::black_box(json!({"value":next}).to_string());
                }
            }
            Some("reduce") => {
                let model = models.get(self.index).ok_or_else(missing)?;
                let action = &request["action"];
                let scope = action["scope"].as_str().ok_or_else(missing)?;
                let state = self.states.get(scope).ok_or_else(missing)?;
                return Ok(json!(model.change(state, action)?));
            }
            Some("apply") => {
                let model = models.get(self.index).ok_or_else(missing)?;
                // `run` checks and writes the new values too.
                std::hint::black_box(request["change"].to_string());
                let change = serde_json::from_value::<Change>(request["change"].take())
                    .map_err(|e| ModelError::Invalid(e.to_string()))?;
                let scope = request["scope"].as_str().ok_or_else(missing)?;
                let state = self.states.get_mut(scope).ok_or_else(missing)?;
                let other = || ModelError::Host("the change belongs to another state".into());
                change.clone().apply(state).ok_or_else(other)?;
                model.check_changed(scope, &change, state)?;
            }
            _ => return Err(ModelError::Invalid("unsupported model method".into())),
        }
        Ok(Value::Bool(true))
    }
}

fn model_index(models: &[Model], request: &Value) -> Result<usize> {
    let index = match request.get("index") {
        None if models.len() == 1 => 0,
        Some(v) => v
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| ModelError::Invalid("invalid model index".into()))?,
        _ => return Err(ModelError::Invalid("missing model index".into())),
    };
    match index < models.len() {
        true => Ok(index),
        false => Err(ModelError::Invalid("unknown model index".into())),
    }
}

fn invoke(models: &[Model], request: &Value) -> Result<Value> {
    if request["method"] == "describe" {
        if models.is_empty() {
            return Err(ModelError::Invalid("empty Wasm model package".into()));
        }
        let mut registry = Registry::new();
        registry.register_all(models.iter().cloned())?;
        let descriptions = models
            .iter()
            .map(|model| {
                json!({
                    "definition": model.definition(), "version": model.version(),
                    "from": model.upgrade.as_ref().map(|(from,_)|*from)
                })
            })
            .collect::<Vec<_>>();
        return Ok(json!({"abi":ABI_VERSION, "models":descriptions}));
    }
    let model = &models[model_index(models, request)?];
    match request["method"].as_str() {
        Some("validateState") => {
            let scope = request["scope"]
                .as_str()
                .ok_or_else(|| ModelError::Invalid("missing scope".into()))?;
            model.validate(scope, &request["state"])?;
            Ok(Value::Bool(true))
        }
        Some("validateInput") => {
            let scope = request["scope"]
                .as_str()
                .ok_or_else(|| ModelError::Invalid("missing scope".into()))?;
            let kind = request["actionType"]
                .as_str()
                .ok_or_else(|| ModelError::Invalid("missing action type".into()))?;
            model.validate_input(scope, kind, &request["input"])?;
            Ok(Value::Bool(true))
        }
        Some("validateScalars") => {
            let checks = request["checks"]
                .as_array()
                .ok_or_else(|| ModelError::Invalid("missing scalar checks".into()))?;
            for entry in checks {
                let name = entry[0]
                    .as_str()
                    .filter(|_| entry.as_array().is_some_and(|pair| pair.len() == 2))
                    .ok_or_else(|| ModelError::Invalid("invalid scalar check".into()))?;
                if !model.accepts_scalar(name, &entry[1])? {
                    return Ok(Value::Bool(false));
                }
            }
            Ok(Value::Bool(true))
        }
        Some("scalar") => {
            let name = request["name"]
                .as_str()
                .ok_or_else(|| ModelError::Invalid("missing scalar name".into()))?;
            Ok(Value::Bool(model.accepts_scalar(name, &request["value"])?))
        }
        Some("reduce") => {
            let next = model.reduce(&request["state"], &request["action"], &Value::Null)?;
            Ok(json!(next))
        }
        Some("upgrade") => {
            let (_, migration) = model
                .upgrade
                .as_ref()
                .ok_or_else(|| ModelError::Unavailable("missing model upgrade".into()))?;
            migration(&request["document"], &request["action"])
        }
        _ => Err(ModelError::Invalid("unsupported model method".into())),
    }
}

/// Runs one ABI exchange without assuming a particular WebAssembly runtime.
pub fn exchange(models: Result<&[Model]>, bytes: &[u8]) -> Vec<u8> {
    answer(|| invoke(models?, &parse(bytes)?))
}

fn parse(bytes: &[u8]) -> Result<Value> {
    serde_json::from_slice(bytes).map_err(|e| ModelError::Invalid(e.to_string()))
}

fn answer(work: impl FnOnce() -> Result<Value>) -> Vec<u8> {
    match catch_host(work) {
        Ok(value) => json!({"value": value}),
        Err(ModelError::Domain(e)) => {
            json!({"error":{"kind":"domain","code":e.code,"message":e.message}})
        }
        Err(ModelError::Invalid(e)) => json!({"error":{"kind":"invalid","message":e}}),
        Err(ModelError::Host(e) | ModelError::TimedOut(e) | ModelError::Stopped(e)) => {
            json!({"error":{"kind":"host","message":e}})
        }
        Err(
            ModelError::Unavailable(e)
            | ModelError::Restarting(e)
            | ModelError::Away { cause: e, .. },
        ) => {
            json!({"error":{"kind":"unavailable","message":e}})
        }
    }
    .to_string()
    .into_bytes()
}

/// Export an import-free cdylib from `fn() -> ph_model::Result<Model>`.
#[macro_export]
macro_rules! export_model {
    ($build:path) => {
        $crate::export_models!(|| ($build)().map(|model| vec![model]));
    };
}

/// Export an import-free cdylib from `fn() -> ph_model::Result<Vec<Model>>`.
/// The returned vector's order defines the ABI indexes.
///
/// Only the feature `guest` of this crate exports the functions, and
/// `ph-rs build` sets it. Each model has the same names, so a program that
/// contains several of them could not be linked otherwise.
#[cfg(feature = "guest")]
#[macro_export]
macro_rules! export_models {
    ($build:expr) => {
        // A native build of a guest only checks the type.
        #[cfg(not(target_arch = "wasm32"))]
        const _: fn() -> $crate::Result<Vec<$crate::Model>> = $build;
        #[cfg(target_arch = "wasm32")]
        const _: () = {
            std::thread_local! {
                static MODELS: $crate::Result<Vec<$crate::Model>> = ($build)();
                static BUFFER: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
                static CHAIN: std::cell::RefCell<$crate::wasm::Chain> = std::cell::RefCell::default();
            }

            /// Replaces the request in the buffer by its answer.
            fn answer(exchange: impl FnOnce($crate::Result<&[$crate::Model]>, &[u8]) -> Vec<u8>) -> usize {
                BUFFER.with_borrow_mut(|buffer| {
                    *buffer = MODELS.with(|models| {
                        exchange(models.as_deref().map_err(Clone::clone), buffer)
                    });
                    buffer.len()
                })
            }

            #[unsafe(no_mangle)]
            pub extern "C" fn warm() {
                // The first use takes the seeds of all hash maps from the
                // addresses of that moment. Here they do not depend on a request.
                let _ = std::hash::RandomState::new();
                MODELS.with(|_| ());
            }

            #[unsafe(no_mangle)]
            pub extern "C" fn prepare(len: usize) -> *mut u8 {
                BUFFER.with_borrow_mut(|buffer| {
                    buffer.resize(len, 0);
                    buffer.as_mut_ptr()
                })
            }

            #[unsafe(no_mangle)]
            pub extern "C" fn run() -> usize {
                answer($crate::wasm::exchange)
            }

            #[unsafe(no_mangle)]
            pub extern "C" fn chain() -> usize {
                CHAIN.with_borrow_mut(|chain| answer(|models, bytes| chain.exchange(models, bytes)))
            }

            #[unsafe(no_mangle)]
            pub extern "C" fn output() -> *const u8 {
                BUFFER.with_borrow(|buffer| buffer.as_ptr())
            }
        };
    };
}

/// Without the feature `guest` this exports nothing.
#[cfg(not(feature = "guest"))]
#[macro_export]
macro_rules! export_models {
    ($build:expr) => {
        const _: fn() -> $crate::Result<Vec<$crate::Model>> = $build;
    };
}
