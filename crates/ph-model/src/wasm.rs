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
use crate::{Model, ModelError, Registry, Result, Value, catch_host, json};

/// The version of the functions that a WebAssembly model exports.
pub const ABI_VERSION: u32 = 1;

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
    let index = match request.get("index") {
        None if models.len() == 1 => 0,
        Some(v) => v
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| ModelError::Invalid("invalid model index".into()))?,
        _ => return Err(ModelError::Invalid("missing model index".into())),
    };
    let model = models
        .get(index)
        .ok_or_else(|| ModelError::Invalid("unknown model index".into()))?;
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
    let result = catch_host(|| {
        let request =
            serde_json::from_slice(bytes).map_err(|e| ModelError::Invalid(e.to_string()))?;
        invoke(models?, &request)
    });
    match result {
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
            }

            #[unsafe(no_mangle)]
            pub extern "C" fn warm() {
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
                BUFFER.with_borrow_mut(|buffer| {
                    *buffer = MODELS.with(|models| {
                        $crate::wasm::exchange(models.as_deref().map_err(Clone::clone), buffer)
                    });
                    buffer.len()
                })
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
