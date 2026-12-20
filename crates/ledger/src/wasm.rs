//! Synchronous single-call JSON ABI. The module owns the buffer for its lifetime.
//! A host must copy the output before the next call and refresh memory views on growth.
use serde::Deserialize;
use serde_json::{Value, json};
use std::cell::RefCell;

thread_local! {
    static BUFFER: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

#[derive(Deserialize)]
#[serde(tag = "method", rename_all = "camelCase")]
enum Request {
    Describe,
    Reduce {
        state: Value,
        kind: String,
        input: Value,
    },
}

fn invoke(bytes: &[u8]) -> Result<Value, String> {
    match serde_json::from_slice(bytes).map_err(|e| e.to_string())? {
        Request::Describe => Ok(super::describe()),
        Request::Reduce { state, kind, input } => super::reduce(&state, &kind, &input),
    }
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
        let result = match invoke(buffer) {
            Ok(value) => json!({"value": value}),
            Err(error) => json!({"error": error}),
        };
        *buffer = result.to_string().into_bytes();
        buffer.len()
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn output() -> *const u8 {
    BUFFER.with_borrow(|buffer| buffer.as_ptr())
}
