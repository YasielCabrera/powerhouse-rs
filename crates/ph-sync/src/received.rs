//! How received rows wait in the store. A record has fewer levels than a message
//! of a peer. Rows with more are kept as a text, so that only the job of their
//! document decides about them.
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Result, Value};

pub(crate) fn pack(rows: &(impl Serialize + ?Sized)) -> Result<Value> {
    let value = serde_json::to_value(rows)?;
    Ok(match ph_store::fits(&value, 0) {
        true => value,
        false => Value::String(value.to_string()),
    })
}
pub(crate) fn unpack<T: DeserializeOwned>(stored: Value) -> Result<T> {
    match stored {
        Value::String(text) => serde_json::from_str(&text),
        value => serde_json::from_value(value),
    }
}
