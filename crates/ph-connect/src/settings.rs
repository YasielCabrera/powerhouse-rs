//! What one deployment can change in the public configuration of a site.
//! Everything else belongs to the build: other code depends on it, or a change
//! would open another browser store.
#[cfg(feature = "bundle")]
mod rules;
#[cfg(feature = "bundle")]
pub(crate) use rules::apply;
use serde_json::Value;

/// Merge like the container of TypeScript: `new` wins, lists are replaced and
/// `null` keeps the value of `base`.
pub fn merge(base: &mut Value, new: &Value) {
    match (base, new) {
        (_, Value::Null) => {}
        (Value::Object(base), Value::Object(new)) => {
            for (key, value) in new.iter().filter(|(_, value)| !value.is_null()) {
                merge(base.entry(key).or_insert(Value::Null), value);
            }
        }
        (base, new) => *base = new.clone(),
    }
}
