//! Many actions of one document in one message. `chain.mjs` has the other side.
use crate::decode_reply;
use ph_model::{Change, Edit, ModelError, Result, Value, json};
use serde::Deserialize;
use serde_json::{Map, Number};
use std::collections::BTreeMap;

/// A message takes no more actions after this many bytes of them.
const ACTIONS: usize = 1024 * 1024;

/// Actions that reduce one after the other.
pub(crate) struct Chain {
    /// A JSON object with the fields `values`, `actions` and `steps`.
    pub text: String,
    pub steps: usize,
}
impl Chain {
    /// Takes the states of all scopes, and as many of the actions as possible.
    pub fn new(index: usize, states: &Value, actions: &[Value]) -> Option<Self> {
        let states = states.as_object()?;
        // A step names a value of the message, or with less than zero the
        // state after an earlier step.
        let places = states.keys().enumerate();
        let mut places: BTreeMap<_, _> = places
            .map(|(place, scope)| (scope.as_str(), place as i64))
            .collect();
        let odd: BTreeMap<_, _> = states
            .iter()
            .map(|(scope, state)| (scope.as_str(), has_odd(state)))
            .collect();
        let (mut texts, mut steps) = (String::new(), vec![]);
        for (n, action) in actions.iter().enumerate() {
            let Some(scope) = action["scope"].as_str() else {
                break;
            };
            let Some(state) = places.get(scope).copied() else {
                break;
            };
            if !texts.is_empty() {
                texts.push(',');
            }
            texts.push_str(&action.to_string());
            // `document` is the scope that `runtime.mjs` reads from the context.
            let others = places
                .iter()
                .filter(|(name, _)| **name != scope || scope == "document");
            let others: Map<_, _> = others
                .map(|(name, place)| ((*name).to_owned(), json!(place)))
                .collect();
            let mut step = json!({
                "method": "reduce", "index": index, "action": n, "state": state, "scopes": others
            });
            if odd[scope] {
                step["whole"] = json!(true);
            }
            steps.push(step);
            places.insert(scope, -1 - n as i64);
            if texts.len() > ACTIONS {
                break;
            }
        }
        let values: Vec<_> = states.values().map(Value::to_string).collect();
        let values = values.join(",");
        Some(Self {
            text: format!(
                "{{\"values\":[{values}],\"actions\":[{texts}],\"steps\":{}}}",
                json!(steps)
            ),
            steps: steps.len(),
        })
        .filter(|chain| chain.steps > 0)
    }
}

/// Whether JavaScript would write one of the numbers in another way. The answer
/// then has to have the whole state.
fn has_odd(value: &Value) -> bool {
    match value {
        Value::Number(number) => is_odd(number),
        Value::Array(items) => items.iter().any(has_odd),
        Value::Object(fields) => fields.values().any(has_odd),
        _ => false,
    }
}
pub(crate) fn is_odd(number: &Number) -> bool {
    const EXACT: u64 = 1 << 53;
    match (number.as_u64(), number.as_i64()) {
        (Some(n), _) => n > EXACT,
        (_, Some(n)) => n.unsigned_abs() > EXACT,
        _ => {
            let n = number.as_f64().unwrap_or_default();
            // JavaScript writes it without a point.
            n.fract() == 0.0 && n.abs() < 2f64.powi(64)
        }
    }
}

/// A line of `chain.mjs`.
#[derive(Deserialize)]
pub(crate) struct Reply {
    #[serde(default)]
    value: Option<Value>,
    #[serde(default)]
    pub change: Option<Change>,
    #[serde(default)]
    pub dispatches: Vec<Value>,
    #[serde(default)]
    error: Option<Value>,
    /// How long the check of scalars took.
    #[serde(default)]
    pub milliseconds: f64,
}
impl Reply {
    pub fn failure(&mut self) -> Result<()> {
        match self.error.take() {
            Some(error) => decode_reply(json!({ "error": error })).map(drop),
            None => Ok(()),
        }
    }
    pub fn value(mut self) -> Result<Value> {
        self.failure()?;
        self.value.ok_or_else(|| invalid("it has no value"))
    }
}
pub(crate) fn invalid(what: impl std::fmt::Display) -> ModelError {
    ModelError::Host(format!("invalid answer of the companion: {what}"))
}

/// What the answer to one step says.
pub(crate) fn edit(answer: Value) -> Result<Edit> {
    let mut reply: Reply = serde_json::from_value(answer)
        .map_err(|e| ModelError::Host(format!("invalid reducer response: {e}")))?;
    reply.failure()?;
    Ok(Edit {
        change: reply.change,
        dispatches: reply.dispatches,
    })
}
