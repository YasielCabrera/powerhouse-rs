use crate::{Action, Operation};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

/// GraphQL represents a signature tuple as a comma-space separated string.
/// Code-first modules and Powerhouse ZIP archives use an array of five strings.
pub fn normalize_signatures(action: &mut Value) -> Result<()> {
    let Some(signatures) = action.pointer_mut("/context/signer/signatures") else {
        return Ok(());
    };
    for value in signatures.as_array_mut().context("invalid signatures")? {
        if let Some(tuple) = value.as_array() {
            ensure!(tuple.len() == 5, "invalid signature tuple");
            let fields: Vec<_> = tuple
                .iter()
                .map(|v| {
                    v.as_str()
                        .filter(|s| !s.contains(", "))
                        .context("invalid tuple field")
                })
                .collect::<Result<_>>()?;
            *value = Value::String(fields.join(", "));
        } else {
            ensure!(value.is_string(), "invalid serialized signature")
        }
    }
    Ok(())
}
pub fn expand_signatures(action: &mut Value) -> Result<()> {
    normalize_signatures(action)?;
    if let Some(Value::Array(values)) = action.pointer_mut("/context/signer/signatures") {
        for value in values {
            let fields: Vec<_> = value
                .as_str()
                .context("invalid serialized signature")?
                .split(", ")
                .collect();
            ensure!(fields.len() == 5, "invalid signature tuple");
            *value = json!(fields);
        }
    }
    Ok(())
}
pub fn action_from_json(mut action: Value) -> Result<Action> {
    normalize_signatures(&mut action)?;
    Ok(serde_json::from_value(action)?)
}

/// Strip host-only error details and unsigned context members that are not
/// fields of the public GraphQL input object.
pub fn graphql_operation(operation: &Operation) -> Value {
    let mut value = json!(operation);
    if let Some(obj) = value.as_object_mut() {
        obj.remove("errorCode");
        obj.remove("errorName");
    }
    if let Some(context) = value
        .pointer_mut("/action/context")
        .and_then(Value::as_object_mut)
    {
        context.retain(|k, _| k == "signer");
    }
    value
}
