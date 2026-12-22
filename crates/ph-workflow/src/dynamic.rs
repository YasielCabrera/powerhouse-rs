//! The fields of a dynamic prop are only known to the piece, so the editor
//! stores them beside the step. A run checks its input against them.
use crate::{Failure, PropertySetting, Value, json};

/// A schema is a map of props, or a list of descriptors that carry their name.
fn fields(schema: &Value) -> Vec<(&str, &Value)> {
    match schema {
        Value::Array(list) => list
            .iter()
            .filter_map(|prop| Some((prop["name"].as_str()?, prop)))
            .collect(),
        Value::Object(map) => map
            .iter()
            .map(|(name, prop)| (name.as_str(), prop))
            .collect(),
        _ => vec![],
    }
}
fn blank(value: &Value) -> bool {
    value.is_null() || value == ""
}
pub(crate) fn check(input: &Value, settings: Option<&[PropertySetting]>) -> Result<(), Failure> {
    let refuse = |message| Err(Failure::new("DynamicPropertiesError", message));
    for setting in settings.unwrap_or_default() {
        let Some(schema) = &setting.schema else {
            continue;
        };
        let (name, value) = (&setting.prop, &input[&setting.prop]);
        if !blank(value) && !value.is_object() {
            return refuse(format!("Property \"{name}\" must be an object of fields"));
        }
        let missing: Vec<_> = fields(schema)
            .into_iter()
            .filter(|(field, prop)| prop["required"] == true && blank(&value[*field]))
            .map(|(field, prop)| match prop["displayName"].as_str() {
                Some(label) if !label.is_empty() => format!("{label} ({field})"),
                _ => field.to_owned(),
            })
            .collect();
        if !missing.is_empty() {
            return refuse(format!(
                "Property \"{name}\" is missing required fields: {}",
                missing.join(", ")
            ));
        }
    }
    Ok(())
}
/// What the piece worker needs to find the files in a dynamic prop.
pub(crate) fn schemas(settings: Option<&[PropertySetting]>) -> Value {
    let known = settings.unwrap_or_default().iter();
    json!(
        known
            .filter_map(|s| Some((&s.prop, s.schema.as_ref()?)))
            .collect::<std::collections::BTreeMap<_, _>>()
    )
}
