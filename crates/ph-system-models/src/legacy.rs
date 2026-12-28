//! What the models have in common that TypeScript ships in its older stored
//! format. Their types only declare the model. The reducers work on the stored
//! JSON, because TypeScript stores the input of an action as it is, also the
//! keys that the declaration does not have.
use ph_model::{
    DomainError, Model, ModelBuilder, ModelType, OperationInfo, Record, Result, Transition,
    TypeSet, Usage, Value, json,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

/// A number whose declaration is `Int`. TypeScript checks only that it is a
/// number, so a stored value can have a fraction.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Int(pub f64);

impl ModelType for Int {
    fn reference(_: &mut TypeSet, _: Usage) -> Value {
        TypeSet::scalar("Int", true)
    }
}

pub(crate) type Change<T = ()> = std::result::Result<T, DomainError>;

/// The change that one action makes to the state of the scope that it names.
/// The last argument is the time of the action.
pub(crate) type Reduce = fn(&mut Value, &str, &Value, &Value) -> Change;

pub(crate) fn refuse<T>(code: &str, reason: impl Into<String>) -> Change<T> {
    Err(DomainError::new(code, reason))
}

pub(crate) fn text<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value[key].as_str()
}

/// `value || null` of a string.
pub(crate) fn or_null(input: &Value, key: &str) -> Value {
    json!(text(input, key).filter(|text| !text.is_empty()))
}

/// The list at this key. The local scope has none. This is V8's text for it.
pub(crate) fn list<'a>(
    state: &'a mut Value,
    key: &str,
    method: &str,
) -> Change<&'a mut Vec<Value>> {
    match state.get_mut(key).and_then(Value::as_array_mut) {
        Some(list) => Ok(list),
        None => refuse(
            "TYPE_ERROR",
            format!("Cannot read properties of undefined (reading '{method}')"),
        ),
    }
}

/// Texts of an operation: its key, description and template.
pub(crate) type Texts<'a> = &'a [(&'a str, &'a str, &'a str)];
/// Errors of an operation: its key, the name, the code and the description.
pub(crate) type Errors<'a> = &'a [(&'a str, &'a str, &'a str, &'a str)];

pub(crate) fn describe<G, L>(
    mut builder: ModelBuilder<G, L>,
    modules: &[(&str, &str)],
    texts: Texts<'_>,
    errors: Errors<'_>,
) -> ModelBuilder<G, L> {
    for (key, description) in modules {
        builder = builder.module_description(key, *description);
    }
    for (key, description, template) in texts {
        builder = builder.operation_info(
            key,
            OperationInfo {
                description: Some((*description).into()),
                template: Some((*template).into()),
                ..Default::default()
            },
        );
    }
    for (key, name, code, description) in errors {
        builder = builder.described_error(key, name, code, *description);
    }
    builder
}

pub(crate) fn build<G, L>(builder: ModelBuilder<G, L>, change: Reduce) -> Result<Model>
where
    G: Record + Serialize + DeserializeOwned,
{
    let declared = builder.build()?;
    let definition = declared.definition().clone();
    let model = Model::new(definition, 1, move |state, action, _| {
        let mut next = Transition::new(state.clone());
        let kind = text(action, "type").unwrap_or_default();
        // TypeScript ignores an unknown action and checks the input of the
        // others. The scope is whatever the action names.
        if declared.operation(kind).is_some() {
            let input = &action["input"];
            declared.validate_input("global", kind, input)?;
            change(&mut next.state, kind, input, &action["timestampUtcMs"])?;
        }
        Ok(next)
    })?;
    Ok(model.with_raw_dispatch().without_context())
}
