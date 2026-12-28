//! Variables as graphql-js checks them, before a resolver runs. async-graphql
//! checks them where a query uses them, and accepts a missing one.
use crate::{
    http::large::Handover,
    scalars::{Found, Owners, Uses},
    weight::BAD_USER_INPUT,
};
use async_graphql::{
    Name, ServerError, Value, Variables,
    indexmap::IndexMap,
    registry::{MetaType, MetaTypeName, Registry},
};
use async_graphql_parser::types::OperationDefinition;
use std::collections::BTreeSet;

/// graphql-js stops after this many errors.
pub(crate) const MAX_ERRORS: usize = 50;
/// Each error repeats a part of the request, so 50 of them could make a large
/// answer from a small request.
const MAX_SHOWN: usize = 1000;

pub(crate) fn check(
    operation: &OperationDefinition,
    variables: &Variables,
    registry: &Registry,
    handover: Option<&Handover>,
    owners: &Owners,
    uses: &Uses,
    found: &mut Vec<Found>,
) -> Vec<ServerError> {
    let mut errors = vec![];
    for definition in &operation.variable_definitions {
        let (name, ty) = (&definition.node.name.node, &definition.node.var_type.node);
        let mut report = |reason: String| {
            let text = shorten(format!("Variable \"${name}\" {reason}"));
            errors.push(crate::weight::refusal(
                text,
                BAD_USER_INPUT,
                Some(definition.pos),
            ));
        };
        match variables.get(name) {
            None if !ty.nullable && definition.node.default_value.is_none() => {
                report(format!("of required type \"{ty}\" was not provided."));
            }
            Some(Value::Null) if !ty.nullable => {
                report(format!("of non-null type \"{ty}\" must not be null."));
            }
            None => {}
            Some(value) => {
                let mut input = Input {
                    registry,
                    path: name.to_string(),
                    root: name.len(),
                    first: handover
                        .filter(|handover| handover.variable == name.as_str())
                        .map(|handover| handover.first),
                    faults: vec![],
                    owners,
                    own: uses.get(name),
                    scalars: vec![],
                };
                input.value(&ty.to_string(), value);
                input.faults.into_iter().for_each(&mut report);
                found.extend(
                    input
                        .scalars
                        .into_iter()
                        .map(|(scalar, value, text)| Found {
                            scalar,
                            value,
                            before: format!("Variable \"${name}\" {text}"),
                            code: BAD_USER_INPUT,
                            at: definition.pos,
                        }),
                );
            }
        }
        if errors.len() >= MAX_ERRORS {
            errors.truncate(MAX_ERRORS);
            break;
        }
    }
    errors
}

struct Input<'a> {
    registry: &'a Registry,
    path: String,
    /// The length of the path of the variable itself.
    root: usize,
    /// Where a piece of a push begins: its envelope, and the operation in it.
    first: Option<ph_sync::Place>,
    faults: Vec<String>,
    owners: &'a Owners,
    /// The scalars that only the code of a subgraph reads.
    own: Option<&'a BTreeSet<String>>,
    /// The values of package scalars, each with the begin of an error.
    scalars: Vec<(String, serde_json::Value, String)>,
}
impl Input<'_> {
    /// The number of the first element of this list in the whole request.
    fn offset(&self) -> usize {
        let Some((envelope, row)) = self.first else {
            return 0;
        };
        match &self.path[self.root..] {
            "" => envelope as usize,
            path if path == format!("[{envelope}].operations") => row as usize,
            _ => 0,
        }
    }
    /// Whether an earlier piece reported this place already, because it had the
    /// begin of the same envelope.
    fn is_known(&self) -> bool {
        self.first.is_some_and(|(envelope, row)| {
            let own = format!("[{envelope}]");
            let path = self.path[self.root..].strip_prefix(own.as_str());
            row > 0 && path.is_some_and(|path| !path.starts_with(".operations["))
        })
    }
    fn refuse(&mut self, value: &Value, reason: String) {
        if self.faults.len() < MAX_ERRORS && !self.is_known() {
            self.faults.push(shorten(self.invalid(value) + &reason));
        }
    }
    fn invalid(&self, value: &Value) -> String {
        let at = match self.path.len() == self.root {
            true => String::new(),
            false => format!(" at \"{}\"", self.path),
        };
        format!("got invalid value {}{at}; ", shown(value))
    }
    fn below(&mut self, step: &str, check: impl FnOnce(&mut Self)) {
        let length = self.path.len();
        self.path.push_str(step);
        check(self);
        self.path.truncate(length);
    }
    fn value(&mut self, ty: &str, value: &Value) {
        match (MetaTypeName::create(ty), value) {
            (MetaTypeName::NonNull(_), Value::Null) => {
                self.refuse(
                    value,
                    format!("Expected non-nullable type \"{ty}\" not to be null."),
                );
            }
            (_, Value::Null) => {}
            (MetaTypeName::NonNull(ty), value) => self.value(ty, value),
            (MetaTypeName::List(item), Value::List(values)) => {
                for (index, value) in (self.offset()..).zip(values) {
                    self.below(&format!("[{index}]"), |input| input.value(item, value));
                }
            }
            // One value stands for a list of one.
            (MetaTypeName::List(item), value) => self.value(item, value),
            (MetaTypeName::Named(name), value) => self.named(name, value),
        }
    }
    fn named(&mut self, name: &str, value: &Value) {
        // Validation reports an unknown type.
        match self.registry.types.get(name) {
            Some(MetaType::InputObject { input_fields, .. }) => {
                let Value::Object(given) = value else {
                    let reason = format!("Expected type \"{name}\" to be an object.");
                    return self.refuse(value, reason);
                };
                for (field, declared) in input_fields {
                    match given.get(field.as_str()) {
                        Some(value) => {
                            self.below(&format!(".{field}"), |input| {
                                input.value(&declared.ty, value)
                            });
                        }
                        None if declared.ty.ends_with('!') && declared.default_value.is_none() => {
                            let ty = &declared.ty;
                            let reason = format!(
                                "Field \"{field}\" of required type \"{ty}\" was not provided."
                            );
                            self.refuse(value, reason);
                        }
                        None => {}
                    }
                }
                for field in given
                    .keys()
                    .filter(|f| !input_fields.contains_key(f.as_str()))
                {
                    let reason = format!("Field \"{field}\" is not defined by type \"{name}\".");
                    self.refuse(value, reason);
                }
            }
            Some(MetaType::Enum { enum_values, .. }) => {
                let text = match value {
                    Value::Enum(name) => name.as_str(),
                    Value::String(name) => name,
                    _ => {
                        let shown = shown(value);
                        let reason =
                            format!("Enum \"{name}\" cannot represent non-string value: {shown}.");
                        return self.refuse(value, reason);
                    }
                };
                if !enum_values.contains_key(text) {
                    let reason = format!("Value \"{text}\" does not exist in \"{name}\" enum.");
                    self.refuse(value, reason);
                }
            }
            _ if self.own.is_some_and(|own| own.contains(name)) => {}
            _ => {
                if name == "JSONObject" && !matches!(value, Value::Object(_)) {
                    let reason = format!(
                        "Expected type \"{name}\". {name} cannot represent non-object value: {}",
                        text(value)
                    );
                    self.refuse(value, reason);
                } else if let Some(expected) = scalar(name, value) {
                    let reason = format!("{name} cannot represent {expected}: {}", shown(value));
                    self.refuse(value, reason);
                } else if self.owners.contains_key(name)
                    && let Ok(json) = value.clone().into_json()
                {
                    let before = format!("{}Expected type \"{name}\". ", self.invalid(value));
                    self.scalars.push((name.into(), json, before));
                }
            }
        }
    }
}

/// Why a scalar cannot have a value.
fn scalar(name: &str, value: &Value) -> Option<&'static str> {
    let number = match value {
        Value::Number(number) => number.as_f64(),
        _ => None,
    };
    let (accepted, reason) = match name {
        "Int" => match number {
            Some(number) if number.fract() == 0.0 => (
                (f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&number),
                "non 32-bit signed integer value",
            ),
            _ => (false, "non-integer value"),
        },
        "Float" => (number.is_some(), "non numeric value"),
        "String" => (matches!(value, Value::String(_)), "a non string value"),
        "Boolean" => (matches!(value, Value::Boolean(_)), "a non boolean value"),
        "ID" => (
            matches!(value, Value::String(_)) || number.is_some_and(|n| n.fract() == 0.0),
            "value",
        ),
        _ => return None,
    };
    (!accepted).then_some(reason)
}

/// Cut the text of an error.
pub(crate) fn shorten(text: String) -> String {
    cut(text, 2 * MAX_SHOWN)
}
fn cut(mut text: String, limit: usize) -> String {
    if text.len() > limit {
        text.truncate(text.floor_char_boundary(limit));
        text.push('…');
    }
    text
}
fn shown(value: &Value) -> String {
    cut(inspect(value, 0), MAX_SHOWN)
}
/// A value as JavaScript puts it into a text.
fn text(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::String(text) => text.clone(),
        Value::Object(_) => "[object Object]".into(),
        Value::List(items) => {
            let items = items.iter().map(|item| match item {
                Value::Null => String::new(),
                item => text(item),
            });
            items.collect::<Vec<_>>().join(",")
        }
        value => value.to_string(),
    }
}
/// A value as graphql-js shows it: only its outer part.
fn inspect(value: &Value, depth: usize) -> String {
    const ITEMS: usize = 10;
    const DEPTH: usize = 2;
    let fields = |fields: &IndexMap<Name, Value>| {
        let fields = fields
            .iter()
            .map(|(name, value)| format!("{name}: {}", inspect(value, depth + 1)));
        format!("{{ {} }}", fields.collect::<Vec<_>>().join(", "))
    };
    match value {
        Value::List(items) if items.is_empty() => "[]".into(),
        Value::Object(items) if items.is_empty() => "{}".into(),
        Value::List(_) if depth >= DEPTH => "[Array]".into(),
        Value::Object(_) if depth >= DEPTH => "[Object]".into(),
        Value::List(items) => {
            let mut shown: Vec<_> = items
                .iter()
                .take(ITEMS)
                .map(|value| inspect(value, depth + 1))
                .collect();
            match items.len().saturating_sub(ITEMS) {
                0 => {}
                1 => shown.push("... 1 more item".into()),
                more => shown.push(format!("... {more} more items")),
            }
            format!("[{}]", shown.join(", "))
        }
        Value::Object(items) => fields(items),
        Value::Enum(name) => format!("\"{name}\""),
        value => value.to_string(),
    }
}
