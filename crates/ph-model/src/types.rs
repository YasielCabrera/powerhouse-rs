use crate::{ModelError, Result, Value, contract, json, presentation::directives};
use std::any::TypeId;
use std::collections::{BTreeMap, BTreeSet};

/// Where a type is used.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Usage {
    /// In the state of a document.
    State,
    /// In the input of an operation.
    Input,
}

/// A Rust type that a schema can have. Derive it with `#[derive(ModelType)]`.
pub trait ModelType: 'static {
    /// Whether a value must be present. An `Option` sets `false`.
    const REQUIRED: bool = true;
    /// The description in the schema.
    const DESCRIPTION: Option<&'static str> = None;
    /// Whether the type is a list.
    const LIST: bool = false;
    /// Fill primitive defaults on the private input passed to a typed reducer.
    /// The signed action in ReducerContext remains unchanged.
    fn input_defaults(_value: &mut Value) {}
    /// The reference to a scalar of this name with this type.
    fn as_scalar(name: &str) -> Value {
        TypeSet::scalar(name, Self::REQUIRED)
    }
    /// Add the type to the schema and give a reference to it.
    fn reference(types: &mut TypeSet, usage: Usage) -> Value;
}

/// A type with named fields.
pub trait Record: ModelType {
    /// Whether the schema has it as an interface.
    const INTERFACE: bool = false;
    /// References to the interfaces that the type has.
    fn interfaces(_types: &mut TypeSet) -> Vec<Value> {
        vec![]
    }
    /// Add types to the schema that no field of the state uses.
    fn auxiliary(_types: &mut TypeSet) {}
    /// The fields of the type.
    fn fields(types: &mut TypeSet, usage: Usage) -> Vec<Value>;
}

/// Whether a missing field gets this default when an operation runs. As in
/// TypeScript, a default of a list or an object is only in the schema, where
/// GraphQL applies it.
pub(crate) fn runs(list: bool, default: &Value) -> bool {
    !list && (default.is_boolean() || default.is_number() || default.is_string())
}

#[doc(hidden)]
pub fn fill_default<T: ModelType>(
    object: &mut serde_json::Map<String, Value>,
    key: &str,
    default: impl FnOnce() -> Value,
) {
    if !object.contains_key(key) {
        let default = default();
        if runs(T::LIST, &default) {
            object.insert(key.into(), default);
        }
    }
}

macro_rules! scalar{
    ($name:literal: $($t:ty),+)=>{ $(
        impl ModelType for $t {
            fn reference(_: &mut TypeSet,_:Usage)->Value{ TypeSet::scalar($name,true) }
        }
    )+ };
}
scalar!("String":String);
scalar!("Int":i8,i16,i32,i64,isize,u8,u16,u32,u64,usize);
scalar!("Float":f32,f64);
scalar!("Boolean":bool);
scalar!("Unknown":Value);

impl<T: ModelType> ModelType for Option<T> {
    const REQUIRED: bool = false;
    const LIST: bool = T::LIST;
    fn input_defaults(value: &mut Value) {
        if !value.is_null() {
            T::input_defaults(value);
        }
    }
    fn as_scalar(name: &str) -> Value {
        let mut reference = T::as_scalar(name);
        reference["required"] = json!(false);
        reference
    }
    fn reference(types: &mut TypeSet, usage: Usage) -> Value {
        let mut reference = T::reference(types, usage);
        reference["required"] = json!(false);
        reference
    }
}
impl<T: ModelType> ModelType for Box<T> {
    const REQUIRED: bool = T::REQUIRED;
    const LIST: bool = T::LIST;
    fn input_defaults(value: &mut Value) {
        T::input_defaults(value);
    }
    fn as_scalar(name: &str) -> Value {
        T::as_scalar(name)
    }
    fn reference(types: &mut TypeSet, usage: Usage) -> Value {
        T::reference(types, usage)
    }
}
impl<T: ModelType> ModelType for Vec<T> {
    const LIST: bool = true;
    fn input_defaults(value: &mut Value) {
        if let Some(items) = value.as_array_mut() {
            for item in items {
                T::input_defaults(item);
            }
        }
    }
    fn as_scalar(name: &str) -> Value {
        json!({"kind":"list","item":T::as_scalar(name),"required":true})
    }
    fn reference(types: &mut TypeSet, usage: Usage) -> Value {
        json!({"kind":"list","item":T::reference(types,usage),"required":true})
    }
}

/// The types of one schema.
#[derive(Default)]
pub struct TypeSet {
    pub(crate) types: Vec<Value>,
    owners: BTreeMap<String, TypeId>,
    conflicts: BTreeSet<String>,
    auxiliary: Vec<fn(&mut TypeSet)>,
}

impl TypeSet {
    /// The reference to a scalar.
    pub fn scalar(name: &str, required: bool) -> Value {
        json!({"kind":"scalar","name":name,"required":required})
    }
    /// A field of an object or an input.
    pub fn field(key: &str, reference: Value) -> Value {
        json!({"key":key,"name":key,"description":null,"deprecated":null,"type":reference})
    }
    /// The reference to a type by its name.
    pub fn named(name: &str) -> Value {
        json!({"kind":"named","name":name,"required":true})
    }
    /// Add an object, an interface or an input type.
    pub fn record<T: Record>(&mut self, name: &str, usage: Usage) -> Value {
        let actual = if usage == Usage::Input && !name.ends_with("Input") {
            format!("{name}Input")
        } else {
            name.to_string()
        };
        if let Some(index) = self.reserve::<T>(&actual) {
            let interfaces = if usage == Usage::State {
                T::interfaces(self)
            } else {
                vec![]
            };
            let fields = T::fields(self, usage);
            self.types[index] = match usage {
                Usage::State => {
                    let kind = if T::INTERFACE { "interface" } else { "object" };
                    let mut ty =
                        json!({"kind":kind,"name":actual,"fields":fields,"description":null});
                    if !interfaces.is_empty() {
                        ty["implements"] = Value::Array(
                            interfaces.into_iter().map(|i| i["name"].clone()).collect(),
                        );
                    }
                    ty
                }
                Usage::Input => input(&actual, fields),
            };
            self.types[index]["description"] = json!(T::DESCRIPTION);
            self.auxiliary.push(T::auxiliary);
        }
        Self::named(&actual)
    }
    /// TypeScript puts these types after those of the state and before those
    /// of the operations.
    pub(crate) fn add_auxiliary(&mut self) {
        while !self.auxiliary.is_empty() {
            for add in std::mem::take(&mut self.auxiliary) {
                add(self);
            }
        }
    }
    /// Add a union.
    pub fn union<T: ModelType>(
        &mut self,
        name: &str,
        members: impl FnOnce(&mut Self) -> Vec<Value>,
    ) -> Value {
        if let Some(index) = self.reserve::<T>(name) {
            let members = members(self)
                .into_iter()
                .map(|member| member["name"].clone())
                .collect::<Vec<_>>();
            self.types[index] =
                json!({"kind":"union","name":name,"description":T::DESCRIPTION,"members":members});
        }
        Self::named(name)
    }

    /// Add an enum by the names of its values.
    pub fn enumeration<T: ModelType>(&mut self, name: &str, options: &[&str]) -> Value {
        let values = options
            .iter()
            .map(|key| (*key, None, None))
            .collect::<Vec<_>>();
        self.enum_values::<T>(name, &values)
    }

    /// Add an enum whose values have a description and a deprecation reason.
    pub fn enum_values<T: ModelType>(
        &mut self,
        name: &str,
        options: &[(&str, Option<&str>, Option<&str>)],
    ) -> Value {
        if let Some(index) = self.reserve::<T>(name) {
            let entries = options
                .iter()
                .map(|(key,description,deprecated)| json!({"name":key,"description":description,"deprecated":deprecated}))
                .collect::<Vec<_>>();
            self.types[index] =
                json!({"kind":"enum","name":name,"description":T::DESCRIPTION,"values":entries});
        }
        Self::named(name)
    }
    fn reserve<T: 'static>(&mut self, name: &str) -> Option<usize> {
        let id = TypeId::of::<T>();
        if let Some(previous) = self.owners.insert(name.to_owned(), id) {
            if id != previous {
                self.conflicts.insert(name.to_owned());
            }
            return None;
        }
        let index = self.types.len();
        self.types.push(Value::Null);
        Some(index)
    }
    pub(crate) fn finish(mut self) -> Result<Vec<Value>> {
        self.add_auxiliary();
        if !self.conflicts.is_empty() {
            return Err(ModelError::Invalid(format!(
                "conflicting type names: {:?}",
                self.conflicts
            )));
        }
        Ok(self.types)
    }
}

pub(crate) fn input(name: &str, fields: Vec<Value>) -> Value {
    json!({"kind":"input","name":name,"fields":fields,"description":null,"unknownKeys":"preserve"})
}

pub(crate) fn scalars(
    types: &[Value],
    modules: &[Value],
    package: &BTreeMap<String, crate::Scalar>,
) -> Result<Value> {
    fn visit<'a>(names: &mut BTreeSet<&'a str>, value: &'a Value) {
        match value {
            Value::Array(values) => values.iter().for_each(|v| visit(names, v)),
            Value::Object(map) if map.get("kind").and_then(Value::as_str) == Some("scalar") => {
                if let Some(name) = value["name"].as_str() {
                    names.insert(name);
                }
            }
            Value::Object(map) => map.values().for_each(|v| visit(names, v)),
            _ => {}
        }
    }
    let mut names = BTreeSet::new();
    for d in types.iter().chain(modules) {
        visit(&mut names, d);
    }
    let mut declared=contract::CATALOG.iter().filter(|&&n|names.contains(n)).map(|&n|
        json!({"name":n,"implementation":format!("powerhouse.catalog#{n}"),"coercionProfile":"catalog-v1"})
    ).collect::<Vec<_>>();
    for (name, scalar) in package {
        if !names.contains(name.as_str()) {
            return Err(ModelError::Invalid(format!("unused package scalar {name}")));
        }
        declared.push(scalar.reference());
    }
    Ok(Value::Array(declared))
}

pub(crate) fn reference(r: &Value) -> String {
    let mut name = if r["kind"] == "list" {
        format!("[{}]", reference(&r["item"]))
    } else {
        r["name"].as_str().unwrap_or_default().to_owned()
    };
    if r["required"] == true {
        name.push('!');
    }
    name
}

/// A short, unprefixed GraphQL type definition for catalog and editor clients.
pub fn compact_type(ty: &Value) -> Option<String> {
    let name = ty["name"].as_str()?;
    let kind = ty["kind"].as_str()?;
    let keyword = match kind {
        "object" => "type",
        "input" | "enum" | "interface" => kind,
        "union" => {
            return Some(format!(
                "union {name} = {}",
                ty["members"]
                    .as_array()?
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(" | ")
            ));
        }
        _ => return None,
    };
    let entries = match kind {
        "enum" => ty["values"]
            .as_array()?
            .iter()
            .filter_map(|v| v["name"].as_str().map(str::to_owned))
            .collect::<Vec<_>>(),
        _ => ty["fields"]
            .as_array()?
            .iter()
            .filter_map(|v| {
                Some(format!(
                    "{}: {}",
                    v["name"].as_str()?,
                    reference(&v["type"])
                ))
            })
            .collect(),
    };
    (!entries.is_empty()).then(|| format!("{keyword} {name} {{ {} }}", entries.join(" ")))
}

pub(crate) fn graphql_string(text: &str) -> String {
    use std::fmt::Write;
    let mut out = String::from("\"");
    for ch in text.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000c}' => out.push_str("\\f"),
            '\u{0000}'..='\u{001f}' | '\u{007f}' => {
                let _ = write!(out, "\\u{:04X}", ch as u32);
            }
            _ => out.push(ch),
        }
    }
    out.push('"');
    out
}

pub(crate) fn description(owner: &Value, indent: &str) -> String {
    let Some(text) = owner["description"].as_str() else {
        return String::new();
    };
    // The stored schema uses a block only when GraphQL's de-indentation
    // leaves every line intact.
    let block = text.contains('\n')
        && !text.contains("\"\"\"")
        && !text.ends_with(['"', '\\'])
        && text.split('\n').all(|line| {
            !line.is_empty()
                && line.trim_matches(|c: char| c.is_whitespace() || c == '\u{feff}') == line
                && !line.chars().any(|c| c.is_ascii_control())
        });
    if block {
        let lines = text
            .split('\n')
            .map(|line| format!("{indent}{line}"))
            .collect::<Vec<_>>()
            .join("\n");
        format!("{indent}\"\"\"\n{lines}\n{indent}\"\"\"\n")
    } else {
        format!("{indent}{}\n", graphql_string(text))
    }
}

pub(crate) fn deprecated(owner: &Value) -> String {
    owner["deprecated"]
        .as_str()
        .map(|s| format!(" @deprecated(reason: {})", graphql_string(s)))
        .unwrap_or_default()
}

pub(crate) fn segment(types: &[Value], role: &str, global: &Value, local: &Value) -> String {
    fn reachable<'a>(types: &'a [Value], root: &'a Value) -> BTreeSet<&'a str> {
        fn target(mut field: &Value) -> Option<&str> {
            while field["kind"] == "list" {
                field = &field["item"];
            }
            if field["kind"] == "named" {
                field["name"].as_str()
            } else {
                None
            }
        }
        let mut names = BTreeSet::new();
        let mut pending = target(root).into_iter().collect::<Vec<_>>();
        while let Some(name) = pending.pop() {
            if !names.insert(name) {
                continue;
            }
            if let Some(ty) = types.iter().find(|t| t["name"] == name) {
                pending.extend(
                    ty["fields"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|field| target(&field["type"])),
                );
                for key in ["implements", "members"] {
                    pending.extend(
                        ty[key]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(Value::as_str),
                    );
                }
            }
        }
        names
    }
    let g = reachable(types, global);
    let l = reachable(types, local);
    let mut output = vec![];
    for ty in types {
        let n = ty["name"].as_str().unwrap_or_default();
        let local_only = l.contains(n) && !g.contains(n);
        if ty["kind"] == "input" || (role == "local") != local_only {
            continue;
        }
        let joined = |key: &str, separator: &str| {
            ty[key]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(separator)
        };
        if ty["kind"] == "union" {
            output.push(format!(
                "{}union {n} = {}",
                description(ty, ""),
                joined("members", " | ")
            ));
            continue;
        }
        let mut lines = vec![];
        let kw = if ty["kind"] == "enum" {
            for option in ty["values"].as_array().into_iter().flatten() {
                lines.push(format!(
                    "{}  {}{}",
                    description(option, "  "),
                    option["name"].as_str().unwrap_or_default(),
                    deprecated(option)
                ));
            }
            "enum"
        } else {
            for f in ty["fields"].as_array().into_iter().flatten() {
                lines.push(format!(
                    "{}  {}: {}{}{}",
                    description(f, "  "),
                    f["name"].as_str().unwrap_or_default(),
                    reference(&f["type"]),
                    deprecated(f),
                    directives(f, &BTreeMap::new())
                ));
            }
            if ty["kind"] == "interface" {
                "interface"
            } else {
                "type"
            }
        };
        let implements = if ty.get("implements").is_some() {
            format!(" implements {}", joined("implements", " & "))
        } else {
            String::new()
        };
        output.push(format!(
            "{}{kw} {n}{implements} {{\n{}\n}}",
            description(ty, ""),
            lines.join("\n")
        ));
    }
    if output.is_empty() {
        String::new()
    } else {
        output.join("\n\n") + "\n"
    }
}
