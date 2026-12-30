use crate::{Allowance, Change, ModelError, Result, Value, catch_host, equals, json, types::runs};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use unicode_normalization::is_nfc;
use uuid::Uuid;

const NAMESPACE: Uuid = Uuid::from_u128(0xf80a5a40200a5996b2af2c0996a4135e);

pub(crate) const CATALOG: &[&str] = &[
    "Unknown",
    "DateTime",
    "Address",
    "AttachmentRef",
    "Amount_Tokens",
    "EthereumAddress",
    "EmailAddress",
    "Amount_Percentage",
    "Date",
    "URL",
    "Amount_Money",
    "OLabel",
    "Currency",
    "PHID",
    "OID",
    "Amount_Fiat",
    "Amount_Currency",
    "Amount_Crypto",
    "Amount",
    "Upload",
];

pub(crate) const RESERVED: &[&str] = &[
    "SET_NAME",
    "SET_PREFERRED_EDITOR",
    "UNDO",
    "REDO",
    "RETRACT",
    "CREATE_DOCUMENT",
    "DELETE_DOCUMENT",
    "UPGRADE_DOCUMENT",
    "ADD_RELATIONSHIP",
    "REMOVE_RELATIONSHIP",
    "UPDATE_RELATIONSHIP",
    "PURGE_DOCUMENT",
];

fn invalid(message: impl Into<String>) -> ModelError {
    ModelError::Invalid(message.into())
}

pub(crate) fn field<'a>(v: &'a Value, key: &str) -> Result<&'a str> {
    v.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("expected nonempty {key}")))
}

fn refused(path: &str) -> ModelError {
    invalid(format!("{path}: rejected by package scalar validator"))
}

/// The place of a value. Only an error needs it as a text.
enum Path<'a> {
    Root(&'a str),
    Field(&'a Path<'a>, &'a str),
    Item(&'a Path<'a>, usize),
}
impl std::fmt::Display for Path<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Root(name) => f.write_str(name),
            Self::Field(parent, key) => write!(f, "{parent}.{key}"),
            Self::Item(parent, place) => write!(f, "{parent}[{place}]"),
        }
    }
}

/// GraphQL has no form for an object with other keys.
fn literal_names(value: &Value) -> Result<()> {
    let printable = |key: &str| {
        !key.is_empty()
            && !key.as_bytes()[0].is_ascii_digit()
            && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    };
    match value {
        Value::Array(items) => items.iter().try_for_each(literal_names),
        Value::Object(fields) => fields.iter().try_for_each(|(key, value)| {
            if !printable(key) {
                return Err(invalid(format!("key {key:?} is not a GraphQL name")));
            }
            literal_names(value)
        }),
        _ => Ok(()),
    }
}
pub(crate) fn name(s: &str) -> Result<()> {
    if s.is_empty()
        || s.starts_with("__")
        || s.as_bytes()[0].is_ascii_digit()
        || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(invalid(format!("invalid GraphQL name {s:?}")));
    }
    Ok(())
}

fn list<'a>(value: &'a Value, key: &str) -> Result<&'a [Value]> {
    value[key]
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| invalid(format!("expected {key} array")))
}

pub(crate) fn date_time(s: &str) -> bool {
    s.len() >= 20
        && s.as_bytes()[10] == b'T'
        && s.as_bytes()[17] < b'6'
        && s.ends_with('Z')
        && chrono::DateTime::parse_from_rfc3339(s).is_ok()
}

/// The stable ID of a part of a definition. It has the same value in
/// TypeScript.
pub fn definition_id(document_type: &str, kind: &str, parts: &[&str]) -> Result<String> {
    if document_type.is_empty()
        || !is_nfc(document_type)
        || parts
            .iter()
            .any(|s| s.is_empty() || s.contains('/') || !is_nfc(s))
    {
        return Err(invalid("invalid definition identity segment"));
    }
    let mut tuple = vec![
        json!("powerhouse.document-model.identity"),
        json!(1),
        json!(document_type),
        json!(kind),
    ];
    tuple.extend(parts.iter().map(|s| json!(s)));
    let encoded = serde_json::to_vec(&tuple).map_err(|e| invalid(e.to_string()))?;
    Ok(Uuid::new_v5(&NAMESPACE, &encoded).to_string())
}

fn check_id(owner: &Value, id: &str, kind: &str, parts: &[&str]) -> Result<()> {
    let expected = definition_id(id, kind, parts)?;
    if owner["id"] != expected {
        return Err(invalid(format!(
            "{kind} {} has incorrect derived identity",
            parts.join("/")
        )));
    }
    Ok(())
}

fn check_examples(owner: &Value, id: &str, kind: &str, path: &[&str]) -> Result<()> {
    let mut keys = BTreeSet::new();
    let examples = list(owner, "examples")?;
    let mut stored = vec![];
    for example in examples {
        let key = field(example, "key")?;
        if !keys.insert(key) || !example["value"].is_string() {
            return Err(invalid(format!("invalid or duplicate example {key}")));
        }
        let mut parts = path.to_vec();
        parts.push(key);
        check_id(example, id, kind, &parts)?;
        stored.push(json!({"id":example["id"],"value":example["value"]}));
    }
    if kind == "state-example" && owner["materialized"]["examples"] != Value::Array(stored) {
        return Err(invalid("materialized state examples disagree"));
    }
    Ok(())
}

/// The values that only the package can check.
///
/// This also runs inside of a model in WebAssembly. A `HashMap` here would change
/// the order of each later one that the reducer makes, and so the state of a
/// model that depends on it.
#[derive(Default)]
struct Checks<'a> {
    values: Vec<(&'a str, &'a Value)>,
    /// Whether another member of a union can fit if the package refuses one.
    choice: bool,
    /// Only look whether a value fits, and leave out `values`.
    looks: bool,
    /// Which members of a union fit. The address of the value stands for it. A
    /// value inside of several unions would otherwise be checked again for each
    /// combination of their members.
    fits: BTreeMap<(usize, usize, u16), bool>,
    answers: Option<Answers<'a>>,
}
/// What the package said about single values.
#[derive(Default)]
struct Answers<'a> {
    known: BTreeMap<(&'a str, String), bool>,
    /// The values that count as accepted until the package tells it.
    open: Vec<(&'a str, &'a Value)>,
}
impl<'a> Answers<'a> {
    fn accepts(&mut self, scalar: &'a str, value: &'a Value) -> bool {
        *self
            .known
            .entry((scalar, value.to_string()))
            .or_insert_with(|| {
                self.open.push((scalar, value));
                true
            })
    }
}
/// What the schema says about a state.
pub(crate) enum Verdict {
    Accepted,
    /// The package refused one of its scalars.
    Refused,
    /// The same, but it can be a value of another member of a union.
    Undecided,
}
impl Verdict {
    pub fn accept(self, path: &str) -> Result<()> {
        match self {
            Self::Accepted => Ok(()),
            Self::Refused | Self::Undecided => Err(refused(path)),
        }
    }
}
pub(crate) type PackageValidator =
    dyn Fn(&[(&str, &Value)], &Allowance) -> Result<bool> + Send + Sync;

#[derive(Clone)]
pub(crate) struct Contract {
    pub id: String,
    pub version: u32,
    pub operations: BTreeMap<String, (usize, usize)>,
    types: BTreeMap<String, Value>,
    scalars: BTreeMap<String, String>,
    pub(crate) predicates: BTreeMap<String, crate::Scalar>,
    pub(crate) external: Option<Arc<PackageValidator>>,
    /// Whether this checks the initial state of a model.
    first_state: bool,
}

impl Contract {
    pub fn compile(definition: &Value, version: u32) -> Result<(usize, Self)> {
        let compatibility = &definition["compatibility"];
        if definition["kind"] != "powerhouse.document-model"
            || definition["formatVersion"] != 1
            || compatibility["identity"] != "derived-v1"
            || compatibility["serialization"] != "canonical-v1"
            || compatibility["scalarCoercion"] != "catalog-v1"
            || version == 0
        {
            return Err(invalid(
                "expected code-first Powerhouse format 1 with derived-v1, catalog-v1, canonical-v1 and a positive version",
            ));
        }
        let meta = &definition["model"];
        let id = field(meta, "documentType")?;
        if !is_nfc(id) {
            return Err(invalid("document type must be NFC"));
        }
        let graphql = field(meta, "graphQLName")?;
        name(graphql)?;
        field(meta, "name")?;
        field(&meta["author"], "name")?;
        if !meta["description"].is_string()
            || !meta["extension"].is_string()
            || !(meta["author"]["website"].is_null() || meta["author"]["website"].is_string())
        {
            return Err(invalid("invalid code-first model metadata"));
        }
        let mut selected = None;
        let mut previous = None;
        for (i, spec) in list(definition, "specifications")?.iter().enumerate() {
            let n = spec["version"]
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| *n > 0)
                .ok_or_else(|| invalid("invalid specification version"))?;
            if previous.is_some_and(|prev: u32| prev.checked_add(1) != Some(n)) {
                return Err(invalid("specifications must be consecutive and ordered"));
            }
            previous = Some(n);
            if n == version {
                selected = Some(i);
            }
        }
        let index =
            selected.ok_or_else(|| invalid(format!("missing {id} specification v{version}")))?;
        let spec = &definition["specifications"][index];
        if !spec["graphQLCompatibility"].is_null() {
            return Err(invalid("expected canonical code-first schema output"));
        }
        for change in list(spec, "changeLog")? {
            if change.as_str().is_none_or(str::is_empty) {
                return Err(invalid("expected a nonempty change log entry"));
            }
        }
        let mut types = BTreeMap::new();
        for ty in list(spec, "types")? {
            let n = field(ty, "name")?;
            name(n)?;
            if types.insert(n.into(), ty.clone()).is_some() {
                return Err(invalid(format!("duplicate type {n}")));
            }
        }
        let mut scalars = BTreeMap::new();
        let mut declared_scalars = BTreeSet::new();
        for scalar in list(spec, "scalars")? {
            let n = field(scalar, "name")?;
            name(n)?;
            if !declared_scalars.insert(n)
                || types.contains_key(n)
                || matches!(n, "Boolean" | "String" | "ID" | "Float" | "Int")
            {
                return Err(invalid(format!("duplicate scalar declaration {n}")));
            }
            let implementation = field(scalar, "implementation")?;
            if scalar["coercionProfile"] != "catalog-v1" {
                return Err(invalid("unsupported coercion profile"));
            }
            if implementation == format!("package#{n}") {
                let custom = &scalar["definition"];
                if CATALOG.contains(&n)
                    || custom["kind"] != "powerhouse.scalar"
                    || custom["formatVersion"] != 1
                    || custom["name"] != n
                    || custom["coercionProfile"] != "catalog-v1"
                    || !matches!(
                        field(custom, "representation")?,
                        "string" | "number" | "boolean" | "json-object" | "json" | "opaque"
                    )
                {
                    return Err(invalid(format!("invalid package scalar {n}")));
                }
                scalars.insert(
                    n.to_owned(),
                    field(&scalar["definition"], "representation")?.to_owned(),
                );
            } else if !CATALOG.contains(&n) || implementation != format!("powerhouse.catalog#{n}") {
                return Err(invalid(format!("missing scalar implementation for {n}")));
            }
        }
        let mut contract = Self {
            id: id.to_owned(),
            version,
            operations: BTreeMap::new(),
            types,
            scalars,
            predicates: BTreeMap::new(),
            external: None,
            first_state: false,
        };
        for ty in contract.types.values() {
            match field(ty, "kind")? {
                "enum" => {
                    let mut seen = BTreeSet::new();
                    for item in list(ty, "values")? {
                        let n = field(item, "name")?;
                        name(n)?;
                        if matches!(n, "true" | "false" | "null") || !seen.insert(n) {
                            return Err(invalid(format!("duplicate enum value {n}")));
                        }
                    }
                    if seen.is_empty() {
                        return Err(invalid("empty enum"));
                    }
                }
                "input" | "object" | "interface" => contract.check_record(ty)?,
                "union" => {
                    let members = list(ty, "members")?;
                    let mut seen = BTreeSet::new();
                    if members.is_empty() {
                        return Err(invalid("empty union"));
                    }
                    for member in members {
                        let n = member
                            .as_str()
                            .ok_or_else(|| invalid("invalid union member"))?;
                        if !seen.insert(n)
                            || !contract.types.get(n).is_some_and(|d| d["kind"] == "object")
                        {
                            return Err(invalid(format!("unresolved union member {n}")));
                        }
                    }
                }
                kind => return Err(invalid(format!("unknown type {kind}"))),
            }
        }
        for scope in ["global", "local"] {
            let s = &spec["state"][scope];
            check_examples(s, id, "state-example", &[scope])?;
            let reference = &s["root"];
            if !(scope == "local" && reference.is_null()) {
                if reference["kind"] != "named" || reference["required"] != true {
                    return Err(invalid(format!("invalid {scope} state root")));
                }
                contract.check_type(reference)?;
                let expected = if scope == "global" {
                    format!("{graphql}State")
                } else {
                    format!("{graphql}LocalState")
                };
                if reference["name"] != expected
                    || !contract
                        .types
                        .get(&expected)
                        .is_some_and(|v| v["kind"] == "object")
                {
                    return Err(invalid(format!("expected {scope} root {expected}")));
                }
            } else if s["initialValue"] != json!({}) {
                return Err(invalid("null local schema requires empty initial value"));
            }
            let materialized = field(&s["materialized"], "initialValue")?;
            let initial: Value = serde_json::from_str(materialized)
                .map_err(|e| invalid(format!("invalid {scope} initial value: {e}")))?;
            if initial != s["initialValue"] {
                return Err(invalid(format!(
                    "{scope} defaults disagree with materialized state"
                )));
            }
        }
        let mut module_names = BTreeSet::new();
        let mut creator_keys = BTreeSet::new();
        for (i, module) in list(spec, "modules")?.iter().enumerate() {
            let m = field(module, "key")?;
            if !module_names.insert(m) {
                return Err(invalid(format!("duplicate module {m}")));
            }
            check_id(module, id, "module", &[m])?;
            for (j, op) in list(module, "operations")?.iter().enumerate() {
                let key = field(op, "key")?;
                check_id(op, id, "operation", &[m, key])?;
                check_examples(op, id, "operation-example", &[m, key])?;
                let kind = field(op, "actionType")?;
                let creator = field(op, "creatorKey")?;
                name(kind)?;
                name(creator)?;
                if RESERVED.contains(&kind)
                    || !creator_keys.insert(creator)
                    || contract
                        .operations
                        .insert(kind.to_owned(), (i, j))
                        .is_some()
                {
                    return Err(invalid(format!("duplicate or reserved action {kind}")));
                }
                if !matches!(field(op, "scope")?, "global" | "local") {
                    return Err(invalid(format!("unsupported scope for {kind}")));
                }
                if op["input"]["kind"] != "input" {
                    return Err(invalid(format!("missing input descriptor for {kind}")));
                }
                contract.check_record(&op["input"])?;
                let mut codes = BTreeSet::new();
                let mut names = BTreeSet::new();
                for error in list(op, "errors")? {
                    let key_name = field(error, "key")?;
                    check_id(error, id, "error", &[m, key, key_name])?;
                    let code = field(error, "code")?;
                    if !code.as_bytes()[0].is_ascii_uppercase()
                        || code.ends_with('_')
                        || code.contains("__")
                        || !code
                            .bytes()
                            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_')
                    {
                        return Err(invalid(format!("invalid operation error code {code}")));
                    }
                    if !codes.insert(code) || !names.insert(key_name) {
                        return Err(invalid(format!("duplicate error for {kind}")));
                    }
                }
            }
        }
        Ok((index, contract))
    }

    fn subtype(&self, actual: &Value, expected: &Value) -> bool {
        if expected["required"] == true && actual["required"] != true {
            return false;
        }
        if actual["kind"] != expected["kind"] {
            return false;
        }
        if expected["kind"] == "list" {
            return self.subtype(&actual["item"], &expected["item"]);
        }
        if actual["name"] == expected["name"] {
            return true;
        }
        if expected["kind"] != "named" {
            return false;
        }
        let Some(implementation) = actual["name"]
            .as_str()
            .and_then(|name| self.types.get(name))
        else {
            return false;
        };
        let Some(parent) = expected["name"]
            .as_str()
            .and_then(|name| self.types.get(name))
        else {
            return false;
        };
        implementation["implements"]
            .as_array()
            .is_some_and(|list| list.contains(&expected["name"]))
            || parent["members"]
                .as_array()
                .is_some_and(|list| list.contains(&actual["name"]))
    }

    fn check_interfaces(&self, ty: &Value) -> Result<()> {
        if ty.get("implements").is_none() {
            return Ok(());
        }
        let interfaces = list(ty, "implements")?;
        let mut seen = BTreeSet::new();
        for item in interfaces {
            let name = item
                .as_str()
                .ok_or_else(|| invalid("invalid interface reference"))?;
            let interface = self
                .types
                .get(name)
                .filter(|i| i["kind"] == "interface" && ty["name"] != name && seen.insert(name))
                .ok_or_else(|| invalid(format!("invalid interface {name}")))?;
            if interface["implements"]
                .as_array()
                .is_some_and(|required| !required.iter().all(|parent| interfaces.contains(parent)))
            {
                return Err(invalid(format!("missing inherited interface for {name}")));
            }
            for expected in list(interface, "fields")? {
                let field_name = field(expected, "name")?;
                if !list(ty, "fields")?.iter().any(|actual| {
                    actual["name"] == field_name && self.subtype(&actual["type"], &expected["type"])
                }) {
                    return Err(invalid(format!(
                        "{} does not implement {name}.{field_name}",
                        ty["name"]
                    )));
                }
            }
        }
        Ok(())
    }

    fn check_record(&self, ty: &Value) -> Result<()> {
        let mut keys = BTreeSet::new();
        let mut names = BTreeSet::new();
        let fields = list(ty, "fields")?;
        if (ty["kind"] == "object" || ty["kind"] == "interface") && fields.is_empty() {
            return Err(invalid(format!(
                "{} object needs at least one field",
                ty["name"]
            )));
        }
        for f in fields {
            let key = field(f, "key")?;
            name(field(f, "name")?)?;
            if !keys.insert(key) || !names.insert(field(f, "name")?) {
                return Err(invalid(format!("duplicate field {key}")));
            }
            if ty["kind"] == "input"
                && f["type"]["required"] == true
                && !f["deprecated"].is_null()
                && f.get("defaultValue").is_none()
            {
                return Err(invalid(format!(
                    "cannot deprecate required input field {key} without a default"
                )));
            }
            self.check_type(&f["type"])?;
            let mut leaf = &f["type"];
            while leaf["kind"] == "list" {
                leaf = &leaf["item"];
            }
            if leaf["kind"] == "named" {
                let named = field(leaf, "name")?;
                let kind = field(&self.types[named], "kind")?;
                if kind != "enum" && ((ty["kind"] == "input") != (kind == "input")) {
                    return Err(invalid(format!("invalid {named} reference at {key}")));
                }
            }
        }
        self.check_interfaces(ty)
    }
    fn check_type(&self, ty: &Value) -> Result<()> {
        if !ty["required"].is_boolean() {
            return Err(invalid("missing field required flag"));
        }
        match field(ty, "kind")? {
            "list" => self.check_type(&ty["item"]),
            "named" if self.types.contains_key(field(ty, "name")?) => Ok(()),
            "scalar" => {
                let n = field(ty, "name")?;
                if matches!(n, "Boolean" | "String" | "ID" | "Float" | "Int")
                    || CATALOG.contains(&n)
                    || self.scalars.contains_key(n)
                {
                    Ok(())
                } else {
                    Err(invalid(format!("unknown scalar {n}")))
                }
            }
            _ => Err(invalid(format!("unresolved type {ty}"))),
        }
    }
    /// The rules for the `equals` of a field in a model of this crate.
    fn check_equals(&self, item: &Value) -> Result<()> {
        let Some(pattern) = equals::pattern(item) else {
            return Ok(());
        };
        let key = field(item, "key")?;
        let scalar = item["type"]["name"].as_str().unwrap_or_default();
        let text = match scalar {
            "String" | "ID" | "PHID" | "OID" | "OLabel" | "Currency" | "Date" | "DateTime"
            | "EthereumAddress" | "EmailAddress" | "URL" => true,
            name => self.scalars.get(name).is_some_and(|kind| kind == "string"),
        };
        if item["type"]["kind"] != "scalar" || !text {
            return Err(invalid(format!(
                "invalid equals for {key}: only a field with one text can have it, and not a list, a number or a record"
            )));
        }
        if equals::only_text(pattern).is_none() {
            return Err(invalid(format!(
                "invalid equals for {key}: {pattern:?} is not one plain text. Write a \\ before each character that has a meaning in a regular expression, such as r\"1\\.0\""
            )));
        }
        Ok(())
    }
    /// The rules of TypeScript for the options of the fields. Imported
    /// declarations are checked by their own compiler.
    pub(crate) fn validate_authored_fields(&self, spec: &Value) -> Result<()> {
        let records = self.types.values().filter(|ty| ty["fields"].is_array());
        let inputs = self.operations.values();
        let inputs = inputs.map(|(m, o)| &spec["modules"][*m]["operations"][*o]["input"]);
        for record in records.chain(inputs) {
            for item in list(record, "fields")? {
                self.check_equals(item)?;
            }
        }
        let strict = Self {
            first_state: true,
            ..self.clone()
        };
        for scope in ["global", "local"] {
            let state = &spec["state"][scope]["initialValue"];
            strict.validate_scope(spec, scope, state)?;
        }
        self.check_defaults(spec)
    }
    fn check_defaults(&self, spec: &Value) -> Result<()> {
        let nested = self.types.values().filter(|ty| ty["kind"] == "input");
        let roots = self
            .operations
            .values()
            .map(|(m, o)| &spec["modules"][*m]["operations"][*o]["input"]);
        for record in nested.chain(roots) {
            for item in list(record, "fields")? {
                let Some(value) = item.get("defaultValue") else {
                    continue;
                };
                let key = field(item, "key")?;
                self.check_field_default(item, value)
                    .map_err(|error| match error {
                        ModelError::Invalid(why) => {
                            invalid(format!("invalid defaultValue for {key}: {why}"))
                        }
                        error => error,
                    })?;
                if self.builds_itself(record, item) {
                    return Err(invalid(format!(
                        "invalid defaultValue for {key}: it builds input {} from itself",
                        record["name"]
                    )));
                }
            }
        }
        Ok(())
    }
    fn check_field_default(&self, item: &Value, value: &Value) -> Result<()> {
        self.check_default(&item["type"], value)?;
        match equals::refused(item, value) {
            Some(pattern) => Err(invalid(format!("{value} must match pattern /^{pattern}$/"))),
            None => Ok(()),
        }
    }
    fn check_default(&self, ty: &Value, value: &Value) -> Result<()> {
        if value.is_null() {
            if ty["required"] == true {
                return Err(invalid("null is not accepted by a required field"));
            }
            return Ok(());
        }
        if ty["kind"] == "list" {
            // GraphQL turns a single value into a list.
            let one = std::slice::from_ref(value);
            let mut items = value.as_array().map_or(one, Vec::as_slice).iter();
            return items.try_for_each(|item| self.check_default(&ty["item"], item));
        }
        let target = field(ty, "name")?;
        let input = self.types.get(target).filter(|t| t["kind"] == "input");
        let Some(input) = input else {
            let number = value.as_i64().and_then(|n| i32::try_from(n).ok());
            if target == "Int" && number.is_none() {
                return Err(invalid(format!("{value} is not a signed 32-bit integer")));
            }
            literal_names(value)?;
            // GraphQL turns the integer into a text.
            let text = (target == "ID" && value.is_i64()).then(|| Value::from(value.to_string()));
            let mut checks = Checks::default();
            let value = text.as_ref().unwrap_or(value);
            self.validate_value(ty, value, &Path::Root("value"), 0, &mut checks)?;
            return self
                .ask_package(&checks, &Allowance::default())?
                .accept("value");
        };
        let Some(object) = value.as_object() else {
            return Err(invalid(format!("{value} is not an object for {target}")));
        };
        let fields = list(input, "fields")?;
        for (key, value) in object {
            let placeholder = fields.is_empty() && key == "_empty";
            if placeholder && (value.is_null() || value.is_boolean()) {
                continue;
            }
            if !fields.iter().any(|f| f["key"] == *key) {
                return Err(invalid(format!("{key} is not declared on {target}")));
            }
        }
        for f in fields {
            let key = field(f, "key")?;
            match object.get(key) {
                Some(value) => self.check_field_default(f, value)?,
                None if f["type"]["required"] == true && f.get("defaultValue").is_none() => {
                    return Err(invalid(format!("{target} needs the field {key}")));
                }
                None => {}
            }
        }
        Ok(())
    }
    /// The input types that a default holds an object of.
    fn default_objects<'a>(&'a self, ty: &Value, value: &Value, found: &mut Vec<&'a Value>) {
        if ty["kind"] == "list" {
            let one = std::slice::from_ref(value);
            for item in value.as_array().map_or(one, Vec::as_slice) {
                self.default_objects(&ty["item"], item, found);
            }
            return;
        }
        let input = ty["name"].as_str().and_then(|name| self.types.get(name));
        let (Some(input), Some(object)) = (input, value.as_object()) else {
            return;
        };
        if input["kind"] == "input" {
            found.push(input);
            for f in input["fields"].as_array().into_iter().flatten() {
                if let Some(value) = f["key"].as_str().and_then(|key| object.get(key)) {
                    self.default_objects(&f["type"], value, found);
                }
            }
        }
    }
    /// GraphQL servers never finish the schema of such a type.
    fn builds_itself(&self, owner: &Value, field: &Value) -> bool {
        let mut seen = BTreeSet::new();
        let mut pending = vec![];
        self.default_objects(&field["type"], &field["defaultValue"], &mut pending);
        while let Some(input) = pending.pop() {
            if input["name"] == owner["name"] {
                return true;
            }
            if seen.insert(input["name"].as_str()) {
                for f in input["fields"].as_array().into_iter().flatten() {
                    self.default_objects(&f["type"], &f["defaultValue"], &mut pending);
                }
            }
        }
        false
    }

    pub fn validate_scope(&self, spec: &Value, scope: &str, state: &Value) -> Result<()> {
        self.judge_scope(spec, scope, state, &Allowance::default())?
            .accept(scope)
    }
    /// As `validate_scope`, for a caller that decides about unions itself.
    pub fn judge_scope(
        &self,
        spec: &Value,
        scope: &str,
        state: &Value,
        allowance: &Allowance,
    ) -> Result<Verdict> {
        if !matches!(scope, "global" | "local") || !state.is_object() {
            return Err(invalid(format!("expected {scope} object state")));
        }
        let root = &spec["state"][scope]["root"];
        if root.is_null() {
            return Ok(Verdict::Accepted);
        }
        let mut checks = Checks::default();
        self.validate_value(root, state, &Path::Root(scope), 0, &mut checks)?;
        self.ask_package(&checks, allowance)
    }
    /// Decide about an undecided state with the scalars of the package alone. That
    /// needs a call for each different value that the package refuses, or that
    /// comes together with one.
    ///
    /// The calls of a round do not depend on each other, so that a package on
    /// another computer can answer them together. All of them share `allowance`.
    pub fn choose_members(
        &self,
        spec: &Value,
        scope: &str,
        state: &Value,
        allowance: &Allowance,
    ) -> Result<()> {
        let root = &spec["state"][scope]["root"];
        let mut answers = Answers::default();
        // The package has refused all values of the first round together.
        let mut asked = false;
        loop {
            let mut checks = Checks {
                looks: true,
                answers: Some(answers),
                ..Checks::default()
            };
            let fits = self.validate_value(root, state, &Path::Root(scope), 0, &mut checks);
            answers = checks.answers.unwrap_or_default();
            if let Err(error) = fits {
                return Err(match error {
                    ModelError::Invalid(_) => refused(scope),
                    error => error,
                });
            }
            let open = std::mem::take(&mut answers.open);
            if open.is_empty() || asked && self.package_accepts(&open, allowance)? {
                return Ok(());
            }
            for one in &open {
                // One alone is the one that the package refused.
                if open.len() == 1 || !self.package_accepts(std::slice::from_ref(one), allowance)? {
                    answers.known.insert((one.0, one.1.to_string()), false);
                }
            }
            asked = true;
        }
    }
    /// Check only the parts of a state that this change made.
    pub fn validate_change(&self, ty: &Value, change: &Change, value: &Value) -> Result<()> {
        let whole = |ty, value| {
            self.validate_value(ty, value, &Path::Root("change"), 0, &mut Checks::default())
        };
        match change {
            Change::Fields(changes, gone) if gone.is_empty() && ty["kind"] != "scalar" => {
                let owner = &self.types[field(ty, "name")?];
                let fields = owner["fields"]
                    .as_array()
                    .filter(|_| owner["kind"] != "union");
                for (key, change) in changes {
                    let own = fields.and_then(|fields| fields.iter().find(|f| f["key"] == *key));
                    let Some(own) = own else {
                        return whole(ty, value);
                    };
                    self.validate_change(&own["type"], change, &value[key])?;
                }
                Ok(())
            }
            Change::Each(changes) if ty["kind"] == "list" => changes
                .iter()
                .try_for_each(|(n, change)| self.validate_change(&ty["item"], change, &value[*n])),
            Change::List(start, _, added) if ty["kind"] == "list" => {
                (*start..start + added.len()).try_for_each(|n| whole(&ty["item"], &value[n]))
            }
            _ => whole(ty, value),
        }
    }
    fn ask_package(&self, checks: &Checks, allowance: &Allowance) -> Result<Verdict> {
        Ok(match self.package_accepts(&checks.values, allowance)? {
            true => Verdict::Accepted,
            false if checks.choice => Verdict::Undecided,
            false => Verdict::Refused,
        })
    }
    fn package_accepts(&self, values: &[(&str, &Value)], allowance: &Allowance) -> Result<bool> {
        match &self.external {
            Some(validate) if !values.is_empty() => catch_host(|| validate(values, allowance)),
            _ => Ok(true),
        }
    }
    pub fn validate_input(&self, input: &Value, value: &Value) -> Result<()> {
        if input.is_null() {
            if value.is_null() || value.as_object().is_some_and(|o| o.is_empty()) {
                return Ok(());
            }
            return Err(invalid("operation takes no input"));
        }
        let mut checks = Checks::default();
        let result = self.validate_record(input, value, &Path::Root("input"), 0, &mut checks);
        if matches!(result, Err(ModelError::Invalid(_)))
            && let Some(message) = crate::input_issues::message(&self.types, input, value)
        {
            return Err(invalid(message));
        }
        result?;
        self.ask_package(&checks, &Allowance::default())?
            .accept("input")
    }
    fn validate_record<'a>(
        &'a self,
        ty: &'a Value,
        value: &'a Value,
        path: &Path,
        depth: u16,
        checks: &mut Checks<'a>,
    ) -> Result<()> {
        let obj = value
            .as_object()
            .ok_or_else(|| invalid(format!("{path}: expected object")))?;
        let fields = list(ty, "fields")?;
        if ty["kind"] == "input"
            && fields.is_empty()
            && obj
                .get("_empty")
                .is_some_and(|v| !v.is_null() && !v.is_boolean())
        {
            return Err(invalid(format!("{path}._empty: expected Boolean")));
        }
        if ty["unknownKeys"] == "reject" {
            for key in obj.keys() {
                if !fields.iter().any(|f| f["key"] == *key) {
                    return Err(invalid(format!("{path}.{key}: unexpected key")));
                }
            }
        }
        if ty["kind"] == "object" && obj.get("__typename").is_some_and(|v| v != &ty["name"]) {
            return Err(invalid(format!("{path}: incorrect __typename")));
        }
        for f in fields {
            let key = field(f, "key")?;
            let default = f.get("defaultValue");
            let default = default.filter(|v| runs(f["type"]["kind"] == "list", v));
            let given = obj.get(key).or(default);
            // Any value will do, but there has to be one.
            let unknown = matches!(f["type"]["name"].as_str(), Some("Unknown" | "Upload"));
            if given.is_none() && unknown && ty["kind"] == "input" && f["type"]["required"] == true
            {
                return Err(invalid(format!("{path}.{key}: expected a value")));
            }
            let data = given.unwrap_or(&Value::Null);
            let path = Path::Field(path, key);
            self.validate_value(&f["type"], data, &path, depth + 1, checks)?;
            // As in TypeScript, a reducer can write another text into a state.
            if (ty["kind"] == "input" || self.first_state)
                && let Some(pattern) = equals::refused(f, data)
            {
                return Err(invalid(format!("{path}: must match pattern /^{pattern}$/")));
            }
        }
        Ok(())
    }
    fn validate_value<'a>(
        &'a self,
        ty: &'a Value,
        v: &'a Value,
        path: &Path,
        depth: u16,
        checks: &mut Checks<'a>,
    ) -> Result<()> {
        if depth > 96 {
            return Err(invalid(format!("{path}: maximum nesting exceeded")));
        }
        if v.is_null() && ty["required"] != true {
            return Ok(());
        }
        if ty["kind"] == "list" {
            let list = v
                .as_array()
                .ok_or_else(|| invalid(format!("{path}: expected list")))?;
            for (i, entry) in list.iter().enumerate() {
                let path = Path::Item(path, i);
                self.validate_value(&ty["item"], entry, &path, depth + 1, checks)?;
            }
            return Ok(());
        }
        let n = field(ty, "name")?;
        let valid = if ty["kind"] == "scalar" {
            let own = self.external.is_some() && self.scalars.contains_key(n);
            if own && !checks.looks {
                checks.values.push((n, v));
            }
            let mut answers = checks.answers.as_mut().filter(|_| own);
            self.valid_scalar(n, v)? && answers.as_mut().is_none_or(|all| all.accepts(n, v))
        } else {
            let descriptor = &self.types[n];
            match field(descriptor, "kind")? {
                "enum" => list(descriptor, "values")?.iter().any(|m| &m["name"] == v),
                "union" => {
                    for member in list(descriptor, "members")? {
                        let member = member
                            .as_str()
                            .and_then(|name| self.types.get(name))
                            .ok_or_else(|| invalid(format!("missing union member {member}")))?;
                        if !self.fits(member, v, path, depth + 1, checks)? {
                            continue;
                        }
                        // Once more for `values`, which only a package needs.
                        if !checks.looks && self.external.is_some() {
                            let start = checks.values.len();
                            self.validate_record(member, v, path, depth + 1, checks)?;
                            checks.choice |= checks.values.len() > start;
                        }
                        return Ok(());
                    }
                    false
                }
                _ => return self.validate_record(descriptor, v, path, depth, checks),
            }
        };
        if valid {
            Ok(())
        } else {
            Err(invalid(format!("{path}: expected {n}")))
        }
    }

    /// Whether a value can be this member of a union.
    fn fits<'a>(
        &'a self,
        member: &'a Value,
        v: &'a Value,
        path: &Path,
        depth: u16,
        checks: &mut Checks<'a>,
    ) -> Result<bool> {
        let address = |value: &Value| std::ptr::from_ref(value).addr();
        let key = (address(v), address(member), depth);
        if let Some(fits) = checks.fits.get(&key) {
            return Ok(*fits);
        }
        let outer = std::mem::replace(&mut checks.looks, true);
        let result = self.validate_record(member, v, path, depth, checks);
        checks.looks = outer;
        let fits = match result {
            Ok(()) => true,
            Err(ModelError::Invalid(_)) => false,
            Err(error) => return Err(error),
        };
        checks.fits.insert(key, fits);
        Ok(fits)
    }

    pub(crate) fn accepts_scalar(&self, n: &str, v: &Value) -> Result<bool> {
        if !self.valid_scalar(n, v)? {
            return Ok(false);
        }
        if let Some(validate) = &self.external
            && self.scalars.contains_key(n)
        {
            return catch_host(|| validate(&[(n, v)], &Allowance::default()));
        }
        Ok(true)
    }

    fn valid_scalar(&self, n: &str, v: &Value) -> Result<bool> {
        if !self.matches_scalar(n, v) {
            return Ok(false);
        }
        match self.predicates.get(n) {
            None => Ok(true),
            Some(scalar) => crate::catch_host(|| Ok((scalar.validate)(v))),
        }
    }

    fn matches_scalar(&self, n: &str, v: &Value) -> bool {
        let eth = |s: &str| {
            s.strip_prefix("0x")
                .is_some_and(|h| h.len() == 40 && h.bytes().all(|b| b.is_ascii_hexdigit()))
        };
        let s = v.as_str().unwrap_or("");
        match n {
            "String" | "ID" | "PHID" | "OID" | "OLabel" | "Currency" => v.is_string(),
            "Int" | "Float" | "Amount_Tokens" | "Amount_Percentage" | "Amount_Money" => {
                v.is_number()
            }
            "Boolean" => v.is_boolean(),
            "AttachmentRef" => s
                .strip_prefix("attachment://v")
                .and_then(|s| s.split_once(':'))
                .is_some_and(|(version, key)| {
                    !version.is_empty()
                        && version.bytes().all(|b| b.is_ascii_digit())
                        && !key.is_empty()
                        && !key.contains(['\n', '\r', '\u{2028}', '\u{2029}'])
                }),
            "EthereumAddress" => eth(s),
            "Address" => s.split_once(':').is_some_and(|(chain, key)| {
                !chain.is_empty() && chain.bytes().all(|b| b.is_ascii_alphanumeric()) && eth(key)
            }),
            "Amount" => v.get("unit").is_none_or(Value::is_string) && v["value"].is_number(),
            "Amount_Fiat" => v["unit"].is_string() && v["value"].is_number(),
            "Amount_Crypto" | "Amount_Currency" => v["unit"].is_string() && v["value"].is_string(),
            "Unknown" | "Upload" => true,
            "Date" | "DateTime" => date_time(s),
            "EmailAddress" => s.split_once('@').is_some_and(|(local, domain)| {
                !local.is_empty()
                    && !local.ends_with('\'')
                    && local.split('.').all(|segment| {
                        !segment.is_empty()
                            && segment
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b"_+-'".contains(&b))
                    })
                    && domain.rsplit_once('.').is_some_and(|(labels, tld)| {
                        tld.len() >= 2
                            && tld.bytes().all(|b| b.is_ascii_alphabetic())
                            && labels.split('.').all(|label| {
                                !label.is_empty()
                                    && !label.starts_with('-')
                                    && label
                                        .bytes()
                                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                            })
                    })
            }),
            "URL" => url::Url::parse(s).is_ok(),
            _ => match self.scalars.get(n).map(String::as_str) {
                Some("json-object") => v.is_object(),
                Some("string") => v.is_string(),
                Some("number") => v.is_number(),
                Some("boolean") => v.is_boolean(),
                Some("json" | "opaque") => !v.is_null(),
                _ => false,
            },
        }
    }
}
