//! What the history of a run may show. Steps get the real values. Only the
//! copies for the store, an answer or a log go through here.
use crate::{Value, json};
use std::borrow::Cow;
use zeroize::Zeroizing;

const PREFIX: &str = "[redacted:";
const SECRET: &str = "[redacted:secret]";
/// What earlier versions wrote, also into the values that later steps read.
const FORMER: &str = "[REDACTED]";
/// This key marks a value that the history has only in part.
const UNAVAILABLE: &str = "@powerhousedao/reactor-workflow:unavailable";

/// Names of fields, without their separators and in lower case.
const SENSITIVE: [&str; 24] = [
    "auth",
    "authorization",
    "proxyauthorization",
    "wwwauthenticate",
    "authtoken",
    "xauthtoken",
    "apikey",
    "xapikey",
    "apisecret",
    "bearer",
    "cookie",
    "setcookie",
    "credential",
    "credentials",
    "password",
    "passwd",
    "passphrase",
    "pwd",
    "privatekey",
    "secret",
    "secrettext",
    "sessionid",
    "signature",
    "token",
];
const SENSITIVE_ENDS: [&str; 6] = [
    "apikey",
    "credentials",
    "password",
    "privatekey",
    "secret",
    "token",
];
/// The secret values that a run has used so far. They are removed wherever
/// they appear, the longest first, so that a shorter one cannot split it.
#[derive(Clone, Default)]
pub(crate) struct Known(Vec<(Zeroizing<String>, String)>);
impl Known {
    pub fn of(values: impl IntoIterator<Item = String>) -> Self {
        let mut known = Self::default();
        known.extend(values);
        known
    }
    /// True if one of them is new. As in TypeScript, a value with less than
    /// four characters is no credential, and would blank other text.
    pub fn extend(&mut self, values: impl IntoIterator<Item = String>) -> bool {
        let before = self.0.len();
        for value in values {
            if length(&value) >= 4 && !self.0.iter().any(|(known, _)| **known == value) {
                let encoded = encoded(&value);
                self.0.push((Zeroizing::new(value), encoded));
            }
        }
        self.0
            .sort_by_key(|(value, _)| std::cmp::Reverse(value.len()));
        self.0.len() > before
    }
    pub fn join(&mut self, other: &Self) -> bool {
        self.extend(other.values())
    }
    pub fn values(&self) -> impl Iterator<Item = String> {
        self.0.iter().map(|(value, _)| value.to_string())
    }
    fn replace<'a>(&self, text: &'a str) -> Cow<'a, str> {
        let mut text = Cow::Borrowed(text);
        for (value, encoded) in &self.0 {
            for form in [value.as_str(), encoded] {
                if text.contains(form) {
                    text = Cow::Owned(text.replace(form, SECRET));
                }
            }
        }
        text
    }
    pub fn text(&self, text: &str) -> String {
        self.replace(text).into_owned()
    }
    /// The same value without its secrets. The shape stays.
    pub fn value(&self, value: &Value) -> Value {
        match value {
            Value::String(text) => Value::String(self.text(text)),
            Value::Array(items) => items.iter().map(|item| self.value(item)).collect(),
            Value::Object(fields) => {
                if let Some(was) = fields.get(UNAVAILABLE).and(fields.get("was")) {
                    return self.value(was);
                }
                let copy = |(name, value): (&String, &Value)| {
                    (self.replace(name).into_owned(), self.value(value))
                };
                Value::Object(fields.iter().map(copy).collect())
            }
            value => value.clone(),
        }
    }
}
pub(crate) fn is_sensitive(name: &str) -> bool {
    let mut name = name.to_lowercase();
    name.retain(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    SENSITIVE.contains(&name.as_str())
        || name.contains("signature")
        || SENSITIVE_ENDS.iter().any(|end| name.ends_with(end))
}
/// As JavaScript counts it.
fn length(text: &str) -> usize {
    text.encode_utf16().count()
}
fn encoded(text: &str) -> String {
    let plain = |byte: &u8| byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(byte);
    let write = |byte: u8| match plain(&byte) {
        true => char::from(byte).to_string(),
        false => format!("%{byte:02X}"),
    };
    text.bytes().map(write).collect()
}

/// The history has this value only without its secrets.
pub(crate) fn is_marked(value: &Value) -> bool {
    has(value, PREFIX)
}
/// The same for a run that an earlier version stored.
pub(crate) fn was_marked(value: &Value) -> bool {
    has(value, PREFIX) || has(value, FORMER)
}
fn has(value: &Value, mark: &str) -> bool {
    match value {
        Value::String(text) => text.contains(mark),
        Value::Array(items) => items.iter().any(|item| has(item, mark)),
        Value::Object(fields) => fields
            .iter()
            .any(|(name, value)| name.contains(mark) || has(value, mark)),
        _ => false,
    }
}
/// Put an error in place of each text that the history has only in part. A
/// step that reads one of them fails, and the others stay usable.
pub(crate) fn withhold(value: Value, what: &str, marks: &[&str]) -> Value {
    fn walk(value: Value, what: &str, marks: &[&str], path: &str) -> Value {
        let below = |name: &str| match path {
            "" => name.to_owned(),
            path => format!("{path}.{name}"),
        };
        let marked = |text: &String| marks.iter().any(|mark| text.contains(mark));
        let missing = |was: Value| {
            let at = match path {
                "" => String::new(),
                path => format!(" at \"{path}\""),
            };
            json!({UNAVAILABLE:format!("{what}{at}"),"was":was})
        };
        match value {
            Value::String(text) if marked(&text) => missing(json!(text)),
            Value::Array(items) => {
                let items = items.into_iter().enumerate();
                items
                    .map(|(n, item)| walk(item, what, marks, &below(&n.to_string())))
                    .collect()
            }
            Value::Object(fields) if fields.contains_key(UNAVAILABLE) => Value::Object(fields),
            Value::Object(fields) => {
                if fields.keys().any(marked) {
                    return missing(Value::Object(fields));
                }
                let fields = fields.into_iter().map(|(name, value)| {
                    let value = walk(value, what, marks, &below(&name));
                    (name, value)
                });
                Value::Object(fields.collect())
            }
            value => value,
        }
    }
    walk(value, what, marks, "")
}
/// The marks in what this version stored, or an earlier one.
pub(crate) fn marks(former: bool) -> &'static [&'static str] {
    if former { &[PREFIX, FORMER] } else { &[PREFIX] }
}
/// Why this value itself is unavailable, and not only a part of it.
pub(crate) fn withheld(value: &Value) -> Option<&str> {
    value.get(UNAVAILABLE)?.as_str()
}
/// Why a part of this value is unavailable.
pub(crate) fn unavailable(value: &Value) -> Option<&str> {
    match value {
        Value::Array(items) => items.iter().find_map(unavailable),
        Value::Object(fields) => match fields.get(UNAVAILABLE) {
            Some(why) => why.as_str(),
            None => fields.values().find_map(unavailable),
        },
        _ => None,
    }
}
/// The parts of a credential that are secret, if nobody says which ones are.
pub(crate) fn parts_of(credential: &Value) -> Vec<String> {
    /// Settings, and no credentials.
    fn is_public(kind: &str, name: &str) -> bool {
        match name {
            "type" | "authType" => true,
            "username" => kind == "BASIC_AUTH",
            "client_id" | "scope" | "token_type" | "token_url" | "redirect_url" => kind == "OAUTH2",
            _ => false,
        }
    }
    fn is_address(text: &str) -> bool {
        text.split_once("://").is_some_and(|(scheme, _)| {
            let part = |c: char| c.is_ascii_alphanumeric() || "+.-".contains(c);
            scheme.starts_with(|c: char| c.is_ascii_alphabetic()) && scheme.chars().all(part)
        })
    }
    fn collect(value: &Value, sensitive: bool, found: &mut Vec<String>) {
        match value {
            // A shorter value is a word such as "eu", unless its name says
            // that it is a credential.
            // An address is a setting.
            Value::String(text) if sensitive || (length(text) >= 6 && !is_address(text)) => {
                found.push(text.clone());
            }
            Value::Array(items) => {
                for item in items {
                    collect(item, sensitive, found);
                }
            }
            Value::Object(fields) => {
                for (name, value) in fields {
                    collect(value, sensitive || is_sensitive(name), found);
                }
            }
            _ => {}
        }
    }
    let kind = credential["type"].as_str().unwrap_or_default();
    let mut found = vec![];
    for (name, value) in credential.as_object().into_iter().flatten() {
        if !is_public(kind, name) {
            collect(value, is_sensitive(name), &mut found);
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_secret_parts_of_a_credential_are_known() {
        let basic = json!({"type":"BASIC_AUTH","username":"service-account","password":"pass"});
        assert_eq!(parts_of(&basic), ["pass"]);
        let custom = json!({"type":"CUSTOM_AUTH","props":{"region":"eu","key":"abc123","base_url":"https://api.test/v1"}});
        assert_eq!(parts_of(&custom), ["abc123"]);
    }
    #[test]
    fn what_is_missing_is_named_and_stored_as_before() {
        let stored = json!({"a":[{"token":"[redacted:token]"}],"b":1});
        let value = withhold(stored.clone(), "The output is redacted", marks(false));
        assert_eq!(
            unavailable(&value),
            Some("The output is redacted at \"a.0.token\"")
        );
        assert_eq!(unavailable(&value["b"]), None);
        assert_eq!(Known::default().value(&value), stored);
    }
}
