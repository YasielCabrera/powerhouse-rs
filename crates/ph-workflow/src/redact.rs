//! What the history of a run may show, with the rules of TypeScript. Steps get
//! the real values. Only the copies for the store, an answer or a log go
//! through here. The cases in `tests/fixtures/redaction.json` come from the
//! tests of TypeScript.
use crate::{Value, json, subflows::percent};
use serde_json::Map;
use std::borrow::Cow;
use zeroize::Zeroizing;

const PREFIX: &str = "[redacted:";
const SECRET: &str = "[redacted:secret]";
/// What earlier versions wrote, also into the values that later steps read.
const FORMER: &str = "[REDACTED]";
/// This key marks a value that the history has only in part.
pub(crate) const UNAVAILABLE: &str = "@powerhousedao/reactor-workflow:unavailable";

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
/// Names that count inside a text. A looser rule would remove too much of a
/// message. With `true`, the `-` can also be `_` or missing.
const IN_TEXT: [(&str, bool); 12] = [
    ("proxy-authorization", false),
    ("authorization", false),
    ("x-api-key", false),
    ("api-key", true),
    ("access-token", true),
    ("refresh-token", true),
    ("client-secret", true),
    ("set-cookie", false),
    ("cookie", false),
    ("password", false),
    ("secret", false),
    ("token", false),
];
const SCHEMES: [&str; 3] = ["Bearer", "Basic", "Token"];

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
        let text = self.replace(text);
        let text = in_address(&text);
        let text = in_query(&text);
        let text = after_scheme(&text);
        after_name(&text)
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
                    let value = if is_sensitive(name) {
                        hidden(name, value)
                    } else if is_scope_revision(fields, name, value) {
                        value.clone()
                    } else {
                        self.value(value)
                    };
                    (self.replace(name).into_owned(), value)
                };
                Value::Object(fields.iter().map(copy).collect())
            }
            value => value.clone(),
        }
    }
}
fn marker(name: &str) -> String {
    format!("{PREFIX}{}]", name.to_lowercase())
}
/// A webhook puts `[redacted]` in place of a credential before a run starts,
/// so that is what the steps read, too.
fn hidden(name: &str, value: &Value) -> Value {
    if value == "[redacted]" {
        return value.clone();
    }
    json!(marker(name))
}
pub(crate) fn is_sensitive(name: &str) -> bool {
    let mut name = name.to_lowercase();
    name.retain(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
    SENSITIVE.contains(&name.as_str())
        || name.contains("signature")
        || SENSITIVE_ENDS.iter().any(|end| name.ends_with(end))
}
/// The number of operations in each scope of a document. `auth` is a scope.
fn is_scope_revision(parent: &Map<String, Value>, name: &str, value: &Value) -> bool {
    name == "revision"
        && parent.get("documentType").is_some_and(Value::is_string)
        && value
            .as_object()
            .is_some_and(|counts| counts.values().all(Value::is_number))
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

fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}
fn is_space(c: char) -> bool {
    c.is_whitespace() && c != '\u{85}' || c == '\u{feff}'
}
/// The length of the text from `at` on whose characters pass.
fn run(text: &str, at: usize, mut passes: impl FnMut(char) -> bool) -> usize {
    let rest = &text[at..];
    rest.find(|c| !passes(c)).unwrap_or(rest.len())
}
/// The password in `https://user:password@host`.
fn in_address(text: &str) -> Cow<'_, str> {
    let mut out = String::new();
    let mut done = 0;
    let mut from = 0;
    while let Some(found) = text[from..].find("://") {
        let start = from + found;
        let user = start + 3;
        let scheme = text[from..start]
            .chars()
            .rev()
            .take_while(|c| c.is_ascii_alphanumeric() || "+.-".contains(*c))
            .any(|c| c.is_ascii_alphabetic());
        from = user;
        let end = user + run(text, user, |c| !is_space(c) && !"/:@".contains(c));
        if !scheme || end == user || !text[end..].starts_with(':') {
            continue;
        }
        let password = end + 1;
        let end = password + run(text, password, |c| !is_space(c) && !"/@".contains(c));
        if end > password && text[end..].starts_with('@') {
            out.push_str(&text[done..password]);
            out.push_str(&marker("password"));
            done = end;
            from = end;
        }
    }
    rest_of(text, out, done)
}
/// The value of `?token=value`.
fn in_query(text: &str) -> Cow<'_, str> {
    let mut out = String::new();
    let mut done = 0;
    let mut from = 0;
    while let Some(found) = text[from..].find(['?', '&']) {
        let name = from + found + 1;
        from = name;
        let end = name
            + run(text, name, |c| {
                c.is_ascii_alphanumeric() || "_.%[]-".contains(c)
            });
        if end == name || !text[end..].starts_with('=') {
            continue;
        }
        let value = end + 1;
        let stop = value + run(text, value, |c| !is_space(c) && !"&\"'<>".contains(c));
        if stop == value {
            continue;
        }
        if is_sensitive(&percent(&text[name..end])) {
            out.push_str(&text[done..value]);
            out.push_str(&marker(&text[name..end]));
            done = stop;
        }
        from = stop;
    }
    rest_of(text, out, done)
}
/// The value of `Bearer value`.
fn after_scheme(text: &str) -> Cow<'_, str> {
    let mut out = String::new();
    let mut done = 0;
    let mut from = 0;
    while let Some(found) = text[from..].find(['B', 'T']) {
        let start = from + found;
        from = start + 1;
        if text[..start].ends_with(is_word) {
            continue;
        }
        let Some(scheme) = SCHEMES.iter().find(|s| text[start..].starts_with(**s)) else {
            continue;
        };
        let after = start + scheme.len();
        let space = run(text, after, is_space);
        let value = after + space;
        let size = run(text, value, |c| {
            c.is_ascii_alphanumeric() || "._~+/=-".contains(c)
        });
        if space > 0 && size >= 8 {
            out.push_str(&text[done..after]);
            out.push(' ');
            out.push_str(&marker(scheme));
            done = value + size;
            from = done;
        }
    }
    rest_of(text, out, done)
}
fn rest_of(text: &str, mut out: String, done: usize) -> Cow<'_, str> {
    if done == 0 {
        return Cow::Borrowed(text);
    }
    out.push_str(&text[done..]);
    Cow::Owned(out)
}
/// The value of `token: value`, `"password"="value"` and the like. A name ends
/// where the letters, digits, `-` and `_` around it end, so each such piece of
/// the text is looked at once.
fn after_name(text: &str) -> String {
    let mut out = String::new();
    let mut done = 0;
    let mut from = 0;
    let part = |c: char| is_word(c) || c == '-';
    while let Some(found) = text[from..].find(part) {
        let start = from + found;
        let end = start + run(text, start, part);
        from = end;
        let Some(name) = name_in(&text[start..end]) else {
            continue;
        };
        let Some((value, quote, stop)) = value_after(text, end) else {
            continue;
        };
        from = stop + quote.len();
        if !text[value..].starts_with(PREFIX) {
            out.push_str(&text[done..value]);
            out.push_str(&marker(name));
            done = stop;
        }
    }
    out.push_str(&text[done..]);
    out
}
/// Where the value for a name that ends at `end` begins, its quote, and where
/// it ends.
fn value_after(text: &str, end: usize) -> Option<(usize, &'static str, usize)> {
    let quoted = |at: usize| ["\"", "'"].into_iter().find(|q| text[at..].starts_with(q));
    let at = end + quoted(end).map_or(0, str::len);
    let at = at + run(text, at, is_space);
    if !text[at..].starts_with([':', '=']) {
        return None;
    }
    let at = at + 1;
    let at = at + run(text, at, is_space);
    let stop = |at: usize| at + run(text, at, |c| !is_space(c) && !"\",;&)}".contains(c));
    // A scheme such as `Bearer` belongs to the value.
    let with_scheme = |at: usize| {
        let scheme = SCHEMES.iter().find(|scheme| {
            let head = text.get(at..at + scheme.len());
            head.is_some_and(|head| head.eq_ignore_ascii_case(scheme))
        })?;
        let after = at + scheme.len();
        let value = after + run(text, after, is_space);
        (value > after && stop(value) > value).then(|| (value, stop(value)))
    };
    if let Some(quote) = quoted(at) {
        let value = at + 1;
        let closed = |from: usize, end: usize| match quote {
            "'" => text[from..end].rfind('\'').filter(|n| *n > 0),
            _ => text[end..].starts_with('"').then_some(end - from),
        };
        let long = with_scheme(value).and_then(|(from, end)| Some(from + closed(from, end)?));
        let short = || {
            let end = stop(value);
            let size = closed(value, end).filter(|size| *size > 0)?;
            Some(value + size)
        };
        if let Some(end) = long.or_else(short) {
            return Some((value, quote, end));
        }
        if quote == "\"" {
            return None;
        }
    }
    let end = with_scheme(at).map_or_else(|| stop(at), |(_, end)| end);
    (end > at).then_some((at, "", end))
}
/// The name of a credential at the end of `text`.
fn name_in(text: &str) -> Option<&str> {
    if let Some(name) = signature_in(text) {
        return Some(name);
    }
    let starts = |at: usize| at == 0 || text.as_bytes()[at - 1] == b'-';
    let ends_with = |name: &str| {
        let at = text.len().checked_sub(name.len())?;
        let tail = text.get(at..)?;
        (tail.eq_ignore_ascii_case(name) && starts(at)).then_some(tail)
    };
    IN_TEXT.iter().find_map(|(name, loose)| {
        ends_with(name).or_else(|| {
            let other = |with: &str| ends_with(&name.replace('-', with));
            loose.then(|| other("_").or_else(|| other(""))).flatten()
        })
    })
}
/// `x-hub-signature-256`: words around `signature`, each with one separator.
fn signature_in(text: &str) -> Option<&str> {
    let mut start = None;
    let mut found = false;
    let mut at = 0;
    for word in text.split(['-', '_']) {
        let begins = at == 0 || text.as_bytes()[at - 1] == b'-';
        if word.is_empty() {
            // Two separators, or one at an end.
            start = None;
            found = false;
        } else {
            if start.is_none() && begins {
                start = Some(at);
            }
            found |= start.is_some() && word.eq_ignore_ascii_case("signature");
        }
        at += word.len() + 1;
    }
    start.filter(|_| found).map(|start| &text[start..])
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
    use std::time::{Duration, Instant};

    fn cases() -> Value {
        serde_json::from_str(include_str!("../tests/fixtures/redaction.json")).unwrap()
    }
    fn known(case: &Value) -> Known {
        let values = case["values"].as_array().into_iter().flatten();
        Known::of(values.map(|value| value.as_str().unwrap().to_owned()))
    }
    #[test]
    fn every_case_of_typescript_has_the_same_result() {
        let cases = cases();
        for case in cases["texts"].as_array().unwrap() {
            let text = case["text"].as_str().unwrap();
            let copy = known(case).text(text);
            assert_eq!(copy, case["expected"].as_str().unwrap(), "{text}");
            assert_eq!(known(case).text(&copy), copy, "a second time");
        }
        for text in cases["unchanged"].as_array().unwrap() {
            let text = text.as_str().unwrap();
            assert_eq!(Known::default().text(text), text);
        }
        for case in cases["objects"].as_array().unwrap() {
            let copy = known(case).value(&case["value"]);
            assert_eq!(copy, case["expected"], "{}", case["value"]);
            assert_eq!(known(case).value(&copy), copy, "a second time");
        }
        for (name, sensitive) in cases["names"].as_object().unwrap() {
            assert_eq!(is_sensitive(name), *sensitive, "{name}");
        }
        for case in cases["marked"].as_array().unwrap() {
            assert_eq!(is_marked(&case[0]), case[1], "{}", case[0]);
        }
    }
    #[test]
    fn a_long_text_takes_a_short_time() {
        let texts = [
            "x".repeat(300 * 1024),
            "a0-".repeat(100 * 1024),
            "signature-".repeat(30 * 1024),
            "token ".repeat(50 * 1024),
            "://a:".repeat(60 * 1024),
        ];
        for text in texts {
            let start = Instant::now();
            assert_eq!(Known::default().text(&text), text);
            assert!(start.elapsed() < Duration::from_secs(5));
        }
    }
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
