//! Values of the environment that the operator gave to package code. They must
//! not reach a log or an error of the server.
use ph_model::Value;
use std::{collections::BTreeMap, ffi::OsString, sync::Arc};

/// Shorter values, such as `true` or a port, are part of normal text.
const SHORTEST: usize = 6;

/// Texts to replace, the longest first, each with the name of its variable.
#[derive(Clone, Default)]
pub struct Secrets(Arc<Vec<(String, String)>>);

impl Secrets {
    pub fn new(environment: &BTreeMap<OsString, OsString>) -> Self {
        let mut texts = vec![];
        for (name, value) in environment {
            let name = format!("[{}]", name.to_string_lossy());
            let value = value.to_string_lossy();
            // A log splits a value at its line breaks, and JSON escapes it.
            let escaped = Value::from(&*value).to_string();
            let escaped = &escaped[1..escaped.len() - 1];
            let mut forms = vec![value.trim(), escaped];
            forms.extend(value.lines().map(str::trim));
            forms.extend(password(&value));
            for form in forms {
                if form.chars().count() >= SHORTEST {
                    texts.push((form.to_owned(), name.clone()));
                }
            }
        }
        texts.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.cmp(b)));
        texts.dedup_by(|a, b| a.0 == b.0);
        Self(Arc::new(texts))
    }
    pub fn redact(&self, text: &str) -> String {
        let mut text = text.to_owned();
        for (value, name) in self.0.iter() {
            if text.contains(value) {
                text = text.replace(value, name);
            }
        }
        text
    }
    /// The bytes that a text may need after its end to complete a value.
    pub(crate) fn longest(&self) -> usize {
        self.0.first().map_or(0, |(value, _)| value.len())
    }
}
impl std::fmt::Debug for Secrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secrets")
    }
}

fn password(url: &str) -> Option<&str> {
    let (_, rest) = url.split_once("://")?;
    let (user, _) = rest.split(['/', '?', '#']).next()?.rsplit_once('@')?;
    Some(user.split_once(':')?.1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_is_replaced_in_every_form_that_a_log_shows() {
        let environment = [
            ("KEY", "line one\nline \"two\""),
            ("URL", "postgres://team:hunter22@db/app"),
            ("FLAG", "true"),
        ];
        let environment = environment.map(|(k, v)| (k.into(), v.into())).into();
        let secrets = Secrets::new(&environment);
        for (text, expected) in [
            ("a line one\nline \"two\" b", "a [KEY] b"),
            ("  line \"two\"", "  [KEY]"),
            (r#"{"key":"line one\nline \"two\""}"#, r#"{"key":"[KEY]"}"#),
            ("open postgres://team:hunter22@db/app", "open [URL]"),
            ("password hunter22", "password [URL]"),
            ("true", "true"),
        ] {
            assert_eq!(secrets.redact(text), expected);
        }
    }
}
