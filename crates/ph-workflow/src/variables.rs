//! The variables of a workflow in the types that it gives them, as in
//! TypeScript. A definition has only the reference of a `SECRET` variable.
use crate::{CORE, Definition, Engine, Result, Value, Variable, json, redact::Known};
use anyhow::{Context, bail, ensure};
use ph_store::StoreError;

const SECRET: &str = "SECRET";
/// How a vault names its entries.
const REFERENCE: &str = "secret://v1:";

impl Variable {
    fn is_unset(&self) -> bool {
        self.value.is_null() || self.value == ""
    }
    /// The entry of the vault that a `SECRET` variable names.
    fn reference(&self) -> Option<&str> {
        let secret = self.kind.as_deref() == Some(SECRET) && !self.is_unset();
        self.value.as_str().filter(|_| secret)
    }
    fn typed(&self) -> Result<Value> {
        let (key, value) = (&self.key, &self.value);
        let text = value.as_str().map(str::trim);
        Ok(match self.kind.as_deref().unwrap_or_default() {
            "TEXT" if value.is_null() || value.is_string() => value.clone(),
            "TEXT" => json!(value.to_string()),
            "NUMBER" | "BOOLEAN" | SECRET if self.is_unset() => Value::Null,
            "NUMBER" if value.is_number() => value.clone(),
            "NUMBER" => {
                let number = match text {
                    Some("") => Some(json!(0)),
                    // A whole number stays one.
                    Some(text) => text.parse::<i64>().map(Value::from).ok().or_else(|| {
                        let number = text.parse::<f64>().ok();
                        number.filter(|n| n.is_finite()).map(Value::from)
                    }),
                    None => value.as_bool().map(|on| json!(u8::from(on))),
                };
                number.with_context(|| {
                    format!("Variable \"{key}\" is a NUMBER, but its value {value} is not a number")
                })?
            }
            "BOOLEAN" => {
                let on = match text.map(str::to_ascii_lowercase).as_deref() {
                    Some("true" | "1") => Some(true),
                    Some("false" | "0") => Some(false),
                    Some(_) => None,
                    None => value.as_bool().or_else(|| value.as_f64().map(|n| n != 0.)),
                };
                json!(on.with_context(|| {
                    format!(
                        "Variable \"{key}\" is a BOOLEAN, but its value {value} is not true or false"
                    )
                })?)
            }
            "JSON" => match text {
                Some("") => Value::Null,
                Some(text) => serde_json::from_str(text).with_context(|| {
                    format!("Variable \"{key}\" is JSON, but its value does not parse")
                })?,
                None => value.clone(),
            },
            // The message must not have the value, which can be the secret.
            SECRET if !value.is_string() => no_reference(key)?,
            _ => value.clone(),
        })
    }
}
fn no_reference(key: &str) -> Result<Value> {
    bail!("Variable \"{key}\" is a SECRET, but its value is not a secret reference")
}
impl Definition {
    /// Give each variable the value of its type.
    pub(crate) fn convert(&mut self) -> Result<()> {
        for variable in &mut self.variables {
            variable.value = variable.typed()?;
        }
        Ok(())
    }
}
impl Engine {
    /// A server with a vault refuses a secret in the place of its reference.
    pub(crate) fn check_references(&self, d: &Definition) -> Result<()> {
        for variable in &d.variables {
            if let Some(reference) = variable.reference() {
                ensure!(
                    self.secrets.vault().is_none() || reference.starts_with(REFERENCE),
                    no_reference(&variable.key).unwrap_err()
                );
            }
        }
        Ok(())
    }
    /// The variables with the values of the secret ones. Only a definition in
    /// memory may get them.
    pub(crate) async fn open_variables(
        &self,
        flow: &str,
        variables: &[Variable],
    ) -> Result<(Vec<Variable>, Known)> {
        let mut variables = variables.to_vec();
        let mut known = Known::default();
        for variable in &mut variables {
            let Some(reference) = variable.reference() else {
                continue;
            };
            let secret = match self.secrets.resolve(flow, CORE, reference).await {
                Ok(secret) => secret,
                // The store can answer the next time.
                Err(error) if error.is::<StoreError>() => return Err(error),
                Err(error) => bail!(
                    "Secret variable \"{}\" could not be resolved: {error}",
                    variable.key
                ),
            };
            known.extend([secret.expose().to_owned()]);
            known.join(secret.known());
            variable.value = json!(secret.expose());
            // It is no reference now.
            variable.kind = None;
        }
        Ok((variables, known))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_variable_has_the_value_of_its_type() {
        for (kind, value, expected) in [
            ("TEXT", json!(5), Ok(json!("5"))),
            ("TEXT", json!({"a":1}), Ok(json!("{\"a\":1}"))),
            ("NUMBER", json!(" 5 "), Ok(json!(5))),
            ("NUMBER", json!("0.5"), Ok(json!(0.5))),
            ("NUMBER", json!(""), Ok(Value::Null)),
            (
                "NUMBER",
                json!("many"),
                Err("a NUMBER, but its value \"many\" is not a number"),
            ),
            ("BOOLEAN", json!("TRUE"), Ok(json!(true))),
            ("BOOLEAN", json!(0), Ok(json!(false))),
            (
                "BOOLEAN",
                json!("yes"),
                Err("a BOOLEAN, but its value \"yes\" is not true or false"),
            ),
            ("JSON", json!("[1]"), Ok(json!([1]))),
            (
                "JSON",
                json!("["),
                Err("JSON, but its value does not parse"),
            ),
            ("SECRET", json!(""), Ok(Value::Null)),
            ("SECRET", json!("secret://v1:a"), Ok(json!("secret://v1:a"))),
            (
                "SECRET",
                json!(["hunter2"]),
                Err("a SECRET, but its value is not a secret reference"),
            ),
            ("", json!("5"), Ok(json!("5"))),
        ] {
            let variable = Variable {
                key: "v".into(),
                value,
                kind: Some(kind.into()),
            };
            let expected = expected.map_err(|why| format!("Variable \"v\" is {why}"));
            let typed = variable.typed().map_err(|error| error.to_string());
            assert_eq!(typed, expected, "{variable:?}");
        }
    }
}
