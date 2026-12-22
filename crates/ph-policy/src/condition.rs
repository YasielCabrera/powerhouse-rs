use crate::{Conditions, Request, Subject};
use serde_json::Value;
use std::cmp::Ordering;

pub const MAX_CONDITION_DEPTH: usize = 10;
pub const MAX_CONDITION_NODES: usize = 100;

#[derive(Clone, Copy, PartialEq)]
enum Scalar<'a> {
    String(&'a str),
    Number(f64),
    Bool(bool),
    Null,
}

impl<'a> Scalar<'a> {
    fn read(value: &'a Value) -> Option<Self> {
        match value {
            Value::String(s) => Some(Self::String(s)),
            Value::Bool(b) => Some(Self::Bool(*b)),
            Value::Null => Some(Self::Null),
            Value::Number(n) => n.as_f64().filter(|n| n.is_finite()).map(Self::Number),
            _ => None,
        }
    }

    fn compare(self, rhs: Self) -> Option<Ordering> {
        match (self, rhs) {
            (Self::String(a), Self::String(b)) => Some(a.cmp(b)),
            (Self::Number(a), Self::Number(b)) => a.partial_cmp(&b),
            _ => None,
        }
    }
}

struct Environment<'a> {
    subject: &'a Subject,
    scope: &'a str,
    context: Conditions<'a>,
}

impl<'a> Environment<'a> {
    fn resolve(&self, path: &str) -> Option<Scalar<'a>> {
        let mut parts = path.split('.');
        let mut value = match parts.next()? {
            "subject" => {
                let attr = parts.next()?;
                if parts.next().is_some() {
                    return None;
                }
                return match attr {
                    "key" => self.subject.key.as_deref().map(Scalar::String),
                    "address" => self.subject.address.as_deref().map(Scalar::String),
                    _ => None,
                };
            }
            "doc" if parts.next()? == self.scope => self.context.scope_state,
            "action" if parts.next()? == "input" => self.context.action_input?,
            _ => return None,
        };
        for part in parts {
            value = value.as_object()?.get(part)?;
        }
        Scalar::read(value)
    }
}

struct Evaluator<'a> {
    capability_scope: Option<&'a str>,
    env: Option<Environment<'a>>,
    remaining: usize,
}

impl<'a> Evaluator<'a> {
    fn count(&mut self) -> Result<(), String> {
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or_else(|| format!("condition exceeds {MAX_CONDITION_NODES} nodes"))?;
        Ok(())
    }

    // Missing data and malformed operands differ. A missing path makes its
    // comparison false. A malformed operand poisons even a surrounding NOT.
    fn operand(&mut self, operand: &'a Value) -> Result<Option<Scalar<'a>>, String> {
        self.count()?;
        let object = operand.as_object().ok_or("operand must be an object")?;
        if object.len() != 1 {
            return Err("operand must have exactly one of attr or lit".into());
        }
        let (kind, value) = object.iter().next().unwrap();
        match kind.as_str() {
            "attr" => {
                let path = value
                    .as_str()
                    .filter(|v| !v.is_empty())
                    .ok_or("attr must be a non-empty string")?;
                if let Some(scope) = self.capability_scope.filter(|s| *s != "*")
                    && let Some(suffix) = path.strip_prefix("doc.")
                    && let Some(other) = suffix.split('.').next()
                    && other != scope
                {
                    return Err(format!(
                        "condition path \"{path}\" reads scope \"{other}\" but the capability covers only scope \"{scope}\""
                    ));
                }
                Ok(self.env.as_ref().and_then(|env| env.resolve(path)))
            }
            "lit" => {
                if value.is_number() {
                    let n = value
                        .as_f64()
                        .filter(|v| v.is_finite())
                        .ok_or("lit must be a finite number")?;
                    if n == 0.0 && n.is_sign_negative() {
                        return Err("lit must not be negative zero".into());
                    }
                }
                let scalar =
                    Scalar::read(value).ok_or("lit must be a string, number, boolean, or null")?;
                Ok(Some(scalar))
            }
            k => Err(format!("unknown operand kind \"{k}\"")),
        }
    }

    fn walk(&mut self, node: &'a Value, depth: usize) -> Result<bool, String> {
        if depth > MAX_CONDITION_DEPTH {
            return Err(format!("condition exceeds depth {MAX_CONDITION_DEPTH}"));
        }
        self.count()?;
        let object = node.as_object().ok_or("condition must be an object")?;
        if object.len() != 1 {
            return Err("condition must have exactly one operator".into());
        }
        let (kind, body) = object.iter().next().unwrap();
        match kind.as_str() {
            "eq" | "ne" | "lt" | "lte" | "gt" | "gte" => {
                let Some([a, b]) = body.as_array().map(Vec::as_slice) else {
                    return Err(format!("{kind} requires a pair of operands"));
                };
                let (Some(left), Some(right)) = (self.operand(a)?, self.operand(b)?) else {
                    return Ok(false);
                };
                Ok(match kind.as_str() {
                    "eq" => left == right,
                    "ne" => left != right,
                    "lt" => left.compare(right).is_some_and(Ordering::is_lt),
                    "lte" => left.compare(right).is_some_and(Ordering::is_le),
                    "gt" => left.compare(right).is_some_and(Ordering::is_gt),
                    _ => left.compare(right).is_some_and(Ordering::is_ge),
                })
            }
            "in" | "notIn" => {
                let Some([needle, Value::Array(values)]) = body.as_array().map(Vec::as_slice)
                else {
                    return Err(format!("{kind} requires an operand and an operand list"));
                };
                let left = self.operand(needle)?;
                let mut found = false;
                for value in values {
                    found |= left == self.operand(value)?;
                }
                Ok(left.is_some() && (found == (kind == "in")))
            }
            "exists" => Ok(self.operand(body)?.is_some()),
            "not" => Ok(!self.walk(body, depth + 1)?),
            "and" | "or" => {
                let children = body
                    .as_array()
                    .ok_or_else(|| format!("{kind} requires a condition list"))?;
                let all = kind == "and";
                let mut result = all;
                for child in children {
                    let value = self.walk(child, depth + 1)?;
                    if all {
                        result &= value;
                    } else {
                        result |= value;
                    }
                }
                Ok(result)
            }
            _ => Err(format!("unknown condition operator \"{kind}\"")),
        }
    }
}

pub(crate) fn validate_condition(
    node: &Value,
    capability_scope: Option<&str>,
) -> Result<(), String> {
    Evaluator {
        capability_scope,
        env: None,
        remaining: MAX_CONDITION_NODES,
    }
    .walk(node, 1)
    .map(drop)
}

pub fn evaluate_condition(
    node: &Value,
    subject: &Subject,
    request: Request<'_>,
    context: Conditions<'_>,
) -> bool {
    Evaluator {
        capability_scope: None,
        env: Some(Environment {
            subject,
            scope: request.scope(),
            context,
        }),
        remaining: MAX_CONDITION_NODES,
    }
    .walk(node, 1)
    .unwrap_or(false)
}
