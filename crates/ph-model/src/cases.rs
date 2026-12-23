//! Executable, portable behavior examples for code-first models. Only send
//! the input of a step to a driver. The controller owns the expected result.
use crate::{ModelError, Registry, Result, Value, json};
use serde::{Deserialize, Serialize};

/// The value of `format` in a file of cases.
pub const FORMAT: &str = "powerhouse.model-cases/1";
fn invalid(message: impl Into<String>) -> ModelError {
    ModelError::Invalid(message.into())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Suite {
    format: String,
    name: String,
    steps: Vec<Step>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
    send: Request,
    expect: Value,
}
/// One step of a case.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(
    tag = "op",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub enum Request {
    /// Start with a new document.
    Open {
        /// The document type.
        document_type: String,
        /// The version of the model.
        version: u32,
    },
    /// Run one action.
    Apply {
        /// The type of the action.
        action: String,
        /// Its input.
        input: Value,
    },
    /// Upgrade the document.
    Upgrade {
        /// The new version of the model.
        version: u32,
    },
}

/// Runs the steps of a case against the models of a registry.
#[derive(Default)]
pub struct Driver {
    model: Option<String>,
    version: u32,
    global: Value,
    local: Value,
    initial: Value,
    index: u32,
}
impl Driver {
    /// Run one step and give the result that a case compares.
    pub fn observe(&mut self, registry: &Registry, request: Request) -> Result<Value> {
        let mut dispatches = vec![];
        let mut error = None;
        match request {
            Request::Open {
                document_type,
                version,
            } => {
                let model = registry.get(&document_type, version).ok_or_else(|| {
                    ModelError::Unavailable(format!("{document_type} v{version}"))
                })?;
                self.version = version;
                self.model = Some(document_type);
                self.global = model.initial("global").clone();
                self.local = model.initial("local").clone();
                self.initial = json!({"global":self.global,"local":self.local});
                self.index = 0;
            }
            Request::Apply { action, input } => {
                let id = self
                    .model
                    .as_deref()
                    .ok_or_else(|| invalid("send open before apply"))?;
                let model = registry
                    .get(id, self.version)
                    .ok_or_else(|| ModelError::Unavailable(id.to_owned()))?;
                let op = model
                    .operation(&action)
                    .ok_or_else(|| invalid(format!("unknown action {action}")))?;
                let scope = op["scope"]
                    .as_str()
                    .ok_or_else(|| invalid("missing action scope"))?;
                let i = self.index;
                self.index = i.checked_add(1).ok_or_else(|| invalid("too many cases"))?;
                let context = json!({"header":{"id":"case","documentType":id,"branch":"main"},
                    "state":{"global":self.global,"local":self.local,"document":{"version":self.version}},
                    "initialState":self.initial,"operation":{"index":i}});
                let draft = match scope {
                    "global" => &mut self.global,
                    "local" => &mut self.local,
                    _ => return Err(invalid("non-model action scope")),
                };
                let result = model
                    .action(
                        &action,
                        input,
                        &format!("case-{i}"),
                        &(1_700_000_000_000 + u64::from(i)).to_string(),
                    )
                    .and_then(|a| model.reduce(draft, &a, &context));
                match result {
                    Ok(t) => {
                        *draft = t.state;
                        dispatches = t.dispatches;
                    }
                    Err(ModelError::Invalid(_)) => error = Some(json!({"kind":"invalid"})),
                    Err(ModelError::Domain(e)) => {
                        error = Some(json!({"kind":"domain","code":e.code}))
                    }
                    Err(e) => return Err(e),
                }
            }
            Request::Upgrade { version } => {
                let id = self
                    .model
                    .as_deref()
                    .ok_or_else(|| invalid("send open before upgrade"))?;
                if version <= self.version {
                    return Err(invalid("upgrades must advance the version"));
                }
                let state = json!({"global":self.global,"local":self.local,"document":{"version":self.version}});
                let migrated = registry.migrate(id, self.version, version, &state)?;
                let initial = registry.migrate(id, self.version, version, &self.initial)?;
                self.version = version;
                self.global = migrated["global"].clone();
                self.local = migrated["local"].clone();
                self.initial = initial;
            }
        }
        Ok(
            json!({"version":self.version,"global":self.global,"local":self.local,"dispatches":dispatches,"error":error}),
        )
    }
}

/// Verify a case file against registered native or hosted models. A missing
/// host, invalid request or unchecked observation cannot be counted as a pass.
pub fn verify(registry: &Registry, bytes: &[u8]) -> Result<Value> {
    let suite: Suite =
        serde_json::from_slice(bytes).map_err(|e| invalid(format!("invalid model case: {e}")))?;
    if suite.format != FORMAT
        || suite.name.trim().is_empty()
        || suite.steps.is_empty()
        || !matches!(suite.steps[0].send, Request::Open { .. })
    {
        return Err(invalid(
            "expected a named model-cases/1 suite starting with open",
        ));
    }
    let mut driver = Driver::default();
    for (idx, step) in suite.steps.iter().enumerate() {
        let actual = driver.observe(registry, step.send.clone())?;
        if actual != step.expect {
            return Err(invalid(format!(
                "{} step {} failed for {}. Expected {}, observed {}",
                suite.name,
                idx + 1,
                json!(step.send),
                step.expect,
                actual
            )));
        }
    }
    Ok(json!({"name":suite.name,"format":FORMAT,"steps":suite.steps.len(),"status":"PASS"}))
}

use std::io::{self, BufRead, Write};

/// Answer steps from standard input, one JSON value per line. The case runner
/// of another language uses this.
pub fn drive(registry: &Registry) -> std::io::Result<()> {
    let mut driver = Driver::default();
    let mut out = io::BufWriter::new(io::stdout().lock());
    for line in io::stdin().lock().lines() {
        let data = line?;
        if data.len() > 8 * 1024 * 1024 {
            return Err(io::Error::other("model request too large"));
        }
        let mut input: Value = serde_json::from_str(&data)?;
        let step = input["step"]
            .as_u64()
            .ok_or_else(|| io::Error::other("missing step number"))?;
        input
            .as_object_mut()
            .ok_or_else(|| io::Error::other("invalid step"))?
            .remove("step");
        let observed = (|| -> Result<Value> {
            driver.observe(
                registry,
                serde_json::from_value(input).map_err(|e| invalid(e.to_string()))?,
            )
        })();
        let reply = match observed {
            Ok(value) => json!({"step":step,"value":value}),
            Err(e) => json!({"step":step,"driverError":e.to_string()}),
        };
        serde_json::to_writer(&mut out, &reply)?;
        writeln!(&mut out)?;
        out.flush()?;
    }
    Ok(())
}
