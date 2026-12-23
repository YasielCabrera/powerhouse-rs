use crate::{Result, RunResponse, Services, Value, WaitKind, WaitRequest, async_trait, json};
use anyhow::{Context, bail, ensure};
use ph_extensions::{NodeOptions, Output, PieceProcess, execute_package};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};
use zeroize::Zeroizing;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Effect {
    /// Replayable transform bound to the input and definition.
    Pure,
    /// A fresh read on an explicit rerun.
    Read,
    /// Repeating the same call with its idempotency key is safe.
    Idempotent,
    /// Unknown outcome after losing the reply. Never repeat it without the
    /// permission of a person.
    External,
}

pub struct Secret {
    value: Zeroizing<String>,
    /// The fields of a structured credential. A piece echoes one of them, not
    /// the JSON they are stored as.
    parts: Vec<Zeroizing<String>>,
}
impl Secret {
    pub fn new(value: String) -> Result<Self> {
        ensure!(!value.is_empty(), "missing credential");
        let mut parts = vec![];
        if value.trim_start().starts_with('{')
            && let Ok(mut fields) = serde_json::from_str::<Value>(&value)
        {
            // The method name is public.
            if let Some(map) = fields.as_object_mut() {
                map.remove("type");
            }
            leaves(&fields, &mut parts);
            // Longest first, so a shorter field can't split a longer one.
            parts.sort_by_key(|p| std::cmp::Reverse(p.len()));
        }
        Ok(Self {
            value: Zeroizing::new(value),
            parts,
        })
    }
    /// A credential of which only these parts are secret.
    pub(crate) fn of(value: &Value, parts: Vec<String>) -> Result<Self> {
        let mut secret = Self {
            parts: vec![],
            ..Self::new(value.to_string())?
        };
        let parts = parts.into_iter().filter(|part| !part.is_empty());
        secret.parts = parts.map(Zeroizing::new).collect();
        secret.parts.sort_by_key(|p| std::cmp::Reverse(p.len()));
        Ok(secret)
    }
    pub fn expose(&self) -> &str {
        &self.value
    }
    pub(crate) fn redact(&self, text: &str) -> String {
        self.parts
            .iter()
            .fold(text.replace(self.expose(), "[REDACTED]"), |text, part| {
                text.replace(part.as_str(), "[REDACTED]")
            })
    }
    pub(crate) fn scrubbed(&self, response: &RunResponse) -> RunResponse {
        let mut value = serde_json::to_value(response).unwrap_or_default();
        self.scrub(&mut value);
        serde_json::from_value(value).unwrap_or_default()
    }
    pub(crate) fn scrub(&self, value: &mut Value) {
        match value {
            Value::String(v) => *v = self.redact(v),
            Value::Object(map) => {
                for (k, mut v) in std::mem::take(map) {
                    self.scrub(&mut v);
                    map.insert(self.redact(&k), v);
                }
            }
            Value::Array(items) => {
                for item in items {
                    self.scrub(item)
                }
            }
            _ => {}
        }
    }
}

fn leaves(value: &Value, found: &mut Vec<Zeroizing<String>>) {
    match value {
        // Shorter values are words such as "eu" that would blank other text.
        Value::String(text) if text.len() >= 6 => found.push(Zeroizing::new(text.clone())),
        Value::Object(map) => map.values().for_each(|value| leaves(value, found)),
        Value::Array(items) => items.iter().for_each(|value| leaves(value, found)),
        _ => {}
    }
}

#[async_trait]
pub trait Secrets: Send + Sync + 'static {
    async fn resolve(&self, workflow: &str, piece: &str, id: &str) -> Result<Secret>;
}
#[async_trait]
impl Secrets for ph_secrets::Vault {
    async fn resolve(&self, workflow: &str, _piece: &str, id: &str) -> Result<Secret> {
        let value = self.get(id, Some(workflow)).await?;
        Secret::new(value.expose().to_owned())
    }
}
#[derive(Default)]
pub struct Environment(BTreeMap<(String, String, String), String>);
impl Environment {
    pub fn bind(mut self, workflow: &str, piece: &str, id: &str, env_var: &str) -> Self {
        self.0
            .insert((workflow.into(), piece.into(), id.into()), env_var.into());
        self
    }
}
#[async_trait]
impl Secrets for Environment {
    async fn resolve(&self, workflow: &str, piece: &str, id: &str) -> Result<Secret> {
        let name = self
            .0
            .get(&(workflow.to_string(), piece.to_string(), id.to_string()))
            .context("connection unavailable")?;
        Secret::new(std::env::var(name).map_err(|_| anyhow::anyhow!("connection unavailable"))?)
    }
}

pub struct Call<'a> {
    pub workflow_id: &'a str,
    pub run_id: &'a str,
    pub path: &'a str,
    pub idempotency_key: &'a str,
    pub input: &'a Value,
    pub property_settings: Option<&'a [crate::PropertySetting]>,
    pub attempt: u32,
    pub credential: Option<&'a Secret>,
    pub resume: Option<&'a Value>,
    pub now_ms: u64,
    pub timeout: Duration,
    pub services: &'a Services<'a>,
    /// What [`Action::prepare`] gave for this call.
    pub process: Option<PieceProcess>,
}
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
#[derive(Debug, Clone)]
pub struct Failure {
    pub name: String,
    pub message: String,
    /// The answer was lost. An ordinary failure if the call is safe to repeat.
    pub indeterminate: bool,
}
impl Failure {
    pub fn new(name: &str, message: impl Into<String>) -> Self {
        Self {
            name: name.to_string(),
            message: message.into(),
            indeterminate: false,
        }
    }
    pub fn indeterminate(message: impl Into<String>) -> Self {
        Self {
            name: "Indeterminate".into(),
            message: message.into(),
            indeterminate: true,
        }
    }
    pub(crate) fn timeout(limit: Duration) -> Self {
        let message = format!("the action timed out after {}ms", limit.as_millis());
        Self {
            indeterminate: true,
            ..Self::new(TIMEOUT, message)
        }
    }
}
/// The name that TypeScript gives to this failure, for `retryOn`.
pub(crate) const TIMEOUT: &str = "PieceWorkerTimeoutError";
pub enum Outcome {
    Output {
        port: String,
        value: Value,
    },
    Stop(Value),
    /// Answer the request this run holds, then go on or end the run.
    Respond {
        value: Value,
        response: RunResponse,
        stop: bool,
    },
    /// Pause on a waitpoint made with [`Services::create_waitpoint`].
    /// A response here replaces the one the waitpoint was made with.
    Suspend {
        waitpoint: String,
        response: Option<RunResponse>,
        value: Value,
    },
    Wait {
        kind: WaitKind,
        resume_at: Option<u64>,
    },
    Loop,
}
impl Outcome {
    pub fn next(v: Value) -> Self {
        Self::port("next", v)
    }
    pub fn port(port: &str, value: Value) -> Self {
        Self::Output {
            port: port.to_string(),
            value,
        }
    }
}
#[async_trait]
pub trait Action: Send + Sync + 'static {
    fn validate(&self, _workflow: &str, step: &crate::Step) -> Result<()> {
        ensure!(
            step.reactor_connection_id.is_none(),
            "use a host-bound reactor action"
        );
        Ok(())
    }
    async fn options_for(
        &self,
        _workflow: Option<&str>,
        property: &str,
        input: &Value,
        search: Option<&str>,
        _secret: Option<&Secret>,
    ) -> Result<Option<Value>> {
        self.options(property, input, search).await
    }
    /// What the editor of TypeScript reads about this action, without runtime
    /// credentials: `displayName`, `description`, `requireAuth`, `ports` and
    /// `props`, a list of fields with a `name` and a `type`.
    fn descriptor(&self) -> Value {
        json!({})
    }
    async fn options(
        &self,
        _property: &str,
        _input: &Value,
        _search: Option<&str>,
    ) -> Result<Option<Value>> {
        Ok(None)
    }
    /// The grant through which a step reads the documents of its run.
    #[doc(hidden)]
    fn reactor_access(&self) -> Option<&crate::pieces::Access> {
        None
    }
    /// Used when neither the step nor its workflow sets a retry policy.
    fn default_retry(&self) -> Option<crate::Retry> {
        None
    }
    /// Used when the step sets no timeout.
    fn default_timeout(&self) -> Option<Duration> {
        None
    }
    /// Default to the conservative behavior for a crash after request dispatch.
    fn effect(&self) -> Effect {
        Effect::External
    }
    /// The effect of a call with this input, when the input decides it.
    fn effect_for(&self, _input: &Value) -> Effect {
        self.effect()
    }
    /// Get ready for a call. This has no outcome that could be lost, and it
    /// does not count towards the timeout of the step.
    async fn prepare(&self) -> Result<Option<PieceProcess>> {
        Ok(None)
    }
    async fn execute(&self, call: Call<'_>) -> std::result::Result<Outcome, Failure>;
}

/// A trusted TypeScript, JavaScript or npm export taking a single object.
/// No source code, environment or executable path comes from a run.
pub struct NodeAction {
    pub specifier: String,
    pub export: String,
    pub options: NodeOptions,
    pub effect: Effect,
}
#[async_trait]
impl Action for NodeAction {
    fn effect(&self) -> Effect {
        self.effect
    }
    async fn execute(&self, c: Call<'_>) -> std::result::Result<Outcome, Failure> {
        let arg = json!({"propsValue":c.input,"auth":c.credential.map(Secret::expose),
            "runId":c.run_id,"stepPath":c.path,"attempt":c.attempt,"idempotencyKey":c.idempotency_key,
            "executionType":if c.resume.is_some(){"RESUME"}else{"BEGIN"},"resumePayload":c.resume});
        let mut options = self.options.clone();
        if c.credential.is_some() {
            options.output = Output::Discard;
        }
        execute_package(&self.specifier, &self.export, vec![arg], options)
            .await
            .map(Outcome::next)
            .map_err(|e| Failure {
                indeterminate: true,
                ..Failure::new("PackageError", e.to_string())
            })
    }
}

pub(crate) struct Core(pub String);
#[async_trait]
impl Action for Core {
    fn effect(&self) -> Effect {
        Effect::Pure
    }
    async fn execute(&self, c: Call<'_>) -> std::result::Result<Outcome, Failure> {
        if self.0 == "waitForWebhook" && c.resume.is_none() && c.services.has_public_links() {
            return wait_for_webhook(c)
                .await
                .map_err(|e| Failure::new("CoreActionError", e.to_string()));
        }
        builtin(&self.0, c).map_err(|e| Failure::new("CoreActionError", e.to_string()))
    }
}

fn scalar(v: &Value) -> Result<String> {
    Ok(match v {
        Value::String(s) => s.to_string(),
        Value::Bool(_) | Value::Number(_) => v.to_string(),
        _ => bail!("expected text"),
    })
}
fn number(v: &Value) -> Result<f64> {
    let x = scalar(v)?.trim().parse::<f64>()?;
    ensure!(x.is_finite(), "expected a finite number");
    Ok(x)
}
fn date(v: &Value) -> Result<i64> {
    if let Some(n) = v.as_i64() {
        return Ok(n);
    }
    let text = v.as_str().context("expected date")?;
    if let Ok(dt) = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        return Ok(dt
            .and_time(chrono::NaiveTime::MIN)
            .and_utc()
            .timestamp_millis());
    }
    Ok(chrono::DateTime::parse_from_rfc3339(text)?.timestamp_millis())
}

fn branch(v: &Value) -> Result<Value> {
    let (l, r) = (&v["left"], &v["right"]);
    let op = v["operator"].as_str().context("missing operator")?;
    let mut binary = true;
    let result = match op {
        op if op.starts_with("TEXT_") => {
            let sensitive = v
                .get("caseSensitive")
                .map(|x| x.as_bool().context("expected caseSensitive boolean"))
                .transpose()?
                .unwrap_or(false);
            let str_value =
                |v: &Value| scalar(v).map(|t| if sensitive { t } else { t.to_lowercase() });
            let a = str_value(l)?;
            let b = str_value(r)?;
            match op {
                "TEXT_EXACTLY_MATCHES" => a == b,
                "TEXT_DOES_NOT_EXACTLY_MATCH" => a != b,
                "TEXT_CONTAINS" => a.contains(&b),
                "TEXT_DOES_NOT_CONTAIN" => !a.contains(&b),
                "TEXT_STARTS_WITH" => a.starts_with(&b),
                "TEXT_DOES_NOT_START_WITH" => !a.starts_with(&b),
                "TEXT_ENDS_WITH" => a.ends_with(&b),
                "TEXT_DOES_NOT_END_WITH" => !a.ends_with(&b),
                _ => bail!("unknown text operator"),
            }
        }
        "NUMBER_IS_GREATER_THAN" => number(l)? > number(r)?,
        "NUMBER_IS_LESS_THAN" => number(l)? < number(r)?,
        "DATE_IS_BEFORE" => date(l)? < date(r)?,
        "DATE_IS_EQUAL" => date(l)? == date(r)?,
        "DATE_IS_AFTER" => date(l)? > date(r)?,
        "BOOLEAN_IS_TRUE" | "BOOLEAN_IS_FALSE" => {
            binary = false;
            scalar(l)?.parse::<bool>()? == (op == "BOOLEAN_IS_TRUE")
        }
        "LIST_CONTAINS" | "LIST_DOES_NOT_CONTAIN" => {
            l.as_array().context("expected list")?.contains(r) == (op == "LIST_CONTAINS")
        }
        "LIST_IS_EMPTY" | "LIST_IS_NOT_EMPTY" => {
            binary = false;
            l.as_array().context("expected list")?.is_empty() == (op == "LIST_IS_EMPTY")
        }
        "EXISTS" | "DOES_NOT_EXIST" => {
            binary = false;
            (l.is_null() || l == "") == (op == "DOES_NOT_EXIST")
        }
        _ => bail!("unknown operator"),
    };
    let mut output = json!({"operator":op,"left":l,"result":result});
    if binary {
        output["right"] = r.clone()
    }
    Ok(output)
}

const RESUME_URL_HEADER: &str = "x-resume-webhook-url";
fn blank(v: &Value) -> bool {
    match v {
        Value::Null => true,
        Value::String(s) => s.is_empty(),
        Value::Object(map) => map.is_empty(),
        Value::Array(items) => items.is_empty(),
        _ => false,
    }
}
/// The response a step's fields describe, or none when the author set none.
fn configured_response(v: &Value) -> Result<Option<RunResponse>> {
    let kind = match &v["responseType"] {
        kind if blank(kind) => "json",
        kind => kind.as_str().context("invalid response type")?,
    };
    if kind == "redirect" {
        let url = v["redirectUrl"].as_str().unwrap_or_default().trim();
        ensure!(!url.is_empty(), "a redirect URL is required");
        let lower = url.to_ascii_lowercase();
        let url = if lower.starts_with("http://") || lower.starts_with("https://") {
            url.to_owned()
        } else {
            format!("https://{url}")
        };
        return Ok(Some(RunResponse {
            status: Some(302),
            headers: [("location".into(), url.clone())].into(),
            body: json!(url),
        }));
    }
    ensure!(matches!(kind, "json" | "raw"), "invalid response type");
    let raw = kind == "raw";
    let body = if raw { &v["text"] } else { &v["body"] };
    if blank(body) && blank(&v["status"]) && blank(&v["headers"]) {
        return Ok(None);
    }
    let status = if blank(&v["status"]) {
        200.
    } else {
        number(&v["status"])?
    };
    ensure!(
        status.fract() == 0. && (200. ..=599.).contains(&status),
        "invalid response status"
    );
    let mut response: RunResponse = serde_json::from_value(json!({
        "status":status as u16,
        "headers":if v["headers"].is_object(){v["headers"].clone()}else{Value::Null}
    }))?;
    response.body = match body {
        body if blank(body) => Value::Null,
        body if raw => json!(scalar(body)?),
        Value::String(text) => {
            serde_json::from_str(text).context("the JSON body is not valid JSON")?
        }
        body => body.clone(),
    };
    Ok(Some(response))
}
/// Answer the request the run holds with the URL that resumes it, then wait.
async fn wait_for_webhook(c: Call<'_>) -> Result<Outcome> {
    let mut response = configured_response(c.input)?.unwrap_or_default();
    let token = crate::links::random_token();
    let url = c.services.resume_url(&token)?;
    response
        .headers
        .insert(RESUME_URL_HEADER.into(), url.clone());
    let kind = &c.input["responseType"];
    if c.input["includeResumeUrl"] != false && (blank(kind) || kind == "json") {
        if response.body.is_null() {
            response.body = json!({});
        }
        if response.body.is_object() {
            response.body["resumeUrl"] = json!(url);
        }
    }
    let created = c
        .services
        .create_waitpoint(WaitRequest {
            kind: WaitKind::Webhook,
            resume_at: None,
            expires_at: crate::waits::expiry(c.input, c.now_ms)?,
            response: Some(response),
            token: Some(token),
        })
        .await?;
    Ok(Outcome::Suspend {
        response: None,
        waitpoint: created.id,
        value: json!({"resumeUrl":created.url}),
    })
}

fn builtin(name: &str, c: Call<'_>) -> Result<Outcome> {
    let v = c.input;
    Ok(match name {
        "branch" => {
            let out = branch(v)?;
            Outcome::port(
                if out["result"] == true {
                    "true"
                } else {
                    "false"
                },
                out,
            )
        }
        "router" => {
            for (i, item) in v["branches"]
                .as_array()
                .context("expected branches")?
                .iter()
                .enumerate()
            {
                if branch(item)?["result"] == true {
                    let idx = i + 1;
                    let name = item["name"]
                        .as_str()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .unwrap_or_else(|| format!("Branch {idx}"));
                    return Ok(Outcome::port(
                        &format!("branch_{idx}"),
                        json!({"branch":name,"index":idx}),
                    ));
                }
            }
            Outcome::port("otherwise", json!({"branch":null,"index":null}))
        }
        "assert" => {
            let raw = &v["value"];
            let text = if raw.is_null() {
                String::new()
            } else {
                raw.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| raw.to_string())
            };
            let normalized = text.trim().to_lowercase();
            let list = |name: &str| {
                v[name]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_lowercase())
                    .collect::<Vec<_>>()
            };
            let allow = list("allowValues");
            ensure!(
                (v["allowEmpty"] == true || !normalized.is_empty())
                    && !list("rejectValues").contains(&normalized)
                    && (allow.is_empty() || allow.contains(&normalized)),
                "{}",
                v["message"].as_str().unwrap_or("assertion failed")
            );
            Outcome::next(json!({"value":raw}))
        }
        "loop" => {
            ensure!(v["items"].is_array(), "loop expects a list");
            Outcome::Loop
        }
        "stop" => match configured_response(v)? {
            Some(response) => Outcome::Respond {
                value: json!({"response":response}),
                response,
                stop: true,
            },
            None => Outcome::Stop(v.clone()),
        },
        "delay" => {
            let until = if v["mode"] == "until" {
                date(&v["until"])?.max(0) as u64
            } else {
                let unit = match v["unit"].as_str() {
                    Some("seconds") => 1,
                    Some("minutes") => 60,
                    Some("hours") => 3600,
                    Some("days") => 86400,
                    _ => bail!("unknown duration unit"),
                };
                let amount = number(&v["amount"])?;
                ensure!(amount >= 0., "negative delay");
                c.now_ms
                    .saturating_add((amount * f64::from(unit) * 1000.) as u64)
            };
            if c.resume.is_some() || until <= c.now_ms {
                Outcome::next(json!({"resumedAt":iso(c.now_ms)?}))
            } else {
                Outcome::Wait {
                    kind: WaitKind::Delay,
                    resume_at: Some(until),
                }
            }
        }
        "waitForWebhook" | "approval" => {
            if let Some(data) = c.resume {
                if name == "approval" {
                    let body = data.get("body").unwrap_or(data);
                    let approved = body["approved"] == true || body["decision"] == "approve";
                    Outcome::next(
                        json!({"approved":approved,"reason":body["reason"],"decidedBy":body["decidedBy"],"decidedAt":body["decidedAt"].as_str().map(str::to_owned).unwrap_or(iso(c.now_ms)?)}),
                    )
                } else {
                    Outcome::next(data.clone())
                }
            } else {
                Outcome::Wait {
                    kind: if name == "approval" {
                        WaitKind::Approval
                    } else {
                        WaitKind::Webhook
                    },
                    resume_at: None,
                }
            }
        }
        _ => bail!("unknown built-in action"),
    })
}

pub(crate) fn iso(ms: u64) -> Result<String> {
    Ok(chrono::DateTime::from_timestamp_millis(ms.try_into()?)
        .context("invalid time")?
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}
