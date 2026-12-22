use crate::{CORE, Engine, Result, Trigger, Value, digest, json};
use anyhow::{Context, bail, ensure};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
};
use chrono::{DateTime, SecondsFormat};
use chrono_tz::Tz;
use croner::Cron;
use ph_store::Commit;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub(crate) const SCHEDULES: &str = "workflow.schedules";

#[derive(Clone, Debug)]
enum Mode {
    Interval(u64),
    Cron(String, Box<Cron>),
}

#[derive(Clone, Debug)]
pub struct Schedule {
    timezone: Tz,
    mode: Mode,
}
impl Schedule {
    pub fn parse(v: &Value) -> Result<Self> {
        let timezone = v["timezone"].as_str().unwrap_or("UTC").parse::<Tz>()?;
        let mode = match v["mode"].as_str().unwrap_or("cron") {
            "interval" => {
                let n = v["every"]
                    .as_u64()
                    .filter(|n| *n > 0)
                    .context("positive schedule interval required")?;
                let factor = match v["unit"].as_str() {
                    Some("minutes") => 60_000,
                    Some("hours") => 3_600_000,
                    Some("days") => 86_400_000,
                    _ => bail!("unsupported schedule unit"),
                };
                Mode::Interval(
                    n.checked_mul(factor)
                        .context("schedule interval too large")?,
                )
            }
            "cron" => {
                let s = v["cron"].as_str().context("missing cron expression")?;
                ensure!(
                    s.split_whitespace().count() == 5,
                    "expected five fields in a cron expression"
                );
                Mode::Cron(s.to_string(), Box::new(s.parse()?))
            }
            _ => bail!("unsupported schedule kind"),
        };
        Ok(Self { timezone, mode })
    }
    pub fn next(&self, from: u64) -> Result<u64> {
        match &self.mode {
            Mode::Interval(n) => from.checked_add(*n).context("schedule time overflow"),
            Mode::Cron(_, cron) => {
                let local = DateTime::from_timestamp_millis(from.try_into()?)
                    .context("schedule time out of range")?
                    .with_timezone(&self.timezone);
                Ok(cron
                    .find_next_occurrence(&local, false)?
                    .timestamp_millis()
                    .try_into()?)
            }
        }
    }
    pub fn after(&self, scheduled: u64, now: u64) -> Result<u64> {
        if let Mode::Interval(_) = self.mode
            && let next = self.next(scheduled)?
            && next > now
        {
            return Ok(next);
        }
        self.next(now)
    }
    pub(crate) fn payload(&self, scheduled: u64, now: u64) -> Result<Value> {
        let iso = |n: u64| -> Result<String> {
            Ok(DateTime::from_timestamp_millis(n.try_into()?)
                .context("invalid time")?
                .to_rfc3339_opts(SecondsFormat::Millis, true))
        };
        let mut v = json!({"scheduledFor":iso(scheduled)?,"firedAt":iso(now)?,"timezone":self.timezone.name()});
        match &self.mode {
            Mode::Interval(n) => v["everyMs"] = json!(n),
            Mode::Cron(s, _) => v["cron"] = json!(s),
        }
        Ok(v)
    }
}
#[derive(Serialize, Deserialize)]
struct Slot {
    version: String,
    next: u64,
    started: Option<u64>,
}

pub(crate) fn validate(trigger: &Option<Trigger>) -> Result<()> {
    let Some(t) = trigger.as_ref().filter(|t| t.piece_name == CORE) else {
        return Ok(());
    };
    match t.trigger_name.as_str() {
        "schedule" => {
            Schedule::parse(&t.config)?.next(1_700_000_000_000)?;
        }
        "webhook" => {
            Webhook::parse(&t.config)?;
        }
        "manual" => {}
        _ => bail!("unknown core workflow trigger"),
    }
    Ok(())
}
impl Engine {
    pub(crate) async fn schedules(&self) -> Result<()> {
        let parked = self.parked().await?;
        for flow in self.flows.values() {
            let Some(t) = flow
                .definition
                .trigger
                .as_ref()
                .filter(|t| t.piece_name == CORE && t.trigger_name == "schedule")
            else {
                continue;
            };
            if parked.contains(&flow.id) {
                continue;
            }
            let s = Schedule::parse(&t.config)?;
            let version = digest(t)?;
            // Persist the exact payload time before delivery. Recovery can
            // always reconstruct the same request for an already claimed slot.
            for _ in 0..4 {
                let row = self.store.get(SCHEDULES, &flow.id).await?;
                let prior: Option<Slot> = row.value.map(serde_json::from_value).transpose()?;
                let now = self.store.now_ms().await?;
                let mut repeat = false;
                let next = if let Some(mut slot) = prior.filter(|p| p.version == version) {
                    if slot.next > now {
                        break;
                    }
                    if let Some(fired) = slot.started {
                        let id = format!("schedule/{version}/{}", slot.next);
                        self.fire(&flow.id, &id, s.payload(slot.next, fired)?)
                            .await?;
                        slot.next = s.after(slot.next, now)?;
                        slot.started = None;
                    } else {
                        slot.started = Some(now);
                        repeat = true;
                    }
                    slot
                } else {
                    Slot {
                        version: version.clone(),
                        next: s.next(now)?,
                        started: None,
                    }
                };
                let mut change = Commit::default();
                change.guard(SCHEDULES, &flow.id, row.revision).put(
                    SCHEDULES,
                    &flow.id,
                    json!(next),
                );
                match self.store.commit(change).await {
                    Ok(_) if !repeat => break,
                    Ok(_) => {}
                    Err(e) if e.is_conflict() => continue,
                    Err(e) => return Err(e.into()),
                }
            }
        }
        Ok(())
    }
}

/// Shared wire formats for authenticated workflow and package deliveries.
/// The secret is supplied at verification time and is never serialized.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookVerification {
    scheme: String,
    header: Option<String>,
    algorithm: Option<String>,
    encoding: Option<String>,
    prefix: Option<String>,
    tolerance_seconds: Option<u64>,
}
impl WebhookVerification {
    fn validate(&self) -> Result<()> {
        ensure!(
            matches!(
                self.scheme.as_str(),
                "token" | "hmac" | "hmac-prefixed" | "hmac-timestamped"
            ),
            "webhooks require an authenticated scheme"
        );
        ensure!(
            matches!(self.encoding.as_deref(), None | Some("hex" | "base64"))
                && matches!(
                    self.algorithm.as_deref(),
                    None | Some("sha1" | "sha256" | "sha512")
                ),
            "invalid webhook signature format"
        );
        axum::http::HeaderName::try_from(self.header())?;
        Ok(())
    }
    pub fn header(&self) -> &str {
        self.header
            .as_deref()
            .unwrap_or(match self.scheme.as_str() {
                "token" => "x-webhook-token",
                "hmac-prefixed" => "x-hub-signature-256",
                "hmac-timestamped" => "stripe-signature",
                _ => "x-signature",
            })
    }
    pub fn verify(&self, key: &[u8], raw: &[u8], header: &str, now: u64) -> Result<()> {
        use base64::{Engine as _, engine::general_purpose::STANDARD};
        use hmac::{Hmac, Mac};
        use subtle::ConstantTimeEq;
        self.validate()?;
        ensure!(!key.is_empty(), "missing webhook secret");
        if self.scheme == "token" {
            ensure!(bool::from(header.as_bytes().ct_eq(key)), "invalid token");
            return Ok(());
        }
        let alg = self.algorithm.as_deref().unwrap_or("sha256");
        let header = header.trim();
        let mut data = vec![];
        let signatures = match self.scheme.as_str() {
            "hmac-prefixed" => {
                let default = format!("{alg}=");
                let prefix = self.prefix.as_deref().unwrap_or(&default);
                let label = header
                    .get(..prefix.len())
                    .context("missing signature prefix")?;
                ensure!(
                    if self.encoding.as_deref() == Some("base64") {
                        label == prefix
                    } else {
                        label.eq_ignore_ascii_case(prefix)
                    },
                    "invalid signature prefix"
                );
                vec![&header[prefix.len()..]]
            }
            "hmac-timestamped" => {
                let items = header
                    .split(',')
                    .filter_map(|s| s.trim().split_once('=').map(|(k, v)| (k.trim(), v.trim())))
                    .collect::<Vec<_>>();
                let times = items.iter().filter(|(k, _)| *k == "t").collect::<Vec<_>>();
                ensure!(times.len() == 1, "missing or repeated webhook timestamp");
                let timestamp = times[0].1;
                let seconds = timestamp.parse::<u64>()?;
                ensure!(
                    now.abs_diff(seconds.saturating_mul(1000))
                        <= self.tolerance_seconds.unwrap_or(300).saturating_mul(1000),
                    "expired webhook"
                );
                data.extend_from_slice(seconds.to_string().as_bytes());
                data.push(b'.');
                items
                    .into_iter()
                    .filter_map(|(k, v)| (k == "v1").then_some(v))
                    .collect()
            }
            _ => vec![header],
        };
        data.extend_from_slice(raw);
        ensure!(signatures.len() <= 16, "too many signature candidates");
        let mut matched = false;
        for text in signatures {
            let bytes = if self.encoding.as_deref() == Some("base64") {
                STANDARD.decode(text).ok()
            } else {
                hex::decode(text).ok()
            };
            let Some(sig) = bytes else { continue };
            macro_rules! valid {
                ($algorithm:ty) => {{
                    let mut mac = Hmac::<$algorithm>::new_from_slice(key)?;
                    mac.update(&data);
                    mac.verify_slice(&sig).is_ok()
                }};
            }
            let ok = match alg {
                "sha1" => valid!(sha1::Sha1),
                "sha512" => valid!(sha2::Sha512),
                _ => valid!(sha2::Sha256),
            };
            matched |= ok;
        }
        ensure!(matched, "invalid webhook signature");
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Webhook {
    #[serde(flatten)]
    verification: WebhookVerification,
    secret_ref: Option<String>,

    methods: Option<Value>,

    response_status: Option<u16>,
    response_mode: Option<String>,
    dedupe_field: Option<Value>,
    challenge_field: Option<Value>,
    dedupe_ttl_seconds: Option<u64>,
}
impl Webhook {
    fn parse(v: &Value) -> Result<Self> {
        let h: Self = serde_json::from_value(v.clone())?;
        if !h.open() {
            let secret = h.secret_ref.as_deref().unwrap_or_default();
            ensure!(!secret.is_empty(), "missing webhook connection");
            h.verification.validate()?;
        }
        ensure!(h.dedupe_ttl_seconds != Some(0), "invalid webhook interval");
        ensure!(
            h.response_mode
                .as_deref()
                .is_none_or(|v| matches!(v, "async" | "sync"))
                && h.response_status.is_none_or(|s| (200..=599).contains(&s)),
            "invalid webhook response"
        );
        Ok(h)
    }
    /// Nothing is signed. Knowing the address is the only proof.
    fn open(&self) -> bool {
        self.verification.scheme == "none"
    }
    fn accepts(&self, m: &Method) -> bool {
        let ok = |s: &Value| s.as_str().is_some_and(|s| s == "ANY" || s == m.as_str());
        self.methods
            .as_ref()
            .is_none_or(|v| ok(v) || v.as_array().is_some_and(|items| items.iter().any(ok)))
    }
}

const ADDRESSES: &str = "workflow.webhooks";
impl Engine {
    /// The path of a workflow's own webhook. A webhook that checks no
    /// signature gets a random part, which stays the same across restarts.
    pub(crate) async fn webhook_path(&self, flow: &str) -> Result<Option<String>> {
        let trigger = self.workflow(flow)?.definition.trigger.as_ref();
        let Some(t) = trigger.filter(|t| t.piece_name == CORE && t.trigger_name == "webhook")
        else {
            return Ok(None);
        };
        let path = format!("/workflows/{flow}/webhook");
        if !Webhook::parse(&t.config)?.open() {
            return Ok(Some(path));
        }
        loop {
            let row = self.store.get(ADDRESSES, flow).await?;
            if let Some(token) = row.value.as_ref().and_then(Value::as_str) {
                return Ok(Some(format!("{path}/{token}")));
            }
            let mut commit = ph_store::Commit::default();
            commit.guard(ADDRESSES, flow, row.revision).put(
                ADDRESSES,
                flow,
                json!(crate::links::random_token()),
            );
            match self.store.commit(commit).await {
                Err(e) if !e.is_conflict() => return Err(e.into()),
                _ => {}
            }
        }
    }
}

/// Separate route registration keeps network-triggered work opt-in. A sender
/// proves itself with a signature, or with an address nobody can guess.
/// Failures don't say what was wrong.
pub fn webhooks(engine: Engine) -> Router {
    Router::new()
        .route("/workflows/{id}/webhook", any(receive))
        .route("/workflows/{id}/webhook/{token}", any(receive))
        .merge(crate::http::routes())
        .layer(DefaultBodyLimit::max(engine.limits.input_bytes))
        .with_state(engine)
}
#[derive(Deserialize)]
struct Address {
    id: String,
    token: Option<String>,
}
async fn verified(
    engine: &Engine,
    Address { id, token }: &Address,
    hook: &Webhook,
    headers: &HeaderMap,
    body: &[u8],
    now: u64,
) -> std::result::Result<Option<crate::Secret>, StatusCode> {
    let denied = StatusCode::UNAUTHORIZED;
    if hook.open() {
        use subtle::ConstantTimeEq;
        let row = engine
            .store
            .get(ADDRESSES, id)
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let known = row.value.as_ref().and_then(Value::as_str).ok_or(denied)?;
        let given = token.as_deref().unwrap_or_default();
        return if known.as_bytes().ct_eq(given.as_bytes()).into() {
            Ok(None)
        } else {
            Err(denied)
        };
    }
    let mut proofs = headers.get_all(hook.verification.header()).iter();
    let (Some(proof), None, None) = (proofs.next(), proofs.next(), token) else {
        return Err(denied);
    };
    let secret = engine
        .secrets
        .resolve(id, CORE, hook.secret_ref.as_deref().unwrap_or_default())
        .await
        .map_err(|_| denied)?;
    hook.verification
        .verify(
            secret.expose().as_bytes(),
            body,
            proof.to_str().map_err(|_| denied)?,
            now,
        )
        .map_err(|_| denied)?;
    Ok(Some(secret))
}
async fn receive(
    State(engine): State<Engine>,
    Path(address): Path<Address>,
    method: Method,
    headers: HeaderMap,
    Query(query): Query<BTreeMap<String, String>>,
    body: Bytes,
) -> std::result::Result<Response, StatusCode> {
    let id = address.id.clone();
    let t = engine
        .workflow(&id)
        .ok()
        .and_then(|f| f.definition.trigger.as_ref())
        .filter(|t| t.piece_name == CORE && t.trigger_name == "webhook")
        .ok_or(StatusCode::NOT_FOUND)?;
    let hook = Webhook::parse(&t.config).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    if !hook.accepts(&method) {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    let now = engine
        .store
        .now_ms()
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let secret = verified(&engine, &address, &hook, &headers, &body, now).await?;
    let value = crate::http::body_value(&headers, &body);
    // A body that claims to be JSON, or claims nothing, has to be JSON.
    let kind = headers.get("content-type").map(|v| v.as_bytes());
    if value.is_string()
        && kind.is_none_or(|kind| String::from_utf8_lossy(kind).contains("json"))
        && serde_json::from_slice::<serde::de::IgnoredAny>(&body).is_err()
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    // The sender is checking that this address is ours, not reporting an event.
    if let Some(field) = &hook.challenge_field
        && let Some(challenge) = field_value(field, &headers, &value, &query)
    {
        return Ok((StatusCode::OK, challenge).into_response());
    }
    let event_id = if let Some(field) = &hook.dedupe_field {
        field_value(field, &headers, &value, &BTreeMap::new())
            .filter(|_| {
                !field_name(field)
                    .is_some_and(|(_, name)| name.eq_ignore_ascii_case(hook.verification.header()))
            })
            .ok_or(StatusCode::BAD_REQUEST)?
    } else {
        let window = (now / 1000) / hook.dedupe_ttl_seconds.unwrap_or(300);
        digest(&(window, method.as_str(), &query, &value)).map_err(|_| StatusCode::BAD_REQUEST)?
    };
    let delivery = format!(
        "webhook/{}",
        digest(&event_id).map_err(|_| StatusCode::BAD_REQUEST)?
    );
    let mut safe_headers = BTreeMap::new();
    for name in ["content-type", "content-language", "user-agent"] {
        if !name.eq_ignore_ascii_case(hook.verification.header())
            && let Some(v) = headers.get(name).and_then(|v| v.to_str().ok())
        {
            safe_headers.insert(name, v);
        }
    }
    let mut payload = json!({"method":method.as_str(),"path":format!("/workflows/{id}/webhook"),"body":value,"headers":safe_headers,"queryParams":query});
    if let Some(secret) = secret {
        secret.scrub(&mut payload);
    }
    engine.previews.deliver(&id, payload.clone());
    let run = match engine.fire(&id, &delivery, payload).await {
        Ok(run) => run,
        // Refused on purpose. A sender should not treat it as an outage.
        Err(_) if engine.parked().await.is_ok_and(|p| p.contains(&id)) => {
            return Err(StatusCode::CONFLICT);
        }
        Err(_) => return Err(StatusCode::SERVICE_UNAVAILABLE),
    };
    let sync = hook.response_mode.as_deref() == Some("sync");
    let status = StatusCode::from_u16(hook.response_status.unwrap_or(if sync { 200 } else { 202 }))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if sync {
        let run = engine
            .held(&run.id, run.leg)
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        return Ok(crate::http::run_reply(run.as_ref(), status));
    }
    let body = Json(json!({"runId":run.id,"status":run.status}));
    Ok((status, body).into_response())
}
/// Where a sender puts a value: `header:x`, `body:x`, or a name that is a
/// query parameter or a field of the body.
fn field_name(field: &Value) -> Option<(&str, &str)> {
    if let Some(name) = field.as_str() {
        return Some(match name.split_once(':') {
            Some((source, name)) if matches!(source.trim(), "header" | "body") => {
                (source.trim(), name.trim())
            }
            _ => ("", name),
        });
    }
    let named = |source: &'static str| Some((source, field[source].as_str()?));
    named("header").or_else(|| named("body"))
}
fn field_value(
    field: &Value,
    headers: &HeaderMap,
    body: &Value,
    query: &BTreeMap<String, String>,
) -> Option<String> {
    let (source, name) = field_name(field)?;
    let in_body = || match &body[name] {
        Value::String(text) => Some(text.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    };
    match source {
        "header" => headers.get(name)?.to_str().ok().map(str::to_owned),
        "body" => in_body(),
        _ => query.get(name).cloned().or_else(in_body),
    }
    .filter(|value| !value.is_empty())
}
