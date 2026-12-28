use crate::{
    CORE, Engine, Result, Run, Trigger, Value, Workflow, digest, duty::Outcome, json,
    redact::Known, sealed::Given,
};
use anyhow::{Context, anyhow, bail, ensure};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
};
use chrono::{
    DateTime, FixedOffset, NaiveDateTime, Offset, SecondsFormat, TimeDelta, TimeZone, Utc,
};
use chrono_tz::Tz;
use croner::{Cron, errors::CronError, parser::CronParser};
use ph_store::Commit;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

pub(crate) const SCHEDULES: &str = "workflow.schedules";

#[derive(Clone, Debug)]
enum Mode {
    Interval(u64),
    Cron(String, Box<Cron>),
}

#[derive(Clone, Copy, Debug)]
enum Zone {
    Named(Tz),
    Offset(FixedOffset),
}
impl Zone {
    fn at(&self, time: &NaiveDateTime) -> FixedOffset {
        match self {
            Self::Named(zone) => zone.offset_from_utc_datetime(time).fix(),
            Self::Offset(offset) => *offset,
        }
    }
    /// None if the clock leaves this time out.
    fn first(&self, local: &NaiveDateTime) -> Option<DateTime<Utc>> {
        match self {
            Self::Named(zone) => Some(zone.from_local_datetime(local).earliest()?.to_utc()),
            Self::Offset(offset) => Some((*local - *offset).and_utc()),
        }
    }
}
#[derive(Clone, Debug)]
pub struct Schedule {
    zone: Zone,
    /// The name of the zone in the config.
    timezone: String,
    mode: Mode,
}
/// The characters of a field that TypeScript takes. The parser takes more.
fn is_field(field: &str) -> bool {
    field.split(',').all(|part| {
        let mut pieces = part.split(['-', '/']);
        let first = pieces.next().unwrap_or_default();
        let name = |piece: &str| piece.chars().all(|c| c.is_ascii_alphanumeric());
        !first.is_empty()
            && first
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '*' | '?'))
            && pieces.all(|piece| !piece.is_empty() && name(piece))
    })
}
/// A cron expression with one space between its fields, and these fields.
fn split(text: &str) -> Result<(String, Vec<&str>)> {
    let fields: Vec<_> = text.split_whitespace().collect();
    let pattern = fields.join(" ");
    ensure!(
        fields.len() == 5,
        "Schedule: cron \"{pattern}\" must have exactly five fields (minute hour day month weekday)"
    );
    Ok((pattern, fields))
}
/// `+02`, `+0200` or `+02:00`, which `Intl` takes as well.
fn offset(name: &str) -> Option<FixedOffset> {
    let digits = name.strip_prefix(['+', '-'])?;
    let number = |text: &str, end: i32| {
        let digits = text.len() == 2 && text.bytes().all(|byte| byte.is_ascii_digit());
        let number = text.parse().ok().filter(|_| digits)?;
        (number < end).then_some(number)
    };
    let (hours, minutes) = digits.split_at_checked(2)?;
    let minutes = match minutes {
        "" => 0,
        minutes => number(minutes.strip_prefix(':').unwrap_or(minutes), 60)?,
    };
    let seconds = (number(hours, 24)? * 60 + minutes) * 60;
    match name.starts_with('-') {
        true => FixedOffset::west_opt(seconds),
        false => FixedOffset::east_opt(seconds),
    }
}
fn timezone(value: &Value) -> Result<(Zone, String)> {
    let name = match value {
        Value::Null => "UTC",
        Value::String(name) if name.is_empty() => "UTC",
        Value::String(name) => name,
        _ => bail!("Schedule: \"timezone\" must be an IANA name"),
    };
    let mut zones = chrono_tz::TZ_VARIANTS.iter();
    let zone = zones.find(|zone| zone.name().eq_ignore_ascii_case(name));
    let zone = zone.map(|zone| Zone::Named(*zone));
    let zone = zone.or_else(|| offset(name).map(Zone::Offset));
    let zone = zone.with_context(|| {
        format!("Schedule: unknown timezone \"{name}\" (use an IANA name such as Europe/Lisbon)")
    })?;
    Ok((zone, name.to_owned()))
}
/// Earlier versions took a `cron` without a `mode`. TypeScript refuses it.
fn lacks_mode(config: &Value) -> bool {
    config.get("mode").is_none() && config["cron"].is_string()
}
impl Schedule {
    /// The errors have the texts of TypeScript.
    pub fn parse(v: &Value) -> Result<Self> {
        ensure!(v.is_object(), "Schedule: the config must be an object");
        let zone = timezone(&v["timezone"])?;
        let mode = lacks_mode(v).then(|| json!("cron"));
        match mode.as_ref().or(v.get("mode")) {
            Some(mode) if mode == "interval" => {
                let every = &v["every"];
                let whole = every.as_f64().filter(|n| n.fract() == 0. && *n >= 1.);
                let n = every.as_u64().or(whole.map(|n| n as u64));
                let n = n.filter(|n| *n > 0).context(
                    "Schedule: \"every\" must be a whole number of at least 1 in interval mode",
                )?;
                let factor = match v["unit"].as_str() {
                    Some("minutes") => 60_000,
                    Some("hours") => 3_600_000,
                    Some("days") => 86_400_000,
                    _ => bail!("Schedule: \"unit\" must be one of minutes, hours, days"),
                };
                let n = n.checked_mul(factor);
                let n = n.context("Schedule: the interval is too large")?;
                Ok(Self::new(zone, Mode::Interval(n)))
            }
            Some(mode) if mode == "cron" => {
                let text = v["cron"].as_str().filter(|text| !text.trim().is_empty());
                let text = text.context("Schedule: \"cron\" is required in cron mode")?;
                let (pattern, fields) = split(text)?;
                if let Some(field) = fields.iter().find(|field| !is_field(field)) {
                    bail!("Schedule: cron \"{pattern}\" has an invalid field \"{field}\"");
                }
                Self::cron(pattern, zone)
            }
            Some(mode) => {
                bail!("Schedule: \"mode\" must be \"cron\" or \"interval\", not {mode}")
            }
            None => bail!("Schedule: \"mode\" is required (\"cron\" or \"interval\")"),
        }
    }
    fn new((zone, timezone): (Zone, String), mode: Mode) -> Self {
        Self {
            zone,
            timezone,
            mode,
        }
    }
    /// A day of the month and a day of the week must both match, as in
    /// TypeScript. Other programs take a day that matches one of them.
    fn cron(pattern: String, zone: (Zone, String)) -> Result<Self> {
        let parser = CronParser::builder().dom_and_dow(true).build();
        // The parser takes `?` only for days.
        let cron = parser.parse(&pattern.replace('?', "*"));
        let cron =
            cron.map_err(|error| anyhow!("Schedule: invalid cron \"{pattern}\": {error}"))?;
        Ok(Self::new(zone, Mode::Cron(pattern, Box::new(cron))))
    }
    /// What a piece asks for. TypeScript does not look at its fields first.
    pub(crate) fn of_piece(expression: &str, name: &str) -> Result<Self> {
        Self::cron(split(expression)?.0, timezone(&json!(name))?)
    }
    /// Whether earlier versions took a day that matches only one of two fields.
    fn has_both_days(&self) -> bool {
        let Mode::Cron(pattern, _) = &self.mode else {
            return false;
        };
        let fields: Vec<_> = pattern.split(' ').collect();
        [2, 4]
            .iter()
            .all(|day| !matches!(fields.get(*day), Some(&("*" | "?"))))
    }
    pub fn next(&self, from: u64) -> Result<u64> {
        match &self.mode {
            Mode::Interval(n) => from.checked_add(*n).context("schedule time overflow"),
            Mode::Cron(pattern, cron) => {
                let from = DateTime::from_timestamp_millis(from.try_into()?)
                    .context("schedule time out of range")?;
                // The clock on the wall, as if it was one without a change.
                let offset = self.zone.at(&from.naive_utc());
                let mut local = from.with_timezone(&offset).naive_local().and_utc();
                loop {
                    local = match cron.find_next_occurrence(&local, false) {
                        Err(CronError::TimeSearchLimitExceeded) => {
                            bail!("Schedule: cron \"{pattern}\" never fires")
                        }
                        next => next?,
                    };
                    let next = self.instant(local.naive_utc());
                    // The clock can show an hour twice, and the first one counts.
                    if next > from {
                        return Ok(next.timestamp_millis().try_into()?);
                    }
                }
            }
        }
    }
    /// When the clock shows this time. A time that it leaves out comes as much
    /// later as the clock goes ahead, as in TypeScript.
    fn instant(&self, local: NaiveDateTime) -> DateTime<Utc> {
        self.zone.first(&local).unwrap_or_else(|| {
            let before = local - TimeDelta::days(1);
            (local - self.zone.at(&before)).and_utc()
        })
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
        let mut v =
            json!({"scheduledFor":iso(scheduled)?,"firedAt":iso(now)?,"timezone":self.timezone});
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

pub(crate) fn validate(flow: &Workflow) -> Result<()> {
    let trigger = flow.definition.trigger.as_ref();
    let Some(t) = trigger.filter(|t| t.piece_name == CORE) else {
        return Ok(());
    };
    match t.trigger_name.as_str() {
        "schedule" => {
            Schedule::parse(&t.config)?.next(1_700_000_000_000)?;
            if lacks_mode(&t.config) {
                tracing::warn!(
                    workflow = flow.id,
                    "the schedule of this workflow has no \"mode\" and counts as \"cron\". TypeScript refuses it, so set \"mode\": \"cron\""
                );
            }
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
    /// The document of this workflow was deleted.
    pub(crate) async fn forget_triggers(&self, flow: &str) -> Result<()> {
        let mut batch = Commit::default();
        batch.delete(SCHEDULES, flow).delete(ADDRESSES, flow);
        self.store.commit(batch).await?;
        Ok(())
    }
    /// The workflows that start by a schedule.
    pub(crate) fn scheduled(&self) -> Vec<String> {
        let flows = self.flows().into_iter();
        let flows = flows.filter(|flow| schedule_trigger(flow).is_some());
        flows.map(|flow| flow.id.clone()).collect()
    }
    /// Start the run of a schedule if it is due, and tell when the next one is.
    /// One schedule that fails must not hold up the others, so each has its own
    /// result. `rests` names those to skip.
    pub(crate) async fn schedule_of(
        &self,
        id: &str,
        parked: &BTreeSet<String>,
        rests: impl Fn(&str) -> bool,
    ) -> Option<Outcome> {
        let flow = self.flow(id)?;
        let trigger = schedule_trigger(&flow)?;
        let name = format!("schedule {id}");
        if parked.contains(id) || rests(&name) {
            return None;
        }
        let next = self.schedule(id, trigger).await;
        Some((name, next.map(Some)))
    }
    async fn schedule(&self, flow: &str, t: &Trigger) -> Result<u64> {
        let s = Schedule::parse(&t.config)?;
        // A document that was enabled again starts its schedule again.
        let former = match self.entry(flow) {
            Some(entry) => digest(&(t, entry.enabled.as_ref().map(|(id, _)| id)))?,
            None => digest(t)?,
        };
        // An earlier version can have stored a day that no longer matches.
        let version = match s.has_both_days() {
            true => digest(&(&former, "both days"))?,
            false => former.clone(),
        };
        let counts = |slot: &Slot| {
            let matches = || s.next(slot.next.saturating_sub(1)).ok() == Some(slot.next);
            slot.version == version || (slot.version == former && matches())
        };
        // Persist the exact payload time before delivery. Recovery can
        // always reconstruct the same request for an already claimed slot.
        for _ in 0..4 {
            let row = self.store.get(SCHEDULES, flow).await?;
            let prior: Option<Slot> = row.value.map(serde_json::from_value).transpose()?;
            let now = self.store.now_ms().await?;
            let mut repeat = false;
            let next = if let Some(mut slot) = prior.filter(counts) {
                if slot.next > now {
                    return Ok(slot.next);
                }
                if let Some(fired) = slot.started {
                    let id = format!("schedule/{}/{}", slot.version, slot.next);
                    self.fire(flow, &id, s.payload(slot.next, fired)?).await?;
                    slot.next = s.after(slot.next, now)?;
                    slot.version.clone_from(&version);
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
            change
                .guard(SCHEDULES, flow, row.revision)
                .put(SCHEDULES, flow, json!(next));
            match self.store.commit(change).await {
                Ok(_) if !repeat => return Ok(next.next),
                Ok(_) => {}
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
            }
        }
        // Somebody else changes it now, so look again soon.
        Ok(0)
    }
}
fn schedule_trigger(flow: &Workflow) -> Option<&Trigger> {
    let trigger = flow.definition.trigger.as_ref()?;
    let schedules = trigger.piece_name == CORE && trigger.trigger_name == "schedule";
    schedules.then_some(trigger)
}

/// A number, or text with a number, as TypeScript reads the forms of its
/// editor. Every other value counts as absent.
fn number<'de, D: serde::Deserializer<'de>>(from: D) -> std::result::Result<Option<f64>, D::Error> {
    let value = Value::deserialize(from)?;
    let text = || value.as_str()?.trim().parse::<f64>().ok();
    Ok(value.as_f64().or_else(text).filter(|n| !n.is_nan()))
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
    #[serde(default, deserialize_with = "number")]
    tolerance_seconds: Option<f64>,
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
        ensure!(
            self.tolerance_seconds
                .is_none_or(|n| n.is_finite() && n >= 0.),
            "invalid tolerance of a webhook"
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
                    now.abs_diff(seconds.saturating_mul(1000)) as f64
                        <= self.tolerance_seconds.unwrap_or(300.) * 1000.,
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

    #[serde(default, deserialize_with = "number")]
    response_status: Option<f64>,
    response_mode: Option<String>,
    #[serde(default)]
    dedupe_field: Value,
    #[serde(default)]
    challenge_field: Value,
    #[serde(default, deserialize_with = "number")]
    dedupe_ttl_seconds: Option<f64>,
}
impl Webhook {
    fn parse(v: &Value) -> Result<Self> {
        let h: Self = serde_json::from_value(v.clone())?;
        if !h.open() {
            let secret = h.secret_ref.as_deref().unwrap_or_default();
            ensure!(!secret.is_empty(), "missing webhook connection");
            h.verification.validate()?;
        }
        ensure!(
            h.dedupe_ttl_seconds.is_none_or(|n| n.is_finite() && n > 0.),
            "dedupeTtlSeconds of a webhook must be a positive number"
        );
        h.dedupe()?;
        h.challenge()?;
        ensure!(
            h.response_mode
                .as_deref()
                .is_none_or(|v| matches!(v, "async" | "sync"))
                && h.response_status
                    .is_none_or(|s| s.fract() == 0. && (200. ..=599.).contains(&s)),
            "invalid webhook response"
        );
        Ok(h)
    }
    /// Which event a delivery reports.
    fn dedupe(&self) -> Result<Option<Field>> {
        Field::parse(&self.dedupe_field)
    }
    fn challenge(&self) -> Result<Option<Field>> {
        Field::parse(&self.challenge_field)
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
    /// Start a run for a delivery. None if the same event came within `ttl`.
    async fn receive(
        &self,
        flow: &str,
        event: Option<String>,
        ttl: Duration,
        given: Given,
    ) -> Result<Option<Run>> {
        // Equal deliveries can be two events. Only the author knows the field
        // that tells them apart.
        let Some(event) = event else {
            let delivery = format!("webhook/{}", uuid::Uuid::new_v4());
            return self.fire_with(flow, &delivery, given).await.map(Some);
        };
        let delivery = format!("webhook/{}", digest(&event)?);
        self.fire_once(flow, &delivery, ttl, given).await
    }
    /// The path of a workflow's own webhook. A webhook that checks no
    /// signature gets a random part, which stays the same across restarts.
    pub(crate) async fn webhook_path(&self, flow: &str) -> Result<Option<String>> {
        match &self.workflow(flow)?.definition.trigger {
            Some(trigger) => self.webhook_path_of(flow, trigger).await,
            None => Ok(None),
        }
    }
    pub(crate) async fn webhook_path_of(&self, flow: &str, t: &Trigger) -> Result<Option<String>> {
        if t.piece_name != CORE || t.trigger_name != "webhook" {
            return Ok(None);
        }
        let path = format!("/workflows/{flow}/webhook");
        if !Webhook::parse(&t.config)?.open() {
            return Ok(Some(path));
        }
        Ok(Some(format!("{path}/{}", self.address(flow).await?)))
    }
    /// The random part of the addresses of a workflow.
    pub(crate) async fn address(&self, flow: &str) -> Result<String> {
        loop {
            let row = self.store.get(ADDRESSES, flow).await?;
            if let Some(token) = row.value.as_ref().and_then(Value::as_str) {
                return Ok(token.to_owned());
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
    // Somebody can have disabled the workflow a moment ago.
    engine
        .follow()
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let flow = engine.flow(&id);
    let trigger = flow
        .as_ref()
        .and_then(|flow| flow.definition.trigger.as_ref());
    let live = trigger.filter(|t| t.piece_name == CORE && t.trigger_name == "webhook");
    // Else only the test of a draft can use the delivery.
    let config = live.map(|t| t.config.clone());
    let config = config.or_else(|| engine.previews.webhook(&id));
    let config = config.ok_or(StatusCode::NOT_FOUND)?;
    let hook = Webhook::parse(&config).map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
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
    let invalid = |_| StatusCode::SERVICE_UNAVAILABLE;
    let mut sent = (*ph_api::Headers::with_credentials(&headers)).clone();
    let read = |field: Field| field.read(&sent, &value, &query);
    // The sender is checking that this address is ours, not reporting an event.
    if let Some(challenge) = hook.challenge().map_err(invalid)?.and_then(read) {
        return Ok((StatusCode::OK, challenge).into_response());
    }
    let event = hook.dedupe().map_err(invalid)?.and_then(read);
    let proof = (!hook.open()).then(|| hook.verification.header());
    redact_headers(&mut sent, proof);
    let payload = json!({"method":method.as_str(),"path":format!("/workflows/{id}/webhook"),"body":value,"headers":sent,"queryParams":query});
    let known = secret.map_or_else(Known::default, |secret| secret.known().clone());
    let copy = known.value(&payload);
    let sync = hook.response_mode.as_deref() == Some("sync");
    let usual = if sync { 200. } else { 202. };
    let status = StatusCode::from_u16(hook.response_status.unwrap_or(usual) as u16)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if live.is_none() {
        engine.previews.deliver(&id, copy);
        return Ok(status.into_response());
    }
    let ttl = hook.dedupe_ttl_seconds.unwrap_or(300.);
    let ttl = Duration::try_from_secs_f64(ttl).unwrap_or(Duration::MAX);
    let given = Given::new(payload, known);
    let fired = engine.receive(&id, event, ttl, given).await;
    if !matches!(fired, Ok(None)) {
        engine.previews.deliver(&id, copy);
    }
    let run = match fired {
        Ok(Some(run)) => run,
        // The sender did its part, so it must not try again.
        Ok(None) => return Ok(StatusCode::OK.into_response()),
        Err(error) => return Err(crate::http::refusal(&error)),
    };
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
/// Where a sender puts a value.
enum Field {
    Header(String),
    /// A path with dots into the body.
    Body(String),
    /// A query parameter, or else a field at the top of the body.
    Name(String),
}
impl Field {
    /// `header:x`, `body:x.y`, a plain name, or an object with `header` or
    /// `body`. Any other colon belongs to the name.
    fn parse(value: &Value) -> Result<Option<Self>> {
        let text = |value: &Value| {
            let text = value.as_str().unwrap_or_default().trim();
            (!text.is_empty()).then(|| text.to_owned())
        };
        if value.is_object() {
            return match (text(&value["header"]), text(&value["body"])) {
                (Some(name), _) => Ok(Some(Self::Header(name))),
                (None, Some(path)) => Ok(Some(Self::Body(path))),
                _ => bail!("a field of a webhook must name either \"header\" or \"body\""),
            };
        }
        let Some(name) = text(value) else {
            return Ok(None);
        };
        let source = name.split_once(':').and_then(|(source, rest)| {
            let source = source.trim_end().to_ascii_lowercase();
            Some((source, text(&json!(rest))?))
        });
        Ok(Some(match source {
            Some((source, name)) if source == "header" => Self::Header(name),
            Some((source, path)) if source == "body" => Self::Body(path),
            _ => Self::Name(name),
        }))
    }
    fn read(
        &self,
        headers: &BTreeMap<String, String>,
        body: &Value,
        query: &BTreeMap<String, String>,
    ) -> Option<String> {
        let given = |text: &String| (!text.is_empty()).then(|| text.clone());
        let scalar = |value: &Value| match value {
            Value::String(text) => given(text),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        };
        match self {
            Self::Header(name) => given(headers.get(&name.to_ascii_lowercase())?),
            Self::Body(path) => {
                let mut value = body;
                for part in path.split('.') {
                    value = match value {
                        Value::Array(items) => items.get(part.parse::<usize>().ok()?)?,
                        value => value.get(part)?,
                    };
                }
                scalar(value)
            }
            Self::Name(name) => query
                .get(name)
                .and_then(given)
                .or_else(|| scalar(body.get(name)?)),
        }
    }
}
/// Headers with a credential, which has no place in a run history or a log.
const CREDENTIALS: [&str; 10] = [
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-webhook-token",
    "x-signature",
    "x-hub-signature",
    "x-hub-signature-256",
    "stripe-signature",
];
/// Replace the credentials in the headers of a delivery, as TypeScript does.
/// `proof` is the header that the sender was verified with.
pub fn redact_headers(headers: &mut BTreeMap<String, String>, proof: Option<&str>) {
    for (name, value) in headers {
        let proves = proof.is_some_and(|proof| proof.eq_ignore_ascii_case(name));
        if proves || CREDENTIALS.contains(&name.as_str()) {
            *value = "[redacted]".into();
        }
    }
}
