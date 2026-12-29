use super::*;
use axum::extract::Path;
use ph_api::{PackageService, async_trait};
use ph_store::{Commit, Store};
use ph_workflow::WebhookVerification;
use sha2::{Digest, Sha256};

const ENDPOINTS: &str = "switchboard.webhooks";
const TOKENS: &str = "switchboard.webhook-tokens";
const DELIVERIES: &str = "switchboard.webhook-deliveries";

fn required<'a>(input: &'a Value, k: &str) -> Result<&'a str> {
    input[k]
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= 4096)
        .context("missing webhook field")
}
fn digest(bytes: &str) -> String {
    hex::encode(Sha256::digest(bytes.as_bytes()))
}

#[derive(Clone)]
pub struct WebhookStore {
    store: Arc<dyn Store>,
    base: String,
}
impl WebhookStore {
    pub(crate) fn new(host: &Host) -> Self {
        Self {
            store: host.reactor.store().clone(),
            base: format!(
                "{}{}/webhooks",
                host.trust.public().unwrap_or(""),
                host.prefix
            ),
        }
    }
    fn display(&self, row: &Value, list: bool) -> Result<Value> {
        let token = required(row, "token")?;
        let mut item = json!({"token":token,"url":format!("{}/{token}",self.base),"createdAt":row["createdAt"]});
        if list {
            item["key"] = row["key"].clone();
        }
        Ok(item)
    }

    async fn find(&self, token: &str) -> Result<Option<Value>> {
        if token.len() != 32
            || !token
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        {
            return Ok(None);
        }
        let Some(row) = self.store.get(TOKENS, token).await?.value else {
            return Ok(None);
        };
        let key = row.as_str().context("bad webhook reference")?;
        Ok(self
            .store
            .get(ENDPOINTS, key)
            .await?
            .value
            .filter(|record| record["token"] == token))
    }

    // Each partition expires independently on access. The durable record
    // count is bounded by 256 per endpoint regardless of event volume.
    async fn claim(&self, token: &str, id: &str, ttl: u64) -> Result<Option<Claim>> {
        let hash = digest(id);
        let partition = format!("{}:{}", token, &hash[..2]);
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        for _ in 0..16 {
            let record = self.store.get(DELIVERIES, &partition).await?;
            let mut items = record.value.unwrap_or(json!({}));
            let map = items
                .as_object_mut()
                .context("bad webhook delivery table")?;
            let now = self.store.now_ms().await?;
            map.retain(|_, v| v["until"].as_u64().unwrap_or(0) > now);
            if map.contains_key(&hash) {
                return Ok(None);
            }
            ensure!(map.len() < 4096, "webhook delivery window full");
            map.insert(
                hash.clone(),
                json!({"until":now.saturating_add(ttl.saturating_mul(1000)),"nonce":nonce}),
            );
            let mut batch = Commit::default();
            batch
                .guard(DELIVERIES, &partition, record.revision)
                .put(DELIVERIES, &partition, items);
            match self.store.commit(batch).await {
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
                Ok(_) => {
                    return Ok(Some(Claim {
                        partition,
                        hash,
                        nonce,
                    }));
                }
            }
        }
        anyhow::bail!("webhook delivery contention")
    }
    async fn release(&self, claim: Claim) -> Result<()> {
        for _ in 0..16 {
            let record = self.store.get(DELIVERIES, &claim.partition).await?;
            let Some(mut items) = record.value else {
                return Ok(());
            };
            if items[&claim.hash]["nonce"] != claim.nonce {
                return Ok(());
            }
            let map = items.as_object_mut().context("bad delivery table")?;
            map.remove(&claim.hash);
            let mut batch = Commit::default();
            batch.guard(DELIVERIES, &claim.partition, record.revision);
            if map.is_empty() {
                batch.delete(DELIVERIES, &claim.partition);
            } else {
                batch.put(DELIVERIES, &claim.partition, items);
            }
            match self.store.commit(batch).await {
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
                Ok(_) => return Ok(()),
            }
        }
        anyhow::bail!("webhook delivery contention")
    }
}
struct Claim {
    partition: String,
    hash: String,
    nonce: String,
}

#[async_trait]
impl PackageService for WebhookStore {
    async fn call(
        &self,
        ctx: &RequestContext,
        method: &str,
        input: Value,
        write: bool,
    ) -> Result<Value> {
        ensure!(ctx.is_admin()?, ph_sdk::Fault::FORBIDDEN);
        let owner = required(&input, "owner")?;
        let name = required(&input, "name")?;
        ensure!(
            valid_namespace(owner) && valid_namespace(name),
            "invalid webhook registration"
        );
        let prefix = format!("{owner}:{name}:");
        if method == "list" {
            let mut after = None;
            let mut rows = vec![];
            loop {
                let items = self
                    .store
                    .scan(ENDPOINTS, &prefix, after.as_deref(), 500)
                    .await?;
                for item in &items {
                    rows.push(self.display(&item.value, true)?);
                }
                if items.len() < 500 {
                    break;
                }
                after = items.last().map(|e| e.key.clone());
            }
            return Ok(json!(rows));
        }
        ensure!(
            write && matches!(method, "ensure" | "revoke"),
            "read-only request"
        );
        let key = required(&input, "key")?;
        let slot = format!("{prefix}{}", digest(key));
        for _ in 0..16 {
            let record = self.store.get(ENDPOINTS, &slot).await?;
            let mut batch = Commit::default();
            batch.guard(ENDPOINTS, &slot, record.revision);
            let output = match record.value {
                Some(row) if method == "ensure" => return self.display(&row, false),
                Some(row) => {
                    let token = required(&row, "token")?;
                    batch.delete(TOKENS, token).delete(ENDPOINTS, &slot);
                    for e in self
                        .store
                        .scan(DELIVERIES, &format!("{token}:"), None, 256)
                        .await?
                    {
                        batch
                            .guard(DELIVERIES, &e.key, e.revision)
                            .delete(DELIVERIES, e.key);
                    }
                    Value::Null
                }
                None if method == "revoke" => return Ok(Value::Null),
                None => {
                    let mut random = [0u8; 16];
                    getrandom::getrandom(&mut random)
                        .map_err(|_| anyhow::anyhow!("failed to generate webhook token"))?;
                    let token = hex::encode(random);
                    let row = json!({"owner":owner,"name":name,"key":key,"token":token,
                        "createdAt":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis,true)});
                    batch
                        .guard(TOKENS, &token, 0)
                        .put(TOKENS, &token, json!(slot))
                        .put(ENDPOINTS, &slot, row.clone());
                    self.display(&row, false)?
                }
            };
            match self.store.commit(batch).await {
                Err(e) if e.is_conflict() => continue,
                Err(e) => return Err(e.into()),
                Ok(_) => return Ok(output),
            }
        }
        anyhow::bail!("webhook registration contention")
    }
}

fn params(bytes: &[u8]) -> Value {
    json!(
        url::form_urlencoded::parse(bytes)
            .into_owned()
            .collect::<BTreeMap<_, _>>()
    )
}
fn parse_body(raw: &[u8], headers: &HeaderMap) -> Option<Value> {
    if raw.is_empty() {
        return None;
    }
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .unwrap_or_default()
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    if (content_type == "application/json" || content_type.ends_with("+json"))
        && let Ok(v) = serde_json::from_slice(raw)
    {
        return Some(v);
    }
    if content_type == "application/x-www-form-urlencoded" {
        return Some(params(raw));
    }
    Some(json!(String::from_utf8_lossy(raw)))
}
fn scalar(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}
fn field(spec: &Value, query: &Value, headers: &Value, body: &Value) -> Option<String> {
    if let Some(key) = spec.as_str() {
        return scalar(&query[key]).or_else(|| scalar(&body[key]));
    }
    if let Some(key) = spec["header"].as_str() {
        return scalar(&headers[key.to_ascii_lowercase()]);
    }
    let mut v = body;
    for part in spec["body"].as_str()?.split('.') {
        v = if v.is_array() {
            v.get(part.parse::<usize>().ok()?)?
        } else {
            v.get(part)?
        };
    }
    scalar(v)
}

/// A verified delivery on its way to the package.
struct Delivery {
    hooks: WebhookStore,
    node: Node,
    ctx: RequestContext,
    token: String,
    /// The event it reports, and for how many seconds that counts.
    event: Option<(String, u64)>,
    request: Value,
}
impl Delivery {
    /// The answer of the package. None if the event was delivered before.
    async fn run(self) -> Result<Option<Value>> {
        let mut claim = None;
        if let Some((id, ttl)) = &self.event {
            claim = self.hooks.claim(&self.token, id, *ttl).await?;
            if claim.is_none() {
                return Ok(None);
            }
        }
        let result = self
            .node
            .handle_http(&self.ctx, "webhook", self.request, true)
            .await;
        let unprocessed = match &result {
            Ok(answer) => answer["unprocessed"] == true,
            Err(error) => unanswered(error),
        };
        if let Some(claim) = claim.filter(|_| unprocessed)
            && let Err(error) = self.hooks.release(claim).await
        {
            tracing::warn!("a webhook event could not be released for a retry: {error:#}");
        }
        result.map(Some)
    }
}
/// Whether the process of the package failed instead of the handler. The
/// sender then has to deliver the event again. A handler that throws keeps it,
/// as in TypeScript.
fn unanswered(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<ph_api::Refusal>()
        .is_none_or(|refusal| refusal.code() == "TIMEOUT")
}

pub(super) async fn receive(
    State(web): State<Web>,
    Path(token): Path<String>,
    OriginalUri(uri): OriginalUri,
    req: Request,
) -> Response {
    deliver(&web, &token, uri, req)
        .await
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
async fn deliver(web: &Web, token: &str, uri: axum::http::Uri, req: Request) -> Result<Response> {
    let Some(row) = web.hooks.find(token).await? else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let (owner, name, key) = (
        required(&row, "owner")?,
        required(&row, "name")?,
        required(&row, "key")?,
    );
    let Some(node) = web
        .catalog(owner)
        .and_then(|catalog| catalog.hooks.get(&(owner.into(), name.into())).cloned())
    else {
        return Ok(StatusCode::SERVICE_UNAVAILABLE.into_response());
    };
    web.host.renew().await?;
    let ctx = web.host.request(Default::default()).one_request();
    let policy = node
        .handle_http(&ctx, "webhookPolicy", json!({"name":name,"key":key}), false)
        .await?;
    if policy.is_null() {
        return Ok(StatusCode::NOT_FOUND.into_response());
    }
    ensure!(policy.is_object(), "invalid webhook policy");
    let (parts, stream) = req.into_parts();
    let verb = parts.method.as_str();
    if let Some(methods) = policy.get("methods")
        && !methods
            .as_array()
            .is_some_and(|items| items.iter().any(|v| v == verb))
    {
        return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response());
    }
    let max_body = policy["maxBodyBytes"]
        .as_u64()
        .unwrap_or(DEFAULT_BODY as u64)
        .min(web.host.limits.max_body_bytes as u64) as usize;
    let Some(stream) = ph_api::within_limit(&parts.headers, stream, max_body).await else {
        return Ok(too_large());
    };
    let Ok(raw) = to_bytes(stream, max_body).await else {
        return Ok(too_large());
    };
    let mut proof = None;
    let headers = &parts.headers;
    if let Some(v) = policy.get("verify")
        && v["scheme"] != "none"
    {
        let verifier: WebhookVerification = serde_json::from_value(v.clone())?;
        let mut credentials = headers.get_all(verifier.header()).iter();
        let candidate = credentials
            .next()
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        let secret = v["secret"].as_str().unwrap_or_default();
        let now = web.hooks.store.now_ms().await?;
        if credentials.next().is_some()
            || verifier
                .verify(secret.as_bytes(), &raw, candidate, now)
                .is_err()
        {
            return Ok(StatusCode::UNAUTHORIZED.into_response());
        }
        proof = Some(verifier.header().to_owned());
    }
    let query = params(uri.query().unwrap_or_default().as_bytes());
    let mut sent = (*ph_api::Headers::with_credentials(headers)).clone();
    let given = json!(sent);
    let body = parse_body(&raw, headers);
    let read = |spec: &Value| field(spec, &query, &given, body.as_ref().unwrap_or(&Value::Null));
    if let Some(challenge) = read(&policy["challengeField"]) {
        return Ok(challenge.into_response());
    }
    let event = read(&policy["dedupe"]["field"]);
    let ttl = policy["dedupe"]["ttlSeconds"].as_u64().unwrap_or(300);
    ph_workflow::redact_headers(&mut sent, proof.as_deref());
    let mut input = json!({"key":key,"method":verb,"path":uri.path(),"queryParams":query,"headers":sent,"raw":STANDARD.encode(&raw)});
    if let Some(v) = body {
        input["body"] = v;
    }
    let delivery = Delivery {
        hooks: web.hooks.clone(),
        node,
        ctx,
        token: token.to_owned(),
        event: event.map(|id| (id, ttl)),
        request: json!({"name":name,"input":input}),
    };
    // The sender can hang up. The call still ends, and so does its claim.
    let Some(result) = ph_rt::spawn(ph_store::Share::now().hold(delivery.run())).await?? else {
        return Ok(StatusCode::OK.into_response());
    };
    let mut response_headers = Vec::new();
    if let Some(h) = result["headers"].as_object() {
        for (k, v) in h {
            if k.eq_ignore_ascii_case("content-type") && result.get("body").is_some() {
                continue;
            }
            response_headers.push((k.as_str(), v.as_str().context("invalid webhook header")?));
        }
    }
    let mut payload = String::new();
    if let Some(s) = result["body"].as_str() {
        response_headers.push((
            "content-type",
            result["contentType"].as_str().unwrap_or("text/plain"),
        ));
        payload = STANDARD.encode(s);
    }
    reply(
        &json!({"status":result["status"],"headers":response_headers,"body":payload}),
        parts.method == Method::HEAD,
    )
}
