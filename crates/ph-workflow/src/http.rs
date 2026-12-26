//! Public routes: signed webhooks, webhooks that a piece registered with its
//! provider, and links that resume a paused run. A resume link is only used
//! by POST. Opening one shows a confirmation page, so a mail scanner that
//! follows links can't approve anything.
use crate::{
    Answer, Engine, Result, Run, RunResponse, Status, Value, blocks::iso, journal::QUEUE_FULL, json,
};
use axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{any, get},
};
use std::{collections::BTreeMap, time::Duration};

type Params = BTreeMap<String, String>;
const REASON_LENGTH: usize = 2000;
/// Credentials of the caller. They never enter a run's journal.
const PRIVATE: &[&str] = &["authorization", "cookie", "proxy-authorization"];

pub(crate) fn routes() -> Router<Engine> {
    Router::new()
        .route("/workflows/hooks/{token}", any(hook))
        .route("/workflows/waitpoints/{token}", get(open).post(resume))
        .route(
            "/workflows/waitpoints/{token}/confirm",
            get(confirm).post(decide),
        )
        .route("/workflows/waitpoints/{token}/sync", any(resume_and_answer))
}
fn header_map(headers: &HeaderMap, skip: &[&str]) -> Value {
    let mut map = json!({});
    for (name, value) in headers {
        if !skip.contains(&name.as_str())
            && let Ok(value) = value.to_str()
        {
            map[name.as_str()] = json!(value);
        }
    }
    map
}
/// JSON and form bodies are decoded. Anything else stays text.
pub(crate) fn body_value(headers: &HeaderMap, body: &[u8]) -> Value {
    if body.is_empty() {
        return Value::Null;
    }
    let kind = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    let text = String::from_utf8_lossy(body);
    if kind.starts_with("application/x-www-form-urlencoded") {
        let fields = oauth2::url::form_urlencoded::parse(body).into_owned();
        return json!(fields.collect::<BTreeMap<_, _>>());
    }
    if kind.contains("json") || kind.is_empty() {
        return serde_json::from_slice(body).unwrap_or_else(|_| json!(text));
    }
    json!(text)
}
/// A sender can repeat a request that failed, but not one that is too large.
/// The limit also counts the headers and the query.
pub(crate) fn refusal(error: &anyhow::Error) -> StatusCode {
    if error.is::<crate::engine::TooLarge>() {
        StatusCode::PAYLOAD_TOO_LARGE
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}
fn reply_json(status: StatusCode, body: &Value) -> Response {
    (
        status,
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body.to_string(),
    )
        .into_response()
}
impl RunResponse {
    /// The body is served from this host's own origin, so it may neither run
    /// there nor set its cookies.
    fn into_http(self) -> Response {
        let status = self
            .status
            .filter(|s| (200..=599).contains(s))
            .and_then(|s| StatusCode::from_u16(s).ok())
            .unwrap_or(StatusCode::OK);
        let (mut kind, body) = match self.body {
            Value::String(text) => ("text/plain; charset=utf-8".to_owned(), text),
            Value::Null => ("application/json".into(), "{}".into()),
            body => ("application/json".into(), body.to_string()),
        };
        let mut headers = HeaderMap::new();
        for (name, value) in self.headers {
            if name == "content-type" {
                kind = value;
                continue;
            }
            if matches!(
                name.as_str(),
                "connection"
                    | "content-length"
                    | "keep-alive"
                    | "set-cookie"
                    | "transfer-encoding"
                    | "upgrade"
            ) {
                continue;
            }
            if let (Ok(name), Ok(value)) =
                (name.parse::<HeaderName>(), HeaderValue::from_str(&value))
            {
                headers.insert(name, value);
            }
        }
        headers.insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
        headers.insert(
            header::CONTENT_SECURITY_POLICY,
            HeaderValue::from_static("sandbox"),
        );
        let empty = matches!(status.as_u16(), 204 | 205 | 304);
        if !empty && let Ok(kind) = HeaderValue::from_str(&kind) {
            headers.insert(header::CONTENT_TYPE, kind);
        }
        let body = if empty { Body::empty() } else { body.into() };
        (status, headers, body).into_response()
    }
}
/// What a held request gets when its run, or one leg of it, is over.
pub(crate) fn run_reply(run: Option<&Run>, succeeded: StatusCode) -> Response {
    let Some(run) = run else {
        let body = json!({"status":"RUNNING","error":"The run did not finish in time"});
        return reply_json(StatusCode::GATEWAY_TIMEOUT, &body);
    };
    if let Some(response) = run.held_response() {
        return response.clone().into_http();
    }
    let status = match run.status {
        Status::Succeeded => succeeded,
        Status::Failed => StatusCode::INTERNAL_SERVER_ERROR,
        Status::Cancelled if run.error.as_deref() == Some(QUEUE_FULL) => {
            StatusCode::TOO_MANY_REQUESTS
        }
        Status::Cancelled => StatusCode::CONFLICT,
        _ => StatusCode::ACCEPTED,
    };
    reply_json(
        status,
        &json!({"runId":run.id,"status":run.status,"error":run.error}),
    )
}
impl Engine {
    /// Hold a request until the given leg of a run has an answer.
    pub(crate) async fn held(&self, id: &str, leg: u32) -> Result<Option<Run>> {
        let answered = |run: &Run| {
            run.status.terminal()
                || run.leg > leg
                || (run.leg == leg && (run.held_response().is_some() || run.paused()))
        };
        let limit = ph_rt::time::sleep(self.limits.webhook_timeout);
        let mut run = self.watch(id, limit, answered).await?.ok();
        if let Some(run) = &mut run {
            self.real_answer(run, leg);
        }
        Ok(run)
    }
    /// Follow a run until `done` holds or `limit` ends, and then give its
    /// current state as an error. The scheduler executes the run, so it goes on
    /// whatever happens to the caller. The answer does not have the steps.
    pub(crate) async fn watch(
        &self,
        id: &str,
        limit: impl Future<Output = ()>,
        done: impl Fn(&Run) -> bool,
    ) -> Result<std::result::Result<Run, Run>> {
        tokio::pin!(limit);
        let mut pause = Duration::from_millis(5);
        loop {
            let run = self.state(id).await?;
            if done(&run) {
                return Ok(Ok(run));
            }
            tokio::select! {
                _ = &mut limit => return Ok(Err(self.state(id).await?)),
                _ = ph_rt::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(Duration::from_millis(100));
        }
    }
    /// Wait until a run ends or pauses, or until `limit` ends, and give its
    /// state. Needs the scheduler, which is the [`ph_extensions::Task`] of this
    /// engine.
    pub async fn wait(&self, id: &str, limit: impl Future<Output = ()>) -> Result<Run> {
        let settled = |run: &Run| run.status.terminal() || run.paused();
        let _ = self.watch(id, limit, settled).await?;
        self.get(id).await
    }
}

async fn hook(
    State(engine): State<Engine>,
    Path(token): Path<String>,
    method: Method,
    headers: HeaderMap,
    Query(query): Query<Params>,
    body: Bytes,
) -> std::result::Result<Response, StatusCode> {
    let failed = |error: anyhow::Error| {
        tracing::warn!(%error, "a workflow webhook could not be stored");
        StatusCode::SERVICE_UNAVAILABLE
    };
    let (flow, _) = engine
        .hook_owner(&token)
        .await
        .map_err(failed)?
        .ok_or(StatusCode::UNAUTHORIZED)?;
    engine.follow_others().await.map_err(failed)?;
    // The piece checks signatures itself, so it gets the headers and the bytes.
    let payload = json!({"method":method.as_str(),"path":format!("/workflows/hooks/{flow}"),
        "headers":header_map(&headers,&[]),"queryParams":query,
        "body":body_value(&headers,&body),"rawBody":String::from_utf8_lossy(&body)});
    match engine.handshake(&flow, &payload).await {
        Ok(Some(answer)) => {
            let mut answer: RunResponse = serde_json::from_value(answer).unwrap_or_default();
            if answer.body.is_null() {
                answer.body = json!("");
            }
            return Ok(answer.into_http());
        }
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(workflow = flow, %error, "webhook probe failed");
            return Err(StatusCode::INTERNAL_SERVER_ERROR);
        }
    }
    engine.receive_hook(&flow, payload).await.map_err(failed)?;
    Ok(StatusCode::OK.into_response())
}

struct Request {
    engine: Engine,
    token: String,
    headers: HeaderMap,
    query: Params,
    body: Value,
}
impl Request {
    fn action(&self) -> &str {
        self.query.get("action").map_or("", String::as_str)
    }
    fn recorded(&self) -> &'static str {
        match self.action() {
            "approve" => "You approved this request.",
            "disapprove" => "You disapproved this request.",
            _ => "Your response has been recorded.",
        }
    }
    async fn answer(&self) -> std::result::Result<Answer, StatusCode> {
        let payload = json!({"body":self.body,"headers":header_map(&self.headers,PRIVATE),
            "queryParams":self.query});
        self.engine
            .answer(&self.token, payload)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "a resume link could not be used");
                refusal(&error)
            })
    }
    fn outcome(&self, status: StatusCode, outcome: &str, message: &str) -> Response {
        reply_json(
            status,
            &json!({"status":outcome,"message":message,"discarded":outcome=="gone"}),
        )
    }
    fn unused(&self, answer: &Answer) -> Response {
        match answer {
            Answer::Already => self.outcome(
                StatusCode::OK,
                "already",
                "This request was already responded to.",
            ),
            _ => self.outcome(
                StatusCode::GONE,
                "gone",
                "This request is no longer waiting.",
            ),
        }
    }
}
async fn resume(
    State(engine): State<Engine>,
    Path(token): Path<String>,
    headers: HeaderMap,
    Query(query): Query<Params>,
    body: Bytes,
) -> std::result::Result<Response, StatusCode> {
    let body = body_value(&headers, &body);
    let request = Request {
        engine,
        token,
        headers,
        query,
        body,
    };
    Ok(match request.answer().await? {
        Answer::Resumed { .. } => request.outcome(StatusCode::OK, "resumed", request.recorded()),
        answer => request.unused(&answer),
    })
}
async fn resume_and_answer(
    State(engine): State<Engine>,
    Path(token): Path<String>,
    method: Method,
    headers: HeaderMap,
    Query(query): Query<Params>,
    body: Bytes,
) -> std::result::Result<Response, StatusCode> {
    if method != Method::POST {
        let message = json!({"message":"Use POST to resume, or open the /confirm page"});
        let mut response = reply_json(StatusCode::METHOD_NOT_ALLOWED, &message);
        response
            .headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("POST"));
        return Ok(response);
    }
    let body = body_value(&headers, &body);
    let request = Request {
        engine,
        token,
        headers,
        query,
        body,
    };
    match request.answer().await? {
        Answer::Resumed { run, leg } => {
            let run = request.engine.held(&run.id, leg).await.map_err(|error| {
                tracing::warn!(%error, "a resumed run could not be read");
                StatusCode::SERVICE_UNAVAILABLE
            })?;
            Ok(run_reply(run.as_ref(), StatusCode::OK))
        }
        answer => Ok(request.unused(&answer)),
    }
}
async fn decide(
    State(engine): State<Engine>,
    Path(token): Path<String>,
    headers: HeaderMap,
    Query(query): Query<Params>,
    body: Bytes,
) -> std::result::Result<Response, StatusCode> {
    let has = |name: HeaderName, text: &str| {
        headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains(text))
    };
    let html = has(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        || has(header::ACCEPT, "text/html");
    let body = body_value(&headers, &body);
    let mut request = Request {
        engine,
        token,
        headers,
        query,
        body,
    };
    let refuse = |title: &str, message: &str| {
        if html {
            Page::new(title, message).answer(StatusCode::BAD_REQUEST)
        } else {
            reply_json(StatusCode::BAD_REQUEST, &json!({"message":message}))
        }
    };
    if !matches!(request.action(), "approve" | "disapprove") {
        return Ok(refuse(
            "Nothing was recorded",
            "This link needs to say whether you approve or disapprove. Open it in a browser and use one of the buttons.",
        ));
    }
    let reason = request.body["reason"]
        .as_str()
        .filter(|reason| !reason.is_empty())
        .or_else(|| request.query.get("reason").map(String::as_str))
        .map(str::to_owned);
    if let Some(reason) = reason {
        if reason.chars().count() > REASON_LENGTH {
            return Ok(refuse(
                "Your reason is too long",
                &format!(
                    "Keep it under {REASON_LENGTH} characters and submit again. Nothing was recorded."
                ),
            ));
        }
        if !request.body.is_object() {
            request.body = json!({});
        }
        request.body["reason"] = json!(reason);
        request.query.insert("reason".into(), reason);
    }
    let answer = request.answer().await?;
    if !html {
        return Ok(match answer {
            Answer::Resumed { .. } => {
                request.outcome(StatusCode::OK, "resumed", request.recorded())
            }
            answer => request.unused(&answer),
        });
    }
    Ok(match answer {
        Answer::Resumed { .. } => {
            let mut page = Page::new("Response recorded", request.recorded());
            page.tone = "done";
            page.answer(StatusCode::OK)
        }
        Answer::Already => Page::already().answer(StatusCode::OK),
        Answer::Gone | Answer::Unknown => Page::expired().answer(StatusCode::GONE),
    })
}

/// The form posts to `confirm` next to the link itself, whatever prefix a
/// proxy puts in front of it.
async fn open(
    State(engine): State<Engine>,
    Path(token): Path<String>,
    Query(query): Query<Params>,
) -> std::result::Result<Response, StatusCode> {
    let segment =
        oauth2::url::form_urlencoded::byte_serialize(token.as_bytes()).collect::<String>();
    confirmation(engine, token, query, format!("{segment}/confirm")).await
}
async fn confirm(
    State(engine): State<Engine>,
    Path(token): Path<String>,
    Query(query): Query<Params>,
) -> std::result::Result<Response, StatusCode> {
    confirmation(engine, token, query, String::new()).await
}
async fn confirmation(
    engine: Engine,
    token: String,
    query: Params,
    target: String,
) -> std::result::Result<Response, StatusCode> {
    let described = engine.describe_link(&token).await.map_err(|error| {
        tracing::warn!(%error, "a resume link could not be read");
        StatusCode::SERVICE_UNAVAILABLE
    })?;
    let Some(described) = described else {
        return Ok(Page::new(
            "Link not found",
            "This link is not valid, or it has been removed.",
        )
        .answer(StatusCode::NOT_FOUND));
    };
    let mut page = match described.state {
        LinkView::Used => Page::already(),
        LinkView::Expired => Page::expired(),
        LinkView::Ended => Page::new(
            "Run ended",
            "This run is over. There is nothing left to do here.",
        ),
        LinkView::Stopped => Page::new(
            "Workflow not available",
            "This workflow was changed or removed, so it cannot take a response.",
        ),
        LinkView::Open => {
            let mut page = Page::new(
                "Confirm your response",
                "This workflow is paused and waiting for your response.",
            );
            let url = |action: &str| {
                let mut query = query.clone();
                query.insert("action".into(), action.into());
                let query = oauth2::url::form_urlencoded::Serializer::new(String::new())
                    .extend_pairs(query)
                    .finish();
                format!("{target}?{query}")
            };
            page.tone = "open";
            page.form = Some((url("approve"), url("disapprove")));
            page
        }
    };
    page.facts = described.facts;
    Ok(page.answer(StatusCode::OK))
}

pub(crate) enum LinkView {
    Open,
    Used,
    Expired,
    Ended,
    /// Its workflow changed or was removed, so the run cannot go on.
    Stopped,
}
pub(crate) struct Description {
    pub state: LinkView,
    pub facts: Vec<(&'static str, String)>,
}
impl Engine {
    async fn describe_link(&self, token: &str) -> Result<Option<Description>> {
        let Some(row) = self.link_for_token(token).await? else {
            return Ok(None);
        };
        let run = if self.contains_run(&row.link.run).await? {
            Some(self.state(&row.link.run).await?)
        } else {
            None
        };
        let now = self.store.now_ms().await?;
        let state = if row.link.used() {
            LinkView::Used
        } else if run.as_ref().is_none_or(|run| run.status.terminal()) {
            LinkView::Ended
        } else if !self.can_continue(&row.link.run).await? {
            LinkView::Stopped
        } else if row.link.expires_at.is_some_and(|at| at <= now) {
            LinkView::Expired
        } else {
            LinkView::Open
        };
        let mut facts = vec![];
        if let Some(run) = &run {
            facts.push(("Workflow", run.workflow_name.clone()));
            let flow = self.pinned(run).await?;
            let id = row.link.path.rsplit('/').next();
            let mut steps = flow.iter().flat_map(|f| &f.definition.steps);
            if let Some(step) = steps.find(|s| Some(s.id.as_str()) == id) {
                facts.push(("Step", step.name.as_ref().unwrap_or(&step.key).clone()));
            }
            facts.push(("Started", clock(run.fired_at)?));
        }
        if let Some(at) = row.link.expires_at {
            facts.push(("Expires", clock(at)?));
        }
        Ok(Some(Description { state, facts }))
    }
}
/// The page runs no script, so it can't use the reader's time zone.
fn clock(ms: u64) -> Result<String> {
    Ok(format!("{} UTC", iso(ms)?[..16].replace('T', " ")))
}
struct Page {
    title: String,
    message: String,
    tone: &'static str,
    facts: Vec<(&'static str, String)>,
    form: Option<(String, String)>,
}
fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}
impl Page {
    fn new(title: &str, message: &str) -> Self {
        Self {
            title: title.into(),
            message: message.into(),
            tone: "closed",
            facts: vec![],
            form: None,
        }
    }
    fn already() -> Self {
        Self::new(
            "Already responded",
            "This request was already responded to. There is nothing left to do here.",
        )
    }
    fn expired() -> Self {
        Self::new(
            "Request expired",
            "This request is no longer waiting for a response.",
        )
    }
    fn answer(self, status: StatusCode) -> Response {
        let facts = self
            .facts
            .iter()
            .map(|(term, value)| format!("<dt>{term}</dt><dd>{}</dd>", escape(value)))
            .collect::<String>();
        let facts = if facts.is_empty() {
            facts
        } else {
            format!("<dl>{facts}</dl>")
        };
        let form = self.form.map_or(String::new(), |(approve, disapprove)| {
            format!(
                r#"<form method="post"><label for="reason">Reason (optional)</label>
<textarea id="reason" name="reason" maxlength="{REASON_LENGTH}"></textarea>
<div class="actions"><button type="submit" class="disapprove" formaction="{}">Disapprove</button>
<button type="submit" class="approve" formaction="{}">Approve</button></div></form>"#,
                escape(&disapprove),
                escape(&approve)
            )
        });
        let (title, message) = (escape(&self.title), escape(&self.message));
        let html = format!(
            r#"<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><meta name="robots" content="noindex">
<title>{title}</title><style>{}</style></head><body><main class="{}"><h1>{title}</h1><p>{message}</p>{facts}{form}</main></body></html>"#,
            include_str!("confirm.css"),
            self.tone
        );
        let headers = [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'; base-uri 'none'",
            ),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CACHE_CONTROL, "no-store"),
            // The address of this page is the credential.
            (header::REFERRER_POLICY, "no-referrer"),
        ];
        (status, headers, html).into_response()
    }
}
