use crate::{DownloadSigner, Error, Options, Report, Service, Status, validate_hash};
use anyhow::{Context, Result, ensure};
use axum::{
    Extension, Json, Router,
    body::Body,
    extract::{MatchedPath, Path, RawQuery, State, rejection::JsonRejection},
    http::{HeaderMap, Method, StatusCode, header},
    middleware::{Next, from_fn_with_state},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures::TryStreamExt;
use ph_api::{Host, Identity, RequestContext, gate::NO_LICENCE};
use ph_rt::time::Instant;
use ph_sdk::{DocumentKey, Fault, Subject};
use ph_store::StoreError;
use ph_wire::validate_name;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    io::ErrorKind,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};
use url::Url;

/// No link lives longer, because S3 permits no more.
const MAX_LINK_SECONDS: u32 = 7 * 24 * 60 * 60;
const MAX_DOCUMENT_ID: usize = 512;
/// A client can repeat a request that fails, so the log takes only so many
/// lines in this time.
const LINES: usize = 10;
/// How many reasons it remembers in this time.
const REASONS: usize = 100;
const LINES_TIME: Duration = Duration::from_secs(60);

// The texts of TypeScript.
const BODY: &str = "Body must be { mimeType: string (type/subtype), fileName: string (no control characters, max 255 chars), extension?: string|null, clientHash?: string (64 hex chars), sizeBytes?: number (required with clientHash) }";
const DOCUMENT_ID: &str = "documentId is required exactly once as a non-empty query parameter";
const EXPIRES_IN: &str = "expiresIn must be a single positive integer number of seconds";

/// Leave public_url unset only for development on loopback, or behind a proxy
/// whose forwarded headers the server trusts.
#[derive(Clone)]
pub struct Routes {
    pub host: Host,
    pub service: Service,
    pub signer: Option<DownloadSigner>,
    pub public_url: Option<Url>,
    /// How long a download link works when the client asks for no time, and the
    /// longest time that it can ask for. Seven days at most.
    pub max_ttl_seconds: u32,
}
impl Routes {
    pub fn new(host: Host, service: Service) -> Self {
        Self {
            host,
            service,
            signer: None,
            public_url: None,
            max_ttl_seconds: 300,
        }
    }
    pub fn signed(mut self, signer: DownloadSigner, public_url: Option<&str>) -> Result<Self> {
        self.public_url = public_url.map(Url::parse).transpose()?;
        if let Some(url) = &self.public_url {
            ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.host().is_some()
                    && url.username().is_empty()
                    && url.password().is_none(),
                "invalid public URL"
            );
        }
        self.signer = Some(signer);
        Ok(self)
    }
    /// The seconds that a link works. `wanted` is what the client asks for.
    pub(crate) fn lifetime(&self, wanted: Option<f64>) -> Result<u32> {
        let most = self.max_ttl_seconds.clamp(1, MAX_LINK_SECONDS);
        let Some(wanted) = wanted else {
            return Ok(most);
        };
        ensure!(
            wanted >= 1.0 && wanted.fract() == 0.0,
            Error::Invalid(EXPIRES_IN)
        );
        Ok(wanted.min(most.into()) as u32)
    }
    async fn identity(&self, headers: &HeaderMap) -> Result<Identity> {
        let mut auth = headers.get_all(header::AUTHORIZATION).iter();
        let header = auth
            .next()
            .map(|v| v.to_str())
            .transpose()
            .map_err(|_| Error::Unverified)?;
        ensure!(auth.next().is_none(), Error::Unverified);
        let identity = self.host.authenticate_request(header).await;
        let identity = identity.map_err(|error| refused(error, Error::Unverified))?;
        let admitted = self.host.admit(&identity).await;
        admitted.map_err(|error| {
            let reason = match identity.claims() {
                Some(_) => Error::Unverified,
                None => Error::Unauthenticated,
            };
            refused(error, reason)
        })?;
        Ok(identity)
    }
    /// Somebody who can have a reservation. All callers without an account are
    /// one owner together, also for the limits.
    async fn owner(&self, headers: &HeaderMap) -> Result<Subject> {
        let ctx = self.host.request(self.identity(headers).await?);
        require_account(&ctx)?;
        Ok(ctx.subject.clone())
    }
    /// Only somebody who can add a reference to a document may store files.
    async fn contributor(&self, headers: &HeaderMap) -> Result<Identity> {
        let identity = self.identity(headers).await?;
        require_contributor(&self.host.request(identity.clone()))?;
        Ok(identity)
    }
    async fn grant(
        &self,
        identity: Identity,
        hash: &str,
        params: &Params,
        allow_signed: bool,
    ) -> Result<String> {
        let id = params.document_id().ok_or(Error::Missing)?;
        validate_name(id).map_err(|_| Error::Missing)?;
        self.host.settled(id).await?;
        let key = DocumentKey::main(id);
        let signed = allow_signed && (params.has("expires") || params.has("signature"));
        let reactor = &self.host.reactor;
        let (key, allowed) = if signed {
            let signer = self.signer.as_ref().ok_or(Error::Missing)?;
            ensure!(
                signer.verify(
                    hash,
                    id,
                    params.one("expires").unwrap_or_default(),
                    params.one("signature").unwrap_or_default(),
                    reactor.store().now_ms().await?
                ),
                Error::Missing
            );
            // The link ends with the document.
            let live = reactor.stored_type(&key).await?;
            ensure!(live.is_some(), Error::Missing);
            (key, None)
        } else {
            let doc = self
                .host
                .request(identity)
                .get(&key)
                .await?
                .ok_or(Error::Missing)?;
            (doc.key(), Some(crate::packages::scopes_of(&doc)?))
        };
        let files = &self.service.files;
        let is_named = files.is_named(&key.document_id, hash, allowed.as_ref(), false);
        ensure!(is_named.await?, Error::Missing);
        Ok(key.document_id)
    }
    fn base_url(&self, headers: &HeaderMap) -> Result<Url> {
        if let Some(url) = &self.public_url {
            return Ok(url.clone());
        }
        let trust = &self.host.trust;
        let address = trust.address(headers).context("invalid host")?;
        let url = Url::parse(&format!(
            "{}{}{}/",
            address.origin(),
            address.prefix,
            self.host.prefix
        ))?;
        ensure!(
            trust.trusts_forwarded_headers()
                || matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")),
            Error::Invalid("This server needs a public address before it can sign links")
        );
        Ok(url)
    }
}
pub(crate) fn require_account(ctx: &RequestContext) -> Result<()> {
    ensure!(
        ctx.user().is_some() || !ctx.needs_account()?,
        Error::Unauthenticated
    );
    Ok(())
}
pub(crate) fn require_contributor(ctx: &RequestContext) -> Result<()> {
    require_account(ctx)?;
    ensure!(
        ctx.can_contribute()?,
        Fault::FORBIDDEN.because("this account cannot create or change a document")
    );
    Ok(())
}
pub fn router(config: Routes) -> Router {
    Router::new()
        .route("/attachments/reservations", post(reserve))
        .route(
            "/attachments/reservations/{id}",
            get(reservation).put(upload).delete(cancel),
        )
        .route("/attachments/{hash}", get(download))
        .route("/attachments/{hash}/download-target", get(target))
        .route_layer(from_fn_with_state(Arc::<Lines>::default(), log_failure))
        .with_state(config)
}
/// The cause of an answer that only the log explains.
#[derive(Clone)]
struct Unexpected(String);
/// The lines of the last [`LINES_TIME`].
#[derive(Default)]
struct Lines(Mutex<Recent>);
#[derive(Default)]
struct Recent {
    since: Option<Instant>,
    written: usize,
    left_out: usize,
    reasons: BTreeSet<String>,
}
impl Lines {
    /// Gives the number of lines that were left out before this one, or
    /// `None` if this one is left out too. Many lines with one reason must not
    /// hide another reason, so each one gets a line of its own.
    fn next(&self, reason: &str) -> Option<usize> {
        let mut recent = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if recent.since.is_none_or(|at| at.elapsed() >= LINES_TIME) {
            recent.since = Some(Instant::now());
            recent.written = 0;
            recent.reasons.clear();
        }
        let is_new = recent.reasons.len() < REASONS && recent.reasons.insert(reason.to_owned());
        if !is_new && recent.written >= LINES {
            recent.left_out += 1;
            return None;
        }
        recent.written += 1;
        Some(std::mem::take(&mut recent.left_out))
    }
}
/// Writes why one request failed.
#[derive(Clone)]
struct Log {
    lines: Arc<Lines>,
    method: Method,
    path: MatchedPath,
}
impl Log {
    fn write(&self, reason: &str) {
        let Some(left_out) = self.lines.next(reason) else {
            return;
        };
        let (method, path) = (&self.method, self.path.as_str());
        tracing::error!(%method, path, left_out, "a request for an attachment failed: {reason}");
    }
}
async fn log_failure(
    State(lines): State<Arc<Lines>>,
    path: MatchedPath,
    mut request: axum::extract::Request,
    next: Next,
) -> Response {
    let method = request.method().clone();
    let log = Log {
        lines,
        method,
        path,
    };
    request.extensions_mut().insert(log.clone());
    let mut response = next.run(request).await;
    if let Some(Unexpected(reason)) = response.extensions_mut().remove() {
        log.write(&reason);
    }
    response
}
/// Whether the disk has no space left for this file.
fn is_full(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<std::io::Error>()
            .is_some_and(|e| matches!(e.kind(), ErrorKind::StorageFull | ErrorKind::QuotaExceeded))
    })
}
/// Without the store and the sign-in service, nobody can tell whether the
/// caller is valid.
fn refused(error: anyhow::Error, reason: Error) -> anyhow::Error {
    if ph_api::undecided(&error).is_some() || error.to_string() == NO_LICENCE {
        return error;
    }
    reason.into()
}
/// What a request to the address of a reservation can miss.
fn without_reservation(error: anyhow::Error, id: &str) -> anyhow::Error {
    match error.downcast_ref() {
        Some(Error::Missing) => Error::NoReservation(id.to_owned()).into(),
        _ => error,
    }
}
type Reply = std::result::Result<Response, Failure>;
struct Failure(anyhow::Error);
impl<T: Into<anyhow::Error>> From<T> for Failure {
    fn from(e: T) -> Self {
        Self(e.into())
    }
}
impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let mut chain = self.0.chain();
        if let Some(to) = chain.find_map(|cause| match cause.downcast_ref()? {
            StoreError::Moved(to) => Some(to),
            _ => None,
        }) {
            return ph_api::moved(to);
        }
        let mut unexpected = None;
        let (status, value) = match self.0.downcast_ref::<Error>() {
            Some(Error::AlreadyExists(r)) => (409, json!({"error":"already_exists","ref":r})),
            Some(Error::HashMismatch { claimed, actual }) => (
                422,
                json!({"error":"hash_mismatch","claimed":claimed,"actual":actual}),
            ),
            Some(Error::SizeMismatch { declared, actual }) => (
                422,
                json!({"error":"size_mismatch","declared":declared,"actual":actual}),
            ),
            Some(reason @ (Error::Unauthenticated | Error::Unverified)) => (
                401,
                json!({"error":reason.to_string(),"code":"UNAUTHENTICATED"}),
            ),
            Some(Error::Missing | Error::Forbidden) => {
                (404, json!({"error":"Attachment not found"}))
            }
            Some(reason @ Error::NoReservation(_)) => (404, json!({"error":reason.to_string()})),
            Some(Error::Invalid(reason)) => (400, json!({"error":reason})),
            Some(reason @ (Error::NoTarget(_) | Error::NoStorage)) => {
                (502, json!({"error":reason.to_string()}))
            }
            Some(Error::TooManyReservations(limit)) => (
                429,
                json!({"error":"Too many open reservations","limit":limit}),
            ),
            Some(reason @ Error::StorageFull { of, limit }) => (
                507,
                json!({"error":reason.to_string(),"limit":limit,"of":of.name()}),
            ),
            Some(Error::TooLarge) => (413, json!({"error":"Upload too large"})),
            None if self.0.to_string() == NO_LICENCE => (403, json!({"error":NO_LICENCE})),
            None if Fault::FORBIDDEN.caused(&self.0) => (
                403,
                json!({"error":Fault::of(&self.0).and_then(Fault::detail)}),
            ),
            None if Fault::DRIVE_MOVING.caused(&self.0) => (
                503,
                json!({"error":Fault::of(&self.0).and_then(Fault::detail)}),
            ),
            Some(reason @ Error::TooSlow) => {
                let answer = Json(json!({"error":reason.to_string()}));
                let answer = (StatusCode::SERVICE_UNAVAILABLE, answer);
                return ph_api::later(answer.into_response());
            }
            None if ph_api::store_unavailable(&self.0).is_some() => {
                (503, json!({"error":"The store is not available"}))
            }
            None if ph_sdk::reactor::damage(&self.0).is_none()
                && let Some((code, text)) = ph_api::undecided(&self.0) =>
            {
                let answer = Json(json!({"error":text,"code":code}));
                let headers = [(header::CACHE_CONTROL, "no-store")];
                let status = StatusCode::SERVICE_UNAVAILABLE;
                return ph_api::later((status, headers, answer).into_response());
            }
            None => {
                let answer = match is_full(&self.0) {
                    true => (507, "The server has no space left for files"),
                    false => (500, "Internal error"),
                };
                unexpected = Some(Extension(Unexpected(ph_wire::reason(&self.0))));
                (answer.0, json!({"error":answer.1}))
            }
        };
        (
            StatusCode::from_u16(status).unwrap(),
            [(header::CACHE_CONTROL, "no-store")],
            unexpected,
            Json(value),
        )
            .into_response()
    }
}
async fn reserve(
    State(c): State<Routes>,
    headers: HeaderMap,
    body: std::result::Result<Json<Options>, JsonRejection>,
) -> Reply {
    let identity = c.contributor(&headers).await?;
    let subject = identity.subject();
    let mut opts = match body {
        Ok(Json(options)) => options,
        Err(JsonRejection::JsonDataError(_)) => return Err(Error::Invalid(BODY).into()),
        Err(JsonRejection::JsonSyntaxError(_)) => {
            return Err(Error::Invalid("Invalid JSON body").into());
        }
        Err(JsonRejection::MissingJsonContentType(_)) => {
            return Err(Error::Invalid("The Content-Type must be application/json").into());
        }
        // The body is too large, or it did not arrive.
        Err(other) => return Ok(other.into_response()),
    };
    opts.validate().map_err(|_| Error::Invalid(BODY))?;
    // The host in front can remember an earlier object of the document.
    let drive = headers.get("drive-id").and_then(|id| id.to_str().ok());
    let document = opts.document_id.as_deref().or(drive);
    let visit = match c.host.visit(document, &identity).await {
        Ok(visit) => visit,
        Err(answer) => return Ok(answer),
    };
    let drive = match (&visit, drive) {
        (Some(_), Some(drive)) => {
            let key = ph_wire::DocumentKey::main(drive);
            Some(c.host.reactor.resolve(&key).await?.document_id)
        }
        _ => None,
    };
    let direct = c.service.uses_direct_uploads();
    let r = c.service.reserve_inner(&subject, opts, true, direct, drive);
    let r = r.await?;
    let response =
        json!({"reservationId":r.reservation_id,"ref":r.reference,"expiresAtUtc":r.expires_at_utc});
    #[cfg(feature = "s3")]
    let response = if let Some(direct) = &c.service.direct {
        let mut response = response;
        response["uploadTarget"] = direct.upload(&r, c.service.ttl_seconds).await?;
        response
    } else {
        response
    };
    Ok((
        StatusCode::CREATED,
        [(header::CACHE_CONTROL, "no-store")],
        Json(response),
    )
        .into_response())
}
async fn upload(
    State(c): State<Routes>,
    Path(id): Path<String>,
    headers: HeaderMap,
    report: Option<Extension<Report>>,
    moves: Option<Extension<ph_api::Moves>>,
    body: Body,
) -> Reply {
    let answer = async {
        if let Some(Extension(report)) = report {
            return reported(&c, &id, &headers, report).await;
        }
        let user = c.contributor(&headers).await?.subject();
        // The client went away, and the storage is fine.
        let length = axum::body::HttpBody::size_hint(&body).exact();
        let body = body.into_data_stream();
        let body = body.map_err(|_| Error::Invalid("The file did not arrive completely").into());
        let moves = || {
            if let Some(Extension(ph_api::Moves(moves))) = &moves {
                moves();
            }
        };
        let result = c
            .service
            .ingest(
                &user,
                &id,
                body,
                crate::Source {
                    length,
                    copy: None,
                    moves: &moves,
                },
            )
            .await?;
        anyhow::Ok(Json(result).into_response())
    };
    let answer = answer.await;
    answer.map_err(|e| Failure(without_reservation(e, &id)))
}
/// An upload whose bytes stay with the host in front. Only its first report
/// needs the account, which can lose its credential before the last byte. The
/// others have the name of the order.
async fn reported(c: &Routes, id: &str, headers: &HeaderMap, report: Report) -> Result<Response> {
    match report {
        Report::Ask { length } => {
            let user = c.contributor(headers).await?.subject();
            let stall = c.host.request_timeout.unwrap_or(Duration::from_secs(60));
            let order = c.service.order_upload(&user, id, length, stall).await?;
            Ok((Extension(order), StatusCode::ACCEPTED).into_response())
        }
        Report::Moves { name } => {
            c.service.keep_order(id, &name).await?;
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        Report::Failed { name } => {
            c.service.drop_order(id, &name).await?;
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        Report::Done {
            name,
            size,
            hash,
            stored,
        } => {
            let upload = c.service.settle_order(id, &name, size, &hash, stored);
            Ok(Json(upload.await?).into_response())
        }
    }
}
async fn reservation(State(c): State<Routes>, Path(id): Path<String>, headers: HeaderMap) -> Reply {
    let owner = c.owner(&headers).await?;
    let found = c.service.reservation(&owner, &id).await;
    let found = found.map_err(|e| without_reservation(e, &id))?;
    Ok(Json(found).into_response())
}
async fn cancel(State(c): State<Routes>, Path(id): Path<String>, headers: HeaderMap) -> Reply {
    let owner = c.owner(&headers).await?;
    let cancelled = c.service.cancel(&owner, &id).await;
    cancelled.map_err(|e| without_reservation(e, &id))?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

/// The query of a request for a file. A name that comes twice has no value.
struct Params(Vec<(String, String)>);
impl Params {
    fn new(query: Option<String>) -> Self {
        let query = query.unwrap_or_default();
        let pairs = url::form_urlencoded::parse(query.as_bytes());
        Self(pairs.into_owned().collect())
    }
    fn has(&self, name: &str) -> bool {
        self.0.iter().any(|(key, _)| key == name)
    }
    fn one(&self, name: &str) -> Option<&str> {
        let mut found = self.0.iter().filter(|(key, _)| key == name);
        let (_, value) = found.next()?;
        found.next().is_none().then_some(value.as_str())
    }
    fn document_id(&self) -> Option<&str> {
        let id = self.one("documentId")?;
        let fits = id.encode_utf16().count() <= MAX_DOCUMENT_ID;
        (fits && !id.trim().is_empty()).then_some(id)
    }
    /// The time for a link, if the client asks for one. 0 is never valid.
    fn expires_in(&self) -> Option<f64> {
        let wanted = || self.one("expiresIn")?.trim().parse::<f64>().ok();
        self.has("expiresIn").then(|| wanted().unwrap_or(0.0))
    }
}
fn ascii_json(value: Value) -> String {
    use std::fmt::Write;
    let mut ascii = String::new();
    for chr in value.to_string().encode_utf16() {
        if (32..=126).contains(&chr) {
            ascii.push(chr as u8 as char)
        } else {
            let _ = write!(ascii, "\\u{chr:04x}");
        }
    }
    ascii
}
fn disposition(name: &str) -> String {
    let fallback: String = name
        .chars()
        .map(|c| {
            if c.is_ascii() && !c.is_control() && c != '"' && c != '\\' {
                c
            } else {
                '_'
            }
        })
        .collect();
    let encoded = percent_encoding::utf8_percent_encode(name, percent_encoding::NON_ALPHANUMERIC);
    format!("attachment; filename=\"{fallback}\"; filename*=UTF-8''{encoded}")
}
async fn download(
    State(c): State<Routes>,
    Path(hash): Path<String>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
    method: Method,
    report: Option<Extension<Report>>,
    Extension(log): Extension<Log>,
) -> Reply {
    let hash = hash.to_ascii_lowercase();
    let identity = c.identity(&headers).await?;
    validate_hash(&hash)?;
    c.grant(identity, &hash, &Params::new(query), true).await?;
    let meta = c.service.stat(&hash).await?;
    let builder = Response::builder()
        .header(header::CACHE_CONTROL, "private")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    if meta.status == Status::Pending {
        let pending = ascii_json(
            json!({"expiresAtUtc":meta.expires_at_utc,"mimeType":meta.mime_type,"fileName":meta.file_name,"sizeBytes":meta.size_bytes}),
        );
        return Ok(builder
            .status(StatusCode::ACCEPTED)
            .header(header::RETRY_AFTER, "5")
            .header("Attachment-Pending", pending)
            .body(Body::empty())?);
    }
    if meta.status != Status::Available {
        return Err(Error::Missing.into());
    }
    let mut order = None;
    let (meta, body) = if method == Method::HEAD {
        (meta, Body::empty())
    } else if report.is_some() {
        let (meta, send) = c.service.order_download(&hash).await?;
        order = Some(send);
        (meta, Body::empty())
    } else {
        let (meta, bytes) = c.service.get(&hash).await?;
        // The status is already sent, so only the log can tell the cause.
        let bytes = bytes.into_stream();
        let bytes = bytes.inspect_err(move |error| log.write(&ph_wire::reason(error)));
        (meta, Body::from_stream(bytes))
    };
    let description = ascii_json(
        json!({"mimeType":meta.mime_type,"fileName":meta.file_name,"sizeBytes":meta.size_bytes,
        "extension":meta.extension,"createdAtUtc":meta.created_at_utc,"lastAccessedAtUtc":meta.last_accessed_at_utc}),
    );
    let builder = match order {
        // The host in front knows the length of the body that it sends.
        Some(order) => builder.extension(order),
        None => builder.header(header::CONTENT_LENGTH, meta.size_bytes),
    };
    Ok(builder
        .header(header::CONTENT_TYPE, meta.mime_type)
        .header(header::CONTENT_DISPOSITION, disposition(&meta.file_name))
        .header("Attachment-Metadata", description)
        .body(body)?)
}
async fn target(
    State(c): State<Routes>,
    Path(hash): Path<String>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
) -> Reply {
    let hash = hash.to_ascii_lowercase();
    let identity = c.identity(&headers).await?;
    validate_hash(&hash)?;
    let params = Params::new(query);
    if params.document_id().is_none() {
        return Err(Error::Invalid(DOCUMENT_ID).into());
    }
    let ttl = c.lifetime(params.expires_in())?;
    let id = c.grant(identity, &hash, &params, false).await?;
    if c.service.stat(&hash).await?.status != Status::Available {
        return Err(Error::Missing.into());
    }
    #[cfg(feature = "s3")]
    if let Some(direct) = &c.service.direct {
        let value = direct
            .download(&c.service.place(&hash).await?, ttl.into())
            .await?;
        return Ok(([(header::CACHE_CONTROL, "no-store")], Json(value)).into_response());
    }
    let Some(signer) = &c.signer else {
        return Ok((
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({"error":"Attachment download signing is not configured"})),
        )
            .into_response());
    };
    let expires = c.host.reactor.store().now_ms().await? / 1000 + u64::from(ttl);
    let mut url = c.base_url(&headers)?.join(&format!("attachments/{hash}"))?;
    url.query_pairs_mut()
        .append_pair("documentId", &id)
        .append_pair("expires", &expires.to_string())
        .append_pair("signature", &signer.sign(&hash, &id, expires)?);
    Ok(([(header::CACHE_CONTROL,"no-store")],Json(json!({"kind":"presigned-get","method":"GET","url":url.as_str(),"headers":{},"expiresAtUtc":ph_wire::millis_iso((expires*1000) as i64)?}))).into_response())
}
