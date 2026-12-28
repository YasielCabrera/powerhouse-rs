use crate::{DownloadSigner, Error, Options, Report, Service, Status, validate_hash};
use anyhow::{Context, Result, ensure};
use axum::{
    Extension, Json, Router,
    body::Body,
    extract::{Path, Query, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures::TryStreamExt;
use ph_api::{Host, Identity, RequestContext};
use ph_sdk::{DocumentKey, Fault, Subject};
use ph_store::StoreError;
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;
use url::Url;

/// Leave public_url unset only for development on loopback, or behind a proxy
/// whose forwarded headers the server trusts.
#[derive(Clone)]
pub struct Routes {
    pub host: Host,
    pub service: Service,
    pub signer: Option<DownloadSigner>,
    pub public_url: Option<Url>,
    pub max_ttl_seconds: u32,
}
impl Routes {
    pub fn new(host: Host, service: Service) -> Self {
        Self {
            host,
            service,
            signer: None,
            public_url: None,
            max_ttl_seconds: 3600,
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
    async fn identity(&self, headers: &HeaderMap) -> Result<Identity> {
        let mut auth = headers.get_all(header::AUTHORIZATION).iter();
        let header = auth
            .next()
            .map(|v| v.to_str())
            .transpose()
            .map_err(|_| Error::Unauthenticated)?;
        ensure!(auth.next().is_none(), Error::Unauthenticated);
        let identity = self
            .host
            .authenticate_request(header)
            .await
            .map_err(refused)?;
        self.host.admit(&identity).await.map_err(refused)?;
        Ok(identity)
    }
    async fn writer(&self, headers: &HeaderMap) -> Result<Subject> {
        let identity = self.identity(headers).await?;
        ensure!(identity.claims().is_some(), Error::Unauthenticated);
        Ok(identity.subject())
    }
    /// Only somebody who can add a reference to a document may store files.
    async fn contributor(&self, headers: &HeaderMap) -> Result<Subject> {
        let identity = self.identity(headers).await?;
        ensure!(identity.claims().is_some(), Error::Unauthenticated);
        let subject = identity.subject();
        require_contributor(&self.host.request(identity))?;
        Ok(subject)
    }
    async fn grant(
        &self,
        headers: &HeaderMap,
        hash: &str,
        params: Params,
        allow_signed: bool,
    ) -> Result<String> {
        validate_hash(hash)?;
        let id = params
            .document_id
            .filter(|s| !s.trim().is_empty())
            .ok_or(if allow_signed {
                Error::Missing
            } else {
                Error::Invalid
            })?;
        let identity = self.identity(headers).await?;
        self.host.settled(&id).await?;
        let key = DocumentKey::main(&id);
        let signed = allow_signed && (params.expires.is_some() || params.signature.is_some());
        let reactor = &self.host.reactor;
        let (key, allowed) = if signed {
            let signer = self.signer.as_ref().ok_or(Error::Missing)?;
            ensure!(
                signer.verify(
                    hash,
                    &id,
                    params.expires.as_deref().unwrap_or(""),
                    params.signature.as_deref().unwrap_or(""),
                    reactor.store().now_ms().await?
                ),
                Error::Missing
            );
            (key, None)
        } else {
            let doc = self
                .host
                .request(identity.clone())
                .get(&key)
                .await?
                .ok_or(Error::Missing)?;
            let access = doc
                .state
                .as_object()
                .context("missing scopes")?
                .keys()
                .cloned()
                .collect();
            (doc.key(), Some(access))
        };
        let refs = self
            .service
            .applied_references(&key, allowed.as_ref())
            .await
            .map_err(|_| Error::Missing)?;
        ensure!(refs.contains_key(hash), Error::Missing);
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
            Error::Invalid
        );
        Ok(url)
    }
}
pub(crate) fn require_contributor(ctx: &RequestContext) -> Result<()> {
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
        .with_state(config)
}
/// Without the store and the sign-in service, nobody can tell whether the
/// caller is valid.
fn refused(error: anyhow::Error) -> anyhow::Error {
    match ph_api::undecided(&error) {
        Some(_) => error,
        None => Error::Unauthenticated.into(),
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
            Some(Error::Unauthenticated) => (401, json!({"error":"Unauthenticated"})),
            Some(Error::Missing | Error::Forbidden) => {
                (404, json!({"error":"Attachment not found"}))
            }
            Some(Error::Invalid) => (400, json!({"error":"Invalid attachment request"})),
            Some(Error::TooManyReservations(limit)) => (
                429,
                json!({"error":"Too many open reservations","limit":limit}),
            ),
            Some(Error::StorageFull { of_account, limit }) => {
                let whose = if *of_account { "account" } else { "server" };
                let error = "No room for attachments";
                (507, json!({"error":error,"limit":limit,"of":whose}))
            }
            Some(Error::TooLarge) => (413, json!({"error":"Upload too large"})),
            None if Fault::FORBIDDEN.caused(&self.0) => (
                403,
                json!({"error":Fault::of(&self.0).and_then(Fault::detail)}),
            ),
            None if Fault::DRIVE_MOVING.caused(&self.0) => (
                503,
                json!({"error":Fault::of(&self.0).and_then(Fault::detail)}),
            ),
            None if ph_api::store_unavailable(&self.0).is_some() => {
                (503, json!({"error":"The store is not available"}))
            }
            None if let Some((code, text)) = ph_api::undecided(&self.0) => {
                let answer = Json(json!({"error":text,"code":code}));
                let headers = [(header::CACHE_CONTROL, "no-store")];
                let status = StatusCode::SERVICE_UNAVAILABLE;
                return ph_api::later((status, headers, answer).into_response());
            }
            None => (500, json!({"error":"Internal error"})),
        };
        (
            StatusCode::from_u16(status).unwrap(),
            [(header::CACHE_CONTROL, "no-store")],
            Json(value),
        )
            .into_response()
    }
}
async fn reserve(
    State(c): State<Routes>,
    headers: HeaderMap,
    body: std::result::Result<Json<Options>, axum::extract::rejection::JsonRejection>,
) -> Reply {
    let subject = c.contributor(&headers).await?;
    let Json(mut opts) = body.map_err(|_| Error::Invalid)?;
    if let Some(claim) = &mut opts.client_hash {
        claim.make_ascii_lowercase()
    }
    // The host in front can remember an earlier object of the document.
    let drive = headers.get("drive-id").and_then(|id| id.to_str().ok());
    let document = opts.document_id.as_deref().or(drive);
    let visit = match c.host.visit(document).await {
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
    body: Body,
) -> Reply {
    if let Some(Extension(report)) = report {
        return reported(&c, &id, &headers, report).await;
    }
    let user = c.contributor(&headers).await?;
    let result = c
        .service
        .upload(&user, &id, body.into_data_stream().map_err(Into::into))
        .await?;
    Ok(Json(result).into_response())
}
/// An upload whose bytes stay with the host in front. Only its first report
/// needs the account, which can lose its credential before the last byte. The
/// others have the name of the order.
async fn reported(c: &Routes, id: &str, headers: &HeaderMap, report: Report) -> Reply {
    match report {
        Report::Ask { length } => {
            let user = c.contributor(headers).await?;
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
    Ok(Json(
        c.service
            .reservation(&c.writer(&headers).await?, &id)
            .await?,
    )
    .into_response())
}
async fn cancel(State(c): State<Routes>, Path(id): Path<String>, headers: HeaderMap) -> Reply {
    c.service.cancel(&c.writer(&headers).await?, &id).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Params {
    document_id: Option<String>,
    signature: Option<String>,
    expires: Option<String>,
    expires_in: Option<String>,
}
type Parameters = std::result::Result<Query<Params>, axum::extract::rejection::QueryRejection>;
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
    params: Parameters,
    method: Method,
    report: Option<Extension<Report>>,
) -> Reply {
    let hash = hash.to_ascii_lowercase();
    c.grant(&headers, &hash, params.map_err(|_| Error::Missing)?.0, true)
        .await?;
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
        (meta, Body::from_stream(bytes.into_stream()))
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
    params: Parameters,
) -> Reply {
    let hash = hash.to_ascii_lowercase();
    let Query(params) = params.map_err(|_| Error::Invalid)?;
    let cap = c.max_ttl_seconds.max(1);
    let ttl = if let Some(s) = &params.expires_in {
        if s.starts_with('0') || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(Error::Invalid.into());
        }
        s.parse::<u32>().map_err(|_| Error::Invalid)?.min(cap)
    } else {
        cap.min(300)
    };
    let id = c.grant(&headers, &hash, params, false).await?;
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
