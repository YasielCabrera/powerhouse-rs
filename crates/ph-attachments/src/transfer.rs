use crate::{
    Error, Header, Opened, Options, Progress, Service, Source, Status, parts::Copy, reference,
    validate_hash,
};
use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use ph_http::{
    Body, Client, Egress, HeaderName, Method, Request, Response, StatusCode, Url, header,
};
use ph_sdk::Subject;
use serde::Deserialize;
use serde_json::Value;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// The answers without a file are small.
const MAX_ANSWER: usize = 1024 * 1024;
/// A larger file is worth one more question, for a way around the server.
const LARGE: u64 = 4 * 1024 * 1024;
const STALLED: &str = "attachment transfer stalled";

#[derive(Debug)]
pub enum Fetch {
    Cached(Header),
    Pending {
        retry_after: Duration,
        metadata: Value,
    },
    Stored(Header),
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    file_name: String,
    mime_type: String,
    extension: Option<String>,
    size_bytes: u64,
    created_at_utc: String,
}

/// A client and its rule.
type Bucket = (Egress, Arc<dyn Client>);
type Credentials = Arc<dyn Fn() -> Result<String> + Send + Sync>;
/// Auth tokens are generated for each Switchboard request. Redirects are
/// refused so a different origin never receives the caller's credentials.
#[derive(Clone)]
pub struct Remote {
    client: Arc<dyn Client>,
    /// The client for the addresses that this server names.
    bucket: Arc<Mutex<Option<Bucket>>>,
    base: Url,
    stall: Duration,
    credentials: Option<Credentials>,
}
impl Remote {
    /// The Reactor and attachment endpoints must share an origin and prefix.
    pub fn from_graphql(url: &str) -> Result<Self> {
        let url = Url::parse(url)?;
        ensure!(
            url.query().is_none() && url.fragment().is_none(),
            "invalid GraphQL endpoint"
        );
        let mut root = url.clone();
        let path = url.path().trim_end_matches('/');
        let prefix = path
            .strip_suffix("/graphql/r")
            .or_else(|| path.strip_suffix("/graphql"))
            .context("expected Switchboard GraphQL endpoint")?;
        root.set_path(prefix);
        Self::new(root.as_str())
    }
    pub(crate) fn origin(&self) -> &str {
        self.base.as_str()
    }
    pub(crate) fn authenticated(&self) -> bool {
        self.credentials.is_some()
    }
    pub fn new(base: &str) -> Result<Self> {
        let base = Url::parse(&format!("{}/", base.trim_end_matches('/')))?;
        ensure!(
            matches!(base.scheme(), "http" | "https")
                && base.host().is_some()
                && base.password().is_none()
                && base.username().is_empty()
                && base.query().is_none()
                && base.fragment().is_none(),
            "invalid remote"
        );
        Ok(Self {
            client: open(Egress::operator())?,
            bucket: Default::default(),
            base,
            stall: Duration::from_secs(60),
            credentials: None,
        })
    }
    /// End a transfer when nothing moves for this long. A transfer that moves
    /// can take any time.
    pub fn stall_limit(mut self, limit: Duration) -> Self {
        self.stall = limit;
        self
    }
    async fn within<T, E: Into<anyhow::Error>>(
        &self,
        answer: impl Future<Output = std::result::Result<T, E>>,
    ) -> Result<T> {
        let answer = Progress::default().watch(self.stall, answer).await;
        answer.context(STALLED)?.map_err(Into::into)
    }
    pub fn authorization(
        mut self,
        credentials: impl Fn() -> Result<String> + Send + Sync + 'static,
    ) -> Self {
        self.credentials = Some(Arc::new(credentials));
        self
    }
    fn authorize(&self, request: Request) -> Result<Request> {
        Ok(match &self.credentials {
            Some(token) => request.header(header::AUTHORIZATION, &token()?)?,
            None => request,
        })
    }
    /// The client for the address in an answer about a direct transfer, which
    /// came from `peer`.
    fn bucket(&self, peer: Option<IpAddr>) -> Result<Arc<dyn Client>> {
        let egress = Egress::named_by(&self.base, peer);
        let mut known = self.bucket.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((same, client)) = &*known
            && *same == egress
        {
            return Ok(client.clone());
        }
        let client = open(egress.clone())?;
        *known = Some((egress, client.clone()));
        Ok(client)
    }
    /// The address in the answer about a direct transfer. It never gets the
    /// credentials of the caller.
    fn bucket_url(&self, target: &Value, method: Method) -> Result<Url> {
        let url = Url::parse(target["url"].as_str().context("invalid transfer target")?)?;
        let local = |u: &Url| matches!(u.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"));
        ensure!(
            (url.scheme() == "https"
                || (url.scheme() == "http" && local(&self.base) && local(&url)))
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none()
                && target["method"] == method.as_str(),
            "invalid direct transfer target"
        );
        Ok(url)
    }
    /// The same file from the bucket of the server, so that a large file does
    /// not go through the server. None if the server has no bucket for this.
    async fn bucket_file(
        &self,
        document_id: &str,
        hash: &str,
        size: u64,
    ) -> Result<Option<Response>> {
        let path = format!("attachments/{hash}/download-target");
        let mut url = self.base.join(&path)?;
        url.query_pairs_mut().append_pair("documentId", document_id);
        let request = self.authorize(Request::get(url))?;
        let answer = self.within(self.client.send(request)).await?;
        if answer.status != StatusCode::OK {
            return Ok(None);
        }
        let peer = answer.peer();
        let target: Value = self.within(answer.json(MAX_ANSWER)).await?;
        let own = |url: &str| Url::parse(url).is_ok_and(|url| url.origin() == self.base.origin());
        if target["url"].as_str().is_some_and(own) {
            return Ok(None);
        }
        let url = self.bucket_url(&target, Method::GET)?;
        let file = self
            .within(self.bucket(peer)?.send(Request::get(url)))
            .await?;
        ensure!(file.status == StatusCode::OK, refused(file.status));
        ensure!(
            file.content_length().is_none_or(|n| n == size),
            "the bucket has a file of another size"
        );
        Ok(Some(file))
    }
    pub async fn pull(
        &self,
        service: &Service,
        subject: &Subject,
        document_id: &str,
        hash: &str,
    ) -> Result<Fetch> {
        validate_hash(hash)?;
        ensure!(!document_id.is_empty(), "a download needs a document");
        let cached = async || {
            let header = service.stat(hash).await.ok()?;
            (header.status == Status::Available).then_some(Fetch::Cached(header))
        };
        if let Some(cached) = cached().await {
            return Ok(cached);
        }
        let mut place = None;
        if service.blobs.collects() {
            place = Some(service.parts.copy(self.origin()).await?);
            // Another copy may have brought it meanwhile.
            if let Some(cached) = cached().await {
                return Ok(cached);
            }
        }
        let mut url = self.base.join(&format!("attachments/{hash}"))?;
        url.query_pairs_mut().append_pair("documentId", document_id);
        let ask = async || -> Result<Response> {
            let request = self.authorize(Request::get(url.clone()))?;
            self.within(self.client.send(request)).await
        };
        let mut r = ask().await?;
        match r.status {
            StatusCode::ACCEPTED => {
                let delay = r
                    .headers
                    .get(header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                    .unwrap_or(5);
                let metadata = r
                    .headers
                    .get("attachment-pending")
                    .map(|val| serde_json::from_slice(val.as_bytes()))
                    .transpose()?
                    .unwrap_or_default();
                return Ok(Fetch::Pending {
                    retry_after: Duration::from_secs(delay.clamp(1, 86400)),
                    metadata,
                });
            }
            StatusCode::OK => {}
            StatusCode::NOT_FOUND => return Err(Error::Missing.into()),
            _ => anyhow::bail!("attachment fetch failed (HTTP {})", r.status),
        }
        let meta: Metadata = serde_json::from_slice(
            r.headers
                .get("attachment-metadata")
                .context("missing attachment metadata")?
                .as_bytes(),
        )?;
        ensure!(
            r.content_length().is_none_or(|n| n == meta.size_bytes),
            "the server announced two sizes for one file"
        );
        ph_wire::parse_millis(&meta.created_at_utc)?;
        let mut opts =
            Options::new(&meta.file_name, &meta.mime_type).hash_first(hash, meta.size_bytes);
        opts.extension = meta.extension;
        opts.document_id = Some(document_id.to_owned());
        let opts = opts.mended();
        let copy = (&*meta.created_at_utc, place.as_ref());
        if meta.size_bytes > LARGE {
            let direct = match self.bucket_file(document_id, hash, meta.size_bytes).await {
                Ok(Some(file)) => {
                    drop(r);
                    let stored = self.store(service, subject, opts.clone(), copy, file);
                    match stored.await {
                        Ok(header) => return Ok(Fetch::Stored(header)),
                        Err(error) => {
                            r = ask().await?;
                            let status = r.status;
                            ensure!(
                                status == StatusCode::OK,
                                "attachment fetch failed (HTTP {status})"
                            );
                            Err(error)
                        }
                    }
                }
                other => other.map(|_| ()),
            };
            if let Err(error) = direct {
                tracing::info!(
                    remote = self.origin(),
                    "the file comes through the server: {error:#}"
                );
            }
        }
        let stored = self.store(service, subject, opts, copy, r).await?;
        Ok(Fetch::Stored(stored))
    }
    async fn store(
        &self,
        service: &Service,
        subject: &Subject,
        options: Options,
        copy: (&str, Option<&Copy>),
        file: Response,
    ) -> Result<Header> {
        let reservation = service.reserve(subject, options).await?;
        let limit = self.stall;
        let blocks = file.into_blocks();
        let stream = futures::stream::try_unfold(blocks, move |mut blocks| async move {
            let next = ph_rt::time::timeout(limit, blocks.try_next()).await;
            let next = next.ok().context(STALLED)??;
            anyhow::Ok(next.map(|block| (block, blocks)))
        });
        let result = service
            .ingest(
                subject,
                &reservation.reservation_id,
                stream,
                Source {
                    length: None,
                    copy: Some(copy),
                    moves: &|| {},
                },
            )
            .await;
        if result.is_err() {
            let _ = service.cancel(subject, &reservation.reservation_id).await;
        }
        Ok(result?.header)
    }
    /// Transfer a stored object to a remote reservation. Repeating this call
    /// after a lost response is safe because the content address is fixed.
    pub async fn push(&self, service: &Service, hash: &str) -> Result<String> {
        self.push_for(service, hash, None).await
    }
    pub async fn push_for(
        &self,
        service: &Service,
        hash: &str,
        document_id: Option<&str>,
    ) -> Result<String> {
        let (h, mut data) = service.get(hash).await?;
        let mut options = Options::new(&h.file_name, &h.mime_type).hash_first(hash, h.size_bytes);
        options.extension = h.extension;
        options.document_id = document_id.map(str::to_owned);
        let options = options.mended();
        let root = self.base.join("attachments/reservations")?;
        let mut body = serde_json::to_value(&options)?;
        body.as_object_mut()
            .unwrap()
            .retain(|_, value| !value.is_null());
        let request = self.authorize(Request::post(root.clone()).json(&body)?)?;
        let response = self.within(self.client.send(request)).await?;
        let status = response.status;
        ensure!(
            matches!(status, StatusCode::CREATED | StatusCode::CONFLICT),
            "reservation failed (HTTP {status})"
        );
        let peer = response.peer();
        let response: Value = self.within(response.json(MAX_ANSWER)).await?;
        let expected = reference(hash)?;
        ensure!(
            response["ref"] == expected,
            "reservation returned a different content reference"
        );
        if status == StatusCode::CONFLICT {
            ensure!(
                response["error"] == "already_exists",
                "unexpected reservation conflict"
            );
            return Ok(expected);
        }
        let id = response["reservationId"]
            .as_str()
            .context("missing reservation id")?;
        ensure!(
            !id.is_empty()
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
            "the server sent an invalid reservation id"
        );
        let mut url = root;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("the address of the server has no path"))?
            .push(id);
        let reservation = url.clone();
        let target = &response["uploadTarget"];
        let mut reason = None;
        if target["kind"] == "presigned-put" {
            let sent = match self.direct_upload(target) {
                Ok(request) => {
                    let bucket = self.bucket(peer)?;
                    self.send_file(&bucket, request, data, h.size_bytes).await
                }
                // It never left.
                Err(error) => Err(ph_http::Error::Request(error.into()).into()),
            };
            let error = match sent {
                Ok(res) if res.status.is_success() => return Ok(expected),
                Ok(res) => refused(res.status),
                // The bucket can have the file although its answer was lost.
                Err(error) if has_left(&error) => return Err(error),
                Err(error) => error,
            };
            tracing::info!(
                remote = self.origin(),
                "the file goes through the server: {error:#}"
            );
            reason = Some(error);
            data = service.get(hash).await?.1;
        } else {
            ensure!(
                target.is_null() || target["kind"] == "switchboard",
                "the server sent an unknown upload target"
            );
        }
        let request = Request::new(Method::PUT, url)
            .header(header::CONTENT_TYPE, "application/octet-stream")?;
        let request = self.authorize(request)?;
        let sent = self.send_file(&self.client, request, data, h.size_bytes);
        let sent = sent.await.and_then(|res| {
            let status = res.status;
            ensure!(
                status.is_success(),
                "attachment transfer failed (HTTP {status})"
            );
            Ok(res)
        });
        let res = match sent {
            Ok(res) => res,
            Err(error) => {
                self.cancel(reservation).await?;
                return Err(match reason {
                    Some(reason) => error.context(format!("{reason:#}, and through the server")),
                    None => error,
                });
            }
        };
        let result: Value = self.within(res.json(MAX_ANSWER)).await?;
        ensure!(
            result["hash"] == hash && result["ref"] == expected,
            "invalid uploaded hash"
        );
        Ok(expected)
    }
    /// The request for the bucket, still without the file.
    fn direct_upload(&self, target: &Value) -> Result<Request> {
        let mut request = Request::new(Method::PUT, self.bucket_url(target, Method::PUT)?);
        let headers = target["headers"].as_object();
        for (name, value) in headers.context("missing upload headers")? {
            ensure!(
                !matches!(
                    name.to_ascii_lowercase().as_str(),
                    "authorization"
                        | "cookie"
                        | "host"
                        | "proxy-authorization"
                        | "transfer-encoding"
                        | "content-length"
                ),
                "the upload target sets a header that it may not set"
            );
            let name = HeaderName::from_bytes(name.as_bytes())?;
            let value = value.as_str().context("invalid upload header")?;
            request = request.header(name, value)?;
        }
        Ok(request)
    }
    async fn send_file(
        &self,
        client: &Arc<dyn Client>,
        mut request: Request,
        data: Opened,
        size: u64,
    ) -> Result<Response> {
        let progress = Progress::default();
        let blocks = data.into_stream().map_err(Into::into);
        request.body = Body::Stream(Box::pin(progress.follow(blocks)), size);
        let sent = progress.watch(self.stall, client.send(request)).await;
        Ok(sent.context(STALLED)??)
    }
    async fn cancel(&self, reservation: Url) -> Result<()> {
        let cancel = self.authorize(Request::new(Method::DELETE, reservation))?;
        let _ = self.within(self.client.send(cancel)).await;
        Ok(())
    }
}
fn open(egress: Egress) -> Result<Arc<dyn Client>, ph_http::Error> {
    ph_http::open(ph_http::Options {
        // The limit of a stall counts for the rest.
        timeout: None,
        connect_timeout: Some(Duration::from_secs(10)),
        idle_timeout: None,
        egress,
        direct: false,
    })
}
fn refused(status: StatusCode) -> anyhow::Error {
    match status.is_redirection() {
        true => anyhow::anyhow!("the bucket sent a redirect, which is not followed"),
        false => anyhow::anyhow!("the bucket answered HTTP {status}"),
    }
}
/// Whether the bucket can have got the file. `fetch` does not tell, and then
/// the server gets the file too.
fn has_left(error: &anyhow::Error) -> bool {
    use ph_http::Error::{Network, Redirect, Refused, Request, Unreachable};
    let error = error.downcast_ref();
    let unclear = cfg!(target_arch = "wasm32") && matches!(error, Some(Network(..)));
    !unclear
        && !matches!(
            error,
            Some(Refused(_) | Request(_) | Unreachable(..) | Redirect(_))
        )
}

#[cfg(all(test, feature = "routes"))]
mod tests;
