use crate::{Error, Header, Options, Progress, Service, Status, reference, validate_hash};
use anyhow::{Context, Result, ensure};
use futures::TryStreamExt;
use ph_sdk::Subject;
use reqwest::{Client, RequestBuilder, StatusCode, Url, header};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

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

type Credentials = Arc<dyn Fn() -> Result<String> + Send + Sync>;
/// Auth tokens are generated for each Switchboard request. Redirects are
/// refused so a different origin never receives the caller's credentials.
#[derive(Clone)]
pub struct Remote {
    client: Client,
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
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            client,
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
    fn authorize(&self, r: RequestBuilder) -> Result<RequestBuilder> {
        if let Some(f) = &self.credentials {
            let mut auth = header::HeaderValue::from_str(&f()?)?;
            auth.set_sensitive(true);
            return Ok(r.header(header::AUTHORIZATION, auth));
        }
        Ok(r)
    }
    pub async fn pull(
        &self,
        service: &Service,
        subject: &Subject,
        document_id: &str,
        hash: &str,
    ) -> Result<Fetch> {
        validate_hash(hash)?;
        ensure!(!document_id.is_empty(), Error::Invalid);
        if let Ok(h) = service.stat(hash).await
            && h.status == Status::Available
        {
            return Ok(Fetch::Cached(h));
        }
        let url = self.base.join(&format!("attachments/{hash}"))?;
        let request = self.authorize(self.client.get(url).query(&[("documentId", document_id)]))?;
        let r = self.within(request.send()).await?;
        match r.status() {
            StatusCode::ACCEPTED => {
                let delay = r
                    .headers()
                    .get(header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                    .unwrap_or(5);
                let metadata = r
                    .headers()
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
            _ => anyhow::bail!("attachment fetch failed (HTTP {})", r.status()),
        }
        let meta: Metadata = serde_json::from_slice(
            r.headers()
                .get("attachment-metadata")
                .context("missing attachment metadata")?
                .as_bytes(),
        )?;
        ensure!(
            r.content_length().is_none_or(|n| n == meta.size_bytes),
            Error::Invalid
        );
        ph_wire::parse_millis(&meta.created_at_utc)?;
        let mut opts =
            Options::new(&meta.file_name, &meta.mime_type).hash_first(hash, meta.size_bytes);
        opts.extension = meta.extension;
        opts.document_id = Some(document_id.to_owned());
        let reservation = service.reserve(subject, opts).await?;
        let limit = self.stall;
        let blocks = Box::pin(r.bytes_stream());
        let stream = futures::stream::try_unfold(blocks, move |mut blocks| async move {
            let next = tokio::time::timeout(limit, blocks.try_next()).await;
            let next = next.ok().context(STALLED)??;
            anyhow::Ok(next.map(|block| (block, blocks)))
        });
        let result = service
            .ingest(
                subject,
                &reservation.reservation_id,
                stream,
                Some(meta.created_at_utc),
            )
            .await;
        if result.is_err() {
            let _ = service.cancel(subject, &reservation.reservation_id).await;
        }
        Ok(Fetch::Stored(result?.header))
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
        let (h, data) = service.get(hash).await?;
        let mut options = Options::new(&h.file_name, &h.mime_type).hash_first(hash, h.size_bytes);
        options.extension = h.extension;
        options.document_id = document_id.map(str::to_owned);
        let root = self.base.join("attachments/reservations")?;
        let mut body = serde_json::to_value(&options)?;
        body.as_object_mut()
            .unwrap()
            .retain(|_, value| !value.is_null());
        let request = self.authorize(self.client.post(root.clone()).json(&body))?;
        let response = self.within(request.send()).await?;
        let status = response.status();
        ensure!(
            matches!(status, StatusCode::CREATED | StatusCode::CONFLICT),
            "reservation failed (HTTP {status})"
        );
        let response: Value = self.within(response.json()).await?;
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
            Error::Invalid
        );
        let mut url = root;
        url.path_segments_mut()
            .map_err(|_| Error::Invalid)?
            .push(id);
        let reservation = url.clone();
        let target = &response["uploadTarget"];
        let direct = target["kind"] == "presigned-put";
        let req = if direct {
            let url = Url::parse(target["url"].as_str().context("invalid upload target")?)?;
            let local = |u: &Url| matches!(u.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"));
            ensure!(
                (url.scheme() == "https"
                    || (url.scheme() == "http" && local(&self.base) && local(&url)))
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.fragment().is_none()
                    && target["method"] == "PUT",
                "invalid direct upload target"
            );
            let mut req = self.client.put(url);
            for (k, v) in target["headers"]
                .as_object()
                .context("missing upload headers")?
            {
                ensure!(
                    !matches!(
                        k.to_ascii_lowercase().as_str(),
                        "authorization"
                            | "cookie"
                            | "host"
                            | "proxy-authorization"
                            | "transfer-encoding"
                            | "content-length"
                    ),
                    Error::Invalid
                );
                req = req.header(k, v.as_str().ok_or(Error::Invalid)?);
            }
            req
        } else {
            ensure!(
                target.is_null() || target["kind"] == "switchboard",
                Error::Invalid
            );
            self.authorize(
                self.client
                    .put(url)
                    .header(header::CONTENT_TYPE, "application/octet-stream"),
            )?
        };
        let progress = Progress::default();
        let body = reqwest::Body::wrap_stream(progress.follow(data.into_stream()));
        let sending = req
            .header(header::CONTENT_LENGTH, h.size_bytes)
            .body(body)
            .send();
        let res = match progress.watch(self.stall, sending).await {
            Some(Ok(res)) => Ok(res),
            Some(Err(error)) => Err(error.without_url().into()),
            None => Err(anyhow::anyhow!(STALLED)),
        };
        let refused = res.as_ref().is_ok_and(|res| !res.status().is_success());
        // A bucket can have the file although its answer was lost.
        if refused || (res.is_err() && !direct) {
            let cancel = self.authorize(self.client.delete(reservation))?;
            let _ = self.within(cancel.send()).await;
        }
        let res = res?;
        ensure!(
            !refused,
            "attachment transfer failed (HTTP {})",
            res.status()
        );
        if !direct {
            let result: Value = self.within(res.json()).await?;
            ensure!(
                result["hash"] == hash && result["ref"] == expected,
                "invalid uploaded hash"
            );
        }
        Ok(expected)
    }
}
