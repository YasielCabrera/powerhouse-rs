//! Only reservation-scoped staging keys receive untrusted writes. A successful
//! PUT has no Switchboard callback, so reads, retries and the background sweep
//! settle reservations by validating the bytes before publishing metadata.
//! One of them does it at a time. The bytes stay in the bucket: it knows their
//! digest, or the server reads them once, and the bucket copies them.
use super::{ACCESS, S3Config, SECRET, required};
use crate::duty::{Page, earlier};
use crate::{
    Error, HEADER, Header, Pending, RESERVATION, Reservation, Service, Status, archive,
    objects::{FOLDER, Names, Objects},
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures::TryStreamExt;
use hmac::{Hmac, Mac};
use object_store::{
    ClientOptions, GetOptions, ObjectStore,
    aws::{AmazonS3, AmazonS3Builder},
    path::Path,
    prefix::PrefixStore,
    signer::Signer,
};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use ph_http::{Client, HeaderMap, HeaderName, Method, Request, StatusCode, header};
use ph_store::Commit;
use ph_wire::{millis_iso, parse_millis, timestamp};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use url::{Position, Url};

const CHECKSUM: &str = "x-amz-checksum-sha256";
const CHECKSUM_MODE: &str = "x-amz-checksum-mode";
const COPY_SOURCE: &str = "x-amz-copy-source";
const COPY_IF_MATCH: &str = "x-amz-copy-source-if-match";
const METADATA: &str = "x-amz-metadata-directive";
/// How long a request to the bucket can take. The copy of a large file needs
/// some time.
const PATIENCE: Duration = Duration::from_secs(300);
/// How long an address is good that this server uses itself. The clocks of the
/// server and of the bucket can differ so much.
const OWN_TTL: Duration = Duration::from_secs(15 * 60);
/// The attempts of a request, and the wait before the second one.
const TRIES: u32 = 5;
const PAUSE: Duration = Duration::from_millis(100);
/// How long a reader waits for the check of somebody else.
const WAIT: Duration = Duration::from_secs(30);
const UNRESERVED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');
pub(crate) const CLEANUP: &str = "attachments.incoming";
#[derive(Clone)]
pub(crate) struct Direct {
    store: AmazonS3,
    client: Arc<dyn Client>,
    bucket: String,
    prefix: String,
}
/// A file in the bucket that nobody has checked.
struct Arrived {
    size: u64,
    /// Changes with the bytes.
    tag: String,
    /// The digest that the bucket computed itself, if it does so.
    sha256: Option<String>,
}
enum Copied {
    Done,
    /// The file is not the checked one any more.
    Changed,
    /// This provider does not copy with a condition.
    Refused(StatusCode),
}
/// Sign an address that has the other parameters of AWS Signature Version 4
/// again, with these headers next to its host.
fn sign(
    method: &Method,
    mut url: Url,
    headers: &BTreeMap<&str, String>,
    secret: &str,
) -> Result<Url> {
    let host = url[Position::BeforeHost..Position::AfterPort].to_owned();
    let mut headers = headers.clone();
    headers.insert("host", host);
    let names = headers.keys().copied().collect::<Vec<_>>().join(";");
    let mut query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
    query.remove("X-Amz-Signature");
    query.insert("X-Amz-SignedHeaders".into(), names.clone());
    let part = |name: &str| query.get(name).context("incomplete S3 address");
    let date = part("X-Amz-Date")?;
    let scope = part("X-Amz-Credential")?;
    let (_, scope) = scope.split_once('/').context("invalid S3 credential")?;

    let encoded = |text: &str| utf8_percent_encode(text, UNRESERVED).to_string();
    let parameters: Vec<_> = query
        .iter()
        .map(|(name, value)| format!("{}={}", encoded(name), encoded(value)))
        .collect();
    let parameters = parameters.join("&");
    let lines: String = headers
        .iter()
        .map(|(name, value)| {
            let words: Vec<_> = value.split_whitespace().collect();
            format!("{name}:{}\n", words.join(" "))
        })
        .collect();
    let request = format!(
        "{method}\n{}\n{parameters}\n{lines}\n{names}\nUNSIGNED-PAYLOAD",
        url.path()
    );
    let request = hex::encode(Sha256::digest(request));
    let text = format!("AWS4-HMAC-SHA256\n{date}\n{scope}\n{request}");
    let mac = |key: &[u8], text: &str| -> Result<Vec<u8>> {
        let mut mac = Hmac::<Sha256>::new_from_slice(key)?;
        mac.update(text.as_bytes());
        Ok(mac.finalize().into_bytes().to_vec())
    };
    let mut key = format!("AWS4{secret}").into_bytes();
    // The day, the region, the service and the end of the scope.
    for part in scope.split('/') {
        key = mac(&key, part)?;
    }
    let signature = hex::encode(mac(&key, &text)?);
    url.set_query(Some(&format!("{parameters}&X-Amz-Signature={signature}")));
    Ok(url)
}
/// The reason can name the address and the credentials.
fn unsigned(step: &'static str) -> Error {
    tracing::warn!("could not sign an address of S3 for the {step} of an attachment");
    Error::NoTarget(step)
}
/// The same for a request of this server to the bucket.
fn failed(error: &anyhow::Error) -> anyhow::Error {
    let status = error.downcast_ref::<ph_http::Error>();
    let reason = match status {
        Some(ph_http::Error::Timeout(_)) => "no answer in time",
        Some(_) => "no connection",
        None => "the request failed",
    };
    tracing::warn!("the bucket of the attachments failed: {reason}");
    Error::NoStorage.into()
}
fn incoming(id: &str) -> String {
    format!("incoming/{id}")
}
/// The longest time of a check. Two copies have time to end, and a file can come
/// at 1 MB for each second.
pub(crate) fn check_time(size: u64) -> Duration {
    2 * PATIENCE + Duration::from_millis(size / 1000)
}

impl Direct {
    fn new(store: AmazonS3, bucket: &str, prefix: &str) -> Result<Self> {
        Ok(Self {
            store,
            client: ph_http::open(ph_http::Options::within(PATIENCE))?,
            bucket: bucket.into(),
            prefix: prefix.into(),
        })
    }
    fn key(&self, path: &str) -> Path {
        Path::from(format!("{}/{}", self.prefix, path))
    }
    pub(crate) async fn upload(&self, r: &Reservation, ttl: u32) -> Result<Value> {
        let hash = r
            .options
            .client_hash
            .as_deref()
            .context("missing S3 checksum")?;
        let checksum = STANDARD.encode(hex::decode(hash)?);
        let size = r.options.size_bytes.context("missing S3 upload size")?;
        let mime = &r.options.mime_type;
        // Without the length, the address would take any file with this digest.
        let headers = BTreeMap::from([
            (header::CONTENT_LENGTH.as_str(), size.to_string()),
            (header::CONTENT_TYPE.as_str(), mime.clone()),
            (CHECKSUM, checksum.clone()),
        ]);
        let url = self
            .signed_put(&self.key(&incoming(&r.reservation_id)), ttl, &headers)
            .await
            .map_err(|_| unsigned("upload"))?;
        // Every HTTP client sends the length itself, and a page may not set it.
        Ok(
            json!({"kind":"presigned-put","method":"PUT","headers":{"content-type":mime,CHECKSUM:checksum},"url":url.as_str(),"expiresAtUtc":r.expires_at_utc}),
        )
    }
    /// The object store knows the address and the credentials, but it refuses
    /// to sign a length.
    async fn signed_put(
        &self,
        key: &Path,
        ttl: u32,
        headers: &BTreeMap<&str, String>,
    ) -> Result<Url> {
        let ttl = Duration::from_secs(ttl.into());
        self.signed(&Method::PUT, key, ttl, headers).await
    }
    async fn signed(
        &self,
        method: &Method,
        key: &Path,
        ttl: Duration,
        headers: &BTreeMap<&str, String>,
    ) -> Result<Url> {
        let url = self.store.signed_url(method.clone(), key, ttl).await?;
        let credential = self.store.credentials().get_credential().await?;
        sign(method, url, headers, &credential.secret_key)
    }
    /// The object store does not send these headers. Both requests can be
    /// repeated without harm, and S3 asks for that when it is busy.
    async fn send(
        &self,
        method: Method,
        key: &Path,
        headers: &BTreeMap<&str, String>,
    ) -> Result<(StatusCode, HeaderMap)> {
        let mut pause = PAUSE;
        for attempt in 1.. {
            let answer = self.send_once(method.clone(), key, headers).await;
            let is_brief = match &answer {
                Ok((status, _)) => {
                    let busy = [StatusCode::REQUEST_TIMEOUT, StatusCode::TOO_MANY_REQUESTS];
                    let is_missing = *status == StatusCode::NOT_IMPLEMENTED;
                    busy.contains(status) || status.is_server_error() && !is_missing
                }
                Err(error) => error.downcast_ref().is_some_and(ph_http::Error::is_outage),
            };
            if !is_brief || attempt >= TRIES {
                return answer;
            }
            tokio::time::sleep(pause).await;
            pause *= 3;
        }
        unreachable!("the last attempt returns")
    }
    async fn send_once(
        &self,
        method: Method,
        key: &Path,
        headers: &BTreeMap<&str, String>,
    ) -> Result<(StatusCode, HeaderMap)> {
        let url = self.signed(&method, key, OWN_TTL, headers).await?;
        let is_copy = method == Method::PUT;
        let mut request = Request::new(method, url);
        for (name, value) in headers {
            request = request.header(HeaderName::try_from(*name)?, value)?;
        }
        if is_copy {
            // S3 wants the length of an empty body too.
            request = request.header(header::CONTENT_LENGTH, "0")?;
        }
        let answer = self.client.send(request).await?;
        let (mut status, headers) = (answer.status, answer.headers.clone());
        if is_copy && status.is_success() {
            // S3 answers before it copies, so a failure can come with status 200.
            let text = answer.read(64 * 1024).await?;
            if !String::from_utf8_lossy(&text).contains("CopyObjectResult") {
                status = StatusCode::INTERNAL_SERVER_ERROR;
            }
        }
        Ok((status, headers))
    }
    async fn arrived(&self, path: &str) -> Result<Option<Arrived>> {
        let headers = BTreeMap::from([(CHECKSUM_MODE, "ENABLED".to_owned())]);
        let answer = self.send(Method::HEAD, &self.key(path), &headers).await?;
        let (status, headers) = answer;
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        ensure!(status.is_success(), "HTTP {status}");
        let field = |name: &str| headers.get(name)?.to_str().ok();
        let size = field(header::CONTENT_LENGTH.as_str()).context("no size")?;
        // The digest of a file in parts is not the one of its bytes.
        let digest = field(CHECKSUM).and_then(|digest| STANDARD.decode(digest).ok());
        Ok(Some(Arrived {
            size: size.parse()?,
            tag: field(header::ETAG.as_str()).context("no ETag")?.to_owned(),
            sha256: digest.filter(|digest| digest.len() == 32).map(hex::encode),
        }))
    }
    /// The digest of the bytes, or `None` if somebody replaced the file.
    async fn digest(&self, path: &str, file: &Arrived) -> Result<Option<String>> {
        let options = GetOptions::new().with_if_match(Some(file.tag.clone()));
        let object = match self.store.get_opts(&self.key(path), options).await {
            Err(
                object_store::Error::NotFound { .. } | object_store::Error::Precondition { .. },
            ) => {
                return Ok(None);
            }
            object => object?,
        };
        let mut digest = Sha256::new();
        let mut blocks = object.into_stream();
        while let Some(block) = blocks.try_next().await? {
            digest.update(&block);
        }
        Ok(Some(hex::encode(digest.finalize())))
    }
    /// The bucket copies the file, if it is still this one. A client can send
    /// other bytes to its address at any moment. It could also have sent headers
    /// that change what a browser makes of the file, so the copy gets its own.
    async fn copy(&self, from: &str, file: &Arrived, header: &Header, to: &str) -> Result<Copied> {
        let headers = BTreeMap::from([
            (COPY_SOURCE, format!("/{}/{}", self.bucket, self.key(from))),
            (COPY_IF_MATCH, file.tag.clone()),
            (METADATA, "REPLACE".to_owned()),
            (header::CONTENT_TYPE.as_str(), header.mime_type.clone()),
        ]);
        let (status, _) = self.send(Method::PUT, &self.key(to), &headers).await?;
        match status {
            StatusCode::NOT_FOUND | StatusCode::PRECONDITION_FAILED => return Ok(Copied::Changed),
            status if status.is_client_error() || status == StatusCode::NOT_IMPLEMENTED => {
                return Ok(Copied::Refused(status));
            }
            status => ensure!(status.is_success(), "HTTP {status}"),
        }
        Ok(Copied::Done)
    }
    pub(crate) async fn download(&self, path: &str, ttl: u64) -> Result<Value> {
        let expires = millis_iso(parse_millis(&timestamp())? + i64::try_from(ttl)? * 1000)?;
        let url = self
            .store
            .signed_url(Method::GET, &self.key(path), Duration::from_secs(ttl))
            .await
            .map_err(|_| unsigned("download"))?;
        Ok(
            json!({"kind":"presigned-get","method":"GET","headers":{},"url":url.as_str(),"expiresAtUtc":expires}),
        )
    }
}
impl Service {
    pub fn s3_with_config(
        reactor: ph_sdk::Reactor,
        bucket: &str,
        config: &S3Config,
    ) -> Result<Self> {
        config.validate(bucket)?;
        let env = |key: &str| std::env::var(key).ok();
        let endpoint = config.url(bucket)?;
        ph_http::use_ring();
        let store = AmazonS3Builder::new()
            .with_client_options(ClientOptions::new().with_pool_idle_timeout(ph_http::IDLE))
            .with_region(&config.region)
            .with_bucket_name(bucket)
            .with_access_key_id(required(&env, ACCESS)?)
            .with_secret_access_key(required(&env, SECRET)?)
            .with_allow_http(endpoint.scheme() == "http")
            .with_virtual_hosted_style_request(!config.path_style(bucket, &endpoint))
            .with_endpoint(endpoint.as_str().trim_end_matches('/'))
            .build()
            .map_err(|_| anyhow::anyhow!("could not initialize S3 storage"))?;
        Self::in_bucket(reactor, store, bucket, &config.prefix)
    }
    fn in_bucket(
        reactor: ph_sdk::Reactor,
        store: AmazonS3,
        bucket: &str,
        prefix: &str,
    ) -> Result<Self> {
        let objects = PrefixStore::new(store.clone(), prefix);
        let mut objects = Objects::new(Arc::new(objects));
        objects.names = Names::Nested;
        objects.bucket = true;
        let mut s = Self::over(reactor, Arc::new(objects));
        s.direct = Some(Direct::new(store, bucket, prefix)?);
        Ok(s)
    }

    /// Check a file that came to the bucket and publish it. `None` if it is not
    /// there, if it was wrong, or if somebody else checks it now.
    pub(crate) async fn finish_direct(
        &self,
        pending: &Pending,
        revision: u64,
    ) -> Result<Option<Header>> {
        let direct = self.direct.as_ref().context("no bucket")?;
        let size = pending.reservation.options.size_bytes;
        ensure!(
            size.context("missing S3 upload size")? <= self.max_bytes,
            Error::TooLarge
        );
        if pending.is_checked(self.reactor.store().now_ms().await? as i64) {
            return Ok(None);
        }
        let path = incoming(&pending.reservation.reservation_id);
        let file = direct
            .arrived(&path)
            .await
            .map_err(|error| failed(&error))?;
        let Some(file) = file else {
            return Ok(None);
        };
        let (service, mut pending) = (self.clone(), pending.clone());
        // A caller that goes away must not leave the lease behind.
        let work = async move {
            let Some(revision) = service.begin_check(&mut pending, revision).await? else {
                return Ok(None);
            };
            let settled = service.settle_direct(&pending, revision, &file).await;
            if !matches!(settled, Ok(Some(_))) {
                service.end_check(&mut pending, revision).await;
            }
            settled
        };
        ph_rt::spawn(ph_store::Share::now().hold(work))
            .await
            .context("the check stopped")?
    }
    /// The file after the check of somebody else, or `None` if that takes long
    /// or did not find the announced file.
    pub(crate) async fn await_check(&self, id: &str, hash: &str) -> Result<Option<Header>> {
        let store = self.reactor.store();
        let start = tokio::time::Instant::now();
        while start.elapsed() < WAIT {
            let record = store.get(RESERVATION, id).await?.value;
            let now = store.now_ms().await? as i64;
            let pending = record.map(serde_json::from_value::<Pending>).transpose()?;
            if pending.is_none_or(|pending| !pending.is_checked(now)) {
                let header = store.get(HEADER, hash).await?.value;
                let header = header.map(serde_json::from_value::<Header>).transpose()?;
                return Ok(header.filter(|header| header.status == Status::Available));
            }
            tokio::time::sleep(PAUSE).await;
        }
        Ok(None)
    }
    /// Take the lease of a reservation. Returns its new revision.
    async fn begin_check(&self, pending: &mut Pending, revision: u64) -> Result<Option<u64>> {
        let size = pending.reservation.options.size_bytes.unwrap_or(0);
        let time = i64::try_from(check_time(size).as_millis())?;
        let now = self.reactor.store().now_ms().await? as i64;
        pending.checked_until = Some(now + time);
        self.save_check(pending, revision).await
    }
    /// The next look at the upload begins again.
    async fn end_check(&self, pending: &mut Pending, revision: u64) {
        pending.checked_until = None;
        if let Err(error) = self.save_check(pending, revision).await {
            tracing::debug!("the lease of an upload stays: {error:#}");
        }
    }
    async fn save_check(&self, pending: &Pending, revision: u64) -> Result<Option<u64>> {
        let mut batch = Commit::default();
        batch.guard(RESERVATION, &pending.reservation.reservation_id, revision);
        pending.save(&mut batch);
        match self.reactor.store().commit(batch).await {
            Err(error) if error.is_conflict() => Ok(None),
            receipt => Ok(receipt?.revisions.first().copied()),
        }
    }
    async fn settle_direct(
        &self,
        pending: &Pending,
        revision: u64,
        file: &Arrived,
    ) -> Result<Option<Header>> {
        let r = &pending.reservation;
        let kind = &r.options;
        let hash = kind.client_hash.as_deref().context("missing S3 checksum")?;
        let size = kind.size_bytes.context("missing S3 upload size")?;
        let id = &r.reservation_id;
        let header = Header {
            hash: hash.to_owned(),
            mime_type: kind.mime_type.clone(),
            file_name: kind.file_name.clone(),
            extension: kind.extension.clone(),
            size_bytes: size,
            status: Status::Available,
            source: "local".into(),
            created_at_utc: r.created_at_utc.clone(),
            last_accessed_at_utc: timestamp(),
            expires_at_utc: None,
        };
        let store = self.reactor.store();
        // Some S3-compatible providers do not enforce the checksum header.
        // A bad upload must not keep other reservations from being settled.
        let refuse = async || {
            let mut batch = Commit::default();
            batch.guard(RESERVATION, id, revision);
            pending.remove(&mut batch);
            match store.commit(batch).await {
                // Another check has the reservation now, and needs the file.
                Err(e) if e.is_conflict() => return Ok(None),
                result => result?,
            };
            self.forget_upload(id).await;
            Ok(None)
        };
        let name = match self.keep_arrived(&header, id, file).await {
            Ok(Some(name)) => name,
            Ok(None) => return Ok(None),
            Err(e) if e.is::<archive::IntegrityError>() => return refuse().await,
            Err(e) => return Err(e),
        };
        let result = match self.publish(pending, revision, header, &name).await {
            Ok(v) => Some(v.header),
            Err(e) if matches!(e.downcast_ref::<Error>(), Some(Error::Missing)) => {
                if self.has_reservation(id).await? {
                    // Another check has it now, and needs the file.
                    return Ok(None);
                }
                let header = store.get(HEADER, hash).await?.value;
                header.map(serde_json::from_value).transpose()?
            }
            Err(e) if matches!(e.downcast_ref::<Error>(), Some(Error::StorageFull { .. })) => {
                return refuse().await;
            }
            Err(e) => return Err(e),
        };
        self.forget_upload(id).await;
        Ok(result)
    }
    /// What stays is removed when the reservation has ended.
    async fn forget_upload(&self, id: &str) {
        let _ = self.blobs.delete(&incoming(id)).await;
    }
    /// Check a copy of the file and give it its place. `None` if the file
    /// changed meanwhile.
    async fn keep_arrived(
        &self,
        header: &Header,
        id: &str,
        file: &Arrived,
    ) -> Result<Option<String>> {
        // No client has its address, and another check of this upload has a copy
        // of its own. So nobody replaces it after the check.
        let staged = format!("{FOLDER}/{}", uuid::Uuid::new_v4());
        let kept = self.keep_copy(header, id, file, &staged).await;
        // The sweep of unfinished uploads finds it if this server stops here.
        let _ = self.blobs.delete(&staged).await;
        kept
    }
    /// The place can have the same file from an earlier upload, so nothing else
    /// ever comes there.
    async fn keep_copy(
        &self,
        header: &Header,
        id: &str,
        file: &Arrived,
        staged: &str,
    ) -> Result<Option<String>> {
        let direct = self.direct.as_ref().context("no bucket")?;
        let path = incoming(id);
        let check = |size: u64, digest: Option<&String>| {
            let wrong = archive::IntegrityError("the file is not the announced one");
            let is_right = size == header.size_bytes && digest.is_none_or(|d| *d == header.hash);
            is_right.then_some(()).ok_or(wrong)
        };
        check(file.size, file.sha256.as_ref())?;
        let place = self.blobs.place(&header.hash).context("no place")?;
        let copied = direct.copy(&path, file, header, staged).await;
        let mut copied = copied.map_err(|error| failed(&error))?;
        if matches!(copied, Copied::Done) {
            let copy = direct.arrived(staged).await.map_err(|e| failed(&e))?;
            let Some(copy) = copy else {
                return Ok(None);
            };
            let digest = match &copy.sha256 {
                Some(digest) => Some(digest.clone()),
                None => direct.digest(staged, &copy).await.map_err(|e| failed(&e))?,
            };
            let Some(digest) = digest else {
                return Ok(None);
            };
            check(copy.size, Some(&digest))?;
            let moved = direct.copy(staged, &copy, header, &place).await;
            copied = moved.map_err(|error| failed(&error))?;
        }
        match copied {
            Copied::Done => Ok(Some(place)),
            Copied::Changed => Ok(None),
            Copied::Refused(status) => {
                tracing::debug!(%status, "the bucket does not copy, so the file goes through here");
                let Some(object) = self.blobs.open(&path, None).await? else {
                    return Ok(None);
                };
                self.store_verified(header, object).await.map(Some)
            }
        }
    }

    // A signed URL can be reused until expiry, including after cancellation
    // or a successful transfer. A durable marker covers any subsequent PUT.
    pub(crate) async fn cleanup_incoming(
        &self,
        now: i64,
        after: Option<String>,
        rows: u32,
    ) -> Result<Page> {
        let store = self.reactor.store();
        let page = store.scan(CLEANUP, "", after.as_deref(), rows).await?;
        let mut result = Page::of(&page, rows);
        for record in page {
            let expiry = parse_millis(record.value.as_str().context("invalid S3 cleanup")?)?;
            let due = expiry.saturating_add(60_000);
            if now < due {
                result.soonest = earlier(result.soonest, Some(due));
                continue;
            }
            let id = &record.key;
            if store.get(RESERVATION, id).await?.value.is_some() {
                result.soonest = Some(now);
                continue;
            }
            // An earlier version gave its copy the second name.
            for path in [incoming(id), format!("incoming/{id}.checked")] {
                let cleaned = self.blobs.delete(&path).await;
                cleaned.context("could not clean S3 staging area")?;
            }
            let mut batch = Commit::default();
            batch
                .guard(CLEANUP, id, record.revision)
                .forget(CLEANUP, id);
            if let Err(e) = store.commit(batch).await
                && !e.is_conflict()
            {
                return Err(e.into());
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod arrivals;
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Options, blobs::Blobs};
    use object_store::{CredentialProvider, aws::AwsCredential, signer::SignedUrlOptions};

    fn direct(endpoint: &str) -> Result<Direct> {
        let store = AmazonS3Builder::new()
            .with_region("us-east-1")
            .with_bucket_name("files")
            .with_access_key_id("local")
            .with_secret_access_key("test/secret+key")
            .with_endpoint(endpoint)
            .with_allow_http(true)
            .build()?;
        Direct::new(store, "files", "tenant/a_b.c~d")
    }
    fn parameter(url: &Url, name: &str) -> Option<String> {
        let mut pairs = url.query_pairs();
        pairs.find(|(key, _)| key == name).map(|(_, v)| v.into())
    }

    /// The signature over the length keeps a client from storing more bytes
    /// than it announced.
    #[tokio::test]
    async fn an_upload_address_is_only_good_for_the_announced_size() -> Result<()> {
        let direct = direct("https://s3.example.org")?;
        let reservation = Reservation {
            reservation_id: "one".into(),
            options: Options::new("a.txt", "text/plain").hash_first(&crate::hash(b"abc"), 3),
            created_at_utc: timestamp(),
            expires_at_utc: timestamp(),
            reference: None,
        };
        let target = direct.upload(&reservation, 60).await?;
        let url = Url::parse(target["url"].as_str().context("url")?)?;
        assert_eq!(
            parameter(&url, "X-Amz-SignedHeaders").as_deref(),
            Some("content-length;content-type;host;x-amz-checksum-sha256")
        );
        assert_eq!(parameter(&url, "X-Amz-Expires").as_deref(), Some("60"));
        assert!(target["headers"].get("content-length").is_none());
        Ok(())
    }

    /// A peer that cannot use the bucket sends the file to the server.
    #[tokio::test]
    async fn a_server_with_a_bucket_also_takes_the_file_itself() -> Result<()> {
        let reactor = ph_sdk::Reactor::memory(ph_sdk::Registry::new())?;
        let host = ph_api::Host::open(reactor.clone());
        let mut service = Service::memory(reactor);
        // Nobody can send anything to this address.
        service.direct = Some(direct("https://127.0.0.1:1")?);
        let key = ph_identity::AppKey::generate();
        let claims = ph_identity::Claims {
            address: "0x0000000000000000000000000000000000000001".into(),
            app_key: key.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        };
        host.credentials.grant(&claims, None)?;
        let now = parse_millis(&timestamp())? / 1000;
        let token = key.bearer(&claims.address, "eip155", 1, now, 60, None)?;
        let routes = crate::router(crate::Routes::new(host, service.clone()));
        let server = ph_api::serve_router(routes, "127.0.0.1:0".parse()?).await?;
        let remote = crate::Remote::new(&format!("http://{}", server.address))?
            .authorization(move || Ok(token.clone()));

        let own = Service::memory(ph_sdk::Reactor::memory(ph_sdk::Registry::new())?);
        let user = ph_sdk::Subject::default();
        let hash = crate::hash(b"abc");
        let options = Options::new("a.txt", "text/plain").hash_first(&hash, 3);
        let id = own.reserve(&user, options).await?.reservation_id;
        own.put(&user, &id, bytes::Bytes::from_static(b"abc"))
            .await?;
        assert_eq!(remote.push(&own, &hash).await?, crate::reference(&hash)?);
        assert_eq!(service.stat(&hash).await?.status, Status::Available);
        Ok(())
    }

    #[tokio::test]
    async fn a_bucket_that_may_not_be_listed_names_the_missing_right() -> Result<()> {
        #[derive(Debug)]
        struct NoRights;
        #[async_trait::async_trait]
        impl CredentialProvider for NoRights {
            type Credential = AwsCredential;
            async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
                Err(object_store::Error::PermissionDenied {
                    path: "tenant".into(),
                    source: "secret-reason".into(),
                })
            }
        }
        let store = AmazonS3Builder::new()
            .with_region("us-east-1")
            .with_bucket_name("files")
            .with_endpoint("https://s3.example.org")
            .with_credentials(Arc::new(NoRights))
            .build()?;
        let mut objects = Objects::new(Arc::new(store));
        objects.bucket = true;
        let error = objects.remove_unfinished(Duration::ZERO).await;
        let error = format!("{:#}", error.err().context("nothing was listed")?);
        assert!(error.contains("s3:ListBucket"), "{error}");
        assert!(!error.contains("secret-reason"), "{error}");
        Ok(())
    }

    #[derive(Debug)]
    struct NoCredentials;
    #[async_trait::async_trait]
    impl CredentialProvider for NoCredentials {
        type Credential = AwsCredential;
        async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
            Err(object_store::Error::Generic {
                store: "S3",
                source: "secret-reason at https://s3.example.org".into(),
            })
        }
    }

    #[tokio::test]
    async fn a_failure_of_the_bucket_has_a_status_without_its_reason() -> Result<()> {
        let mut models = ph_sdk::Registry::new();
        models.register(ph_examples::files::model()?)?;
        let reactor = ph_sdk::Reactor::memory(models)?;
        let host = ph_api::Host::open(reactor.clone());
        let mut service = Service::memory(reactor.clone());
        let nobody = ph_sdk::Subject::default();
        let options = Options::new("a.txt", "text/plain");
        let id = service.reserve(&nobody, options).await?.reservation_id;
        let bytes = bytes::Bytes::from_static(b"abc");
        let hash = service.put(&nobody, &id, bytes).await?.hash;
        let client = ph_sdk::Client::new(reactor);
        let document = client.create_named(ph_examples::files::ID, "Notes").await?;
        let input = json!({"name":"Note","attachment":crate::reference(&hash)?});
        let add = ph_sdk::Action::new("ADD_FILE", input);
        client.apply(&document.key(), add).await?;

        let store = AmazonS3Builder::new()
            .with_region("us-east-1")
            .with_bucket_name("files")
            .with_endpoint("https://s3.example.org")
            .with_credentials(Arc::new(NoCredentials))
            .build()?;
        service.direct = Some(Direct::new(store.clone(), "files", "tenant")?);
        let mut objects = Objects::new(Arc::new(store));
        objects.bucket = true;
        service.blobs = Arc::new(objects);
        let failed = service.blobs.delete("one").await.unwrap_err();
        assert_eq!(format!("{failed:#}"), "Attachment storage unavailable");
        let routes = crate::router(crate::Routes::new(host, service));
        let server = ph_api::serve_router(routes, "127.0.0.1:0".parse()?).await?;
        let url = format!("http://{}/attachments", server.address);
        let document = format!("documentId={}", document.header.id);
        let client = reqwest::Client::new();
        let upload = json!({"fileName":"b.txt","mimeType":"text/plain","clientHash":crate::hash(b"b"),"sizeBytes":1});
        for (request, reason) in [
            (
                client.get(format!("{url}/{hash}/download-target?{document}")),
                "Attachment download target unavailable",
            ),
            (
                client.get(format!("{url}/{hash}?{document}")),
                "Attachment storage unavailable",
            ),
            (
                client.post(format!("{url}/reservations")).json(&upload),
                "Attachment upload target unavailable",
            ),
        ] {
            let answer = request.send().await?;
            assert_eq!(answer.status(), 502);
            assert_eq!(answer.json::<Value>().await?, json!({"error":reason}));
        }
        Ok(())
    }

    /// For the headers that both can sign, the result is that of the library.
    #[tokio::test]
    async fn signatures_agree_with_the_object_store() -> Result<()> {
        for endpoint in ["https://s3.example.org", "http://127.0.0.1:9000/base"] {
            let direct = direct(endpoint)?;
            let headers = BTreeMap::from([
                ("content-type", " text/plain;  charset=utf-8".to_owned()),
                (
                    CHECKSUM,
                    "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=".to_owned(),
                ),
            ]);
            let options =
                headers
                    .iter()
                    .try_fold(SignedUrlOptions::new(), |options, (name, value)| {
                        let name = header::HeaderName::try_from(*name)?;
                        anyhow::Ok(options.with_signed_header(name, value.parse()?))
                    })?;
            let key = direct.key(&incoming("one"));
            let ttl = Duration::from_secs(60);
            let expected = direct
                .store
                .signed_url_opts(Method::PUT, &key, ttl, &options)
                .await?;
            let signed = sign(&Method::PUT, expected.clone(), &headers, "test/secret+key")?;
            assert_eq!(signed.path(), expected.path());
            for name in ["X-Amz-SignedHeaders", "X-Amz-Date", "X-Amz-Signature"] {
                assert_eq!(parameter(&signed, name), parameter(&expected, name));
            }
        }
        Ok(())
    }
}
