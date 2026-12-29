//! Files that a client sent to a bucket. The bucket of these tests runs in the
//! same process and counts what goes in and out.
use super::*;
use crate::{Opened, Options, hash};
use axum::{Router, body, extract::State, response::IntoResponse};
use bytes::Bytes;
use ph_sdk::{Reactor, Registry, Subject};
use std::{
    collections::BTreeSet,
    sync::{Mutex, MutexGuard},
};

const FILE: &[u8] = b"the announced file";
const WRONG: &[u8] = b"some other content";

#[derive(Default)]
struct Bucket {
    files: BTreeMap<String, Bytes>,
    /// Whether it tells the digest of a file.
    has_digests: bool,
    /// Whether it refuses a copy with a condition.
    is_simple: bool,
    /// Whether it ignores the condition of a copy.
    is_careless: bool,
    /// So many requests get the answer that the bucket is busy.
    busy: usize,
    /// Somebody stores this file just before the next copy.
    rival: Option<(String, Bytes)>,
    downloads: usize,
    uploads: usize,
    copies: usize,
    /// Each name that got a copy, one for each copy.
    copied: Vec<String>,
}
type Shared = Arc<Mutex<Bucket>>;
fn lock(bucket: &Shared) -> MutexGuard<'_, Bucket> {
    bucket.lock().unwrap()
}
fn tag(data: &[u8]) -> String {
    format!("\"{}\"", &hash(data)[..32])
}

async fn answer(
    State(bucket): State<Shared>,
    request: axum::extract::Request,
) -> impl IntoResponse {
    let (parts, body) = request.into_parts();
    let data = body::to_bytes(body, usize::MAX).await.unwrap();
    let key = parts.uri.path().trim_start_matches("/files/").to_owned();
    let field = |name: &str| {
        let value = parts.headers.get(name)?;
        value.to_str().ok().map(str::to_owned)
    };
    let mut bucket = lock(&bucket);
    let mut headers = HeaderMap::new();
    let plain = |status: StatusCode, text: &str| (status, HeaderMap::new(), text.to_owned().into());
    if bucket.busy > 0 {
        bucket.busy -= 1;
        return plain(StatusCode::SERVICE_UNAVAILABLE, "");
    }
    if parts.method == Method::POST {
        // The library deletes with a list of keys.
        let text = String::from_utf8_lossy(&data);
        let keys = text.split("<Key>").skip(1);
        let mut gone = String::new();
        for key in keys.filter_map(|text| text.split('<').next()) {
            bucket.files.remove(key);
            gone += &format!("<Deleted><Key>{key}</Key></Deleted>");
        }
        let gone = format!("<DeleteResult>{gone}</DeleteResult>");
        return plain(StatusCode::OK, &gone);
    }
    if parts.method == Method::DELETE {
        bucket.files.remove(&key);
        return plain(StatusCode::NO_CONTENT, "");
    }
    if parts.method == Method::PUT {
        let Some(source) = field(COPY_SOURCE) else {
            bucket.uploads += 1;
            headers.insert(header::ETAG, tag(&data).parse().unwrap());
            bucket.files.insert(key, data);
            return (StatusCode::OK, headers, Bytes::new());
        };
        if let Some((key, data)) = bucket.rival.take() {
            bucket.files.insert(key, data);
        }
        let source = source.trim_start_matches('/').trim_start_matches("files/");
        let Some(data) = bucket.files.get(source).cloned() else {
            return plain(StatusCode::NOT_FOUND, "");
        };
        if let Some(expected) = field(COPY_IF_MATCH) {
            if bucket.is_simple {
                return plain(StatusCode::NOT_IMPLEMENTED, "");
            }
            assert_eq!(field("content-length").as_deref(), Some("0"));
            assert_eq!(field(METADATA).as_deref(), Some("REPLACE"));
            assert_eq!(field("content-type").as_deref(), Some("text/plain"));
            if expected != tag(&data) && !bucket.is_careless {
                return plain(StatusCode::PRECONDITION_FAILED, "");
            }
        }
        bucket.copies += 1;
        let text = format!(
            "<CopyObjectResult><ETag>{}</ETag></CopyObjectResult>",
            tag(&data)
        );
        bucket.copied.push(key.clone());
        bucket.files.insert(key, data);
        return plain(StatusCode::OK, &text);
    }
    let Some(data) = bucket.files.get(&key).cloned() else {
        return plain(StatusCode::NOT_FOUND, "");
    };
    headers.insert(header::ETAG, tag(&data).parse().unwrap());
    let time = "Thu, 01 Jan 2026 00:00:00 GMT";
    headers.insert(header::LAST_MODIFIED, time.parse().unwrap());
    headers.insert(header::CONTENT_LENGTH, data.len().into());
    if bucket.has_digests && field(CHECKSUM_MODE).as_deref() == Some("ENABLED") {
        let digest = STANDARD.encode(Sha256::digest(&data));
        headers.insert(CHECKSUM, digest.parse().unwrap());
    }
    if parts.method == Method::GET {
        bucket.downloads += 1;
    }
    (StatusCode::OK, headers, data)
}

struct Setup {
    service: Service,
    bucket: Shared,
    _server: ph_api::Server,
}
impl Setup {
    async fn new(has_digests: bool) -> Result<Self> {
        let bucket = Shared::default();
        lock(&bucket).has_digests = has_digests;
        let routes = Router::new().fallback(answer).with_state(bucket.clone());
        let server = ph_api::serve_router(routes, "127.0.0.1:0".parse()?).await?;
        ph_http::use_ring();
        let store = AmazonS3Builder::new()
            .with_region("us-east-1")
            .with_bucket_name("files")
            .with_access_key_id("local")
            .with_secret_access_key("test")
            .with_endpoint(format!("http://{}", server.address))
            .with_allow_http(true)
            .build()?;
        let reactor = Reactor::memory(Registry::new())?;
        Ok(Self {
            service: Service::in_bucket(reactor, store, "files", "tenant")?,
            bucket,
            _server: server,
        })
    }
    /// Announce the file and store these bytes at the address of the upload.
    async fn send(&self, data: &'static [u8]) -> Result<String> {
        let options = Options::new("a.txt", "text/plain");
        let options = options.hash_first(&hash(FILE), FILE.len() as u64);
        let user = Subject::default();
        let reserved = self.service.reserve_inner(&user, options, true, true, None);
        let key = format!("tenant/{}", incoming(&reserved.await?.reservation_id));
        lock(&self.bucket).files.insert(key.clone(), data.into());
        Ok(key)
    }
    async fn is_available(&self) -> Result<bool> {
        match self.service.stat(&hash(FILE)).await {
            Ok(header) => Ok(header.status == Status::Available),
            Err(error) if matches!(error.downcast_ref(), Some(Error::Missing)) => Ok(false),
            Err(error) => Err(error),
        }
    }
    /// The downloads, the uploads and the copies until now.
    fn work(&self) -> (usize, usize, usize) {
        let bucket = lock(&self.bucket);
        (bucket.downloads, bucket.uploads, bucket.copies)
    }
    async fn content(&self) -> Result<Bytes> {
        let (_, file): (_, Opened) = self.service.get(&hash(FILE)).await?;
        file.bytes().await
    }
}

#[tokio::test]
async fn the_bytes_of_an_upload_stay_in_the_bucket() -> Result<()> {
    for (has_digests, work) in [(true, (0, 0, 2)), (false, (1, 0, 2))] {
        let setup = Setup::new(has_digests).await?;
        let sent = setup.send(FILE).await?;
        assert!(setup.is_available().await?);
        assert_eq!(setup.work(), work, "digests: {has_digests}");
        assert!(!lock(&setup.bucket).files.contains_key(&sent));
        assert_eq!(setup.content().await?, FILE);
    }
    Ok(())
}

#[tokio::test]
async fn wrong_bytes_are_refused_and_removed() -> Result<()> {
    for has_digests in [true, false] {
        for data in [WRONG, b"short"] {
            let setup = Setup::new(has_digests).await?;
            setup.send(data).await?;
            assert!(!setup.is_available().await?);
            assert!(lock(&setup.bucket).files.is_empty());
            assert!(setup.service.stat(&hash(FILE)).await.is_err());
            // Only a bucket without digests has to copy the file to check it.
            let copies = usize::from(!has_digests && data == WRONG);
            assert_eq!(setup.work(), (copies, 0, copies));
        }
    }
    Ok(())
}

#[tokio::test]
async fn lookups_at_the_same_time_cause_one_check() -> Result<()> {
    let setup = Setup::new(false).await?;
    setup.send(FILE).await?;
    let looks = (0..4).map(|_| setup.is_available());
    let seen = futures::future::try_join_all(looks).await?;
    assert_eq!(seen, [true; 4]);
    assert_eq!(setup.work(), (1, 0, 2));
    Ok(())
}

#[tokio::test]
async fn a_file_that_changes_during_its_check_is_checked_again() -> Result<()> {
    for has_digests in [true, false] {
        let setup = Setup::new(has_digests).await?;
        let key = setup.send(FILE).await?;
        lock(&setup.bucket).rival = Some((key, WRONG.into()));
        assert!(!setup.is_available().await?);
        assert_eq!(setup.work().2, 0);
        // The next look finds the other bytes and removes them.
        assert!(!setup.is_available().await?);
        assert!(lock(&setup.bucket).files.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn a_bucket_that_does_not_copy_with_a_condition_still_works() -> Result<()> {
    let setup = Setup::new(true).await?;
    lock(&setup.bucket).is_simple = true;
    setup.send(FILE).await?;
    assert!(setup.is_available().await?);
    assert_eq!(setup.content().await?, FILE);
    Ok(())
}

#[tokio::test]
async fn a_bucket_that_ignores_the_condition_publishes_no_other_bytes() -> Result<()> {
    for has_digests in [true, false] {
        let setup = Setup::new(has_digests).await?;
        lock(&setup.bucket).is_careless = true;
        let key = setup.send(FILE).await?;
        lock(&setup.bucket).rival = Some((key, WRONG.into()));
        assert!(!setup.is_available().await?);
        assert!(!setup.is_available().await?);
        assert!(lock(&setup.bucket).files.is_empty());

        // The file of an earlier upload stays, whatever comes for the second.
        let second = setup.send(FILE).await?;
        lock(&setup.bucket).files.remove(&second);
        setup.send(FILE).await?;
        assert!(setup.is_available().await?);
        let files = [(second.clone(), FILE.into())];
        lock(&setup.bucket).files.extend(files);
        lock(&setup.bucket).rival = Some((second, WRONG.into()));
        setup.service.sweep().await?;
        assert!(lock(&setup.bucket).rival.is_none());
        assert_eq!(setup.content().await?, FILE);
        assert_eq!(lock(&setup.bucket).files.len(), 1);
    }
    Ok(())
}

/// The clock runs, because a paused one jumps to the end of a request while the
/// answer is on its way.
#[tokio::test]
async fn a_busy_bucket_gets_another_request() -> Result<()> {
    let setup = Setup::new(true).await?;
    setup.send(FILE).await?;
    lock(&setup.bucket).busy = 2;
    assert!(setup.is_available().await?);
    assert_eq!(setup.work(), (0, 0, 2));
    Ok(())
}

/// The server was slow, and another one began the same check.
#[tokio::test]
async fn a_check_that_lost_its_lease_leaves_the_file_to_the_next() -> Result<()> {
    for data in [FILE, WRONG] {
        let setup = Setup::new(true).await?;
        let key = setup.send(data).await?;
        let (service, store) = (&setup.service, setup.service.reactor.store());
        let page = store.scan(RESERVATION, "", None, 1).await?;
        let mut pending: Pending = serde_json::from_value(page[0].value.clone())?;
        let direct = service.direct.as_ref().context("no bucket")?;
        let path = incoming(&page[0].key);
        let file = direct.arrived(&path).await?.context("no file")?;
        let first = service.begin_check(&mut pending, page[0].revision).await?;
        let first = first.context("no lease")?;
        let second = service.begin_check(&mut pending, first).await?;
        let settled = service.settle_direct(&pending, first, &file).await?;
        assert!(settled.is_none());
        assert!(lock(&setup.bucket).files.contains_key(&key));
        let second = second.context("no lease")?;
        let settled = service.settle_direct(&pending, second, &file).await?;
        assert_eq!(settled.is_some(), data == FILE);
        assert!(!lock(&setup.bucket).files.contains_key(&key));
    }
    Ok(())
}

/// A slow check and the next one can run at the same time.
#[tokio::test]
async fn each_check_has_a_copy_of_its_own() -> Result<()> {
    let setup = Setup::new(false).await?;
    setup.send(FILE).await?;
    let (service, store) = (&setup.service, setup.service.reactor.store());
    let page = store.scan(RESERVATION, "", None, 1).await?;
    let (id, record) = (&page[0].key, page[0].value.clone());
    let pending: Pending = serde_json::from_value(record)?;
    let header = pending.stored(&hash(FILE), FILE.len() as u64, None);
    let direct = service.direct.as_ref().context("no bucket")?;
    let file = direct.arrived(&incoming(id)).await?.context("no file")?;
    let check = || service.keep_arrived(&header, id, &file);
    let (one, two) = tokio::try_join!(check(), check())?;
    assert!(one.is_some() && one == two);
    let bucket = lock(&setup.bucket);
    let own = |name: &&String| name.starts_with("tenant/staging/");
    let copies: BTreeSet<_> = bucket.copied.iter().filter(own).collect();
    assert_eq!(copies.len(), 2);
    assert!(!bucket.files.keys().any(|name| own(&name)));
    Ok(())
}

/// A server that stopped in the middle leaves its lease behind.
#[tokio::test]
async fn an_expired_reservation_waits_for_its_check() -> Result<()> {
    let mut setup = Setup::new(true).await?;
    setup.service.ttl_seconds = 0;
    setup.send(FILE).await?;
    let store = setup.service.reactor.store();
    let page = store.scan(RESERVATION, "", None, 1).await?;
    let mut pending: Pending = serde_json::from_value(page[0].value.clone())?;
    let revision = setup.service.begin_check(&mut pending, page[0].revision);
    let revision = revision.await?.context("no lease")?;
    setup.service.sweep().await?;
    assert_eq!(store.scan(RESERVATION, "", None, 1).await?.len(), 1);
    assert_eq!(setup.work().2, 0);
    setup.service.end_check(&mut pending, revision).await;
    setup.service.sweep().await?;
    assert!(setup.is_available().await?);
    Ok(())
}
