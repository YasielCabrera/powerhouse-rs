//! What many uploads to a slow bucket keep in memory, and who waits.
use anyhow::{Result, ensure};
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
    routing::get,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures::{Stream, StreamExt, stream, stream::BoxStream};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as Stored,
    UploadPart, memory::InMemory, path::Path,
};
use ph_api::{Host, Moves, serve_router};
use ph_attachments::*;
use ph_identity::{Authorization, AuthorizationPolicy, Credentials};
use ph_sdk::{Reactor, Registry, Subject};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tokio::{
    sync::{Notify, Semaphore},
    task::JoinHandle,
    time::{Instant, sleep, timeout},
};
use tower::ServiceExt;

const MB: usize = 1024 * 1024;
/// What the parts of all uploads can need together, and the blocks around them.
const ALL: usize = 125 * MB;

/// A bucket that takes a part when the test says so. It forgets the bytes.
#[derive(Clone)]
struct Bucket {
    files: Arc<InMemory>,
    parts: Arc<Semaphore>,
    began: Arc<AtomicUsize>,
    ended: Arc<AtomicUsize>,
    /// The files that came in one piece.
    small: Arc<AtomicUsize>,
}
impl Bucket {
    fn new() -> Self {
        Self {
            files: Arc::default(),
            parts: Arc::new(Semaphore::new(0)),
            began: Arc::default(),
            ended: Arc::default(),
            small: Arc::default(),
        }
    }
    /// Take all parts from now on.
    fn open(&self) {
        self.parts.close();
    }
    fn unfinished(&self) -> usize {
        self.began.load(SeqCst) - self.ended.load(SeqCst)
    }
}
impl fmt::Display for Bucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Bucket")
    }
}
impl fmt::Debug for Bucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Bucket")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(&self, path: &Path, data: PutPayload, o: PutOptions) -> Stored<PutResult> {
        self.small.fetch_add(1, SeqCst);
        if let Ok(part) = self.parts.acquire().await {
            part.forget();
        }
        drop(data);
        self.files.put_opts(path, "a small file".into(), o).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        _: PutMultipartOptions,
    ) -> Stored<Box<dyn MultipartUpload>> {
        self.began.fetch_add(1, SeqCst);
        Ok(Box::new(InParts(self.clone(), path.clone())))
    }
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Stored<GetResult> {
        self.files.get_opts(path, options).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Stored<Path>>,
    ) -> BoxStream<'static, Stored<Path>> {
        self.files.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Stored<ObjectMeta>> {
        self.files.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Stored<ListResult> {
        self.files.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Stored<()> {
        self.files.copy_opts(from, to, options).await
    }
}
struct InParts(Bucket, Path);
impl fmt::Debug for InParts {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InParts")
    }
}
#[async_trait::async_trait]
impl MultipartUpload for InParts {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let parts = self.0.parts.clone();
        Box::pin(async move {
            if let Ok(part) = parts.acquire().await {
                part.forget();
            }
            drop(data);
            Ok(())
        })
    }
    async fn complete(&mut self) -> Stored<PutResult> {
        self.0.ended.fetch_add(1, SeqCst);
        self.0.files.put(&self.1, "a large file".into()).await
    }
    async fn abort(&mut self) -> Stored<()> {
        self.0.ended.fetch_add(1, SeqCst);
        Ok(())
    }
}

fn open() -> Result<(Bucket, Reactor, Service)> {
    let bucket = Bucket::new();
    let reactor = Reactor::memory(Registry::new())?;
    let service = Service::bucket(reactor.clone(), Arc::new(bucket.clone()));
    Ok((bucket, reactor, service))
}
fn account(n: usize) -> Subject {
    Subject {
        address: Some(format!("0x{n}")),
        key: None,
    }
}
/// The blocks of a file, and how many of its bytes the server has taken.
fn file(size: usize) -> (Arc<AtomicUsize>, impl Stream<Item = Result<Bytes>> + Send) {
    in_blocks(size, 64 * 1024)
}
fn in_blocks(
    size: usize,
    each: usize,
) -> (Arc<AtomicUsize>, impl Stream<Item = Result<Bytes>> + Send) {
    let taken = Arc::new(AtomicUsize::new(0));
    let count = taken.clone();
    let block = Bytes::from(vec![7; each]);
    let blocks = stream::iter(0..size / each).map(move |_| {
        count.fetch_add(each, SeqCst);
        Ok(block.clone())
    });
    (taken, blocks)
}
async fn reserve(service: &Service, user: &Subject) -> Result<String> {
    let options = Options::new("a.bin", "application/octet-stream");
    Ok(service.reserve(user, options).await?.reservation_id)
}
type Running = (Arc<AtomicUsize>, JoinHandle<Result<Upload>>);
async fn start(
    service: &Service,
    user: Subject,
    taken: Arc<AtomicUsize>,
    blocks: impl Stream<Item = Result<Bytes>> + Send + 'static,
) -> Result<Running> {
    let (service, id) = (service.clone(), reserve(service, &user).await?);
    let upload = async move { service.upload(&user, &id, blocks).await };
    Ok((taken, tokio::spawn(upload)))
}
async fn uploads(
    service: &Service,
    users: impl IntoIterator<Item = usize>,
    size: usize,
) -> Result<Vec<Running>> {
    let mut uploads = vec![];
    for n in users {
        let (taken, blocks) = file(size);
        uploads.push(start(service, account(n), taken, blocks).await?);
    }
    Ok(uploads)
}
fn taken(uploads: &[Running]) -> usize {
    uploads.iter().map(|(taken, _)| taken.load(SeqCst)).sum()
}
/// The clock of these tests goes on only when nobody has anything to do.
async fn settle() {
    sleep(Duration::from_secs(1)).await;
}

#[tokio::test(start_paused = true)]
async fn uploads_to_a_slow_bucket_share_the_memory() -> Result<()> {
    let (bucket, _, service) = open()?;
    let size = 21 * MB;
    let running = uploads(&service, 0..20, size).await?;
    settle().await;
    // Twelve of them have a part, and the others only their first blocks.
    let first = taken(&running);
    assert!((80 * MB..ALL).contains(&first), "{first}");
    bucket.parts.add_permits(3);
    settle().await;
    let next = taken(&running);
    assert!((first + MB..ALL + 30 * MB).contains(&next), "{next}");
    bucket.open();
    for (taken, upload) in running {
        assert_eq!(upload.await??.header.size_bytes, size as u64);
        assert_eq!(taken.load(SeqCst), size);
    }
    assert_eq!(bucket.unfinished(), 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn one_account_leaves_memory_for_another() -> Result<()> {
    let (bucket, _, service) = open()?;
    let many = uploads(&service, [1; 12], 21 * MB).await?;
    settle().await;
    let first = taken(&many);
    assert!((30 * MB..45 * MB).contains(&first), "{first}");
    let others = uploads(&service, 2..6, 9 * MB).await?;
    settle().await;
    assert_eq!(taken(&others), 4 * 9 * MB);
    bucket.open();
    for (_, upload) in many.into_iter().chain(others) {
        upload.await??;
    }
    Ok(())
}

/// The bucket gets two parts of one upload. Then the upload waits.
#[tokio::test(start_paused = true)]
async fn one_upload_has_two_parts_on_their_way() -> Result<()> {
    let (bucket, _, service) = open()?;
    let running = uploads(&service, [1], 60 * MB).await?;
    settle().await;
    let first = taken(&running);
    assert!((20 * MB..=21 * MB).contains(&first), "{first}");
    bucket.open();
    for (_, upload) in running {
        upload.await??;
    }
    Ok(())
}

/// Many small blocks need no more memory than their bytes.
#[tokio::test(start_paused = true)]
async fn small_blocks_leave_memory_for_another() -> Result<()> {
    let (bucket, _, service) = open()?;
    let size = 2 * MB;
    let (count, blocks) = in_blocks(size, 16);
    let small = start(&service, account(1), count, blocks).await?;
    settle().await;
    let others = uploads(&service, 2..9, 9 * MB).await?;
    settle().await;
    assert_eq!(taken(&others), 7 * 9 * MB);
    bucket.open();
    assert_eq!(small.1.await??.header.size_bytes, size as u64);
    for (_, upload) in others {
        upload.await??;
    }
    Ok(())
}

/// The bucket still takes the bytes of an upload whose client went away at the
/// end, so they count for the account.
#[tokio::test(start_paused = true)]
async fn uploads_without_a_client_count_for_their_account() -> Result<()> {
    let (bucket, _, service) = open()?;
    for _ in 0..8 {
        for (_, upload) in uploads(&service, [1], 9 * MB).await? {
            settle().await;
            upload.abort();
            assert!(upload.await.unwrap_err().is_cancelled());
        }
    }
    let others = uploads(&service, 2..10, 5 * MB).await?;
    settle().await;
    assert_eq!(taken(&others), 8 * 5 * MB);
    bucket.open();
    for (_, upload) in others {
        upload.await??;
    }
    Ok(())
}

/// Parts that fill all memory, until the bucket takes them.
async fn fill(service: &Service) -> Result<Vec<Running>> {
    let mut running = vec![];
    // The last four have the last places.
    for users in [0..8, 8..12] {
        running.extend(uploads(service, users, 10 * MB).await?);
        let full = running.len() * 10 * MB;
        let wait = async {
            while taken(&running) < full {
                sleep(Duration::from_millis(10)).await;
            }
        };
        timeout(Duration::from_secs(20), wait).await?;
    }
    Ok(running)
}

#[tokio::test(start_paused = true)]
async fn a_package_ends_an_upload_that_waits() -> Result<()> {
    let (bucket, _, service) = open()?;
    let running = fill(&service).await?;
    let (streams, user) = (Streams::of_accounts(), account(100));
    let write = |method, input| streams.write(&service, &user, method, input);
    let id = reserve(&service, &user).await?;
    write("begin", json!({ "id": id })).await?;
    for _ in 0..3 {
        let data = STANDARD.encode(vec![7; 128 * 1024]);
        write("chunk", json!({"id":id, "data":data})).await?;
        settle().await;
    }
    let end = write("abort", json!({ "id": id }));
    timeout(Duration::from_secs(1), end).await??;
    bucket.open();
    for (_, upload) in running {
        upload.await??;
    }
    assert_eq!(bucket.unfinished(), 0);
    Ok(())
}

/// Another server ends a request that does not move, so a file from there does
/// not wait for the uploads.
#[tokio::test]
async fn a_file_from_another_server_does_not_wait_for_uploads() -> Result<()> {
    let (bucket, reactor, service) = open()?;
    let running = fill(&service).await?;
    let size = 20 * MB;
    let mut whole = file(size).1;
    let mut digest = Sha256::new();
    while let Some(block) = whole.next().await {
        digest.update(block?);
    }
    let hash = hex::encode(digest.finalize());
    let ended = Arc::new(Notify::new());
    let end = ended.clone();
    let answer = move || async move {
        let metadata = json!({"fileName":"a","mimeType":"text/plain","sizeBytes":size,
            "createdAtUtc":"2026-01-01T00:00:00.000Z"});
        let end = stream::once(async move {
            end.notify_one();
            Ok(Bytes::new())
        });
        let body = Body::from_stream(file(size).1.chain(end));
        ([("attachment-metadata", metadata.to_string())], body)
    };
    let routes = Router::new().route("/attachments/{hash}", get(answer));
    let server = serve_router(routes, "127.0.0.1:0".parse()?).await?;
    let remote = Remote::new(&format!("http://{}", server.address))?;
    let user = reactor.subject();
    let pull = remote.pull(&service, &user, "document", &hash);
    // The peer has sent everything before the bucket takes the first part.
    let sent = async {
        let sent = timeout(Duration::from_secs(20), ended.notified()).await;
        bucket.open();
        sent
    };
    let (stored, sent) = tokio::join!(pull, sent);
    sent?;
    assert!(matches!(stored?, Fetch::Stored(_)));
    for (_, upload) in running {
        upload.await??;
    }
    Ok(())
}

/// Nothing else moves here, so the bytes come back only from those that end.
#[tokio::test(start_paused = true)]
async fn an_upload_that_ends_gives_its_memory_back() -> Result<()> {
    let (bucket, _, service) = open()?;
    let user = account(100);
    let mut running = uploads(&service, 0..20, 21 * MB).await?;
    settle().await;
    // The client goes away while its upload waits.
    let id = reserve(&service, &user).await?;
    let gone = stream::iter([Ok(Bytes::from(vec![7; MB]))]).chain(stream::once(async {
        sleep(Duration::from_secs(5)).await;
        anyhow::bail!("the client is gone")
    }));
    let began = Instant::now();
    let error = service.upload(&user, &id, gone).await.unwrap_err();
    assert_eq!(error.to_string(), "the client is gone");
    assert!(began.elapsed() < Duration::from_secs(6));
    // The server ends the others.
    for (n, (_, upload)) in running.drain(..).enumerate() {
        ensure!(!upload.is_finished(), "{n}");
        upload.abort();
        assert!(upload.await.unwrap_err().is_cancelled());
    }
    settle().await;
    assert_eq!(bucket.unfinished(), 0);
    // All memory is there again.
    let running = uploads(&service, 0..8, 9 * MB).await?;
    settle().await;
    assert_eq!(taken(&running), 8 * 9 * MB);
    bucket.open();
    for (_, upload) in running {
        upload.await??;
    }
    Ok(())
}

/// How an upload over HTTP ends that comes when the memory is full, and the time
/// until then. `ahead` others wait before it, and the bucket takes a part each
/// time that `every` is over. The server ends a request that does not move for
/// `limit`.
async fn wait_for_a_turn(
    ahead: usize,
    every: Duration,
    limit: Duration,
) -> Result<(Option<StatusCode>, Duration)> {
    let (bucket, reactor, service) = open()?;
    let routes = routes(reactor, &service)?;
    let mut running = fill(&service).await?;
    running.extend(uploads(&service, 20..20 + ahead, 10 * MB).await?);
    let id = reserve(&service, &Subject::default()).await?;
    let progress = Progress::default();
    let moves = progress.clone();
    let request = Request::put(format!("/attachments/reservations/{id}"))
        .extension(Moves(Arc::new(move || moves.moved())))
        .body(Body::from_stream(progress.follow(file(MB).1)))?;
    settle().await;
    let later = tokio::spawn(async move {
        for _ in 0..=ahead {
            sleep(every).await;
            bucket.parts.add_permits(1);
        }
        bucket.open();
    });
    let began = Instant::now();
    progress.moved();
    let answer = progress.watch(limit, routes.oneshot(request));
    let status = answer.await.transpose()?.map(|answer| answer.status());
    let time = began.elapsed();
    later.await?;
    for (_, upload) in running {
        upload.await??;
    }
    Ok((status, time))
}
fn routes(reactor: Reactor, service: &Service) -> Result<Router> {
    let authorization = Authorization::new(AuthorizationPolicy::Open, [], false);
    let host = Host::new(reactor, authorization, Credentials::default());
    Ok(router(Routes::new(host, service.clone())))
}
#[tokio::test(start_paused = true)]
async fn the_time_of_an_upload_counts_only_while_nobody_has_a_turn() -> Result<()> {
    let seconds = Duration::from_secs;
    let (status, time) = wait_for_a_turn(7, seconds(30), seconds(60)).await?;
    assert_eq!(status, Some(StatusCode::OK));
    assert!(time >= seconds(240), "{time:?}");
    // The shortest limit that a server can have.
    let (status, _) = wait_for_a_turn(7, Duration::from_millis(500), seconds(1)).await?;
    assert_eq!(status, Some(StatusCode::OK));
    let (status, time) = wait_for_a_turn(0, seconds(300), seconds(60)).await?;
    assert_eq!(status, None);
    assert!(time < seconds(70), "{time:?}");
    // Its client may be gone, so it does not wait for ever.
    let (status, time) = wait_for_a_turn(30, seconds(30), seconds(60)).await?;
    assert_eq!(status, None);
    assert!((seconds(300)..seconds(400)).contains(&time), "{time:?}");
    Ok(())
}

/// A client that sends one byte in half a minute, after the first megabyte.
fn trickle() -> impl Stream<Item = Result<Bytes>> + Send {
    let bytes = stream::iter(0..200).then(|_| async {
        sleep(Duration::from_secs(30)).await;
        Ok(Bytes::from_static(b"x"))
    });
    file(MB).1.chain(bytes)
}
/// Clients that send almost nothing have places only while nobody waits.
#[tokio::test(start_paused = true)]
async fn slow_clients_leave_their_places_to_others() -> Result<()> {
    let (bucket, _, service) = open()?;
    bucket.open();
    let mut slow = vec![];
    for n in 0..12 {
        slow.push(start(&service, account(n), Arc::default(), trickle()).await?);
    }
    sleep(Duration::from_secs(1200)).await;
    assert!(slow.iter().all(|(_, upload)| !upload.is_finished()));
    let began = Instant::now();
    for (_, upload) in uploads(&service, [100], 21 * MB).await? {
        upload.await??;
    }
    assert!(began.elapsed() < Duration::from_secs(5));
    sleep(Duration::from_secs(1200)).await;
    let (ended, others): (Vec<_>, Vec<_>) = slow
        .into_iter()
        .partition(|(_, upload)| upload.is_finished());
    // Three of them made room for the three parts.
    assert!((1..=4).contains(&ended.len()), "{}", ended.len());
    for (_, upload) in ended {
        let error = upload.await?.unwrap_err();
        assert!(matches!(error.downcast_ref(), Some(Error::TooSlow)));
    }
    // Nobody waits, so the others can take their time.
    for (_, upload) in others {
        upload.await??;
    }
    Ok(())
}

/// While all shared memory is in use.
#[tokio::test(start_paused = true)]
async fn the_last_places_are_for_several_accounts() -> Result<()> {
    let (bucket, _, service) = open()?;
    let mut running = uploads(&service, 0..8, 10 * MB).await?;
    settle().await;
    let one = uploads(&service, [100; 3], 10 * MB).await?;
    settle().await;
    let block = 64 * 1024;
    let parts = |uploads: &[Running]| {
        let whole = |(taken, _): &&Running| taken.load(SeqCst) == 10 * MB;
        uploads.iter().filter(whole).count()
    };
    assert_eq!(parts(&one), 1, "{}", taken(&one) / block);
    let mut nobody = vec![];
    for _ in 0..5 {
        let (taken, blocks) = file(10 * MB);
        nobody.push(start(&service, Subject::default(), taken, blocks).await?);
    }
    settle().await;
    assert_eq!(parts(&nobody), 3);
    bucket.open();
    running.extend(one.into_iter().chain(nobody));
    for (_, upload) in running {
        upload.await??;
    }
    Ok(())
}
#[tokio::test(start_paused = true)]
async fn callers_without_an_account_leave_a_place_to_the_accounts() -> Result<()> {
    let (bucket, _, service) = open()?;
    let mut nobody = vec![];
    for _ in 0..20 {
        let (taken, blocks) = file(10 * MB);
        nobody.push(start(&service, Subject::default(), taken, blocks).await?);
    }
    settle().await;
    let one = uploads(&service, [1], 10 * MB).await?;
    settle().await;
    assert_eq!(taken(&one), 10 * MB);
    bucket.open();
    for (_, upload) in nobody.into_iter().chain(one) {
        upload.await??;
    }
    Ok(())
}

/// A small file needs only its own size, so many of them go on together.
#[tokio::test(start_paused = true)]
async fn small_files_share_the_memory() -> Result<()> {
    let (bucket, reactor, service) = open()?;
    let routes = routes(reactor, &service)?;
    let mut running = vec![];
    for _ in 0..30 {
        let id = reserve(&service, &Subject::default()).await?;
        let request = Request::put(format!("/attachments/reservations/{id}"));
        let request = request.body(Body::from(vec![7; MB]))?;
        running.push(tokio::spawn(routes.clone().oneshot(request)));
    }
    settle().await;
    assert_eq!(bucket.small.load(SeqCst), 30);
    bucket.open();
    for answer in running {
        assert_eq!(answer.await??.status(), StatusCode::OK);
    }
    Ok(())
}

/// The reservation of an upload that waits stays valid.
#[tokio::test(start_paused = true)]
async fn an_upload_that_waits_keeps_its_reservation() -> Result<()> {
    let (bucket, reactor, mut service) = open()?;
    service.ttl_seconds = 60;
    let running = fill(&service).await?;
    let user = account(100);
    let id = reserve(&service, &user).await?;
    let revision = async || {
        let record = reactor.store().get("attachments.reservations", &id).await?;
        anyhow::Ok(record.revision)
    };
    let before = revision().await?;
    let upload = tokio::spawn({
        let (service, id) = (service.clone(), id.clone());
        async move { service.upload(&user, &id, file(MB).1).await }
    });
    sleep(Duration::from_secs(200)).await;
    assert!(revision().await? > before + 1);
    bucket.open();
    upload.await??;
    for (_, upload) in running {
        upload.await??;
    }
    Ok(())
}

/// Two copies of a file have both places. The third one waits, and then the file
/// is there.
#[tokio::test]
async fn a_copy_that_waited_looks_for_its_file_again() -> Result<()> {
    let (bucket, reactor, service) = open()?;
    bucket.open();
    let hash = hex::encode(Sha256::digest(b"file"));
    let asked = Arc::new(AtomicUsize::new(0));
    let count = asked.clone();
    let both = Arc::new(Notify::new());
    let answer = move || async move {
        match count.fetch_add(1, SeqCst) {
            0 => both.notified().await,
            _ => both.notify_one(),
        }
        let metadata = json!({"fileName":"a","mimeType":"text/plain","sizeBytes":4,
            "createdAtUtc":"2026-01-01T00:00:00.000Z"});
        ([("attachment-metadata", metadata.to_string())], "file")
    };
    let routes = Router::new().route("/attachments/{hash}", get(answer));
    let server = serve_router(routes, "127.0.0.1:0".parse()?).await?;
    let remote = Remote::new(&format!("http://{}", server.address))?;
    let user = reactor.subject();
    let pull = || remote.pull(&service, &user, "document", &hash);
    let pulls = async { tokio::join!(pull(), pull(), pull()) };
    let (one, two, three) = timeout(Duration::from_secs(20), pulls).await?;
    assert!(matches!((one?, two?), (Fetch::Stored(_), Fetch::Stored(_))));
    assert!(matches!(three?, Fetch::Cached(_)));
    assert_eq!(asked.load(SeqCst), 2);
    Ok(())
}
