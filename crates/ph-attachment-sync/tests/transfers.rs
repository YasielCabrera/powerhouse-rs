//! Transfers of attached files between two reactors over HTTP.
#[path = "../../ph-store/tests/common/closed.rs"]
mod closed;
#[path = "../../ph-store/tests/common/watched.rs"]
mod watched;

use anyhow::Result;
use ph_api::{ApiBuilder, Host, Server, serve_router};
use ph_attachment_sync::{Outcome, TransferMode, TransferReport, Transport, grant, reconcile};
use ph_attachments::{Error, Options, Replica, Routes, Service, hash, reference};
use ph_examples::files;
use ph_identity::{AppKey, Claims};
use ph_sdk::{Action, Client, DocumentKey, Reactor, Registry};
use ph_store::MemoryStore;
use ph_sync::{Channel, Remote, Role, SyncManager};
use ph_sync_graphql::Graphql;
use serde_json::json;
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, copy},
    net::{TcpListener, TcpStream},
};
use watched::Watched;

const NAME: &str = "laptop";
const LIMIT: Duration = Duration::from_secs(30);
/// More than a cut connection lets through.
const LARGE: &[u8] = &[7; 1 << 20];

fn models() -> Result<Registry> {
    let mut models = Registry::new();
    models.register(ph_examples::drive()?)?;
    models.register(files::model()?)?;
    models.register(ph_sdk::system_models::group()?)?;
    Ok(models)
}

/// Leads to the server. While `cut` is set, each connection ends in the middle
/// of a large answer.
async fn relay(server: SocketAddr, cut: Arc<AtomicBool>) -> Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        while let Ok((mut near, _)) = listener.accept().await {
            let cut = cut.clone();
            tokio::spawn(async move {
                let mut far = TcpStream::connect(server).await?;
                let (mut request, mut near) = near.split();
                let (mut answer, mut far) = far.split();
                let answers = async {
                    let (mut left, mut buffer) = (LARGE.len() / 4, [0; 4096]);
                    loop {
                        let length = answer.read(&mut buffer).await?;
                        if cut.load(Ordering::SeqCst) {
                            left = left.saturating_sub(length);
                        }
                        if length == 0 || left == 0 {
                            return std::io::Result::Ok(());
                        }
                        near.write_all(&buffer[..length]).await?;
                    }
                };
                tokio::select! {
                    end = answers => end,
                    end = copy(&mut request, &mut far) => end.map(drop),
                }
            });
        }
    });
    Ok(origin)
}

/// Counts the requests of the laptop.
struct Line {
    replica: Replica,
    requests: AtomicUsize,
}
#[async_trait::async_trait]
impl Transport for Line {
    fn origin(&self) -> &str {
        self.replica.origin()
    }
    fn authenticated(&self) -> bool {
        self.replica.authenticated()
    }
    async fn cached(&self, digest: &str) -> Result<bool> {
        self.replica.cached(digest).await
    }
    async fn exchange(&self, document: &str, digest: &str, upload: bool) -> Result<Outcome> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        self.replica.exchange(document, digest, upload).await
    }
}

/// A server with a drive that has one document, and a laptop with a copy.
struct Pair {
    server: Server,
    host: Client,
    hub: Service,
    laptop: Client,
    /// The store of the laptop.
    store: Arc<Watched>,
    local: Service,
    line: Line,
    cut: Arc<AtomicBool>,
    sync: SyncManager,
    remote: Remote,
    peer: Graphql,
    drive: DocumentKey,
    document: DocumentKey,
}
impl Pair {
    async fn open() -> Result<Self> {
        let host = Host::open(Reactor::memory(models()?)?);
        let client = Client::new(host.reactor.clone());
        let hub = Service::memory(host.reactor.clone());
        let drive = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let drives = client.drive(&drive);
        let document = drives.create(files::ID, "Notes", None).await?.key();
        let key = AppKey::generate();
        let claims = Claims {
            address: "0x0000000000000000000000000000000000000001".into(),
            app_key: key.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        };
        host.credentials.grant(&claims, None)?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let token = key.bearer(&claims.address, "eip155", 1, now, 3600, None)?;
        let files = ph_attachments::router(Routes::new(host.clone(), hub.clone()));
        let api = ApiBuilder::new(host).build()?;
        let router = ph_api::router(api).merge(files);
        let server = serve_router(router, "127.0.0.1:0".parse()?).await?;
        let origin = format!("http://{}", server.address);

        let store = Watched::new(Arc::new(MemoryStore::default()));
        let laptop = Reactor::builder(models()?).store(store.clone()).build()?;
        let laptop = Client::new(laptop);
        let local = Service::memory(laptop.reactor().clone());
        let cut = Arc::<AtomicBool>::default();
        let files = ph_attachments::Remote::new(&relay(server.address, cut.clone()).await?)?;
        let files = files.authorization(move || Ok(token.clone()));
        Ok(Self {
            server,
            host: client,
            hub,
            line: Line {
                replica: Replica::new(local.clone(), files, TransferMode::Auto),
                requests: 0.into(),
            },
            cut,
            sync: SyncManager::new(laptop.reactor().clone()),
            remote: Remote::drive(NAME, &drive.document_id),
            peer: Graphql::new(&format!("{origin}/graphql/r"))?,
            laptop,
            store,
            local,
            drive,
            document,
        })
    }
    async fn channel(&self) -> Result<Channel> {
        self.sync.sync(&self.remote, &self.peer, LIMIT).await?;
        self.sync.load(Role::Request, NAME).await
    }
    async fn transfer(&self, mode: TransferMode) -> Result<TransferReport> {
        let channel = self.sync.load(Role::Request, NAME).await?;
        reconcile(self.laptop.reactor(), &channel, &self.line, mode, 8).await
    }
    fn requests(&self) -> usize {
        self.line.requests.load(Ordering::SeqCst)
    }
    /// Repeats the transfer until its waiting time is over.
    async fn downloaded(&self) -> Result<()> {
        let start = Instant::now();
        while self.transfer(TransferMode::Auto).await?.downloaded == 0 {
            assert!(start.elapsed() < LIMIT, "the file did not arrive");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }
}
async fn store(service: &Service, client: &Client, data: &'static [u8]) -> Result<()> {
    let user = client.reactor().subject();
    let options = Options::new("note.txt", "text/plain");
    let id = service.reserve(&user, options).await?.reservation_id;
    service.put(&user, &id, data.into()).await?;
    Ok(())
}
async fn attach(client: &Client, document: &DocumentKey, data: &[u8]) -> Result<()> {
    let input = json!({"name":"note.txt","attachment":reference(&hash(data))?});
    client
        .apply(document, Action::new("ADD_FILE", input))
        .await?;
    Ok(())
}
async fn bytes(service: &Service, data: &[u8]) -> Result<Vec<u8>> {
    Ok(service.get(&hash(data)).await?.1.bytes().await?.to_vec())
}

#[tokio::test]
async fn a_file_moves_once_in_each_direction() -> Result<()> {
    let pair = Pair::open().await?;
    store(&pair.hub, &pair.host, b"from the server").await?;
    attach(&pair.host, &pair.document, b"from the server").await?;
    pair.channel().await?;
    assert_eq!(pair.transfer(TransferMode::Off).await?.downloaded, 0);
    assert_eq!(pair.requests(), 0);
    assert_eq!(pair.transfer(TransferMode::Auto).await?.downloaded, 1);
    assert_eq!(
        bytes(&pair.local, b"from the server").await?,
        b"from the server"
    );

    store(&pair.local, &pair.laptop, b"from the laptop").await?;
    attach(&pair.laptop, &pair.document, b"from the laptop").await?;
    pair.channel().await?;
    assert_eq!(pair.transfer(TransferMode::Download).await?.uploaded, 0);
    assert!(pair.hub.stat(&hash(b"from the laptop")).await.is_err());
    assert_eq!(pair.transfer(TransferMode::Auto).await?.uploaded, 1);
    assert_eq!(
        bytes(&pair.hub, b"from the laptop").await?,
        b"from the laptop"
    );

    // Both sides have both files, so a repetition sends no request.
    let before = pair.requests();
    let again = pair.transfer(TransferMode::Auto).await?;
    assert_eq!((again.cached, again.uploaded, again.downloaded), (2, 0, 0));
    assert_eq!((again.pending, again.failed), (0, 0));
    assert_eq!(pair.requests(), before);
    pair.server.stop().await
}

/// A server that follows another one looks for files every few seconds.
#[tokio::test]
async fn a_pass_reads_no_history_without_a_change() -> Result<()> {
    let pair = Pair::open().await?;
    let drive = pair.host.drive(&pair.drive);
    for n in 1..100 {
        drive.create(files::ID, &format!("Note {n}"), None).await?;
    }
    store(&pair.hub, &pair.host, b"first").await?;
    attach(&pair.host, &pair.document, b"first").await?;
    pair.channel().await?;
    assert_eq!(pair.transfer(TransferMode::Auto).await?.downloaded, 1);
    pair.store.take_logs();
    assert_eq!(pair.transfer(TransferMode::Auto).await?.cached, 1);
    assert_eq!(pair.store.take_logs(), [""; 0]);

    // One new file does not touch the history of the other documents.
    store(&pair.local, &pair.laptop, b"second").await?;
    attach(&pair.laptop, &pair.document, b"second").await?;
    pair.channel().await?;
    pair.store.take_logs();
    assert_eq!(pair.transfer(TransferMode::Auto).await?.uploaded, 1);
    let mut read = pair.store.take_logs();
    read.dedup();
    let changed = pair.document.document_id.as_str();
    assert!(read.is_empty() || read == [changed], "{read:?}");
    assert_eq!(pair.transfer(TransferMode::Auto).await?.cached, 2);
    assert_eq!(pair.store.take_logs(), [""; 0]);
    pair.server.stop().await
}

#[tokio::test]
async fn a_pass_without_a_change_does_not_look_at_each_file() -> Result<()> {
    let pair = Pair::open().await?;
    let drive = pair.host.drive(&pair.drive);
    store(&pair.hub, &pair.host, b"first").await?;
    for n in 0..100 {
        let document = drive.create(files::ID, &format!("Note {n}"), None).await?;
        attach(&pair.host, &document.key(), b"first").await?;
    }
    let channel = pair.channel().await?;
    let replica = &pair.line.replica;
    assert_eq!(replica.reconcile(&channel).await?.downloaded, 1);
    assert_eq!(replica.reconcile(&channel).await?.cached, 100);
    pair.store.take();
    assert_eq!(replica.reconcile(&channel).await?.cached, 100);
    let read = pair.store.take().read;
    assert!(read < 10, "{read} records");

    pair.local.evict(&hash(b"first")).await?;
    assert_eq!(replica.reconcile(&channel).await?.downloaded, 1);
    assert_eq!(bytes(&pair.local, b"first").await?, b"first");
    // A new operation, also without a new file in the store here.
    replica.reconcile(&channel).await?;
    store(&pair.local, &pair.laptop, b"second").await?;
    attach(&pair.laptop, &pair.document, b"second").await?;
    let channel = pair.channel().await?;
    assert_eq!(replica.reconcile(&channel).await?.uploaded, 1);
    pair.server.stop().await
}

#[tokio::test]
async fn one_question_can_be_about_very_many_files() -> Result<()> {
    let pair = Pair::open().await?;
    let digests: Vec<_> = (0..=ph_store::MAX_PAGE)
        .map(|n| hash(&n.to_le_bytes()))
        .collect();
    let digests = digests.iter().map(String::as_str).collect();
    assert!(pair.line.replica.cached_of(&digests).await?.is_empty());
    pair.server.stop().await
}

#[tokio::test]
async fn a_closed_group_holds_back_only_the_files_of_its_documents() -> Result<()> {
    let pair = Pair::open().await?;
    let drive = pair.host.drive(&pair.drive);
    let guarded = drive.create(files::ID, "Guarded", None).await?.key();
    for (document, data) in [(&guarded, b"guarded".as_slice()), (&pair.document, b"free")] {
        store(&pair.hub, &pair.host, data).await?;
        attach(&pair.host, document, data).await?;
    }
    let laptop = &pair.laptop;
    let group = laptop.create_named(ph_sdk::system_models::GROUP, "Team");
    let group = group.await?.key();
    let member = Action::new("ADD_MEMBER", json!({"address":"0xmember"}));
    laptop.apply(&group, member).await?;
    let grant = |id: &str, principal, can: &str| {
        json!({"id":id,"effect":"allow","description":"","principal":principal,
            "capability":{"can":can}})
    };
    let grants = [
        grant("team", json!({"group":group.document_id}), "read"),
        grant("read", json!({"anyone":true}), "read"),
        grant("write", json!({"anyone":true}), "execute"),
    ];
    let init = json!({"version":1,"grants":grants});
    let init = Action::scoped(ph_sdk::AUTH, "INITIALIZE_AUTH", init);
    pair.host.apply(&guarded, init).await?;
    let channel = pair.channel().await?;
    laptop.reactor().refresh_groups().await?;
    let (id, head) = (&group.document_id, group.storage_key());
    closed::close(pair.store.as_ref(), id, &head).await?;

    let report = pair.line.replica.reconcile(&channel).await?;
    assert_eq!((report.downloaded, report.failed), (1, 0));
    assert_eq!(bytes(&pair.local, b"free").await?, b"free");
    assert!(pair.local.stat(&hash(b"guarded")).await.is_err());
    pair.server.stop().await
}

#[tokio::test]
async fn an_interrupted_transfer_waits_and_then_continues() -> Result<()> {
    let pair = Pair::open().await?;
    attach(&pair.host, &pair.document, b"late").await?;
    pair.channel().await?;
    // The server has the reference and not yet the file. That is no failure.
    let report = pair.transfer(TransferMode::Auto).await?;
    assert_eq!((report.pending, report.failed), (1, 0));
    assert_eq!(report.failures, []);
    store(&pair.hub, &pair.host, b"late").await?;
    pair.downloaded().await?;
    assert_eq!(bytes(&pair.local, b"late").await?, b"late");

    store(&pair.hub, &pair.host, LARGE).await?;
    attach(&pair.host, &pair.document, LARGE).await?;
    pair.channel().await?;
    pair.cut.store(true, Ordering::SeqCst);
    let report = pair.transfer(TransferMode::Auto).await?;
    assert_eq!((report.pending, report.failed), (0, 1));
    assert!(pair.local.stat(&hash(LARGE)).await.is_err());
    let [failure] = report.failures.as_slice() else {
        anyhow::bail!("not one failure: {report:?}")
    };
    assert_eq!(failure.document_id, pair.document.document_id);
    assert_eq!((&failure.hash, failure.upload), (&hash(LARGE), false));
    assert!(!failure.reason.is_empty());
    assert!(failure.next_attempt_at > failure.failed_at);
    // The next attempt has to wait. On a slow machine that time can be over,
    // but it doubles with each attempt.
    for attempt in 1.. {
        let before = pair.requests();
        let report = pair.transfer(TransferMode::Auto).await?;
        if report.failed == 0 {
            assert_eq!((report.pending, report.downloaded), (1, 0));
            assert_eq!(pair.requests(), before);
            // It stays while it waits for the next attempt.
            assert_eq!(report.failures.len(), 1);
            break;
        }
        assert!(attempt < 3, "the transfer did not wait");
    }
    pair.cut.store(false, Ordering::SeqCst);
    pair.downloaded().await?;
    assert_eq!(bytes(&pair.local, LARGE).await?, LARGE);
    let report = pair.transfer(TransferMode::Auto).await?;
    assert_eq!(report.failures, []);
    pair.server.stop().await
}

#[tokio::test]
async fn only_a_reference_of_the_channel_gives_a_right_to_bytes() -> Result<()> {
    let pair = Pair::open().await?;
    attach(&pair.host, &pair.document, b"remote").await?;
    pair.channel().await?;
    attach(&pair.laptop, &pair.document, b"own").await?;
    let outside = pair.laptop.create_named(files::ID, "Private").await?.key();
    attach(&pair.laptop, &outside, b"private").await?;
    let channel = pair.channel().await?;
    let ask = async |document: &DocumentKey, data: &[u8], upload: bool| {
        let id = &document.document_id;
        grant(pair.laptop.reactor(), &channel, id, &hash(data), upload).await
    };
    ask(&pair.document, b"remote", false).await?;
    ask(&pair.document, b"own", true).await?;
    for (document, data, upload) in [
        // Another application named this file, so this one never sends it.
        (&pair.document, b"remote".as_slice(), true),
        (&pair.document, b"private", false),
        (&outside, b"private", false),
    ] {
        let error = ask(document, data, upload).await.unwrap_err();
        assert!(
            matches!(error.downcast_ref(), Some(Error::Missing)),
            "{error}"
        );
    }
    pair.server.stop().await
}
