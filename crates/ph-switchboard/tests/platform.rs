//! A server on a platform that refuses large requests and large answers, and a
//! second one beside it without this limit, on one PostgreSQL database.
use crate::cloud::{Bucket, Front};
use crate::group::{Group, READ};
use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use ph_attachments::{Fetch, Options, Service, hash, reference};
use ph_runtime::{AppKey, now};
use ph_sdk::{Action, Client, DocumentKey, Reactor, Registry};
use ph_sync::{Exchange, Remote, SyncManager};
use ph_sync_graphql::Graphql;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use tokio::process::Command;

/// What Vercel lets through.
const PLATFORM: usize = 4_500_000;
const FILE: usize = 100 * 1000 * 1000;
/// For a slow computer.
const LONG: Duration = Duration::from_secs(1200);

fn models() -> Result<Registry> {
    let mut models = ph_examples::registry()?;
    models.register(ph_examples::files::model()?)?;
    Ok(models)
}

/// A Rust client with its own documents and files.
struct Peer {
    client: Client,
    files: Service,
    sync: SyncManager,
    remote: Remote,
    server: Graphql,
    store: ph_attachments::Remote,
}
impl Peer {
    /// Connect with the link of a drive.
    async fn join(name: &str, group: &Group, origin: &str, drive: &str) -> Result<Self> {
        let link = format!("{origin}/d/{drive}");
        let (server, _) = Graphql::with_timeout(&link, LONG)?.discover_drive().await?;
        ensure!(server.endpoint().starts_with(origin));
        let address = group.admin.address;
        let key = AppKey::from_signing_key(group.admin.key.signing_key().clone());
        let store = ph_attachments::Remote::from_graphql(server.endpoint())?
            .authorization(move || Ok(key.bearer(address, "eip155", 1, now(), 3600, None)?));
        let client = Client::new(Reactor::memory(models()?)?);
        Ok(Self {
            files: Service::memory(client.reactor().clone()),
            sync: SyncManager::new(client.reactor().clone()),
            remote: Remote::drive(name, drive),
            client,
            server,
            store,
        })
    }
    async fn exchange(&self) -> Result<Exchange> {
        self.sync.sync(&self.remote, &self.server, LONG).await
    }
    async fn goal(&self, document: &DocumentKey) -> Result<Value> {
        let document = self.client.read().require(document).await?;
        Ok(document.state["global"]["goal"].clone())
    }
}
fn goal(text: impl Into<Value>) -> Action {
    Action::new("SET_GOAL", json!({"goal":text.into()}))
}

/// The two servers, their addresses and the drive on them.
struct Cloud {
    group: Group,
    /// The address of the platform.
    front: Front,
    /// The address for sync, which only counts.
    side: Front,
    drive: String,
    _servers: [tokio::process::Child; 2],
}
impl Cloud {
    async fn open() -> Result<Self> {
        let mut group = Group::new().await?;
        group.settings["attachments"] = json!({});
        group.settings["authorization"]["policy"] = "OPEN".into();
        group.settings["workflowDocuments"] = false.into();
        let bucket = Bucket::open().await?;
        let front = Front::open(PLATFORM).await?;
        let side = Front::open(usize::MAX).await?;
        let command = |place: &str, public: &Front| -> Result<Command> {
            let mut command = group.command(place)?;
            command
                .env("PH_ATTACHMENT_STORAGE", "s3")
                .env("PH_ATTACHMENT_S3_BUCKET", "files")
                .env("PH_ATTACHMENT_S3_REGION", "us-east-1")
                .env("PH_ATTACHMENT_S3_ENDPOINT", &bucket.url)
                .env("PH_ATTACHMENT_S3_ACCESS_KEY_ID", "local")
                .env("PH_ATTACHMENT_S3_SECRET_ACCESS_KEY", "test")
                .env("PH_ATTACHMENT_S3_FORCE_PATH_STYLE", "true")
                .env("PH_SWITCHBOARD_PUBLIC_URL", &public.url);
            Ok(command)
        };
        let mut near = command("platform", &front)?;
        near.env("PH_ROLE", "requests")
            .env("PH_PLATFORM", "vercel")
            .env("PH_SYNC_URL", &side.url);
        let far = command("container", &side)?;
        let ((near, url), (far, other)) =
            tokio::try_join!(Group::started(near), Group::started(far))?;
        front.leads_to(url);
        side.leads_to(other);
        let drive = group.admin.create(&front.url, ph_examples::DRIVE).await?;
        Ok(Self {
            group,
            front,
            side,
            drive,
            _servers: [near, far],
        })
    }
    async fn peer(&self, name: &str) -> Result<Peer> {
        Peer::join(name, &self.group, &self.front.url, &self.drive).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_rust_peer_converges_behind_the_limits_of_a_platform() -> Result<()> {
    const DOCUMENTS: usize = 10;
    const EDITS: usize = 500;
    const LARGE: usize = 300_000;
    let cloud = Box::pin(Cloud::open()).await?;
    let laptop = cloud.peer("laptop").await?;
    laptop.exchange().await?;
    let began = Instant::now();
    let drive = laptop.client.drive(&DocumentKey::main(&cloud.drive));
    let mut documents = vec![];
    for n in 0..DOCUMENTS {
        let name = format!("Plan {n}");
        let made = drive.create(ph_examples::SPRINT, &name, None).await?.key();
        let edits: Vec<_> = (0..EDITS).map(|n| goal(n.to_string())).collect();
        for part in edits.chunks(100) {
            let edits = laptop.client.execute(&made, part.to_vec());
            edits.await?.document().await?;
        }
        documents.push(made);
    }
    let texts = drive.create(ph_examples::SPRINT, "Texts", None).await?;
    let texts = texts.key();
    for n in 0..40 {
        let text = format!("{n} {}", "x".repeat(LARGE));
        laptop.client.apply(&texts, goal(text)).await?;
    }
    let edit = began.elapsed();

    let began = Instant::now();
    let sent = laptop.exchange().await?;
    let push = began.elapsed();
    assert_eq!((sent.pending, sent.dead_letters), (0, 0), "{sent:?}");
    assert!(sent.pushed >= DOCUMENTS * EDITS, "{sent:?}");
    let before = cloud.front.sizes().answers;
    let reader = cloud.peer("reader").await?;
    let began = Instant::now();
    let read = reader.exchange().await?;
    let pull = began.elapsed();
    assert_eq!((read.pending, read.dead_letters), (0, 0), "{read:?}");
    assert!(read.applied >= DOCUMENTS * EDITS, "{read:?}");
    for document in documents.iter().chain([&texts]) {
        assert_eq!(reader.goal(document).await?, laptop.goal(document).await?);
    }
    let after = cloud.front.sizes();
    assert_eq!(after.refused, 0, "{after:?}");
    assert!(after.request < PLATFORM, "{after:?}");
    assert!(after.answers - before > 10_000_000, "{after:?}");
    println!(
        "{} operations: made in {edit:?}, pushed in {push:?}, read in {pull:?}. Largest request {}, largest answer in one piece {}",
        sent.pushed, after.request, after.answer
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_large_file_goes_around_the_platform() -> Result<()> {
    let cloud = Box::pin(Cloud::open()).await?;
    let laptop = cloud.peer("laptop").await?;
    laptop.exchange().await?;
    let drive = laptop.client.drive(&DocumentKey::main(&cloud.drive));
    let notes = drive.create(ph_examples::files::ID, "Notes", None).await?;
    let notes = notes.key();
    let bytes = Bytes::from((0..FILE).map(|n| (n % 251) as u8).collect::<Vec<_>>());
    let (digest, user) = (hash(&bytes), laptop.client.reactor().subject());
    let options = Options::new("film.bin", "application/octet-stream");
    let id = laptop.files.reserve(&user, options).await?.reservation_id;
    laptop.files.put(&user, &id, bytes.clone()).await?;
    let input = json!({"name":"film.bin","attachment":reference(&digest)?});
    let add = Action::new("ADD_FILE", input);
    laptop.client.apply(&notes, add).await?;
    let sent = laptop.exchange().await?;
    assert_eq!((sent.pending, sent.dead_letters), (0, 0), "{sent:?}");
    let (store, document) = (&laptop.store, &notes.document_id);
    let began = Instant::now();
    store
        .push_for(&laptop.files, &digest, Some(document))
        .await?;
    let upload = began.elapsed();

    let reader = cloud.peer("reader").await?;
    reader.exchange().await?;
    let before = cloud.front.sizes().answers;
    let user = reader.client.reactor().subject();
    let began = Instant::now();
    let pull = reader.store.pull(&reader.files, &user, document, &digest);
    let file = pull.await?;
    let download = began.elapsed();
    ensure!(matches!(file, Fetch::Stored(_)), "{file:?}");
    let found = reader.files.get(&digest).await?.1.bytes().await?;
    assert!(found == bytes, "other bytes");
    let after = cloud.front.sizes();
    assert_eq!(after.refused, 0, "{after:?}");
    assert!(after.request < PLATFORM, "{after:?}");
    let through = after.answers - before;
    assert!(through < FILE / 2, "{through} bytes of the file");
    println!(
        "{FILE} bytes went up in {upload:?} and came down in {download:?}, {through} of them through the platform"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn the_second_address_takes_what_the_platform_refuses() -> Result<()> {
    let cloud = Box::pin(Cloud::open()).await?;
    let admin = &cloud.group.admin;
    let made = "mutation($parent:String!){createEmptyDocument(documentType:\"lab/sprint\",parentIdentifier:$parent){id}}";
    let parent = json!({"parent":cloud.drive});
    let made = admin.ask(&cloud.front.url, made, parent).await?;
    let id = made["createEmptyDocument"]["id"].as_str().context("id")?;
    // A TypeScript client sends 20 MB in one request, to where the link leads.
    let output = tokio::time::timeout(
        LONG,
        Command::new("node")
            .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
            .args(["interop/large-push.mjs", &cloud.front.url, &cloud.drive, id])
            .kill_on_drop(true)
            .output(),
    );
    let output = output.await??;
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{error}");
    let sizes = cloud.side.sizes();
    assert!(sizes.request > 20_000_000, "{sizes:?}");
    assert_eq!(cloud.front.sizes().refused, 0);

    // One operation that is too large stays with the peer, which says so.
    let laptop = cloud.peer("laptop").await?;
    laptop.exchange().await?;
    let goals = laptop.goal(&DocumentKey::main(id)).await?;
    assert_eq!(goals.as_str().map(str::len), Some(200_000));
    let drive = laptop.client.drive(&DocumentKey::main(&cloud.drive));
    let film = drive.create(ph_examples::SPRINT, "Film", None).await?.key();
    let text = "x".repeat(5_000_000);
    laptop.client.apply(&film, goal(text.clone())).await?;
    let sent = laptop.exchange().await?;
    assert_eq!(sent.dead_letters, 1, "{sent:?}");
    assert_eq!(cloud.front.sizes().refused, 1);

    // The second address accepts it, and the platform streams it to the others.
    let origin = &cloud.side.url;
    let other = Peer::join("other", &cloud.group, origin, &cloud.drive).await?;
    other.exchange().await?;
    let drive = other.client.drive(&DocumentKey::main(&cloud.drive));
    let film = drive.create(ph_examples::SPRINT, "Film", None).await?.key();
    other.client.apply(&film, goal(text.clone())).await?;
    let sent = other.exchange().await?;
    assert_eq!((sent.pending, sent.dead_letters), (0, 0), "{sent:?}");
    let reader = cloud.peer("reader").await?;
    reader.exchange().await?;
    assert_eq!(reader.goal(&film).await?, text);
    let input = json!({"id":film.document_id});
    let answer = admin.ask(&cloud.front.url, READ, input).await?;
    assert_eq!(
        answer["document"]["document"]["state"]["global"]["goal"],
        text
    );
    assert_eq!(cloud.front.sizes().refused, 1);
    Ok(())
}
