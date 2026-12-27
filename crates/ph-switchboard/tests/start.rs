//! What a start reads, and what it leaves for later.
use crate::watched::Watched;
use anyhow::{Context, Result, ensure};
use axum::{
    body::{Body, to_bytes},
    http::Request,
};
use ph_extensions::{Delivery, Processor};
use ph_identity::AuthorizationPolicy;
use ph_rt::duty::{Budget, Next};
use ph_runtime::{AppKey, Claims, Runtime, now};
use ph_sdk::DocumentKey;
use ph_store::{Commit, MemoryStore, Snapshot, Store, StoredRecord};
use ph_store_sqlite::SqliteStore;
use ph_switchboard::{Config, Embedded, Parts, Services};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tower::ServiceExt;

const ADMIN: &str = "0x00000000000000000000000000000000000000aa";
const OWNER: &str = "0x00000000000000000000000000000000000000bb";

fn config() -> Config {
    let mut config = Config::default();
    config.node.memory = true;
    config.node.examples = true;
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    config.authorization.admins.push(ADMIN.into());
    config
}
async fn open(store: Arc<dyn Store>) -> Result<(Runtime, Embedded)> {
    let config = config();
    let (key, node) = (AppKey::generate(), config.node.clone());
    let mut parts = ph_runtime::Parts::in_store(store, key, None, Default::default(), node).await?;
    parts.reactor.access_cache = Some(100);
    let runtime = Runtime::assemble(parts).await?;
    let services = Services::build(Parts::new(config, &runtime)).await?;
    Ok((runtime, services))
}
async fn sign_in(services: &Embedded) -> Result<String> {
    let key = AppKey::generate();
    let account = Claims {
        address: OWNER.into(),
        chain_id: 1,
        network_id: "eip155".into(),
        app_key: key.did().into(),
        expires_at: None,
    };
    let credentials = &services.api.host.credentials;
    let grant = move |all: &ph_identity::Credentials| all.grant(&account, None);
    credentials.change(grant).await?;
    Ok(key.bearer(OWNER, "eip155", 1, now(), 3600, None)?)
}
async fn graphql(services: &Embedded, token: &str, query: &str) -> Result<Value> {
    let request = Request::post("/graphql")
        .header("host", "localhost")
        .header("content-type", "application/json")
        .header("authorization", token)
        .body(Body::from(json!({ "query": query }).to_string()))?;
    let answer = services.router().oneshot(request).await?;
    let body = to_bytes(answer.into_body(), 1 << 24).await?;
    let answer: Value = serde_json::from_slice(&body)?;
    ensure!(answer["errors"].is_null(), "{answer}");
    Ok(answer["data"].clone())
}
async fn work(runtime: &Runtime, services: &Embedded) -> Result<()> {
    for duty in services.duties().iter().chain(&runtime.duties()) {
        for _ in 0..1000 {
            if duty.pass(&Budget::new(100, 2000)).await? != Next::Now {
                break;
            }
        }
    }
    Ok(())
}

/// A store with one drive and one protected document in it, their IDs, and a
/// token of their owner.
async fn small() -> Result<(Snapshot, [String; 2], String)> {
    let store = Arc::new(MemoryStore::default());
    let (runtime, services) = open(store.clone()).await?;
    let token = sign_in(&services).await?;
    let made = graphql(
        &services,
        &token,
        r#"mutation { createEmptyDocument(documentType: "powerhouse/reactor-drive") { id } }"#,
    );
    let drive = made.await?["createEmptyDocument"]["id"].take();
    let drive = drive.as_str().context("no drive")?.to_owned();
    let query = format!(
        r#"mutation {{ createEmptyDocument(documentType: "lab/sprint", parentIdentifier: "{drive}") {{ id }} }}"#
    );
    let made = graphql(&services, &token, &query).await?;
    let id = made["createEmptyDocument"]["id"].as_str();
    let id = id.context("no document")?.to_owned();
    work(&runtime, &services).await?;
    services.close().await?;
    runtime.close().await?;
    Ok((store.export().await?, [drive, id], token))
}
/// The same store with this many copies of all that it has about both.
fn copies(small: &Snapshot, ids: &[String; 2], count: usize) -> Snapshot {
    // A storage key has the ID in this form.
    let coded = |id: &str| DocumentKey::main(id).storage_key()[5..].to_owned();
    let about = |text: &str| {
        let has = |id: &String| text.contains(id) || text.contains(&coded(id));
        ids.iter().any(has)
    };
    let text = |value: &Value| value.to_string();
    let records = small.records.iter().filter(|record| about(&record.key));
    let records: Vec<_> = records.map(|r| (r, r.value.as_ref().map(text))).collect();
    let events = small.events.iter().map(|e| (e, text(&e.payload)));
    let events: Vec<_> = events.collect();
    let mut large = small.clone();
    for n in 1..count {
        // An ID of the same form and length, in no order.
        let pairs = ids.each_ref().map(|id| {
            let new = (n as u32).wrapping_mul(0x9E37_79B9);
            let new = format!("{new:08x}{}", &id[8..]);
            (id, coded(id), coded(&new), new)
        });
        let new = |text: &str| {
            let mut text = text.to_owned();
            for (id, code, new_code, new) in &pairs {
                text = text.replace(*id, new).replace(code, new_code);
            }
            text
        };
        let value = |text: &str| serde_json::from_str(&new(text)).unwrap();
        for (record, text) in &records {
            large.records.push(StoredRecord {
                namespace: record.namespace.clone(),
                key: new(&record.key),
                revision: record.revision,
                value: text.as_deref().map(value),
            });
        }
        for (event, text) in &events {
            let mut copy = (*event).clone();
            copy.ordinal += small.head * n as u64;
            copy.stream.document_id = new(&event.stream.document_id);
            copy.operation_id = format!("{n:08x}{}", &event.operation_id[8..]);
            copy.payload = value(text);
            large.events.push(copy);
        }
    }
    large.head = small.head * count as u64;
    large
}

/// Protected documents, and a log that no pass of an earlier server read.
#[tokio::test]
async fn a_start_does_not_read_more_from_a_large_store() -> Result<()> {
    let (small, ids, _) = small().await?;
    let mut work = vec![];
    for pairs in [50, 1000] {
        let store = MemoryStore::default();
        store.restore(copies(&small, &ids, pairs)).await?;
        let store = Watched::new(Arc::new(store));
        store.take();
        let (runtime, services) = open(store.clone()).await?;
        let start = (store.take(), store.take_namespaces());
        let token = sign_in(&services).await?;
        store.take_namespaces();
        store.take();
        let query = "{ findDocuments(search: {type: \"lab/sprint\"}, paging: {limit: 10}) { items { id } } }";
        let found = graphql(&services, &token, query).await?;
        let found = found["findDocuments"]["items"].as_array().map(Vec::len);
        assert_eq!(found, Some(10));
        work.push([start, (store.take(), store.take_namespaces())]);
        drop((services, runtime));
    }
    for ((few, small), (many, large)) in work[0].iter().zip(&work[1]) {
        assert!(many.read < few.read + 200, "{small:?} {large:?}");
        assert!(many.written < few.written + 10, "{few:?} {many:?}");
    }
    Ok(())
}

/// Reads the log as long as somebody holds the door open, and refuses one entry.
struct Slow {
    door: tokio::sync::watch::Receiver<bool>,
    fails: Arc<AtomicBool>,
}
#[async_trait::async_trait]
impl Processor for Slow {
    fn name(&self) -> &str {
        "slow"
    }
    async fn process(&self, _: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
        self.door.clone().wait_for(|open| *open).await?;
        ensure!(!self.fails.load(Ordering::SeqCst), "a secret reason");
        Ok(())
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_processor_catches_up_beside_the_requests() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let mut config = config();
    config.node.memory = false;
    config.node.data_dir = folder.path().to_owned();
    config.server.port = 0;
    // More than what a processor does in no time.
    let (small, ids, _) = small().await?;
    let store = SqliteStore::open(folder.path().join("reactor.sqlite3")).await?;
    let pairs = 1001 / small.head as usize + 1;
    let mut log = copies(&small, &ids, pairs);
    // This server has its own identity, in files.
    log.records
        .retain(|r| !r.namespace.starts_with("identity."));
    store.restore(log).await?;
    store.close().await;

    let (open, door) = tokio::sync::watch::channel(false);
    let fails = Arc::new(AtomicBool::new(false));
    let slow = Slow {
        door,
        fails: fails.clone(),
    };
    let server = ph_switchboard::Builder::new(config)
        .processor(slow)
        .start()
        .await?;
    let get = async |path: &str| -> Result<(u16, String)> {
        let response = reqwest::get(format!("{}/{path}", server.url())).await?;
        Ok((response.status().as_u16(), response.text().await?))
    };
    let runner = server.app.processors.iter().find(|r| r.name() == "slow");
    let runner = runner.context("no processor")?;
    let head = server.app.runtime.reactor().store().head().await?;
    ensure!(head > 1000, "the log is too short for this test: {head}");

    // The server answers, and says what it still has to do. A probe that sees
    // another status would keep the requests away or restart the server.
    let line = format!("OK\nprocessor slow is {head} entries of the log behind");
    assert_eq!(get("ready").await?, (200, line));
    assert_eq!(get("health").await?, (200, "OK".into()));
    // Who needs the result of the processor still waits for it.
    let short = Duration::from_millis(100);
    ensure!(!runner.wait_through(head, short).await?, "nothing ran yet");

    fails.store(true, Ordering::SeqCst);
    open.send(true)?;
    let end = Instant::now() + Duration::from_secs(60);
    let failing = loop {
        let (status, text) = get("ready").await?;
        assert_eq!(status, 200);
        if text.contains("fails") {
            break text;
        }
        ensure!(Instant::now() < end, "no word about the failure: {text}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    ensure!(!failing.contains("secret"), "everybody can read this");
    server.stop().await?;
    Ok(())
}

/// Write a large store for a server that somebody measures: into the database
/// `PH_SEED_URL`, or the file `store.db` in the folder `PH_SEED`. The folder
/// also gets the key of the server and a token of the owner.
#[tokio::test]
#[ignore = "prepares a measurement"]
async fn seed() -> Result<()> {
    let folder = std::path::PathBuf::from(std::env::var("PH_SEED")?);
    let count = std::env::var("PH_SEED_PAIRS").map_or(Ok(10_000), |n| n.parse())?;
    std::fs::create_dir_all(&folder)?;
    let (small, ids, token) = small().await?;
    let large = copies(&small, &ids, count);
    let store: Arc<dyn Store> = match std::env::var("PH_SEED_URL") {
        Ok(url) => Arc::new(ph_store_pg::PgStore::connect(&url).await?),
        Err(_) => Arc::new(SqliteStore::open(folder.join("store.db")).await?),
    };
    store.restore(large).await?;
    store.close().await?;
    let key = AppKey::generate();
    let mut private = key.public_jwk();
    let secret = key.signing_key().to_bytes();
    private["d"] = json!(base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        secret,
    ));
    let pair = json!({"publicKey": key.public_jwk(), "privateKey": private});
    let access = json!({"key": pair.to_string(), "token": token});
    std::fs::write(folder.join("access.json"), access.to_string())?;
    Ok(())
}
