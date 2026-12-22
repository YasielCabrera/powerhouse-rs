//! A server that joins after a signer's credential expired. Renown's REST
//! endpoint only answers for active credentials, so the new server cannot
//! learn from it who signed the old operations.
use anyhow::{Context, Result};
use ph_runtime::{Config as Node, Peer, Renown, RenownSource, Runtime, Wallet};
use ph_sdk::{Action, DocumentKey, GLOBAL, OperationFilter, system_models};
use ph_switchboard::{Config, Switchboard};
use ph_sync::{Role, SyncManager};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    path::Path,
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};

/// The active credentials by app key. Removing one is what an expiry or a
/// revocation looks like to a server.
type Active = Arc<Mutex<BTreeMap<String, Value>>>;

fn renown(active: Active) -> Result<Renown> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let url = format!("http://{}", listener.local_addr()?);
    std::thread::spawn(move || {
        for socket in listener.incoming() {
            let mut socket = socket.unwrap();
            let mut lines = BufReader::new(&socket).lines();
            let request = lines.next().unwrap().unwrap().replace("%3A", ":");
            while lines.next().is_some_and(|line| !line.unwrap().is_empty()) {}
            let active = active.lock().unwrap();
            let found = active
                .iter()
                .find(|(did, _)| request.contains(&format!("connectId={did}&")));
            let (status, body) = match found {
                Some((_, credential)) => ("200 OK", json!({"credential":credential})),
                None => ("404 Not Found", json!({"error":"no credential"})),
            };
            let body = body.to_string();
            let size = body.len();
            write!(
                socket,
                "HTTP/1.1 {status}\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n{body}"
            )
            .unwrap();
        }
    });
    Ok(Renown {
        source: RenownSource::Rest,
        url,
        cache_ttl_ms: 60_000,
    })
}

struct Fleet {
    renown: Renown,
    active: Active,
}
impl Fleet {
    fn server(&self, dir: &Path) -> Node {
        let mut node = Node::at(dir);
        node.require_credentials = true;
        node.renown = Some(self.renown.clone());
        node
    }
    /// Sign a runtime in with a wallet, and make its credential active.
    fn sign_in(&self, runtime: &mut Runtime, wallet: &Wallet) -> Result<Value> {
        let credential = wallet.delegate(runtime.key.did(), "Replica test", 1, 1)?;
        runtime.sign_in(&credential)?;
        let key = runtime.key.did().to_owned();
        self.active.lock().unwrap().insert(key, credential.clone());
        Ok(credential)
    }
    async fn start(&self, dir: &Path) -> Result<Switchboard> {
        let mut config = Config {
            node: self.server(dir),
            ..Default::default()
        };
        config.server.port = 0;
        Switchboard::start(config).await
    }
}

fn ph(config: &Path, args: &[&str]) -> Result<Value> {
    let out = Command::new(env!("CARGO_BIN_EXE_ph-rs"))
        .arg("--config")
        .arg(config)
        .args(args)
        .env_remove("PH_DATA_DIR")
        .output()?;
    let error = String::from_utf8_lossy(&out.stderr);
    anyhow::ensure!(out.status.success(), "{args:?}: {error}");
    Ok(serde_json::from_slice(&out.stdout)?)
}

/// Each app uses a channel of its own.
async fn sync(node: &Runtime, server: &Switchboard, drive: &str) -> Result<()> {
    let id = node.key.did().rsplit(':').next().unwrap_or_default();
    let peer = Peer::new(id, &format!("{}/graphql/r", server.url()), drive);
    let manager = SyncManager::new(node.reactor().clone());
    peer.sync(node, &manager, Duration::from_secs(10)).await?;
    let letters = manager.load(Role::Request, id).await?.dead_letters;
    anyhow::ensure!(letters.is_empty(), "{letters:?}");
    Ok(())
}
async fn goal(node: &Runtime, key: &DocumentKey) -> Result<Option<Value>> {
    let document = node.client.read().get(key).await?;
    Ok(document.map(|d| d.state[GLOBAL]["goal"].clone()))
}

#[test]
fn a_new_replica_starts_from_a_backup_after_a_credential_expired() -> Result<()> {
    // Several whole servers in one future need more than a test thread's stack.
    let scenario = || {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?
            .block_on(join_after_expiry())
    };
    let thread = std::thread::Builder::new().stack_size(32 << 20);
    thread.spawn(scenario)?.join().expect("scenario panicked")
}

async fn join_after_expiry() -> Result<()> {
    let root = tempfile::tempdir()?;
    let dir = |name: &str| root.path().join(name);
    let active = Active::default();
    let fleet = Fleet {
        renown: renown(active.clone())?,
        active,
    };
    let wallet = Wallet::create(dir("wallet.json"), "temporary passphrase")?;

    // The server and an author write history while both credentials are active.
    let mut first = Runtime::open(fleet.server(&dir("server"))).await?;
    fleet.sign_in(&mut first, &wallet)?;
    let drive = first
        .client
        .create_named(system_models::DRIVE, "Team")
        .await?;
    let drive = drive.key();
    first.close().await?;
    let server = fleet.start(&dir("server")).await?;
    let own = &server.app.runtime.client;
    let folder = own.drive(&drive);
    let other = folder.create("lab/sprint", "Other", None).await?.key();
    let edit = |goal: &str| Action::new("SET_GOAL", json!({"goal":goal}));
    own.apply(&other, edit("other")).await?;
    let mut author = Runtime::open(Node::at(dir("author"))).await?;
    let expiring = fleet.sign_in(&mut author, &wallet)?;
    sync(&author, &server, &drive.document_id).await?;
    let folder = author.client.drive(&drive);
    let document = folder.create("lab/sprint", "Plan", None).await?.key();
    author.client.apply(&document, edit("old")).await?;
    sync(&author, &server, &drive.document_id).await?;
    assert_eq!(
        goal(&server.app.runtime, &document).await?,
        Some(json!("old"))
    );

    // The author's credential ends. The server keeps the edit, also after a
    // restart, but a new server that starts from it does not get the document.
    fleet.active.lock().unwrap().remove(author.key.did());
    server.stop().await?;
    let server = fleet.start(&dir("server")).await?;
    assert_eq!(
        goal(&server.app.runtime, &document).await?,
        Some(json!("old"))
    );
    let empty = Runtime::open(fleet.server(&dir("empty"))).await?;
    let refused = sync(&empty, &server, &drive.document_id).await;
    let refused = format!("{:#}", refused.err().context("old edit was trusted")?);
    assert!(refused.contains("[SIGNER_UNAUTHORIZED]"), "{refused}");
    assert_eq!(goal(&empty, &document).await?, None);
    // A document of another signer arrives.
    assert_eq!(goal(&empty, &other).await?, Some(json!("other")));
    empty.close().await?;

    // A restored server has the edit. The peer sends it again from the start,
    // which changes nothing, and later edits arrive.
    server.stop().await?;
    let config = |name: &str| -> Result<_> {
        let path = dir(&format!("{name}.json"));
        std::fs::write(&path, serde_json::to_vec(&fleet.server(&dir(name)))?)?;
        Ok(path)
    };
    let backup = dir("backup");
    let backup = backup.to_str().context("path")?;
    ph(&config("server")?, &["backup", backup])?;
    let restored = ph(&config("restored")?, &["restore", backup])?;
    assert_eq!(restored["sameIdentity"], false);
    let server = fleet.start(&dir("server")).await?;
    server
        .app
        .runtime
        .client
        .apply(&document, edit("new"))
        .await?;
    let replica = Runtime::open(fleet.server(&dir("restored"))).await?;
    assert_eq!(goal(&replica, &document).await?, Some(json!("old")));
    sync(&replica, &server, &drive.document_id).await?;
    assert_eq!(goal(&replica, &document).await?, Some(json!("new")));

    // The key gets no new rights. An edit that it signs now, with any time, is
    // refused by the restored server.
    let mut late = edit("late");
    late.timestamp_utc_ms = "2026-01-01T00:00:00.000Z".into();
    author.client.apply(&document, late).await?;
    let rows = author.reactor().history(&document).await?;
    let late = rows
        .stream(GLOBAL)
        .iter()
        .find(|row| row.action.input == json!({"goal":"late"}))
        .context("late edit")?
        .action
        .clone();
    let caller = ph_sdk::Admission::Client(Default::default());
    let direct = replica
        .reactor()
        .submit_as(&document, vec![late.clone()], caller)
        .await;
    // The same from a peer, and an edit that takes the id of a stored one.
    let stored = replica
        .reactor()
        .local()
        .operations(&document, &OperationFilter::default())
        .await?;
    let last = stored.last().context("stored edit")?;
    let old = stored
        .iter()
        .find(|row| row.operation.action.input == json!({"goal":"old"}))
        .context("old edit")?;
    let received = |action: Action| {
        let mut row = last.clone();
        row.operation.timestamp_utc_ms = action.timestamp_utc_ms.clone();
        row.operation.id = action.operation_id(&document);
        row.operation.action = action;
        row
    };
    let mut reused = edit("reused");
    reused.id = old.operation.action.id.clone();
    author
        .reactor()
        .identity()
        .sign(&document.document_id, &mut reused, "")?;
    let late = replica.reactor().ingest("peer", &[received(late)]).await;
    let reused = replica.reactor().ingest("peer", &[received(reused)]).await;
    let results = [
        ("direct", direct.map(|_| ())),
        ("from a peer", late.map(|_| ())),
        ("with a stored id", reused.map(|_| ())),
    ];
    for (name, result) in results {
        let error = format!(
            "{:#}",
            result.err().with_context(|| format!("accepted: {name}"))?
        );
        assert!(error.contains("[SIGNER_UNAUTHORIZED]"), "{error}");
    }
    assert_eq!(goal(&replica, &document).await?, Some(json!("new")));
    replica.close().await?;

    // An operator who still has the signed credential can supply it instead.
    let proof = dir("credential.json");
    std::fs::write(&proof, expiring.to_string())?;
    let mut node = fleet.server(&dir("supplied"));
    node.issued_credentials = vec![proof];
    let supplied = Runtime::open(node).await?;
    sync(&supplied, &server, &drive.document_id).await?;
    assert_eq!(goal(&supplied, &document).await?, Some(json!("new")));
    supplied.close().await?;
    author.close().await?;
    server.stop().await
}
