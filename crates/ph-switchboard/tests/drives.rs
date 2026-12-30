use crate::outage::Outage;
use anyhow::{Context, Result};
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Claims, DriveDeclaration, Peer, RemoteDrive, now};
use ph_sdk::{Action, DocumentKey, system_models};
use ph_store::Commit;
use ph_store_sqlite::SqliteStore;
use ph_switchboard::{Builder, Config, Switchboard};
use ph_sync::Role;
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::atomic::Ordering::SeqCst,
    time::Duration,
};

#[tokio::test]
async fn follow_link_and_reopen_cached_copy_while_origin_is_offline() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut origin = Config::default();
    origin.server.port = 0;
    origin.node.data_dir = dir.path().join("origin");
    let mut projects = DriveDeclaration::new("projects");
    projects.document_type = Some("powerhouse/reactor-drive".into());
    origin.node.drives.push(projects);
    origin.server.drive_nodes = true;
    let a = Switchboard::start(origin).await?;
    let id = &a.app.runtime.drives.ids["projects"];
    let key = DocumentKey::main(id);
    a.app
        .runtime
        .client
        .apply(
            &key,
            Action::new("SET_DRIVE_NAME", json!({"name":"First release"})),
        )
        .await?;
    // The optional listing serves both its own route and the combined graph.
    for route in ["/graphql", "/graphql/reactor-drive-nodes"] {
        let query = json!({"query":"query($id:ID!){reactorDrive(id:$id){name rootNodes{hasMore}}}",
            "variables":{"id":id}});
        let reply = reqwest::Client::new()
            .post(format!("{}{route}", a.url()))
            .json(&query)
            .send()
            .await?;
        let reply: serde_json::Value = reply.json().await?;
        let drive = json!({"name":"First release","rootNodes":{"hasMore":false}});
        assert_eq!(reply["data"]["reactorDrive"], drive, "{route}: {reply}");
    }
    let mut replica = Config::default();
    replica.server.port = 0;
    replica.node.data_dir = dir.path().join("replica");
    let mut drive = DriveDeclaration::new("copy");
    drive.remote = Some(RemoteDrive {
        url: format!("{}/d/projects", a.url()),
        allow_insecure_http: false,
    });
    replica.node.drives.push(drive);
    let b = Switchboard::start(replica.clone()).await?;
    let peer = b.app.runtime.declared_peers().await?.remove(0);
    assert_eq!(&peer.drive, id);
    assert!(peer.url.ends_with("/graphql/r"));
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(doc) = b.app.runtime.client.read().get(&key).await?
                && doc.state["global"]["name"] == "First release"
            {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    b.stop().await?;
    a.stop().await?;
    let c = Switchboard::start(replica).await?;
    assert_eq!(c.app.runtime.declared_peers().await?[0].id, peer.id);
    assert_eq!(
        c.app.runtime.client.read().require(&key).await?.state["global"]["name"],
        "First release"
    );
    c.stop().await
}

const FILES: usize = 3;

/// A server with a drive that has some files.
async fn origin(dir: &Path) -> Result<Switchboard> {
    let mut config = Config::default();
    config.server.port = 0;
    config.node.data_dir = dir.join("origin");
    let mut drive = DriveDeclaration::new("projects");
    drive.document_type = Some(system_models::DRIVE.into());
    config.node.drives.push(drive);
    let server = Switchboard::start(config).await?;
    for n in 0..FILES {
        add_file(&server, n).await?;
    }
    Ok(server)
}
async fn add_file(origin: &Switchboard, n: usize) -> Result<()> {
    let runtime = &origin.app.runtime;
    let drive = DocumentKey::main(&runtime.drives.ids["projects"]);
    let files = runtime.client.drive(&drive);
    let model = system_models::DRIVE;
    files.create(model, &format!("File {n}"), None).await?;
    Ok(())
}
fn follower(origin: &Switchboard, data_dir: PathBuf) -> Config {
    let mut config = Config::default();
    config.server.port = 0;
    config.node.data_dir = data_dir;
    let mut drive = DriveDeclaration::new("copy");
    drive.remote = Some(RemoteDrive {
        url: format!("{}/d/projects", origin.url()),
        allow_insecure_http: false,
    });
    config.node.drives.push(drive);
    config
}
/// Wait until a server has the drive with this many files.
async fn has_files(server: &Switchboard, drive: &str, count: usize) -> Result<()> {
    let (reader, key) = (server.app.runtime.client.read(), DocumentKey::main(drive));
    let all = async {
        loop {
            let mut found = 0;
            if reader.get(&key).await?.is_some() {
                for edge in reader.edges(&key, false, None).await? {
                    let file = DocumentKey::main(&edge.target_id);
                    found += usize::from(reader.get(&file).await?.is_some());
                }
            }
            if found == count {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let time = Duration::from_secs(30);
    tokio::time::timeout(time, all).await.context("no files")?
}
/// What the origin sent on each of its channels.
async fn sent(origin: &Switchboard) -> Result<BTreeMap<String, u64>> {
    let states = origin.app.services.api.host.sync.states().await?;
    let served = states.into_iter().filter(|state| state.role == Role::Serve);
    Ok(served
        .map(|state| (state.transport_id().to_owned(), state.progress.allocated))
        .collect())
}

#[tokio::test]
async fn servers_with_the_same_declaration_all_get_the_drive() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let origin = origin(dir.path()).await?;
    let drive = origin.app.runtime.drives.ids["projects"].clone();
    let one = Switchboard::start(follower(&origin, dir.path().join("one"))).await?;
    has_files(&one, &drive, FILES).await?;
    let two = Switchboard::start(follower(&origin, dir.path().join("two"))).await?;
    has_files(&two, &drive, FILES).await?;
    // Both continue, so neither took the changes of the other.
    add_file(&origin, FILES).await?;
    has_files(&one, &drive, FILES + 1).await?;
    has_files(&two, &drive, FILES + 1).await?;
    assert_eq!(sent(&origin).await?.len(), 2);
    one.stop().await?;
    two.stop().await?;
    origin.stop().await
}

/// Earlier versions stored a link without a channel. Its name followed from the
/// declaration.
#[tokio::test]
async fn a_link_of_an_earlier_version_keeps_its_channel() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let origin = origin(dir.path()).await?;
    let drive = origin.app.runtime.drives.ids["projects"].clone();
    let config = follower(&origin, dir.path().join("copy"));
    let mut without = config.clone();
    without.node.drives.clear();
    Switchboard::start(without).await?.stop().await?;
    let declared = &config.node.drives[0];
    let url = &declared.remote.as_ref().context("remote")?.url;
    let key = ph_wire::digest(&json!([declared.slug, url, declared.id]))?;
    let mut link = Commit::default();
    let endpoint = format!("{}/graphql/r", origin.url());
    let value = json!({"url":endpoint,"drive":drive});
    link.put("runtime.drive-links", &key, value);
    let store = config.node.database().await?;
    store.commit(link).await?;
    store.close().await?;

    let channel = format!("host-drive-{key}");
    let copy = Switchboard::start(config.clone()).await?;
    assert_eq!(copy.app.runtime.declared_peers().await?[0].id, channel);
    has_files(&copy, &drive, FILES).await?;
    copy.stop().await?;
    let before = sent(&origin).await?;
    assert_eq!(before.keys().collect::<Vec<_>>(), [&channel]);

    let copy = Switchboard::start(config).await?;
    assert_eq!(copy.app.runtime.declared_peers().await?[0].id, channel);
    let known = copy.app.runtime.store().head().await?;
    add_file(&origin, FILES).await?;
    has_files(&copy, &drive, FILES + 1).await?;
    let new = copy.app.runtime.store().head().await? - known;
    let after = sent(&origin).await?;
    assert_eq!(after.len(), 1);
    assert_eq!(after[&channel] - before[&channel], new, "sent twice");
    copy.stop().await?;
    origin.stop().await
}

/// Until this port has a server, nobody answers there.
async fn free_port() -> Result<u16> {
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    Ok(socket.local_addr()?.port())
}

#[tokio::test]
async fn a_server_starts_without_the_server_of_a_declared_drive() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let port = free_port().await?;
    let mut config = Config::default();
    config.server.port = 0;
    config.node.data_dir = dir.path().join("copy");
    let mut drive = DriveDeclaration::new("copy");
    drive.remote = Some(RemoteDrive {
        url: format!("http://127.0.0.1:{port}/d/projects"),
        allow_insecure_http: false,
    });
    config.node.drives.push(drive);
    let copy = Switchboard::start(config).await?;
    let health = reqwest::get(format!("{}/health", copy.url())).await?;
    assert!(health.status().is_success());
    assert!(copy.app.runtime.known_peers().await?.is_empty());

    let mut config = Config::default();
    config.server.port = port;
    config.node.data_dir = dir.path().join("origin");
    let mut drive = DriveDeclaration::new("projects");
    drive.document_type = Some(system_models::DRIVE.into());
    config.node.drives.push(drive);
    let origin = Switchboard::start(config).await?;
    add_file(&origin, 0).await?;
    let id = origin.app.runtime.drives.ids["projects"].clone();
    has_files(&copy, &id, 1).await?;
    copy.stop().await?;
    origin.stop().await
}

/// The time of the last exchange of a server with its only peer.
async fn exchanged(server: &Switchboard) -> Result<Option<i64>> {
    let states = server.app.services.api.host.sync.states().await?;
    let own = states.into_iter().find(|state| state.role == Role::Request);
    Ok(own.context("no channel")?.last_exchange_at)
}

/// Stop a server that has everything from its only peer. At its next start,
/// nothing changed for an hour.
pub async fn stop_for_an_hour(server: Switchboard, config: &Config) -> Result<()> {
    // The documents can be here before their exchange ends, and only its end
    // stores the time of the change.
    let ended = async {
        for _ in 0..3 {
            let last = exchanged(&server).await?;
            while exchanged(&server).await? == last {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        anyhow::Ok(())
    };
    let time = Duration::from_secs(30);
    tokio::time::timeout(time, ended).await??;
    server.stop().await?;

    let store = config.node.database().await?;
    let row = store.scan("sync.channel", "", None, 1).await?.remove(0);
    let mut channel = row.value;
    let changed = channel["changedAt"].as_i64().context("no time")?;
    channel["changedAt"] = json!(changed - 3_600_000);
    channel["lastExchangeAt"] = json!(null);
    let mut batch = Commit::default();
    batch.put("sync.channel", &row.key, channel);
    store.commit(batch).await?;
    Ok(store.close().await?)
}

#[tokio::test]
async fn an_edit_ends_the_pause_of_a_quiet_peer() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let origin = origin(dir.path()).await?;
    let drive = origin.app.runtime.drives.ids["projects"].clone();
    let mut config = Config::default();
    config.server.port = 0;
    config.node.data_dir = dir.path().join("copy");
    let url = format!("{}/graphql/r", origin.url());
    let mut peer = Peer::new("origin", &url, &drive);
    (peer.interval_ms, peer.idle_ms) = (50, Some(3_600_000));
    config.peers.push(peer);
    let copy = Switchboard::start(config.clone()).await?;
    has_files(&copy, &drive, FILES).await?;
    stop_for_an_hour(copy, &config).await?;
    let copy = Switchboard::start(config).await?;
    // Without a pause, an exchange would end each 50 ms.
    let quiet = Duration::from_millis(500);
    let rest = async {
        loop {
            let last = exchanged(&copy).await?;
            tokio::time::sleep(quiet).await;
            if last.is_some() && exchanged(&copy).await? == last {
                return anyhow::Ok(last);
            }
        }
    };
    let last = tokio::time::timeout(Duration::from_secs(30), rest).await??;
    let client = &copy.app.runtime.client;
    client.create_named(system_models::DRIVE, "Another").await?;
    tokio::time::sleep(quiet).await;
    assert_eq!(exchanged(&copy).await?, last);

    let files = client.drive(&DocumentKey::main(&drive));
    files
        .create(system_models::DRIVE, "From here", None)
        .await?;
    has_files(&origin, &drive, FILES + 1).await?;
    copy.stop().await?;
    origin.stop().await
}

/// Each question takes the time to the database and back. So the server asks
/// once for everything that it knows from the start, and does not read the new
/// document again.
#[tokio::test]
async fn a_new_document_in_a_drive_asks_the_store_few_times() -> Result<()> {
    let mut config = Config::default();
    config.server.port = 0;
    config.node.memory = true;
    config.node.examples = true;
    config.node.system_models = true;
    config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    config.authorization.protected_by_default = true;
    // SQLite reads a record later, as a database on another computer does.
    let store = Outage::over(SqliteStore::memory().await?);
    let mut builder = Builder::new(config);
    builder.runtime = builder.runtime.store(store.clone());
    let server = builder.start().await?;
    let key = AppKey::generate();
    let account = Claims {
        address: "0x00000000000000000000000000000000000000a1".into(),
        chain_id: 1,
        network_id: "eip155".into(),
        app_key: key.did().into(),
        expires_at: None,
    };
    server.app.api.host.credentials.grant(&account, None)?;
    let token = key.bearer(&account.address, "eip155", 1, now(), 3600, None)?;
    let client = reqwest::Client::new();
    let create = async |model: &str, parent: Option<&str>| {
        let query = "mutation($type:String!,$parent:String){
            new:createEmptyDocument(documentType:$type,parentIdentifier:$parent){id}}";
        let query = json!({"query":query,"variables":{"type":model,"parent":parent}});
        let request = client.post(format!("{}/graphql/r", server.url()));
        let answer = request
            .header("authorization", &token)
            .json(&query)
            .send()
            .await?;
        let answer: serde_json::Value = answer.json().await?;
        let id = answer["data"]["new"]["id"].as_str();
        id.map(str::to_owned).with_context(|| answer.to_string())
    };
    let drive = create(system_models::DRIVE, None).await?;
    let mut fewest = usize::MAX;
    for _ in 0..5 {
        let before = store.asked.load(SeqCst);
        create(ph_examples::SPRINT, Some(&drive)).await?;
        // The server can have other work at the same time.
        fewest = fewest.min(store.asked.load(SeqCst) - before);
    }
    // The records, the log of the new ID, the document, the log of the drive,
    // and the link with the owner.
    assert!(fewest <= 5, "{fewest} questions and commits");
    server.stop().await
}
