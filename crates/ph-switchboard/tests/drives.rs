use anyhow::{Context, Result};
use ph_runtime::{DriveDeclaration, RemoteDrive};
use ph_sdk::{Action, DocumentKey, system_models};
use ph_store::Commit;
use ph_switchboard::{Config, Switchboard};
use ph_sync::Role;
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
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

#[tokio::test]
async fn a_server_that_lost_its_data_gets_the_drive_again() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let origin = origin(dir.path()).await?;
    let drive = origin.app.runtime.drives.ids["projects"].clone();
    // The same configuration with an empty folder. On Windows, the first folder
    // cannot be deleted at once.
    for data in ["copy", "empty"] {
        let config = follower(&origin, dir.path().join(data));
        let copy = Switchboard::start(config).await?;
        has_files(&copy, &drive, FILES).await?;
        copy.stop().await?;
    }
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
