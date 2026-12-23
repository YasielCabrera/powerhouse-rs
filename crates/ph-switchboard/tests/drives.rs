use anyhow::Result;
use ph_runtime::{DriveDeclaration, RemoteDrive};
use ph_sdk::{Action, DocumentKey};
use ph_switchboard::{Config, Switchboard};
use serde_json::json;
use std::time::Duration;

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
