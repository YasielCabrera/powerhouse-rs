use anyhow::Result;
use ph_attachments::{Options, Service, Upload, hash, reference};
use ph_switchboard::{
    Config, Switchboard,
    runtime::{Config as Local, Peer, Runtime},
    sdk::{Action, Subject, system_models},
};
use ph_sync::SyncManager;
use serde_json::json;
use std::time::Duration;
const DEADLINE: Duration = Duration::from_secs(10);

async fn put(
    service: &Service,
    subject: &Subject,
    name: &str,
    data: &'static [u8],
) -> Result<Upload> {
    let id = service
        .reserve(subject, Options::new(name, "text/plain"))
        .await?
        .reservation_id;
    service.put(subject, &id, data.into()).await
}
fn add(name: &str, item: &str) -> Action {
    Action::new("ADD_FILE", json!({"name":name,"attachment":item}))
}

#[tokio::test]
async fn offline_upload_authenticated_download_restart_and_no_cache_oracle() -> Result<()> {
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.memory = true;
    cfg.server.port = 0;
    cfg.server.prefix = "/collection".into();
    let sb = Switchboard::start(cfg).await?;
    let host = &sb.app.runtime;
    let hub = sb.app.attachments.as_ref().unwrap();
    let root = host
        .client
        .create_named(system_models::DRIVE, "Launch")
        .await?;
    let file = host
        .client
        .drive(&root.key())
        .create(ph_examples::files::ID, "Meeting", None)
        .await?;
    let mut peer = Peer::new(
        "office",
        &format!("{}/graphql/r", sb.url()),
        &root.header.id,
    );
    peer.authenticated = true;
    let dir = tempfile::tempdir()?;
    let (saved, private) = {
        let desktop = Runtime::open(Local::at(dir.path())).await?;
        host.credentials.grant(&desktop.account, None)?;
        let local = desktop.attachment_cache()?;
        let manager = SyncManager::new(desktop.reactor().clone());
        let session = peer.session(&desktop, &manager, Some(&local))?;
        session.sync(DEADLINE).await?;
        desktop.client.read().require(&file.key()).await?;
        let upload = put(
            &local,
            &desktop.reactor().subject(),
            "Résumé.txt",
            b"offline note",
        )
        .await?;
        desktop
            .client
            .apply(&file.key(), add("Notes", &upload.reference))
            .await?;
        let private = put(
            &local,
            &desktop.reactor().subject(),
            "private.txt",
            b"private note",
        )
        .await?;
        drop(session);
        desktop.close().await?;
        (upload, private)
    };
    assert!(hub.stat(&saved.hash).await.is_err());
    let desktop = Runtime::open(Local::at(dir.path())).await?;
    let local = desktop.attachment_cache()?;
    let manager = SyncManager::new(desktop.reactor().clone());
    let session = peer.session(&desktop, &manager, Some(&local))?;
    let result = session.sync(DEADLINE).await?;
    assert_eq!(result.attachments.uploaded, 1, "{result:?}");
    assert_eq!(
        hub.get(&saved.hash).await?.1.bytes().await?.as_ref(),
        b"offline note"
    );
    assert_eq!(session.sync(DEADLINE).await?.attachments.uploaded, 0);

    // Naming an existing hash from another machine cannot ask this machine
    // to upload bytes which no local signed edit chose to share.
    host.client
        .apply(&file.key(), add("Other", &private.reference))
        .await?;
    session.sync(DEADLINE).await?;
    assert!(hub.stat(&private.hash).await.is_err());
    let server_copy = put(
        hub,
        &host.reactor().subject(),
        "report.txt",
        b"quarterly results",
    )
    .await?;
    host.client
        .apply(&file.key(), add("Report", &server_copy.reference))
        .await?;
    let received = session.sync(DEADLINE).await?;
    assert_eq!(received.attachments.downloaded, 1);
    assert_eq!(
        local
            .get(&server_copy.hash)
            .await?
            .1
            .bytes()
            .await?
            .as_ref(),
        b"quarterly results"
    );
    local.evict(&server_copy.hash).await?;
    let recovered = session.sync(DEADLINE).await?;
    assert_eq!(recovered.applied, 0);
    assert_eq!(recovered.attachments.downloaded, 1);
    host.client.undo(&file.key(), "global").await?;
    local.evict(&server_copy.hash).await?;
    assert_eq!(session.sync(DEADLINE).await?.attachments.downloaded, 0);
    assert!(local.get(&server_copy.hash).await.is_err());
    desktop.close().await?;
    sb.stop().await
}

#[tokio::test]
async fn pending_transfer_resumes_after_process_restart_without_new_edits() -> Result<()> {
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.memory = true;
    cfg.server.port = 0;
    let sb = Switchboard::start(cfg).await?;
    let host = &sb.app.runtime;
    let hub = sb.app.attachments.as_ref().unwrap();
    let root = host
        .client
        .create_named(system_models::DRIVE, "Pending drive")
        .await?;
    let file = host
        .client
        .drive(&root.key())
        .create(ph_examples::files::ID, "Notes", None)
        .await?;
    let peer = Peer::new(
        "pending",
        &format!("{}/graphql/r", sb.url()),
        &root.header.id,
    );
    let dir = tempfile::tempdir()?;
    let digest = hash(b"pending");
    let id = hub
        .reserve(
            &host.reactor().subject(),
            Options::new("draft.txt", "text/plain").hash_first(&digest, 7),
        )
        .await?
        .reservation_id;
    host.client
        .apply(&file.key(), add("Draft", &reference(&digest)?))
        .await?;
    let cycle = || async {
        let workspace = Runtime::open(Local::at(dir.path())).await?;
        let local = workspace.attachment_cache()?;
        let session = peer.session(
            &workspace,
            &SyncManager::new(workspace.reactor().clone()),
            Some(&local),
        )?;
        let report = session.sync(DEADLINE).await?;
        if report.attachments.downloaded > 0 {
            assert_eq!(
                local.get(&digest).await?.1.bytes().await?.as_ref(),
                b"pending"
            )
        }
        workspace.close().await?;
        Ok::<_, anyhow::Error>(report)
    };
    assert_eq!(cycle().await?.attachments.pending, 1);
    hub.put(&host.reactor().subject(), &id, b"pending".as_slice().into())
        .await?;
    let early = cycle().await?;
    assert_eq!(early.attachments.pending, 1);
    tokio::time::sleep(Duration::from_millis(5100)).await;
    let report = cycle().await?;
    assert_eq!(report.applied, 0);
    assert_eq!(report.attachments.downloaded, 1);
    sb.stop().await
}
