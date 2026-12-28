use anyhow::Result;
use futures::{StreamExt, stream};
use ph_attachments::{Options, Service, TransferMode, Upload, hash, reference};
use ph_identity::{AppKey, Claims};
use ph_switchboard::{
    Config, Switchboard,
    runtime::{Config as Local, Peer, Runtime},
    sdk::{Action, Subject, system_models},
};
use ph_sync::{Role, SyncManager};
use serde_json::json;
use std::{
    net::SocketAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::watch,
};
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

/// The peer knows more than an older copy of the store.
#[tokio::test]
async fn a_session_of_an_older_backup_gets_and_sends_every_edit() -> Result<()> {
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.memory = true;
    cfg.server.port = 0;
    let sb = Switchboard::start(cfg).await?;
    let host = &sb.app.runtime;
    let root = host.client.create_named(system_models::DRIVE, "Team");
    let root = root.await?;
    let sprint = host.client.drive(&root.key());
    let sprint = sprint
        .create(ph_examples::SPRINT, "Plan", None)
        .await?
        .key();
    let url = format!("{}/graphql/r", sb.url());
    let mut peer = Peer::new("office", &url, &root.header.id);
    peer.authenticated = true;
    let task = |id: &str| Action::new("ADD_TASK", json!({"id":id,"title":id}));
    let dir = tempfile::tempdir()?;
    let (used, backup) = (dir.path().join("used"), dir.path().join("backup"));

    for edit in ["before the backup", "after the backup"] {
        let desktop = Runtime::open(Local::at(&used)).await?;
        host.credentials.grant(&desktop.account, None)?;
        let manager = SyncManager::new(desktop.reactor().clone());
        let session = peer.session(&desktop, &manager, None)?;
        session.sync(DEADLINE).await?;
        desktop.client.apply(&sprint, task(edit)).await?;
        session.sync(DEADLINE).await?;
        // A normal start keeps the channel, and with it all positions.
        let channel = manager.load(Role::Request, "office").await?.info();
        assert_eq!(channel.replacement_id, None);
        desktop.close().await?;
        if edit == "before the backup" {
            std::fs::create_dir(&backup)?;
            for file in std::fs::read_dir(&used)? {
                let file = file?;
                if file.file_type()?.is_file() {
                    std::fs::copy(file.path(), backup.join(file.file_name()))?;
                }
            }
        }
    }

    let desktop = Runtime::open(Local::at(&backup)).await?;
    let manager = SyncManager::new(desktop.reactor().clone());
    let edit = task("after the restore");
    desktop.client.apply(&sprint, edit).await?;
    let session = peer.session(&desktop, &manager, None)?;
    session.sync(DEADLINE).await?;
    for client in [&host.client, &desktop.client] {
        let doc = client.read().require(&sprint).await?;
        let tasks = doc.state["global"]["tasks"].as_array().unwrap();
        let mut ids: Vec<_> = tasks.iter().filter_map(|t| t["id"].as_str()).collect();
        ids.sort_unstable();
        let all = ["after the backup", "after the restore", "before the backup"];
        assert_eq!(ids, all);
    }
    let again = session.sync(DEADLINE).await?;
    assert_eq!((again.received, again.pushed), (0, 0));
    desktop.close().await?;
    sb.stop().await?;
    Ok(())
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
    // As in TypeScript, the stored operation gives the right, also after an undo.
    assert_eq!(session.sync(DEADLINE).await?.attachments.downloaded, 1);
    local.get(&server_copy.hash).await?;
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

/// One exchange transfers only 32 files.
#[tokio::test]
async fn a_quiet_peer_gets_many_files_without_a_pause() -> Result<()> {
    const FILES: usize = 40;
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.memory = true;
    cfg.server.port = 0;
    let hub = Switchboard::start(cfg).await?;
    let (client, subject) = (&hub.app.runtime.client, hub.app.runtime.reactor().subject());
    let root = client.create_named(system_models::DRIVE, "Papers").await?;
    let drive = client.drive(&root.key());
    let file = drive.create(ph_examples::files::ID, "Papers", None).await?;
    let service = hub.app.attachments.as_ref().unwrap();
    let mut hashes = vec![];
    for n in 0..FILES {
        let text = Box::leak(format!("Paper {n}").into_boxed_str());
        let paper = put(service, &subject, "paper.txt", text.as_bytes()).await?;
        let action = add(text, &paper.reference);
        client.apply(&file.key(), action).await?;
        hashes.push(paper.hash);
    }

    let dir = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.data_dir = dir.path().into();
    config.node.examples = true;
    config.server.port = 0;
    let url = format!("{}/graphql/r", hub.url());
    let mut peer = Peer::new("papers", &url, &root.header.id);
    (peer.interval_ms, peer.idle_ms) = (50, Some(3_600_000));
    peer.attachments = TransferMode::Off;
    config.peers.push(peer);
    let copy = Switchboard::start(config.clone()).await?;
    let expected = client.read().require(&file.key()).await?.state;
    tokio::time::timeout(DEADLINE * 3, async {
        let reader = copy.app.runtime.client.read();
        while !(reader.get(&file.key()).await?).is_some_and(|found| found.state == expected) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    crate::drives::stop_for_an_hour(copy, &config).await?;
    config.peers[0].attachments = TransferMode::Auto;
    let copy = Switchboard::start(config).await?;
    let local = copy.app.attachments.as_ref().unwrap();
    tokio::time::timeout(DEADLINE * 3, async {
        for hash in &hashes {
            while local.get(hash).await.is_err() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await?;
    copy.stop().await?;
    hub.stop().await
}

/// Passes connections on. The answers of each one have at most the bytes that
/// the gate allows until now.
async fn gate(target: SocketAddr, free: u64) -> Result<(SocketAddr, watch::Sender<u64>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (open, gate) = watch::channel(free);
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let mut gate = gate.clone();
            tokio::spawn(async move {
                let server = TcpStream::connect(target).await?;
                let (mut requests, mut client) = client.into_split();
                let (mut answers, mut server) = server.into_split();
                let ask = tokio::io::copy(&mut requests, &mut server);
                let answer = async {
                    let mut sent = 0;
                    while let Ok(allowed) = gate.wait_for(|n| *n > sent).await.map(|n| *n) {
                        let mut part = (&mut answers).take(allowed - sent);
                        match tokio::io::copy(&mut part, &mut client).await? {
                            0 => break,
                            n => sent += n,
                        }
                    }
                    std::io::Result::Ok(sent)
                };
                tokio::select! { done = ask => done, done = answer => done }
            });
        }
    });
    Ok((address, open))
}

#[tokio::test]
async fn a_long_transfer_does_not_end_or_delay_the_exchange_of_operations() -> Result<()> {
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.memory = true;
    cfg.server.port = 0;
    let sb = Switchboard::start(cfg).await?;
    let host = &sb.app.runtime;
    let hub = sb.app.attachments.as_ref().unwrap();
    let client = &host.client;
    let root = client.create_named(system_models::DRIVE, "Films").await?;
    let drive = client.drive(&root.key());
    let file = drive.create(ph_examples::files::ID, "Film", None).await?;
    let film = Box::leak(vec![7; 4 * 1024 * 1024].into_boxed_slice());
    let film = put(hub, &host.reactor().subject(), "film.txt", film).await?;
    client
        .apply(&file.key(), add("Film", &film.reference))
        .await?;

    let (address, open) = gate(sb.url().trim_start_matches("http://").parse()?, 1 << 20).await?;
    let url = format!("http://{address}/graphql/r");
    let peer = Peer::new("films", &url, &root.header.id);
    let dir = tempfile::tempdir()?;
    let desktop = Runtime::open(Local::at(dir.path())).await?;
    let local = desktop.attachment_cache()?;
    let manager = SyncManager::new(desktop.reactor().clone());
    let session = peer.session(&desktop, &manager, Some(&local))?;
    let first = session.sync(Duration::from_secs(5)).await?;
    assert_eq!((first.attachments.pending, first.applied > 0), (1, true));
    let note = drive.create(ph_examples::files::ID, "Note", None).await?;
    let second = session.sync(DEADLINE).await?;
    assert_eq!(second.attachments.pending, 1);
    desktop.client.read().require(&note.key()).await?;

    open.send(u64::MAX)?;
    tokio::time::timeout(DEADLINE, async {
        while session.sync(DEADLINE).await?.attachments.downloaded == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    assert_eq!(local.get(&film.hash).await?.0.size_bytes, 4 * 1024 * 1024);
    desktop.close().await?;

    // A command has only one exchange. Its file moves for longer than the limit.
    let dir = tempfile::tempdir()?;
    let command = Runtime::open(Local::at(dir.path())).await?;
    let local = command.attachment_cache()?;
    let manager = SyncManager::new(command.reactor().clone());
    let peer = Peer::new("command", &url, &root.header.id);
    let session = peer.session(&command, &manager, Some(&local))?;
    open.send(1 << 20)?;
    let limit = Duration::from_secs(5);
    let drip = async {
        let started = tokio::time::Instant::now();
        while started.elapsed() < limit + Duration::from_secs(1) {
            tokio::time::sleep(Duration::from_millis(50)).await;
            open.send_modify(|allowed| *allowed += 1024);
        }
        open.send_replace(u64::MAX);
        std::future::pending::<()>().await
    };
    let report = tokio::select! {
        report = session.sync(limit) => report?,
        () = drip => unreachable!(),
    };
    assert_eq!(report.attachments.downloaded, 1);
    assert_eq!(local.get(&film.hash).await?.0.size_bytes, 4 * 1024 * 1024);
    command.close().await?;
    sb.stop().await
}

#[tokio::test]
async fn an_upload_ends_when_it_stalls_and_not_when_it_is_slow() -> Result<()> {
    let mut cfg = Config::default();
    cfg.node.memory = true;
    cfg.server.port = 0;
    cfg.server.request_seconds = 3;
    let sb = Switchboard::start(cfg).await?;
    let key = AppKey::generate();
    let claims = Claims {
        address: "0x0000000000000000000000000000000000000001".into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    sb.app.runtime.credentials.grant(&claims, None)?;
    let hub = sb.app.attachments.as_ref().unwrap();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let token = key.bearer(&claims.address, "eip155", 1, now, 60, None)?;
    let upload = async |blocks: usize, stalls: bool| {
        let options = Options::new("slow.txt", "text/plain");
        let id = hub.reserve(&claims.subject(), options).await?;
        let url = format!(
            "{}/attachments/reservations/{}",
            sb.url(),
            id.reservation_id
        );
        let body = stream::iter(0..blocks).then(|_| async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            std::io::Result::Ok("block")
        });
        let rest = match stalls {
            true => stream::pending().right_stream(),
            false => stream::empty().left_stream(),
        };
        let request = reqwest::Client::new()
            .put(url)
            .header("authorization", &token)
            .body(reqwest::Body::wrap_stream(body.chain(rest)));
        Ok::<_, anyhow::Error>(request.send().await?)
    };
    let (slow, stuck) = tokio::try_join!(upload(8, false), upload(1, true))?;
    assert_eq!(slow.status(), 200);
    let slow: serde_json::Value = slow.json().await?;
    assert_eq!(slow["header"]["sizeBytes"], 40);
    assert_eq!(stuck.status(), 504);
    sb.stop().await
}
