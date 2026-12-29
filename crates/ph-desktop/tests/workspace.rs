use anyhow::Result;
use ph_desktop::{
    ModelInfo,
    theme::Look,
    workspace::{Command, Workspace, archive_name, is_archive},
};
use ph_runtime::{Config, Runtime};
use ph_sdk::Action;
use serde_json::json;
#[tokio::test]
async fn document_and_desktop_selection_survive_a_cold_restart() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let config = Config::at(tmp.path());
    let mut ws = Workspace::open(Runtime::open(config.clone()).await?).await?;
    ws.demo().await?;
    let state = ws.snapshot().await?;
    let key = state.selected.as_ref().unwrap().key();
    assert_eq!(state.visible.len(), 3);
    ws.apply(Command::Execute(
        key.clone(),
        vec![Action::new("SET_GOAL", json!({"goal":"offline"}))],
    ))
    .await?;
    ws.apply(Command::Undo(key.clone(), "global".into()))
        .await?;
    assert!(ws.snapshot().await?.redo);
    ws.apply(Command::Redo(key.clone(), "global".into()))
        .await?;
    ws.apply(Command::Offline(true)).await?;
    assert_eq!(ws.prefs.look, Look::System);
    ws.apply(Command::Look(Look::Dark)).await?;
    ws.close().await?;
    let mut ws = Workspace::open(Runtime::open(config).await?).await?;
    let snapshot = ws.snapshot().await?;
    let doc = snapshot.selected.unwrap();
    assert_eq!(doc.key(), key);
    assert_eq!(doc.state["global"]["goal"], "offline");
    assert!(snapshot.prefs.offline);
    assert_eq!(snapshot.prefs.look, Look::Dark);
    let id = &snapshot.folders[0].id;
    ws.apply(Command::Move {
        id: key.document_id.clone(),
        folder: Some(id.clone()),
    })
    .await?;
    assert_eq!(ws.snapshot().await?.visible.len(), 2);
    let files = snapshot
        .visible
        .iter()
        .find(|d| d.model == "lab/files")
        .unwrap()
        .key
        .clone();
    let file = tmp.path().join("input.txt");
    std::fs::write(&file, "Powerhouse")?;
    ws.apply(Command::Attach(files.clone(), file)).await?;
    ws.apply(Command::Select(files.clone())).await?;
    let reference =
        ws.snapshot().await?.selected.unwrap().state["global"]["entries"][0]["attachment"]
            .as_str()
            .unwrap()
            .to_owned();
    let out = tmp.path().join("out.txt");
    ws.apply(Command::SaveAttachment(files, reference, out.clone()))
        .await?;
    assert_eq!(std::fs::read_to_string(out)?, "Powerhouse");
    ws.close().await
}

#[tokio::test]
async fn shared_drive_survives_offline_edit_restart_and_slug_reassignment() -> Result<()> {
    use ph_api::{Api, Host, serve};
    use ph_runtime::Peer;
    use ph_sdk::{Client, Reactor};
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let client = Client::new(reactor.clone());
    let drive = client.create_named(ph_examples::DRIVE, "Live").await?;
    client.slug(&drive.key(), "release").await?;
    let sprint = client
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "Roadmap", None)
        .await?;
    let server = serve(Api::new(Host::open(reactor))?, "127.0.0.1:0".parse()?).await?;
    let dir = tempfile::tempdir()?;
    let config = Config::at(dir.path());
    let mut ws = Workspace::open(Runtime::open(config.clone()).await?).await?;
    ws.apply(Command::Connect(Peer::new(
        "team",
        &format!("http://{}/d/release", server.address),
        "",
    )))
    .await?;
    ws.exchange().await?;
    ws.apply(Command::Select(sprint.key())).await?;
    ws.apply(Command::Offline(true)).await?;
    ws.apply(Command::Execute(
        sprint.key(),
        vec![Action::new("SET_GOAL", json!({"goal":"Ready"}))],
    ))
    .await?;
    assert!(ws.exchange().await.is_err());
    ws.close().await?;
    client.slug(&drive.key(), "december").await?;
    let other = client
        .create_named(ph_examples::DRIVE, "Different drive")
        .await?;
    client.slug(&other.key(), "release").await?;
    let mut ws = Workspace::open(Runtime::open(config).await?).await?;
    let snapshot = ws.snapshot().await?;
    assert!(snapshot.prefs.offline);
    assert_eq!(snapshot.prefs.peers[0].drive, drive.header.id);
    assert_eq!(snapshot.selected.unwrap().state["global"]["goal"], "Ready");
    ws.apply(Command::Offline(false)).await?;
    ws.exchange().await?;
    assert_eq!(
        client.read().require(&sprint.key()).await?.state["global"]["goal"],
        "Ready"
    );
    assert_eq!(
        ws.runtime
            .client
            .read()
            .require(&drive.key())
            .await?
            .header
            .slug,
        "december"
    );
    assert!(ws.runtime.client.read().get(&other.key()).await?.is_none());
    ws.close().await?;
    server.stop().await
}

/// How many files below this folder have exactly this content.
fn copies(folder: &std::path::Path, content: &str) -> Result<usize> {
    let mut found = 0;
    for entry in std::fs::read_dir(folder)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            found += copies(&entry.path(), content)?;
        } else if entry.metadata()?.len() == content.len() as u64 {
            found += usize::from(std::fs::read(entry.path())? == content.as_bytes());
        }
    }
    Ok(found)
}

#[tokio::test]
async fn an_erasure_at_the_server_closes_the_document_and_removes_its_file() -> Result<()> {
    use ph_api::{Api, Host, serve};
    use ph_runtime::{Peer, TransferMode};
    use ph_sdk::{Client, Propagation, Reactor};
    let mut registry = ph_examples::registry()?;
    registry.register(ph_examples::files::model()?)?;
    let reactor = Reactor::memory(registry)?;
    let client = Client::new(reactor.clone());
    let drive = client.create_named(ph_examples::DRIVE, "Team").await?;
    let space = client.drive(&drive.key());
    let gone = space
        .create(ph_examples::files::ID, "Gone", None)
        .await?
        .key();
    let kept = space
        .create(ph_examples::files::ID, "Kept", None)
        .await?
        .key();
    let server = serve(Api::new(Host::open(reactor))?, "127.0.0.1:0".parse()?).await?;
    let (data, own) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let config = Config::at(data.path());
    let mut ws = Workspace::open(Runtime::open(config.clone()).await?).await?;
    let url = format!("http://{}/d/{}", server.address, drive.header.id);
    let mut peer = Peer::new("team", &url, "");
    peer.attachments = TransferMode::Off;
    ws.apply(Command::Connect(peer)).await?;
    ws.exchange().await?;
    for (document, name, content) in [
        (&gone, "one.txt", "only here"),
        (&gone, "two.txt", "in two documents"),
        (&kept, "two.txt", "in two documents"),
    ] {
        let file = own.path().join(name);
        std::fs::write(&file, content)?;
        ws.apply(Command::Attach(document.clone(), file)).await?;
    }
    ws.apply(Command::Select(gone.clone())).await?;
    assert!(ws.snapshot().await?.selected.is_some());
    assert_eq!(copies(data.path(), "only here")?, 1);

    ws.apply(Command::Offline(true)).await?;
    client.delete(&gone, Propagation::Orphan).await?;
    client.reactor().purge(&gone.document_id).await?;
    ws.close().await?;
    let mut ws = Workspace::open(Runtime::open(config).await?).await?;
    ws.apply(Command::Offline(false)).await?;
    ws.exchange().await?;
    assert!(ws.runtime.store().is_purged(&gone.document_id).await?);
    let snapshot = ws.snapshot().await?;
    assert!(snapshot.selected.is_none() && snapshot.prefs.selected.is_none());
    assert!(ws.runtime.client.read().get(&gone).await?.is_none());
    assert!(ws.runtime.client.read().get(&kept).await?.is_some());
    assert_eq!(copies(data.path(), "only here")?, 0);
    assert_eq!(copies(data.path(), "in two documents")?, 1);
    ws.close().await?;
    server.stop().await
}

#[tokio::test]
async fn failed_unlock_retains_the_session_and_successful_changes_pause_sync() -> Result<()> {
    use ph_desktop::account::{Change, Password};
    let tmp = tempfile::tempdir()?;
    let config = Config::at(tmp.path());
    let mut ws = Workspace::open(Runtime::open(config.clone()).await?).await?;
    ws.demo().await?;
    let before = ws.snapshot().await?;
    let unlock = |create, password: &str| {
        Command::Account(Change::Unlock {
            path: None,
            create,
            password: Password::new(password.to_owned()),
        })
    };
    let make = unlock(true, "new private password");
    assert!(!format!("{make:?}").contains("private password"));
    ws.apply(make).await?;
    let active = ws.snapshot().await?;
    assert!(active.prefs.offline);
    assert!(active.selected.is_none());
    assert!(active.account.expires_at.is_some());
    assert_eq!(active.account.did, before.account.did);
    assert_ne!(active.account.address, before.account.address);
    ws.apply(Command::Offline(false)).await?;
    assert!(ws.apply(unlock(false, "incorrect")).await.is_err());
    let kept = ws.snapshot().await?;
    assert_eq!(kept.account.address, active.account.address);
    assert!(!kept.prefs.offline);
    ws.apply(Command::Account(Change::Logout)).await?;
    ws.close().await?;
    let mut ws = Workspace::open(Runtime::open(config).await?).await?;
    assert!(ws.snapshot().await?.prefs.offline);
    assert_eq!(ws.snapshot().await?.account.address, before.account.address);
    ws.apply(unlock(false, "new private password")).await?;
    assert_eq!(ws.snapshot().await?.account.address, active.account.address);
    ws.close().await
}

#[tokio::test]
async fn sharing_acts_on_the_visible_document_or_drive_and_persists() -> Result<()> {
    use ph_desktop::sharing::Change;
    use ph_sdk::{GLOBAL, Grant, Principal, Subject, system_models};
    let temp = tempfile::tempdir()?;
    let cfg = Config::at(temp.path());
    let mut ws = Workspace::open(Runtime::open(cfg.clone()).await?).await?;
    ws.apply(Command::New {
        model: system_models::DRIVE.into(),
        name: "Team".into(),
    })
    .await?;
    let state = ws.snapshot().await?.sharing.unwrap();
    assert!(state.can_protect);
    let drive = state.key;
    ws.apply(Command::Share(drive.clone(), Change::Protect))
        .await?;
    ws.apply(Command::NewProtected {
        model: ph_examples::SPRINT.into(),
        name: "Board".into(),
    })
    .await?;
    let state = ws.snapshot().await?.sharing.unwrap();
    assert!(state.can_share && state.protected());
    let key = state.key;
    assert_ne!(key, drive);
    ws.apply(Command::Share(
        key.clone(),
        Change::Grant(Grant::read("view", Principal::Anyone, GLOBAL)),
    ))
    .await?;
    ws.close().await?;
    let mut ws = Workspace::open(Runtime::open(cfg).await?).await?;
    let viewer = ws.runtime.client.as_subject(Subject::default());
    assert!(viewer.get(&drive).await?.is_none());
    assert!(viewer.get(&key).await?.is_some());
    assert_eq!(
        ws.snapshot().await?.sharing.unwrap().policy["grants"][1]["id"],
        "view"
    );
    ws.apply(Command::Share(key.clone(), Change::Revoke("view".into())))
        .await?;
    assert!(viewer.get(&key).await?.is_none());
    ws.close().await
}

#[tokio::test]
async fn an_export_uses_the_name_of_connect_and_replaces_a_file() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
    ws.apply(Command::New {
        model: "lab/sprint".into(),
        name: "Release 1/2".into(),
    })
    .await?;
    let doc = ws.snapshot().await?.selected.unwrap();
    let model = |extension: &str| ModelInfo {
        id: "lab/sprint".into(),
        name: "Sprint".into(),
        version: 1,
        extension: extension.into(),
        specification: json!({}),
    };
    let name = archive_name(&doc, Some(&model(".sprint")));
    assert_eq!(name, "Release 1_2.sprint.phd");
    assert_eq!(archive_name(&doc, Some(&model(""))), "Release 1_2.phd");
    assert_eq!(archive_name(&doc, None), "Release 1_2.phd");
    let mut other = doc.clone();
    other.header.name.clear();
    other.header.document_type = "powerhouse/document-model".into();
    other.state = json!({"global":{"extension":"phdm"}});
    assert_eq!(archive_name(&other, None), "Untitled.phdm.phd");

    let path = dir.path().join(name);
    std::fs::write(&path, vec![b'x'; 1 << 20])?;
    ws.apply(Command::Export(doc.key(), path.clone())).await?;
    let first = std::fs::read(&path)?;
    assert!(first.len() < 1 << 20);
    ws.apply(Command::Execute(
        doc.key(),
        vec![Action::new("SET_GOAL", json!({"goal":"Second export"}))],
    ))
    .await?;
    ws.apply(Command::Export(doc.key(), path.clone())).await?;
    assert_ne!(std::fs::read(&path)?, first);

    let mut next = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
    next.apply(Command::Import(path.clone())).await?;
    let copy = next.snapshot().await?.selected.unwrap();
    assert_eq!(copy.header.id, doc.header.id);
    assert_eq!(copy.state["global"]["goal"], "Second export");
    let renamed = dir.path().join("Release.txt");
    std::fs::copy(&path, &renamed)?;
    let refused = next.apply(Command::Import(renamed.clone())).await;
    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains("Release.txt"), "{refused}");
    assert!(refused.contains(".phd, .phdm, .zip or .phdoc"), "{refused}");
    std::fs::remove_file(renamed)?;
    next.close().await?;

    // An export that fails leaves the file from before.
    let before = std::fs::read(&path)?;
    let mut missing = doc.key();
    missing.document_id = "missing".into();
    assert!(
        ws.apply(Command::Export(missing, path.clone()))
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&path)?, before);
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 1);
    ws.close().await
}

/// The dialog, a drop without a drive and a file that the system opens send the
/// same command. A drop on a drive has its own list.
#[tokio::test]
async fn one_export_is_imported_under_each_ending() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
    ws.apply(Command::New {
        model: "lab/sprint".into(),
        name: "Release".into(),
    })
    .await?;
    let doc = ws.snapshot().await?.selected.unwrap();
    let export = dir.path().join("Release.phd");
    ws.apply(Command::Export(doc.key(), export.clone())).await?;
    ws.close().await?;
    for ending in ["phd", "phdm", "zip", "phdoc"] {
        let path = dir.path().join(format!("Copy.{ending}"));
        std::fs::copy(&export, &path)?;
        let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
        ws.apply(Command::Import(path)).await?;
        let copy = ws.snapshot().await?.selected.unwrap();
        assert_eq!(copy.header.id, doc.header.id, "{ending}");
        ws.close().await?;
    }
    let folders = dir.path().join("Drive.zip");
    let mut zip = zip::ZipWriter::new(std::fs::File::create(&folders)?);
    zip.start_file(
        "Reports/Release.phd",
        zip::write::SimpleFileOptions::default(),
    )?;
    std::io::copy(&mut std::fs::File::open(&export)?, &mut zip)?;
    zip.finish()?;
    let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
    let refused = ws.apply(Command::Import(folders)).await.unwrap_err();
    assert!(refused.to_string().contains("on an open drive"));
    ws.close().await
}

#[test]
fn only_document_files_are_imported_from_a_drop() {
    for name in ["a.phd", "a.sprint.PHD", "a.phdm", "a.zip", "a.phdoc"] {
        assert!(is_archive(name.as_ref()), "{name}");
    }
    for name in ["phd", "a.pdf", "a.phd.exe", ".phd"] {
        assert!(!is_archive(name.as_ref()), "{name}");
    }
}

/// The toolbar of a package editor renames the document itself. Its drive
/// follows. A rename in the window changes both.
#[tokio::test]
async fn a_document_and_its_drive_keep_the_same_name() -> Result<()> {
    let mut ws = Workspace::open(Runtime::open(Config::in_memory()).await?).await?;
    ws.demo().await?;
    let key = ws.snapshot().await?.selected.as_ref().unwrap().key();
    ws.apply(Command::Rename(key.clone(), "First".into()))
        .await?;
    let name = Action::new("SET_NAME", json!({"name": "Second"}));
    let names = async |ws: &Workspace| -> Result<(String, String)> {
        let drive = ws.prefs.drive.clone().unwrap();
        let client = &ws.runtime.client;
        let listing = client.drive(&drive).listing().await?;
        let node = listing.get(&key.document_id).unwrap();
        Ok((
            client.read().require(&key).await?.header.name,
            node.name.clone(),
        ))
    };
    assert_eq!(names(&ws).await?, ("First".into(), "First".into()));
    ws.runtime
        .client
        .execute(&key, vec![name])
        .await?
        .readable()
        .await?;
    ws.apply(Command::FollowName(key.clone())).await?;
    assert_eq!(names(&ws).await?, ("Second".into(), "Second".into()));
    ws.close().await
}
