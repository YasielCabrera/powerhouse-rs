#![cfg(feature = "embedded")]
use anyhow::{Result, ensure};
use futures::StreamExt;
use ph_desktop::{
    Command, Config, Workspace,
    account::Change,
    runtime::Runtime,
    switchboard::{self, Builder},
};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use serde_json::json;
use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

fn package() -> Result<(tempfile::TempDir, Config)> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let temp = tempfile::tempdir_in(root.join("target"))?;
    let package = temp.path().join("planning");
    fs::create_dir(&package)?;
    let mut manifest = PackageManifest::new("@lab/planning");
    for file in ["extensions.ts", "sprint.ts"] {
        fs::copy(root.join("interop").join(file), package.join(file))?;
        manifest.artifacts.push(Artifact::capture(&package, file)?);
    }
    for (kind, export, options) in [
        ("subgraph", "Planning", json!({})),
        (
            "processor",
            "countActions",
            json!({"name":"counter","scopes":["global"]}),
        ),
    ] {
        manifest.extensions.push(ExtensionEntry {
            kind: kind.into(),
            export: export.into(),
            path: "extensions.ts".into(),
            options,
        });
    }
    let path = package.join("powerhouse.json");
    fs::write(&path, serde_json::to_vec(&manifest)?)?;
    let mut cfg = Config::at(temp.path().join("profile"));
    cfg.packages.push(path);
    Ok((temp, cfg))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_reactor_runs_a_typescript_package_without_a_listener() -> Result<()> {
    let (_files, cfg) = package()?;
    let mut ws = Workspace::open(Runtime::open(cfg.clone()).await?).await?;
    let board = ws
        .runtime
        .client
        .create_named(ph_examples::SPRINT, "Embedded")
        .await?;
    let graph = ws.graphql();
    assert!(graph.routes().await.is_empty());
    // Holding this port would make an accidental server startup fail.
    let port = std::net::TcpListener::bind("127.0.0.1:0")?;
    let taken = port.local_addr()?.port();
    let mounts = Arc::new(AtomicUsize::new(0));
    let counter = mounts.clone();
    ws.embed(move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
        let mut config = switchboard::Config::default();
        config.server.port = taken;
        Ok(Builder::new(config))
    })
    .await?;
    assert!(graph.routes().await.iter().any(|s| s == "planning"));
    let result = graph
        .execute("", "{planningCount planningReadOnly}")
        .await?;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(
        result.data.into_json()?,
        json!({"planningCount":1,"planningReadOnly":true})
    );
    let write = format!(
        r#"mutation{{planningSetGoal(id:"{}",goal:"Shared")}}"#,
        board.header.id
    );
    let result = graph.execute("planning", write).await?;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.data.into_json()?["planningSetGoal"], "Shared");
    let key = board.key();
    assert_eq!(
        ws.runtime.client.read().require(&key).await?.state["global"]["goal"],
        "Shared"
    );
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let cp = ws
                .runtime
                .store()
                .get("processor.checkpoint", "counter")
                .await?
                .value;
            if cp.is_some_and(|v| v["state"]["count"] == 1) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    assert!(
        graph
            .subscribe("planning", "{planningCount}")
            .await
            .is_err()
    );
    let mut events = graph
        .subscribe("planning", "subscription {planningSequence}")
        .await?;
    for n in [10, 20] {
        let event = events.next().await.unwrap();
        assert_eq!(event.data.into_json()?["planningSequence"], n);
    }
    assert!(events.next().await.is_none());
    let old = graph.execute("planning", "{planningCount}");
    let mut held = graph
        .subscribe("planning", "subscription {planningSequence}")
        .await?;
    ws.apply(Command::Account(Change::Logout)).await?;
    assert!(held.next().await.is_none());
    assert!(
        old.await
            .unwrap_err()
            .to_string()
            .contains("DesktopSessionChanged")
    );
    assert_eq!(mounts.load(Ordering::SeqCst), 2);
    assert_eq!(
        graph
            .execute("planning", "{planningCount}")
            .await?
            .data
            .into_json()?["planningCount"],
        1
    );
    ws.close().await?;
    assert!(graph.execute("planning", "{planningCount}").await.is_err());
    let rt = Runtime::open(cfg).await?;
    assert_eq!(
        rt.client.read().require(&key).await?.state["global"]["goal"],
        "Shared"
    );
    rt.close().await
}

#[tokio::test]
async fn embedded_authorization_is_checked_for_every_request_and_event() -> Result<()> {
    let (_files, cfg) = package()?;
    let mut ws = Workspace::open(Runtime::open(cfg).await?).await?;
    ws.embed(|_| {
        let mut config = switchboard::Config::default();
        config.authorization.require_authenticated_caller = true;
        config.authorization.audience = Some("https://desktop.example".into());
        Ok(Builder::new(config))
    })
    .await?;
    let graph = ws.graphql();
    assert!(
        !graph
            .execute("planning", "{planningCount}")
            .await?
            .errors
            .is_empty()
    );
    assert!(
        graph
            .authenticated("planning", "{planningCount}")
            .await
            .is_err()
    );
    let account = &ws.runtime.account;
    ws.runtime.credentials.grant(account, None)?;
    let result = graph.authenticated("planning", "{planningCount}").await?;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(result.data.into_json()?["planningCount"], 0);
    let mut messages = graph
        .subscribe_authenticated("planning", "subscription {planningSequence}")
        .await?;
    assert_eq!(
        messages.next().await.unwrap().data.into_json()?["planningSequence"],
        10
    );
    assert!(ws.runtime.credentials.revoke(account)?);
    assert!(
        messages
            .next()
            .await
            .unwrap()
            .errors
            .iter()
            .any(|e| e.message.contains("UNAUTHENTICATED"))
    );
    assert!(messages.next().await.is_none());
    assert!(
        graph
            .authenticated("planning", "{planningCount}")
            .await
            .is_err()
    );
    ws.close().await
}
