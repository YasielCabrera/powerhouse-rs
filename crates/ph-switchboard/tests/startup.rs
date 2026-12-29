//! How a server starts beside another one, and what it answers while its store
//! is away.
use crate::outage;
use anyhow::{Context, Result, ensure};
use outage::{Outage, WRITER};
use ph_store::{StoreError, sql::Backend};
use ph_store_sqlite::SqliteStore;
use ph_switchboard::{Builder, Config};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::Stdio,
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(30);
const CREATE: &str =
    r#"mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}"#;

fn command(folder: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ph-switchboard"));
    let system = ["PATH", "SystemRoot", "TEMP"];
    let system = system.map(|name| Some((name, std::env::var_os(name)?)));
    command
        .current_dir(folder)
        .env_clear()
        .envs(system.into_iter().flatten())
        .args(args)
        .kill_on_drop(true);
    command
}
async fn get(url: &str, route: &str) -> Result<u16> {
    let response = timeout(LIMIT, reqwest::get(format!("{url}{route}"))).await??;
    Ok(response.status().as_u16())
}
async fn post(url: &str, route: &str, body: Value) -> Result<(u16, Value)> {
    let request = reqwest::Client::new().post(format!("{url}{route}"));
    let response = timeout(LIMIT, request.json(&body).send()).await??;
    Ok((response.status().as_u16(), response.json().await?))
}

#[tokio::test]
async fn a_pglite_folder_is_refused_without_a_new_file() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let folder = dir.path().join("pg");
    fs::create_dir_all(folder.join("base"))?;
    fs::write(folder.join("PG_VERSION"), "17\n")?;
    for args in [&["--data-dir", "pg", "--check"][..], &["--data-dir", "pg"]] {
        let output = timeout(LIMIT, command(dir.path(), args).output()).await??;
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{error}");
        assert!(error.contains("PGlite folder"), "{error}");
        assert!(error.contains("docs/operations.md"), "{error}");
        assert_eq!(fs::read_dir(&folder)?.count(), 2);
        assert_eq!(fs::read_dir(dir.path())?.count(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn a_waiting_server_answers_health_checks_and_then_serves() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let other = ph_runtime::Config::at(dir.path().join("data"))
        .database()
        .await?;
    let lease = other.acquire_lease(WRITER, "the other server", 600_000);
    let lease = lease.await?;
    fs::write(
        dir.path().join("switchboard.json"),
        json!({"server": {"leaseWaitMs": 600_000}}).to_string(),
    )?;
    let args = ["--config", "switchboard.json", "--data-dir", "data"];
    let mut child = command(dir.path(), &[&args[..], &["--port", "0"]].concat())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut log = BufReader::new(child.stderr.take().context("stderr")?).lines();
    let mut text = String::new();
    let url = timeout(LIMIT, async {
        while let Some(line) = log.next_line().await? {
            text += &line;
            if let Some((_, rest)) = line.split_once("127.0.0.1:") {
                let port: String = rest.chars().take_while(char::is_ascii_digit).collect();
                return anyhow::Ok(format!("http://127.0.0.1:{port}"));
            }
        }
        anyhow::bail!("the server stopped: {text}")
    })
    .await??;
    // Nobody may close the log of a running server.
    let log = tokio::spawn(async move { while let Ok(Some(_)) = log.next_line().await {} });
    assert!(text.contains("the other server"), "{text}");
    assert!(text.contains("up to 600 seconds"), "{text}");
    assert_eq!(get(&url, "/health").await?, 200);
    assert_eq!(get(&url, "/ready").await?, 503);
    assert_eq!(get(&url, "/graphql").await?, 503);

    // A check and a server without a wait say at once who has the store.
    fs::write(
        dir.path().join("impatient.json"),
        json!({"server": {"leaseWaitMs": 0}}).to_string(),
    )?;
    let impatient = ["--config", "impatient.json", "--data-dir", "data"];
    for args in [[&args[..], &["--check"]].concat(), impatient.to_vec()] {
        let output = timeout(LIMIT, command(dir.path(), &args).output()).await??;
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success(), "{error}");
        assert!(error.contains("the other server has it"), "{error}");
        assert!(error.contains("reactor.sqlite3"), "{error}");
    }

    other.release_lease(&lease).await?;
    let mut ready = String::new();
    let mut output = BufReader::new(child.stdout.take().context("stdout")?);
    timeout(LIMIT, output.read_line(&mut ready)).await??;
    let ready: Value = serde_json::from_str(&ready)?;
    assert_eq!(ready["url"], url);
    assert_eq!(get(&url, "/ready").await?, 200);
    let (status, body) = post(&url, "/graphql", json!({"query": CREATE})).await?;
    assert_eq!(status, 200);
    ensure!(body["errors"].is_null(), "{body}");
    child.kill().await?;
    log.await?;
    Ok(())
}

#[tokio::test]
async fn a_server_refuses_writes_during_an_outage_and_then_continues() -> Result<()> {
    let store = Outage::new();
    let mut config = Config::default();
    config.node.memory = true;
    config.node.lease_ms = 1000;
    config.server.port = 0;
    let mut builder = Builder::new(config);
    builder.runtime = builder.runtime.store(store.clone());
    let server = builder.start().await?;
    let url = server.url();
    let create = || post(&url, "/graphql", json!({"query": CREATE}));
    let (status, body) = create().await?;
    assert_eq!((status, &body["errors"]), (200, &Value::Null));

    store.down.store(true, SeqCst);
    let writer: Arc<dyn ph_runtime::Store> = server.app.runtime.store().clone();
    let state = |writable: bool| {
        let writer = writer.clone();
        timeout(LIMIT, async move {
            while writer.writable() != writable {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    state(false).await?;
    let (status, body) = create().await?;
    assert_eq!(status, 503, "{body}");
    let code = &body["errors"][0]["extensions"]["code"];
    assert_eq!(code, "STORE_UNAVAILABLE", "{body}");
    // A sync client only tries a failed read again if its status is 503.
    let query = r#"{findDocuments(search:{type:"powerhouse/reactor-drive"}){items{id}}}"#;
    let (status, body) = post(&url, "/graphql", json!({"query": query})).await?;
    assert_eq!(status, 503, "{body}");
    let code = &body["errors"][0]["extensions"]["code"];
    assert_eq!(code, "STORE_UNAVAILABLE", "{body}");
    assert!(!body.to_string().contains("connection refused"), "{body}");
    assert_eq!(get(&url, "/health").await?, 200);
    assert_eq!(get(&url, "/ready").await?, 503);
    // A route that is not GraphQL.
    let upload = reqwest::Client::new().post(format!("{url}/attachments/reservations"));
    let upload = timeout(LIMIT, upload.json(&json!({})).send()).await??;
    assert_eq!(upload.status(), 503);

    store.down.store(false, SeqCst);
    state(true).await?;
    assert_eq!(get(&url, "/ready").await?, 200);
    let (status, body) = create().await?;
    assert_eq!((status, &body["errors"]), (200, &Value::Null));
    server.stop().await?;
    Ok(())
}

/// SQLite has a limit of pages here, which is the same as a full disk.
#[tokio::test]
async fn a_server_names_a_full_disk_and_continues_when_it_has_room() -> Result<()> {
    let store = Arc::new(SqliteStore::memory().await?);
    let mut config = Config::default();
    config.node.memory = true;
    config.node.lease_ms = 1000;
    config.server.port = 0;
    let mut builder = Builder::new(config);
    builder.runtime = builder.runtime.store(store.clone());
    let server = builder.start().await?;
    let url = server.url();
    let ready = || async {
        let response = timeout(LIMIT, reqwest::get(format!("{url}/ready"))).await??;
        anyhow::Ok((response.status().as_u16(), response.text().await?))
    };
    assert_eq!(ready().await?.0, 200);

    // Each change of a record needs one more page now.
    sqlx::raw_sql(
        "CREATE TABLE growth(page BLOB);
        CREATE TRIGGER grow AFTER UPDATE ON ph_store_kv
        BEGIN INSERT INTO growth VALUES (zeroblob(100000)); END;
        PRAGMA max_page_count = 1",
    )
    .execute(store.pool())
    .await?;
    let writer: Arc<dyn ph_runtime::Store> = server.app.runtime.store().clone();
    let state = |writable: bool| {
        let writer = writer.clone();
        timeout(LIMIT, async move {
            while writer.writable() != writable {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
    };
    state(false).await?;
    let refused = writer.commit(Default::default()).await.unwrap_err();
    assert!(matches!(refused, StoreError::LeaseLost(_)), "{refused}");
    let text = refused.to_string();
    assert!(text.contains("database or disk is full"), "{text}");
    let (status, text) = ready().await?;
    assert_eq!(status, 503);
    assert_eq!(
        text,
        "the server cannot write, because the disk of its store is full"
    );
    let (status, body) = post(&url, "/graphql", json!({"query": CREATE})).await?;
    let error = &body["errors"][0];
    assert_eq!(status, 503, "{body}");
    assert_eq!(error["extensions"]["code"], "STORE_UNAVAILABLE", "{body}");
    let text = error["message"].as_str().unwrap_or_default();
    assert!(text.contains("the disk of its store is full"), "{body}");
    assert!(!text.contains("database"), "{body}");

    sqlx::raw_sql("PRAGMA max_page_count = 1000000")
        .execute(store.pool())
        .await?;
    state(true).await?;
    assert!(writer.outage().is_none());
    assert_eq!(ready().await?.0, 200);
    server.stop().await?;
    Ok(())
}

#[tokio::test]
async fn a_busy_port_is_named_with_an_alternative() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let taken = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = taken.local_addr()?.port();
    let start = |port: String, metrics: String| {
        let mut command = command(folder.path(), &["--memory", "--port", &port]);
        command.env("PH_METRICS_ADDRESS", metrics);
        async move { anyhow::Ok(timeout(LIMIT, command.output()).await??) }
    };
    for (port, metrics, expected) in [
        (port, 0, "Use --port 0 for a free one"),
        (0, port, "Use port 0 in PH_METRICS_ADDRESS for a free one"),
    ] {
        let output = start(port.to_string(), format!("127.0.0.1:{metrics}")).await?;
        let log = String::from_utf8_lossy(&output.stderr);
        ensure!(!output.status.success() && output.stdout.is_empty());
        let busy = format!("port {} on 127.0.0.1 is in use", port.max(metrics));
        ensure!(log.contains(&busy) && log.contains(expected), "{log}");
    }
    Ok(())
}
