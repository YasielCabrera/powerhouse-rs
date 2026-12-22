//! Start the real binary with a PostgreSQL database.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::{Instant, sleep, timeout},
};
#[allow(dead_code, reason = "the other tests use the rest")]
#[path = "../../ph-store-pg/tests/support/mod.rs"]
mod support;
use support::Cluster;

const CREATE: &str =
    r#"mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}"#;
const TABLES: &str = "SELECT count(*) FROM pg_class WHERE relname LIKE 'ph\\_store%'";

fn command(folder: &Path, url: &str, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ph-switchboard"));
    let system = ["PATH", "SystemRoot", "TEMP"];
    let system = system.map(|name| Some((name, std::env::var_os(name)?)));
    command
        .current_dir(folder)
        .env_clear()
        .envs(system.into_iter().flatten())
        .env("PH_REACTOR_DATABASE_URL", url)
        .args(["--data-dir", "data"])
        .args(args)
        .kill_on_drop(true);
    command
}
async fn check(folder: &Path, url: &str, allow: bool) -> Result<Output> {
    let mut command = command(folder, url, &["--check"]);
    if allow {
        command.env("PH_ALLOW_TYPESCRIPT_DATABASE", "true");
    }
    Ok(timeout(Duration::from_secs(60), command.output()).await??)
}

#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn the_database_of_a_typescript_server_is_refused_until_it_is_allowed() -> Result<()> {
    let pg = Cluster::start();
    for name in ["typescript", "empty"] {
        pg.sql("postgres", &format!("CREATE DATABASE {name}"));
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let url = pg.database("typescript");
    let fill = Command::new("node")
        .current_dir(&root)
        .args(["interop/postgres-store.mjs", &url])
        .output();
    let fill = timeout(Duration::from_secs(60), fill).await??;
    ensure!(
        fill.status.success(),
        "{}",
        String::from_utf8_lossy(&fill.stderr)
    );
    let operations = r#"SELECT count(*) FROM reactor."Operation""#;
    let stored = pg.sql("typescript", operations);
    ensure!(stored != "0", "the reactor wrote no operation");

    let dir = tempfile::tempdir()?;
    let output = check(dir.path(), &url, false).await?;
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{error}");
    assert!(error.contains("schema \"reactor\""), "{error}");
    assert!(error.contains("docs/operations.md"), "{error}");
    assert!(error.contains("PH_ALLOW_TYPESCRIPT_DATABASE"), "{error}");
    assert_eq!(pg.sql("typescript", TABLES), "0");
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);

    // The override, the same database when it has the tables of this server,
    // and an empty database.
    for (url, allow) in [(&url, true), (&url, false), (&pg.database("empty"), false)] {
        let output = check(dir.path(), url, allow).await?;
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{error}");
    }
    assert_eq!(pg.sql("typescript", operations), stored);
    Ok(())
}

#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_server_writes_again_after_40_seconds_without_postgres() -> Result<()> {
    let pg = Cluster::start();
    let dir = tempfile::tempdir()?;
    let mut child = command(dir.path(), &pg.url(), &["--port", "0"])
        .stdout(Stdio::piped())
        .spawn()?;
    let mut output = BufReader::new(child.stdout.take().context("stdout")?);
    let mut ready = String::new();
    timeout(Duration::from_secs(60), output.read_line(&mut ready)).await??;
    let ready: Value = serde_json::from_str(&ready)?;
    let url = ready["url"].as_str().context("url")?;
    let client = reqwest::Client::new();
    let create = async || -> Result<(u16, Value)> {
        let request = client.post(format!("{url}/graphql"));
        let request = request.json(&json!({"query": CREATE})).send();
        let response = timeout(Duration::from_secs(60), request).await??;
        Ok((response.status().as_u16(), response.json().await?))
    };
    let (status, body) = create().await?;
    ensure!(status == 200 && body["errors"].is_null(), "{body}");

    // The outage itself is longer than the default lease of 30 seconds.
    let stopped = Instant::now();
    pg.stop();
    let asked = Instant::now();
    let answer = client.get(format!("{url}/ready")).send().await?;
    assert_eq!(answer.status(), 503);
    assert!(asked.elapsed() < Duration::from_secs(10));
    sleep(Duration::from_secs(38).saturating_sub(stopped.elapsed())).await;
    let (status, body) = create().await?;
    assert_eq!(status, 503, "{body}");
    let code = &body["errors"][0]["extensions"]["code"];
    assert_eq!(code, "STORE_UNAVAILABLE", "{body}");
    sleep(Duration::from_secs(40).saturating_sub(stopped.elapsed())).await;
    pg.resume();

    timeout(Duration::from_secs(30), async {
        while client.get(format!("{url}/ready")).send().await?.status() != 200 {
            sleep(Duration::from_millis(100)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    let (status, body) = create().await?;
    ensure!(status == 200 && body["errors"].is_null(), "{body}");
    assert!(child.try_wait()?.is_none());
    child.kill().await?;
    Ok(())
}
