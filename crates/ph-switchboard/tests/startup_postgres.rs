//! Start the real binary with a PostgreSQL database.
use anyhow::{Result, ensure};
use std::{
    path::{Path, PathBuf},
    process::Output,
    time::Duration,
};
use tokio::{process::Command, time::timeout};
#[allow(dead_code, reason = "the other tests use the rest")]
#[path = "../../ph-store-pg/tests/support/mod.rs"]
mod support;
use support::Cluster;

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
