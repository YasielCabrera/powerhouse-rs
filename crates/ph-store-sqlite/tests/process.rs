//! Each child is a separate OS process. Exit without unwinding in order to
//! exercise WAL recovery when neither SQLx nor the Rust runtime can clean up.
use ph_store::{Commit, Result, Store, sql::Backend};
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::{
    path::Path,
    process::{Command, ExitStatus},
};

const PHASE: &str = "PH_STORE_PRIVATE_PROCESS_TEST";
const NAME: &str = "ph-crash-case-";
const FILE: &str = "process.sqlite";

async fn child(phase: &str) -> Result<()> {
    let here = std::env::current_dir().unwrap();
    assert!(
        here.file_name()
            .unwrap()
            .to_string_lossy()
            .starts_with(NAME)
    );
    let db = SqliteStore::open(FILE).await?;
    match phase {
        "before" => {
            let mut tx = db.pool().begin_with("BEGIN IMMEDIATE").await?;
            sqlx::query("INSERT INTO ph_store_kv(namespace,entry_key,revision,payload) VALUES('child','result',1,'false')")
                .execute(&mut *tx).await?;
            sqlx::query("UPDATE ph_store_clock SET head=100000")
                .execute(&mut *tx)
                .await?;
            std::process::exit(21)
        }
        "after" => {
            let mut batch = Commit::default();
            batch
                .guard("child", "result", 0)
                .put("child", "result", json!(true));
            db.commit(batch).await?;
            std::process::exit(22)
        }
        "race" => {
            let mut batch = Commit::default();
            batch
                .guard("race", "winner", 0)
                .put("race", "winner", json!(std::process::id()));
            match db.commit(batch).await {
                Ok(_) => std::process::exit(23),
                Err(e) if e.is_conflict() => std::process::exit(24),
                Err(e) => Err(e),
            }
        }
        _ => panic!("unexpected phase"),
    }
}

fn spawn(path: &Path, phase: &str) -> std::process::Child {
    Command::new(std::env::current_exe().unwrap())
        .current_dir(path)
        .args(["--exact", "process::process_recovery", "--nocapture"])
        .env(PHASE, phase)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn process_recovery() -> Result<()> {
    if let Ok(phase) = std::env::var(PHASE) {
        return child(&phase).await;
    }
    let base = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
    std::fs::create_dir_all(&base).unwrap();
    let dir = tempfile::Builder::new()
        .prefix(NAME)
        .tempdir_in(base)
        .unwrap();
    let path = dir.path().join(FILE);
    let mut processes: Vec<_> = (0..6).map(|_| spawn(dir.path(), "race")).collect();
    let exits: Vec<ExitStatus> = processes.iter_mut().map(|c| c.wait().unwrap()).collect();
    assert_eq!(
        exits.iter().filter(|s| s.code() == Some(23)).count(),
        1,
        "{exits:?}"
    );
    assert_eq!(
        exits.iter().filter(|s| s.code() == Some(24)).count(),
        5,
        "{exits:?}"
    );
    let db = SqliteStore::open(&path).await?;
    assert_eq!(db.get("race", "winner").await?.revision, 1);
    db.close().await;

    assert_eq!(spawn(dir.path(), "before").wait().unwrap().code(), Some(21));
    let db = SqliteStore::open(&path).await?;
    assert_eq!(db.get("child", "result").await?.revision, 0);
    assert_eq!(db.head().await?, 0);
    db.close().await;
    assert_eq!(spawn(dir.path(), "after").wait().unwrap().code(), Some(22));
    let db = SqliteStore::open(&path).await?;
    assert_eq!(db.get("child", "result").await?.value, Some(json!(true)));
    db.close().await;
    Ok(())
}
