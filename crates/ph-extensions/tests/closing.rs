//! A process that ends right after an answer.
use anyhow::Result;
use ph_extensions::{Node, NodeOptions, PackageEntry, json};
use std::time::Duration;

/// The host can be busy while the process answers and ends. Then it learns
/// both at the same moment.
#[tokio::test]
async fn an_answer_counts_although_its_process_has_ended() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("package.ts");
    std::fs::write(&path, "export const add = (a: number) => a + 1;")?;
    let mut failures = vec![];
    for _ in 0..8 {
        let path = path.to_str().unwrap();
        let entry = PackageEntry::trusted(path, "add", "function", json!(null));
        let node = Node::open(entry, NodeOptions::default()).await?;
        let busy = async {
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            std::thread::sleep(Duration::from_millis(400));
        };
        let (closed, ()) = tokio::join!(node.close(), busy);
        failures.extend(closed.err().map(|error| format!("{error:#}")));
    }
    assert_eq!(failures, Vec::<String>::new());
    Ok(())
}

/// The person who reads the error can then see what went wrong.
#[tokio::test]
async fn a_lost_process_names_its_status_and_its_last_output() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("package.mjs");
    std::fs::write(
        &path,
        "export const end = (how) => { console.error('no ticket left'); if (how) process.exit(how); process.kill(process.pid, 'SIGKILL'); return new Promise(() => {}) };",
    )?;
    let end = async |how: u32| {
        let path = path.to_str().unwrap();
        let options = NodeOptions::default();
        ph_extensions::execute_package(path, "end", vec![json!(how)], options).await
    };
    let error = end(7).await.unwrap_err();
    let shown = "the process of the package ended: exit code 7";
    assert_eq!(error.to_string(), shown);
    assert_eq!(
        format!("{error:#}"),
        format!("{shown}: its last output was: no ticket left")
    );
    let killed = format!("{:#}", end(0).await.unwrap_err());
    // Windows has no signals, and ends the process with an exit code.
    let how = if cfg!(windows) {
        "exit code"
    } else {
        "signal: 9"
    };
    assert!(
        killed.contains(how) && killed.contains("no ticket left"),
        "{killed}"
    );
    Ok(())
}
