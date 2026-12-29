//! A new server on the SQLite file of one that died or stands still.
use crate::probe::{Probe, Server};
use anyhow::{Result, ensure};
use serde_json::json;
use std::process::Command;

const CREATE: &str =
    r#"mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}"#;

async fn edit(server: &Server) -> Result<()> {
    let answer = server.post(CREATE, &[]).await?;
    ensure!(answer["errors"].is_null(), "{answer}");
    Ok(())
}
#[tokio::test]
async fn a_server_starts_at_once_after_a_crash_but_not_beside_a_paused_one() -> Result<()> {
    let mut probe = Probe::new()?;
    // The lease does not end during the test.
    probe.settings["node"]["leaseMs"] = json!(600_000);
    probe.settings["server"]["leaseWaitMs"] = json!(1000);
    let server = probe.start()?;
    edit(&server).await?;
    server.kill()?;

    let server = probe.start()?;
    edit(&server).await?;

    let signal = |name: &str| {
        let pid = server.id().to_string();
        Command::new("kill").args([name, &pid]).status()
    };
    ensure!(signal("-STOP")?.success());
    let second = probe.start().err().map(|error| format!("{error:#}"));
    ensure!(signal("-CONT")?.success());
    // It can stand still in the middle of a write.
    let reasons = ["could not acquire the writer lease", "database is locked"];
    let refused = |error: &String| reasons.iter().any(|reason| error.contains(reason));
    ensure!(second.as_ref().is_some_and(refused), "{second:?}");
    edit(&server).await?;
    server.stop()
}
