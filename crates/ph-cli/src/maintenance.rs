//! The commands for a whole store: `doctor`, `compact` and `rebuild`. They take
//! the same steps on a store that no server uses, and in a running server.
use crate::{
    Command, backup,
    online::{Admin, Server},
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use clap::Subcommand;
use ph_runtime::Runtime;
use ph_sdk::reactor::Check;
use ph_switchboard::Attachments;
use ph_switchboard::maintenance::{self, Compact, Facts, Kind, Rebuild};
use ph_sync::SyncManager;
use ph_sync_graphql::Refused;
use serde_json::{Map, Value, json};
use std::time::{Duration, Instant};

const RUN: &str = "{ id kind state startedAtUtcMs finishedAtUtcMs documents report error }";
/// A server that starts again is back within this time.
const AWAY: Duration = Duration::from_secs(120);

#[derive(Subcommand)]
pub enum Maintenance {
    /// Show the running or the last work of `doctor`, `compact` or `rebuild`.
    Status,
    /// Stop the running work. What it did stays.
    Cancel,
}
impl Maintenance {
    pub async fn run(&self, server: &Server) -> Result<Value> {
        let admin = server.admin()?;
        match self {
            Self::Status => admin.ask("query", "maintenance", "", RUN).await,
            Self::Cancel => admin.ask("mutation", "cancelMaintenance", "", RUN).await,
        }
    }
}

/// The report of a command on a store that no server uses.
pub async fn offline(
    runtime: &Runtime,
    command: &Command,
    attachments: &Attachments,
) -> Result<Option<Value>> {
    let reactor = runtime.reactor().clone();
    let kind: Box<dyn Kind> = match command {
        Command::Doctor { .. } => {
            let facts = Facts::of(runtime, SyncManager::new(reactor.clone()));
            let most = usize::MAX;
            Box::new(maintenance::Check {
                reactor,
                facts,
                most,
            })
        }
        Command::Compact => Box::new(Compact {
            reactor,
            online: false,
        }),
        Command::Rebuild => Box::new(Rebuild { reactor }),
        _ => return Ok(None),
    };
    let found = report(command, maintenance::run(&*kind).await?);
    let Command::Doctor { attachments: true } = command else {
        return found.map(Some);
    };
    let (count, problems) = backup::check_files(runtime, attachments).await;
    if problems.is_empty() {
        let mut found = found?;
        found["verifiedAttachments"] = json!(count);
        return Ok(Some(found));
    }
    let lines: String = problems.iter().map(|line| format!("\n  {line}")).collect();
    let files = format!("found {} problems with attachments:{lines}", problems.len());
    Err(match found {
        Ok(_) => anyhow!(files),
        Err(error) => anyhow!("{error:#}\n{files}"),
    })
}

/// The report of a command that a running server does.
pub async fn online(server: &Server, command: &Command) -> Result<Option<Value>> {
    let kind = match command {
        Command::Doctor { .. } => "check",
        Command::Compact => "compact",
        Command::Rebuild => "rebuild",
        Command::Workflow(_) => "vault-rotation",
        Command::Processors(command) => return command.online(server).await.map(Some),
        _ => return Ok(None),
    };
    let run = follow(&server.admin()?, kind).await?;
    let found = maintenance::finished(&run)?;
    if let Command::Workflow(_) = command {
        return Ok(Some(json!({"rotated":found,"store":server.name()})));
    }
    report(command, found).map(Some)
}

/// Let the other key of a running server sign from its next start on.
pub async fn rotate_key(server: &Server) -> Result<Value> {
    let run = follow(&server.admin()?, "key-rotation").await?;
    let rotation = maintenance::finished(&run)?;
    if let Some(count) = rotation["refusedDocuments"].as_u64() {
        eprintln!(
            "Warning: {count} documents refused the new key, so it cannot change them. `refused` has the reasons. Remove the reason, and run this command again before you remove the earlier key."
        );
    }
    eprintln!(
        "The new key signs from the next start of the server on. Start it, and run this command again before you remove the earlier key."
    );
    Ok(json!({ "rotated": rotation }))
}

fn report(command: &Command, found: Value) -> Result<Value> {
    let Command::Doctor { .. } = command else {
        for lost in found["lost"].as_array().into_iter().flatten() {
            eprintln!("Warning: {}.", lost.as_str().unwrap_or_default());
        }
        let failed = found["failed"].as_array().into_iter().flatten();
        let failed = failed.filter_map(Value::as_str);
        let mut lines: String = failed.map(|line| format!("\n  {line}")).collect();
        if let Some(more @ 1..) = found["more"].as_u64() {
            lines += &format!("\n  and {more} more");
        }
        ensure!(
            lines.is_empty(),
            "rebuilt {} documents. These stay as they are:{lines}",
            found["rebuilt"]
        );
        return Ok(found);
    };
    let check: Check = serde_json::from_value(found["check"].clone())
        .context("this version of ph-rs cannot read the report of the server")?;
    for problem in &check.uncertain {
        eprintln!("Warning: {problem}. An earlier version could have written this hash.");
    }
    for document in &check.waiting {
        eprintln!("Note: {document}.");
    }
    for time in &check.times {
        eprintln!("Warning: {time}.");
    }
    if !check.undecided.is_empty() {
        let first = check.undecided.iter().take(5);
        let first: String = first.map(|one| format!("\n  {one}")).collect();
        eprintln!(
            "Note: {} documents are right, but their histories lack a decision of today. `ph-rs rebuild` appends it, if not too many operations follow. The first ones:{first}",
            check.undecided.len()
        );
    }
    if check.more > 0 {
        eprintln!(
            "Note: the check found {} more entries like these.",
            check.more
        );
    }
    check.passed()?;
    let mut report: Map<_, _> = serde_json::from_value(found["server"].clone())?;
    report.insert("verifiedDocuments".into(), json!(check.documents));
    Ok(report.into())
}

/// Start the work, or join the same work that runs already, and wait for it.
async fn follow(admin: &Admin, kind: &str) -> Result<Value> {
    let call = format!("(kind: {})", json!(kind));
    let mut run = admin
        .ask("mutation", "startMaintenance", &call, RUN)
        .await?;
    let id = run["id"].clone();
    eprintln!(
        "The server does this work, also when you stop this command. `ph-rs maintenance status` shows it, and `ph-rs maintenance cancel` stops it."
    );
    let mut pause = Duration::from_millis(100);
    let mut seen = Value::Null;
    let mut answered = Instant::now();
    while run["state"] == "running" {
        if run["documents"] != seen && run["documents"] != 0. {
            seen = run["documents"].clone();
            eprintln!("{seen} documents");
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(2));
        run = match admin.ask("query", "maintenance", "", RUN).await {
            Ok(run) if run["id"] == id => run,
            Ok(_) => bail!("the server does other work now, so this command has no report"),
            // It goes on after a restart.
            Err(error) if is_away(&error) && answered.elapsed() < AWAY => continue,
            Err(error) => return Err(error),
        };
        answered = Instant::now();
    }
    Ok(run)
}
/// Whether the server gave no answer of its own.
fn is_away(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<Refused>()
        .is_none_or(|refused| refused.status == 429 || refused.status >= 500)
}
