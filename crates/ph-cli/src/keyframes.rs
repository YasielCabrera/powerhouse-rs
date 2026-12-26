//! The keyframes of a running server, over the `inspection-admin` part of its
//! GraphQL API. The names, options and texts are the ones of the TypeScript CLI.
use crate::{identity, online::Server, shared::Shared};
use anyhow::{Context, Result, bail};
use ph_sync_graphql::{Graphql, Refused};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{fs, path::Path, time::Duration};

const RUN: &str = "id dryRun state startedAtUtcMs finishedAtUtcMs documentsTotal documentsSeen parked
    totals { streams rows bytes removableRows removableBytes removedRows removedBytes }
    types { documentType keep interval streams rows bytes removableRows removableBytes removedRows removedBytes }
    reasons { reason rows bytes }
    topStreams { documentId documentType scope branch reason rows bytes removableRows removableBytes }
    error";
const RECLAIM: &str =
    "state startedAtUtcMs finishedAtUtcMs tableBytesBefore tableBytesAfter durationMs message";
/// A TypeScript server accepts the token of this command for one hour.
const LIFETIME: u64 = 3600;

#[derive(Clone, Copy, clap::ValueEnum)]
enum Action {
    /// Report what a clean-up would remove. This changes nothing.
    Preview,
    /// Remove the keyframes beyond the configured number, and all of deleted
    /// documents. It needs --yes.
    Clean,
    /// Print the running or the last clean-up and reclaim.
    Status,
    /// Stop the running clean-up.
    Cancel,
    /// Give the free space of the keyframes back to the disk. It needs --yes.
    Reclaim,
}

#[derive(clap::Args)]
pub struct Keyframes {
    #[arg(value_enum)]
    action: Action,
    /// The token of an administrator. Other users of this computer can see an
    /// argument, so prefer PH_ACCESS_TOKEN or --token-env. The default is a
    /// token of the account of `ph-rs login`.
    #[arg(long, conflicts_with = "server_token_env")]
    token: Option<String>,
    /// Confirm clean or reclaim.
    #[arg(long)]
    yes: bool,
    /// Print the result as JSON.
    #[arg(long)]
    json: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Totals {
    streams: f64,
    rows: f64,
    bytes: f64,
    removable_rows: f64,
    removable_bytes: f64,
    removed_rows: f64,
    removed_bytes: f64,
}

struct Admin {
    client: Graphql,
}
impl Admin {
    async fn ask(&self, operation: &str, field: &str, call: &str, answer: &str) -> Result<Value> {
        let document = format!("{operation} {{ {field}{call} {answer} }}");
        let answer = self.client.request(&document, json!({}), field).await;
        answer.map_err(|error: anyhow::Error| {
            let Some(refused) = error.downcast_ref::<Refused>() else {
                return error.context("no answer from the server. Is the address in `--url` right?");
            };
            let code = refused.code.as_deref();
            let advice = match (code, refused.status) {
                (Some("FORBIDDEN"), _) => "the account must be one of the administrators of the server",
                (Some("UNAUTHENTICATED"), _) | (_, 401) => "the server refused the token",
                (_, 404) | (Some("GRAPHQL_VALIDATION_FAILED"), _) => {
                    "the server does not serve this. Set server.inspectionAdmin or INSPECTION_ADMIN_ENABLED to true"
                }
                _ => return error,
            };
            error.context(advice)
        })
    }
    /// Ask until the work ends. `seen` gets each answer.
    async fn follow(
        &self,
        mut current: Value,
        field: &str,
        answer: &str,
        mut seen: impl FnMut(&Value),
    ) -> Result<Value> {
        let mut pause = Duration::from_millis(100);
        while current["state"] == "running" {
            seen(&current);
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_secs(2));
            current = self.ask("query", field, "", answer).await?;
            if current.is_null() {
                bail!("the server lost the work. Did it start again?");
            }
        }
        Ok(current)
    }
    async fn clean(&self, dry: bool) -> Result<Value> {
        let start = "inspectionStartKeyframeCleanup";
        let call = format!("(dryRun: {dry})");
        let answer = format!("{{ {RUN} }}");
        let run = self.ask("mutation", start, &call, &answer).await?;
        let mut last = Value::Null;
        self.follow(run, "inspectionKeyframeCleanup", &answer, |run| {
            if run["documentsSeen"] != last {
                last = run["documentsSeen"].clone();
                eprintln!(
                    "{} of {} documents, {} removed{}",
                    run["documentsSeen"],
                    run["documentsTotal"],
                    run["totals"]["removedRows"],
                    if run["parked"] == true {
                        " (paused: catch-up priority 0)"
                    } else {
                        ""
                    }
                );
            }
        })
        .await
    }
    async fn reclaim(&self) -> Result<Value> {
        let answer = format!("{{ {RECLAIM} }}");
        let start = "inspectionReclaimKeyframeSpace";
        let work = self.ask("mutation", start, "", &answer).await?;
        self.follow(work, "inspectionKeyframeReclaim", &answer, |_| ())
            .await
    }
}

impl Keyframes {
    /// The exit code: 1 for a clean-up or a reclaim that did not finish.
    pub async fn run(&self, settings: &ph_switchboard::Config, shared: &Shared) -> Result<u8> {
        let refusal = match self.action {
            Action::Clean if !self.yes => {
                "clean deletes keyframes. Run `ph-rs keyframes preview` first, then add --yes"
            }
            Action::Reclaim if !self.yes => {
                "reclaim rewrites the table of the keyframes, and the store can answer nothing while it does. Add --yes"
            }
            _ => "",
        };
        if !refusal.is_empty() {
            bail!(refusal);
        }
        let url = match &shared.server_url {
            Some(url) => url.clone(),
            None => format!("http://localhost:{}", port(settings, shared)?),
        };
        let url = url.trim_end_matches('/');
        let url = url.strip_suffix("/inspection-admin").unwrap_or(url);
        let server = Server::new(url, shared.server_token_env.as_deref())?;
        let given = self.token.clone();
        let given = given.or_else(|| std::env::var("PH_ACCESS_TOKEN").ok());
        let given = given.as_deref().map(str::trim);
        let token = match (server.authorization(), given) {
            (Some(authorization), _) => authorization.to_owned(),
            (None, Some(token)) if !token.is_empty() => {
                let scheme = token.get(..7).filter(|s| s.eq_ignore_ascii_case("bearer "));
                format!("Bearer {}", scheme.map_or(token, |_| token[7..].trim()))
            }
            _ => identity::bearer(settings, true, LIFETIME, None).await?,
        };
        let endpoint = server.endpoint("/graphql/inspection-admin");
        let client = Graphql::with_timeout(endpoint.as_str(), Duration::from_secs(60))?;
        let admin = Admin {
            client: client.authenticated(move || Ok(token.clone())),
        };
        let done = match self.action {
            Action::Preview | Action::Clean => {
                let run = admin.clean(matches!(self.action, Action::Preview)).await?;
                self.print(&run, report)?;
                run["state"] == "done"
            }
            Action::Reclaim => {
                let work = admin.reclaim().await?;
                self.print(&work, reclaimed)?;
                work["state"] == "done" || work["state"] == "unsupported"
            }
            Action::Status => {
                let answer = format!("{{ {RUN} }}");
                let field = "inspectionKeyframeCleanup";
                let run = admin.ask("query", field, "", &answer).await?;
                let answer = format!("{{ {RECLAIM} }}");
                let field = "inspectionKeyframeReclaim";
                let work = admin.ask("query", field, "", &answer).await?;
                if self.json {
                    crate::print(&json!({"run":run,"reclaim":work}))?;
                    return Ok(0);
                }
                if run.is_null() {
                    println!("No clean-up has run since the host started.");
                } else {
                    self.print(&run, report)?;
                }
                if !work.is_null() {
                    self.print(&work, reclaimed)?;
                }
                true
            }
            Action::Cancel => {
                let field = "inspectionCancelKeyframeCleanup";
                admin.ask("mutation", field, "", "").await?;
                println!("The running clean-up stops after its current statement.");
                true
            }
        };
        Ok(u8::from(!done))
    }
    fn print(&self, value: &Value, lines: impl Fn(&Value) -> Result<Vec<String>>) -> Result<()> {
        if self.json {
            return crate::print(value);
        }
        for line in lines(value)? {
            println!("{line}");
        }
        Ok(())
    }
}

/// The port of the server that this folder or the settings file describes.
fn port(settings: &ph_switchboard::Config, shared: &Shared) -> Result<u16> {
    let path = Path::new("powerhouse.config.json");
    let named = shared.config.is_some() || shared.switchboard_config.is_some();
    let default = ph_switchboard::Config::default().server.port;
    if named || settings.server.port != default || !path.is_file() {
        return Ok(settings.server.port);
    }
    let read = || format!("read {}", path.display());
    let text = fs::read(path).with_context(read)?;
    let file: Value = serde_json::from_slice(&text).with_context(read)?;
    // Only a Rust server reads the first one.
    let port = ["switchboard", "reactor"].map(|part| file[part]["port"].as_u64());
    let port = port.into_iter().flatten().next();
    port.map_or(Ok(settings.server.port), |port| {
        u16::try_from(port).context("the port in powerhouse.config.json is not valid")
    })
}

fn size(bytes: f64) -> String {
    const KB: f64 = 1024.;
    if bytes >= KB * KB * KB {
        format!("{:.2} GB", bytes / KB / KB / KB)
    } else if bytes >= KB * KB {
        format!("{:.1} MB", bytes / KB / KB)
    } else if bytes >= KB {
        format!("{:.1} KB", bytes / KB)
    } else {
        format!("{bytes} B")
    }
}
fn text(value: &Value) -> String {
    let word = value.as_str().map(str::to_owned);
    word.unwrap_or_else(|| value.to_string())
}
fn number(value: &Value) -> f64 {
    value.as_f64().unwrap_or_default()
}

fn report(run: &Value) -> Result<Vec<String>> {
    let totals = Totals::deserialize(&run["totals"])?;
    let (title, removes) = if run["dryRun"] == true {
        ("Preview", "Would remove")
    } else {
        ("Clean-up", "To remove")
    };
    let mut lines = vec![
        format!(
            "{title}: {}, {} of {} documents",
            text(&run["state"]),
            run["documentsSeen"],
            run["documentsTotal"]
        ),
        format!(
            "Keyframes: {} ({}) in {} streams",
            totals.rows,
            size(totals.bytes),
            totals.streams
        ),
        format!(
            "{removes}: {} ({})",
            totals.removable_rows,
            size(totals.removable_bytes)
        ),
    ];
    if run["dryRun"] != true {
        let (rows, bytes) = (totals.removed_rows, size(totals.removed_bytes));
        lines.push(format!("Removed: {rows} ({bytes})"));
    }
    if !run["error"].is_null() {
        lines.push(format!("Error: {}", text(&run["error"])));
    }
    let mut section = |title: &str, items: &Value, line: &dyn Fn(&Value) -> String| {
        let items = items.as_array().filter(|items| !items.is_empty());
        if let Some(items) = items {
            lines.extend([String::new(), title.into()]);
            lines.extend(items.iter().map(line));
        }
    };
    section("By reason:", &run["reasons"], &|item| {
        let (rows, bytes) = (&item["rows"], size(number(&item["bytes"])));
        format!("  {}: {rows} ({bytes})", text(&item["reason"]))
    });
    section("By document type:", &run["types"], &|item| {
        let keep = &item["keep"];
        format!(
            "  {} (interval {}, keep {}): {} keyframes, {}; remove {}, {}",
            text(&item["documentType"]),
            item["interval"],
            if keep.is_null() {
                "all".into()
            } else {
                keep.to_string()
            },
            item["rows"],
            size(number(&item["bytes"])),
            item["removableRows"],
            size(number(&item["removableBytes"])),
        )
    });
    section("Largest streams:", &run["topStreams"], &|item| {
        format!(
            "  {} {}/{} ({}, {}): remove {} of {}, {}",
            text(&item["documentId"]),
            text(&item["scope"]),
            text(&item["branch"]),
            text(&item["documentType"]),
            text(&item["reason"]),
            item["removableRows"],
            item["rows"],
            size(number(&item["removableBytes"])),
        )
    });
    Ok(lines)
}

fn reclaimed(work: &Value) -> Result<Vec<String>> {
    let mut lines = vec![
        format!("Reclaim: {}", text(&work["state"])),
        text(&work["message"]),
    ];
    if let Some(before) = work["tableBytesBefore"].as_f64() {
        let after = work["tableBytesAfter"].as_f64();
        let after = after.map_or(String::new(), |bytes| format!(" to {}", size(bytes)));
        lines.push(format!("Keyframe table: {}{after}", size(before)));
    }
    Ok(lines)
}
