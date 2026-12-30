//! Portable test adapter. All reads, writes and HTTP synchronization go
//! through the normal public product APIs. No fixture outputs are loaded.
use anyhow::{Context, Result, bail, ensure};
use ph_sdk::{Action, DocumentKey, GLOBAL, OperationFilter, Relationship};
use ph_switchboard::{Config, Switchboard, runtime::Peer};
use serde_json::{Value, json};
use std::{
    io::{self, BufRead, Write},
    time::Duration,
};

fn field<'a>(req: &'a Value, name: &str) -> Result<&'a str> {
    req[name]
        .as_str()
        .with_context(|| format!("missing {name}"))
}

struct Driver {
    board: Switchboard,
    remote: Option<Peer>,
}
impl Driver {
    async fn open(req: &Value) -> Result<(Self, Value)> {
        let mut cfg = Config::default();
        cfg.node.examples = true;
        cfg.node.data_dir = std::env::var("PH_CASE_STORE")?.into();
        cfg.server.port = 0;
        let role = field(req, "role")?;
        // Only a client is killed and opened again, and that waits for the end
        // of its lease. A server would lose such a short one on a slow disk.
        if role == "client" {
            cfg.node.lease_ms = 2_000;
        }
        let mut remote = match role {
            "client" => {
                let endpoint = field(req, "endpoint")?;
                let parsed = url::Url::parse(endpoint)?;
                ensure!(
                    parsed.host_str() == Some("127.0.0.1")
                        && parsed.scheme() == "http"
                        && parsed.port().is_some(),
                    "test peer must be on loopback"
                );
                Some(Peer::new("", endpoint, field(req, "drive")?))
            }
            "server" => None,
            _ => bail!("unknown peer role"),
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
        let board = loop {
            match Switchboard::start(cfg.clone()).await {
                Ok(board) => break board,
                Err(error)
                    if req["op"] == "resume"
                        && tokio::time::Instant::now() < deadline
                        && format!("{error:#}").contains("active lease runtime/writer") =>
                {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                }
                Err(error) => return Err(error),
            }
        };
        let runtime = &board.app.runtime;
        if let Some(peer) = &mut remote {
            // One durable channel per store. A late join must not inherit
            // the original client's delivery cursor.
            peer.id = format!(
                "case-{}",
                &ph_packages::sha256(runtime.key.did().as_bytes())[..24]
            );
        }
        let mut info = json!({
            "implementation":"ph-switchboard","revision":env!("CARGO_PKG_VERSION"),
            "runtime":"rust","backend":"sqlite","signaturePolicy":"enforce",
            "key":runtime.key.did()
        });
        if remote.is_none() {
            info["endpoint"] = json!(format!("{}/graphql/r", board.url()));
            let drive = runtime
                .client
                .create_named(ph_examples::DRIVE, "Contract")
                .await?;
            info["drive"] = json!(drive.header.id);
        }
        Ok((Self { board, remote }, info))
    }
    async fn control(&self, req: &Value) -> Result<Value> {
        let rt = &self.board.app.runtime;
        let c = &rt.client;
        let view = c.read();
        let sync = &self.board.app.api.host.sync;
        let key = || Ok::<_, anyhow::Error>(DocumentKey::main(field(req, "id")?));
        match field(req, "op")? {
            "create" => {
                let drive = DocumentKey::main(field(req, "drive")?);
                let doc = c.create_named(field(req, "model")?, "").await?;
                c.link(&Relationship::new(&drive, &doc.header.id, "child"))
                    .await?;
                Ok(json!({"id":doc.header.id}))
            }
            "write" => {
                let action = Action::new(field(req, "type")?, req["input"].clone());
                let action_id = action.id.clone();
                c.apply(&key()?, action).await?;
                Ok(json!({"actionId":action_id}))
            }
            "exchange" => {
                let remote = self.remote.as_ref().context("not a client")?;
                let outcome = remote.sync(rt, sync, Duration::from_secs(5)).await;
                match outcome {
                    Ok(_) => Ok(json!({"retry":false})),
                    Err(e) => {
                        // The controller records transport faults separately. A
                        // retry without convergence always fails the scenario.
                        Ok(json!({"retry":true,"reason":e.to_string()}))
                    }
                }
            }
            "observe" => {
                let key = key()?;
                let mut channels = vec![];
                for ch in sync.channels().await? {
                    let ch = ch.info();
                    channels.push(json!({
                        "received":ch.progress.processed,
                        "acked":ch.progress.acknowledged,
                        "pending":ch.pending+ch.staged,
                        "failed":ch.failed,
                        "held":ch.held,
                    }));
                }
                let Some(doc) = view.get(&key).await? else {
                    return Ok(json!({"document":null,"channels":channels}));
                };
                let mut history = vec![];
                for record in view
                    .operations(
                        &key,
                        &OperationFilter {
                            effective: true,
                            ..Default::default()
                        },
                    )
                    .await?
                {
                    let op = record.operation;
                    let action = op.action;
                    if action.scope != GLOBAL {
                        continue;
                    }
                    ph_sdk::reactor::check_signature(&key, &action, None)?;
                    history.push(json!({
                        "operationId":op.id,"actionId":action.id,"signer":action.signer_key(),
                        "type":action.kind,"input":action.input,"error":op.error,"denied":op.denied_reason,
                    }));
                }
                Ok(json!({"channels":channels,"document":{
                    "id":doc.header.id,"branch":doc.header.branch,"model":doc.header.document_type,
                    "version":doc.version(),"state":doc.state[GLOBAL],"hash":doc.hash(GLOBAL),"history":history
                }}))
            }
            _ => bail!("unknown controller operation"),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    ph_switchboard::log("warn");
    let mut peer: Option<Driver> = None;
    for line in io::stdin().lock().lines() {
        let req: Value = serde_json::from_str(&line?)?;
        let result = match &peer {
            None if matches!(field(&req, "op")?, "start" | "resume") => {
                Driver::open(&req).await.map(|(driver, info)| {
                    peer = Some(driver);
                    info
                })
            }
            Some(driver) => driver.control(&req).await,
            None => bail!("start a peer first"),
        };
        let mut reply = result.unwrap_or_else(|e| json!({"driverError":format!("{e:#}")}));
        reply["step"] = req["step"].clone();
        println!("{reply}");
        io::stdout().flush()?;
    }
    if let Some(driver) = peer {
        driver.board.stop().await?;
    }
    Ok(())
}
