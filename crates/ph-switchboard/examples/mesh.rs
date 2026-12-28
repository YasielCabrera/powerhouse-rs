//! Disposable Switchboard process for the four pairing and relay scenarios.
//! The test operator can register an ephemeral, publicly verifiable wallet
//! proof. Private keys, bearer tokens and operation history stay off this pipe.
use anyhow::{Context, Result, bail, ensure};
use ph_sdk::{Action, DocumentKey, GLOBAL, OperationFilter, Propagation, Relationship};
use ph_switchboard::{Config, Switchboard, runtime::Peer};
use serde_json::{Value, json};
use std::{
    io::{BufRead, Write},
    time::Duration,
};

async fn command(server: &Switchboard, req: Value) -> Result<Value> {
    let rt = &server.app.runtime;
    let c = &rt.client;
    let r = c.reactor();
    let sync = &server.app.api.host.sync;
    let field = |name: &str| {
        req[name]
            .as_str()
            .with_context(|| format!("missing {name}"))
    };
    let key = || -> Result<_> { Ok(DocumentKey::main(field("id")?)) };
    match field("op")? {
        "invalidate" => {
            let (address, chain) = (field("address")?, req["chain"].as_u64());
            let host = &server.app.api.host;
            let removed = host.invalidate_credential(address, chain, req["app"].as_str());
            Ok(json!(removed.await?))
        }
        "enroll" => Ok(json!(
            rt.credentials
                .grant_credential(&req["credential"], ph_runtime::now())?
        )),
        "revoke" => Ok(json!(
            rt.credentials
                .revoke(&serde_json::from_value(req["claims"].clone())?)?
        )),
        "file" => {
            let drive = c.drive(&key()?);
            let (model, name, folder) = (field("type")?, field("name")?, req["folder"].as_str());
            let file = if req["protected"] == true {
                drive.create_protected(model, name, folder).await?
            } else {
                drive.create(model, name, folder).await?
            };
            Ok(json!(file.header.id))
        }
        "mkdir" => {
            let folder = c
                .drive(&key()?)
                .mkdir(field("name")?, req["parent"].as_str())
                .await?;
            Ok(json!(folder.id))
        }
        "listing" => Ok(json!(c.drive(&key()?).listing().await?.list(None, None))),
        "dispatches" => Ok(json!(r.dispatches(100).await?)),
        "hasGoal" => {
            let goal = field("goal")?;
            Ok(json!(
                r.history(&key()?)
                    .await?
                    .effective()
                    .iter()
                    .any(|op| op.action.input["goal"] == goal)
            ))
        }
        "state" => Ok(c.read().require(&key()?).await?.state.clone()),
        "draft" => c.new_document(
            field("type")?,
            None,
            ph_sdk::Creation {
                name: field("name")?.into(),
                initial_state: req.get("initialState").cloned(),
                ..Default::default()
            },
        ),
        "readAs" => {
            let view = r.view(ph_sdk::Subject {
                address: req["address"].as_str().map(str::to_owned),
                key: None,
            });
            Ok(json!(view.get(&key()?).await?))
        }
        "auth" => {
            let doc = c
                .apply(
                    &key()?,
                    Action::scoped(ph_sdk::AUTH, field("kind")?, req["input"].clone()),
                )
                .await?;
            Ok(doc.state[ph_sdk::AUTH].clone())
        }
        "scope" => {
            let doc = c
                .apply(
                    &key()?,
                    Action::scoped(field("scope")?, field("kind")?, req["input"].clone()),
                )
                .await?;
            Ok(doc.state[field("scope")?].clone())
        }
        "create" => {
            let d = if req["protected"] == true {
                c.create_protected(
                    field("type")?,
                    ph_sdk::Creation {
                        name: field("name")?.into(),
                        ..Default::default()
                    },
                )
                .await?
                .document()
                .await?
            } else {
                c.create_named(field("type")?, field("name")?).await?
            };
            if let Some(parent) = req["parent"].as_str() {
                c.link(&Relationship::new(
                    &DocumentKey::main(parent),
                    &d.header.id,
                    "child",
                ))
                .await?;
            }
            Ok(json!(d.header.id))
        }
        "link" => {
            let edge = Relationship::new(&key()?, field("target")?, "child");
            Ok(json!(c.link(&edge).await?))
        }
        "apply" => {
            let mut action = Action::new(field("kind")?, req["input"].clone());
            if let Some(time) = req["time"].as_str() {
                action.timestamp_utc_ms = time.into();
            }
            let d = c.apply(&key()?, action).await?;
            Ok(d.state[GLOBAL].clone())
        }
        "upgrade" => {
            let version = req["version"].as_u64().context("missing version")?;
            let doc = c.upgrade(&key()?, u32::try_from(version)?).await?;
            Ok(json!(doc.version()))
        }
        "undo" => Ok(c.undo(&key()?, GLOBAL).await?.state[GLOBAL].clone()),
        "redo" => Ok(c.redo(&key()?, GLOBAL).await?.state[GLOBAL].clone()),
        "get" => {
            let k = key()?;
            let Some(doc) = c.read().get(&k).await? else {
                return Ok(Value::Null);
            };
            let rows = c
                .read()
                .operations(
                    &k,
                    &OperationFilter {
                        effective: true,
                        ..Default::default()
                    },
                )
                .await?;
            Ok(
                json!({"id":doc.header.id,"state":doc.state[GLOBAL],"hash":doc.hash(GLOBAL),
                "operations":rows.iter().map(|r|&r.operation.id).collect::<Vec<_>>(),
                "sharedOperations":rows.iter().filter(|r|r.operation.action.scope!=ph_sdk::LOCAL).map(|r|&r.operation.id).collect::<Vec<_>>() }),
            )
        }
        "goals" => Ok(r
            .history(&key()?)
            .await?
            .streams
            .get(GLOBAL)
            .into_iter()
            .flatten()
            .filter_map(|op| op.action.input.get("goal").cloned())
            .collect()),
        "rows" => {
            let filter = OperationFilter::default();
            let rows = c.read().operations(&key()?, &filter).await?;
            Ok(rows
                .iter()
                .map(|r| {
                    let op = &r.operation;
                    json!({"id":op.id,"scope":op.action.scope,"type":op.action.kind,
                        "error":op.error,"hash":op.hash,"denied":op.denied_reason})
                })
                .collect())
        }
        "operations" => {
            let filter = OperationFilter::default();
            let rows = c.read().operations(&key()?, &filter).await?;
            Ok(json!(
                rows.iter().map(|row| &row.operation).collect::<Vec<_>>()
            ))
        }
        "import" => {
            let bytes = std::fs::read(field("path")?)?;
            Ok(json!(c.import_bytes(&bytes).await?.document.header.id))
        }
        "export" => {
            let bytes = c.export(&key()?).await?.encode()?;
            std::fs::write(field("path")?, bytes)?;
            Ok(Value::Null)
        }
        "delete" => Ok(json!(c.delete(&key()?, Propagation::Orphan).await?)),
        "purge" => {
            r.purge(field("id")?).await?;
            Ok(json!(r.marker(field("id")?).await?))
        }
        "marker" => Ok(json!(r.marker(field("id")?).await?)),
        "channels" => Ok(json!(
            sync.channels()
                .await?
                .iter()
                .map(|c| c.info())
                .collect::<Vec<_>>()
        )),
        "letters" => {
            let channel = sync.load(ph_sync::Role::Request, field("id")?).await?;
            Ok(json!(channel.dead_letters))
        }
        "sync" => {
            let peer: Peer = serde_json::from_value(req["peer"].clone())?;
            ensure!(
                peer.url.starts_with("http://127.0.0.1:"),
                "only local test instances"
            );
            // A debug build needs about 14 seconds for a late edit on a slow computer.
            let limit = Duration::from_secs(req["limit"].as_u64().unwrap_or(50));
            if let Some(since) = req["since"].as_i64() {
                let remote = peer.remote().since(since);
                let transport = peer.transport(rt)?;
                return Ok(json!(sync.sync(&remote, &transport, limit).await?));
            }
            Ok(json!(peer.sync(rt, sync, limit).await?))
        }
        _ => bail!("unknown control operation"),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut cfg = Config::default();
    cfg.node.examples = true;
    cfg.node.data_dir = dir.path().to_owned();
    cfg.server.port = 0;
    cfg.node.document_drive = std::env::args().any(|v| v == "--document-drive");
    cfg.authorization.purge_authorities = std::env::args()
        .skip(1)
        .filter(|v| {
            !v.starts_with("--renown-")
                && v != "--document-drive"
                && v != "--lab"
                && v != "--board"
                && v != "--intake"
                && v != "--decimals"
                && !v.starts_with("--bindings=")
        })
        .collect();
    for argument in std::env::args() {
        if let Some(params) = argument.strip_prefix("--renown-") {
            let (source, url) = params.split_once('=').context("missing authority url")?;
            ensure!(
                url.starts_with("http://127.0.0.1:"),
                "only local authority fixtures"
            );
            cfg.node.renown = Some(ph_runtime::Renown {
                cache_ttl_ms: 30_000,
                ..ph_runtime::Renown::new(serde_json::from_value(json!(source))?, url)
            });
            cfg.node.require_credentials = true;
            cfg.authorization.require_authenticated_caller = true;
        }
    }
    if let Some(actor) =
        std::env::args().find_map(|v| v.strip_prefix("--bindings=").map(str::to_owned))
    {
        cfg.node.actor = Some(actor);
        let (key, account) = cfg.node.identity()?;
        println!(
            "{}",
            json!({"owner":key.did(),"chain":account.chain_id,"network":account.network_id})
        );
        std::io::stdout().flush()?;
        let mut input = String::new();
        std::io::stdin().read_line(&mut input)?;
        let file = dir.path().join("issued.json");
        std::fs::write(&file, input)?;
        cfg.node.issued_credentials = vec![file];
        cfg.node.require_credentials = true;
    }
    let server = if std::env::args().any(|v| v == "--board") {
        let mut builder = ph_switchboard::Builder::new(cfg);
        for model in ph_sprint_example::board::models()? {
            builder = builder.model(model)?;
        }
        builder.start().await?
    } else if std::env::args().any(|v| v == "--decimals") {
        ph_switchboard::Builder::new(cfg)
            .model(ph_sprint_example::decimals::model()?)?
            .start()
            .await?
    } else if std::env::args().any(|v| v == "--intake") {
        ph_switchboard::Builder::new(cfg)
            .model(ph_examples::intake()?)?
            .start()
            .await?
    } else if std::env::args().any(|v| v == "--lab") {
        cfg.node.examples = false;
        cfg.node.system_models = false;
        ph_switchboard::Builder::new(cfg)
            .model(ph_examples::drive()?)?
            .model(ph_examples::sprint()?)?
            .model(ph_examples::ledger()?)?
            .start()
            .await?
    } else {
        let mut builder = ph_switchboard::Builder::new(cfg);
        // The control operation `dispatches` reads them.
        builder.runtime.reactor.store_dispatches = true;
        builder.start().await?
    };
    println!(
        "{}",
        json!({"url":format!("{}/graphql/r",server.url()),"did":server.app.runtime.key.did(),"address":server.app.runtime.account.address})
    );
    std::io::stdout().flush()?;
    // Blocking only this control thread leaves the Tokio serving threads live.
    for line in std::io::stdin().lock().lines() {
        let msg: Value = serde_json::from_str(&line?)?;
        let response = match command(&server, msg).await {
            Ok(data) => json!({"data":data}),
            Err(e) => json!({"error":format!("{e:#}")}),
        };
        println!("{response}");
        std::io::stdout().flush()?;
    }
    server.stop().await
}
