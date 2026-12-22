//! Black-box JSON Lines adapter. Expectations belong to the controller.
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use ph_reactor::{OperationFilter, Reactor, check_signature};
use ph_store_sqlite::SqliteStore;
use ph_sync::{
    Envelope, Manifest, Page, Poll, Remote, Role, SyncManager, Touch, Touched, Transport,
};
use ph_wire::DocumentKey;
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Default)]
struct Wire {
    next: Option<Page>,
    polls: Vec<Poll>,
    pushed: usize,
}
#[derive(Default)]
struct Peer(Mutex<Wire>);

#[async_trait]
impl Transport for Peer {
    async fn touch(&self, _: Touch) -> Result<Touched> {
        Ok(Touched {
            success: true,
            ack_ordinal: 0,
            manifest: Some(Manifest::new(1, None)),
        })
    }
    async fn poll(&self, input: Poll) -> Result<Page> {
        let mut wire = self.0.lock().unwrap();
        let mut page = wire.next.take().unwrap_or(Page {
            ack_ordinal: 0,
            has_more: false,
            envelopes: vec![],
            dead_letters: vec![],
            manifest_revision: None,
            peer_manifest_revision: None,
        });
        // Recorded signed envelopes are immutable. The transport negotiates
        // revisions for the current processes, including after a restart.
        page.manifest_revision = Some(Manifest::new(1, None).revision);
        page.peer_manifest_revision = input.manifest_revision.clone();
        wire.polls.push(input);
        Ok(page)
    }
    async fn push(&self, envelopes: Vec<Envelope>, _: Option<String>) -> Result<bool> {
        self.0.lock().unwrap().pushed += envelopes.iter().map(|e| e.rows().len()).sum::<usize>();
        bail!("fixture peer saw an unexpected write")
    }
}

struct Driver {
    reactor: Reactor,
    manager: SyncManager,
    remote: Remote,
    peer: Peer,
    key: DocumentKey,
}
impl Driver {
    async fn open(req: &Value, resume: bool) -> Result<Self> {
        ensure!(
            req["case"] == "ledger-01" && req["seed"] == 7,
            "unsupported case or seed"
        );
        ensure!(
            req["definition"] == *ph_examples::ledger()?.definition(),
            "definition mismatch"
        );
        let path = PathBuf::from(std::env::var("PH_CASE_STORE")?).join("replica.sqlite");
        ensure!(
            path.is_file() == resume,
            "reset requires a fresh store and resume requires an existing one"
        );
        let store = Arc::new(SqliteStore::open(&path).await?);
        let reactor = Reactor::builder(ph_examples::registry()?)
            .store(store)
            .build()?;
        reactor.recover().await?;
        let manager = SyncManager::new(reactor.clone());
        manager.recover().await?;
        let key = DocumentKey::main(req["documentId"].as_str().context("documentId")?);
        let remote = Remote::drive("p1", "contract").only(vec![key.document_id.clone()]);
        if resume {
            manager.load(Role::Request, &remote.id).await?;
        } else {
            manager.register(&remote, None).await?;
            ensure!(
                reactor.history(&key).await?.streams.is_empty(),
                "reset was not empty"
            );
        }
        Ok(Self {
            reactor,
            manager,
            remote,
            key,
            peer: Peer::default(),
        })
    }
    async fn exchange(&self) -> Result<()> {
        self.manager
            .sync(&self.remote, &self.peer, Duration::from_secs(5))
            .await?;
        Ok(())
    }
    async fn deliver(&self, req: &Value) -> Result<Value> {
        let page: Page = serde_json::from_value(req["page"].clone())?;
        let checks = page
            .envelopes
            .iter()
            .flat_map(|e| e.rows())
            .map(|r| check_signature(&r.context.key(), &r.operation.action, None).is_ok())
            .collect::<Vec<_>>();
        self.peer.0.lock().unwrap().next = Some(page);
        let mut events = self.reactor.subscribe();
        self.exchange().await?;
        while let Ok(event) = events.try_recv() {
            if let ph_reactor::Event::SignatureRefused {
                code,
                path,
                action_id,
                ..
            } = event
            {
                return Ok(
                    json!({"validation":"rejected","signatureChecks":checks,"errorClass":"InvalidSignatureError",
                    "route":"SIGNATURE_REFUSED","code":code,"path":path,"actionId":action_id}),
                );
            }
        }
        Ok(json!({"validation":"accepted","signatureChecks":checks}))
    }
    async fn observe(&self) -> Result<Value> {
        // Always require the implementation to send its actual next poll.
        self.exchange().await?;
        let view = self.reactor.local();
        let doc = view.get(&self.key).await?;
        let mut history = vec![];
        let mut invalid = false;
        if doc.is_some() {
            for row in view
                .operations(
                    &self.key,
                    &OperationFilter {
                        effective: true,
                        ..Default::default()
                    },
                )
                .await?
            {
                let op = row.operation;
                invalid |= op.action.kind == "ADD_ENTRY"
                    && op.action.input["points"] == 3
                    && op.error.is_none()
                    && op.denied_reason.is_none();
                history.push(json!({"type":op.action.kind,"operationId":op.id,"actionId":op.action.id,
                  "scope":op.action.scope,"index":op.index,"error":op.error,"deniedReason":op.denied_reason}));
            }
        }
        let channel = self.manager.load(Role::Request, &self.remote.id).await?;
        let info = channel.info();
        // The contract counts operations that wait. This port also lists a
        // refused signature for its operator, and `deliver` returns that event.
        let letters = channel.dead_letters.iter();
        let refused = letters
            .filter(|letter| letter.error_type != "SIGNATURE_INVALID")
            .count();
        let peer = self.peer.0.lock().unwrap();
        let poll = peer.polls.last().context("missing poll")?;
        ensure!(
            poll.outbox_ack == info.progress.processed,
            "poll position differs from durable cursor"
        );
        Ok(json!({
            "state":doc.as_ref().map(|d|&d.state["global"]),"hash":doc.as_ref().map(|d|d.hash("global")),
            "history":history,"received":poll.outbox_ack,"seen":poll.outbox_latest,
            "acked":info.progress.acknowledged,"pending":info.pending,"pushed":peer.pushed,
            "refused":refused,"invalidEffect":invalid
        }))
    }
}

async fn handle(driver: &mut Option<Driver>, req: &Value) -> Result<Value> {
    match req["op"].as_str().context("op")? {
        op @ ("reset" | "resume") => {
            ensure!(driver.is_none(), "driver already running");
            *driver = Some(Driver::open(req, op == "resume").await?);
            Ok(
                json!({"implementation":"powerhouse-rs","revision":env!("CARGO_PKG_VERSION"),
                "backend":"SQLite","runtime":"native","signaturePolicy":"enforce","store":req["store"]}),
            )
        }
        "deliver" => {
            driver
                .as_ref()
                .context("call reset or resume")?
                .deliver(req)
                .await
        }
        "observe" => {
            driver
                .as_ref()
                .context("call reset or resume")?
                .observe()
                .await
        }
        _ => bail!("unknown controller operation"),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut driver = None;
    for line in io::stdin().lines() {
        let req: Value = serde_json::from_str(&line?)?;
        let mut response = match handle(&mut driver, &req).await {
            Ok(data) => data,
            Err(err) => json!({"driverError":format!("{err:#}")}),
        };
        response["step"] = req["step"].clone();
        println!("{response}");
        io::stdout().flush()?;
    }
    Ok(())
}
