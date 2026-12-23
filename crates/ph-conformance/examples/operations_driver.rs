//! The Rust driver for the `operations` profile of the contract kit. A real
//! Reactor signs, stores and replays every operation. No expected result is
//! linked into this program. The Node host runs the model of the unusual
//! reducers, because a Rust reducer can not throw a value or return
//! `undefined`.
use anyhow::{Context, Result, bail, ensure};
use ph_reactor::{
    Action, Admission, DocumentKey, Event, Job, OperationFilter, Reactor, Row, Subject,
};
use ph_sdk::Client;
use ph_wire::{Coordinates, Fault, Operation};
use serde_json::{Map, Value, json};
use std::{
    io::{self, BufRead, Write},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const SCOPES: [&str; 3] = [ph_sdk::DOCUMENT, ph_sdk::GLOBAL, ph_sdk::LOCAL];

fn start() -> Result<Client> {
    let mut registry = ph_examples::registry()?;
    ph_system_models::register(&mut registry)?;
    registry.register_all([ph_system_models::document_drive::model()?])?;
    registry.register_all(ph_model_js::load("./interop/reducers.ts", "Reducers")?)?;
    Ok(Client::new(Reactor::memory(registry)?))
}
fn now() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64)
}
fn field<'a>(value: &'a Value, name: &str) -> Result<&'a str> {
    value[name]
        .as_str()
        .with_context(|| format!("missing {name}"))
}
/// The stored form of an operation, as every peer compares it.
fn observed(operation: &Operation) -> Value {
    // The document scope has no state of a model to hash.
    let hashed = operation.action.scope != ph_sdk::DOCUMENT;
    json!({"type":operation.action.kind,"error":operation.error,
        "hash":hashed.then_some(&operation.hash)})
}

struct Driver {
    client: Client,
    key: DocumentKey,
    kind: String,
    began: u64,
    clock: u64,
}
impl Driver {
    fn new() -> Result<Self> {
        Ok(Self {
            client: start()?,
            key: DocumentKey::main(""),
            kind: String::new(),
            began: 0,
            clock: 0,
        })
    }
    /// Store rows of a peer, and wait until they can be read.
    async fn ingest(&self, rows: &[Row]) -> Result<Job> {
        let reactor = self.client.reactor();
        let job = reactor.ingest("peer", rows).await?;
        reactor.handle(&job.id).await?.readable().await
    }
    async fn rows(&self, effective: bool) -> Result<Vec<Row>> {
        let filter = OperationFilter {
            effective,
            ..Default::default()
        };
        self.client.read().operations(&self.key, &filter).await
    }
    fn row(&self, key: &DocumentKey, operation: Operation) -> Row {
        Row {
            context: Coordinates {
                document_id: key.document_id.clone(),
                document_type: self.kind.clone(),
                scope: operation.action.scope.clone(),
                branch: key.branch.clone(),
                ordinal: 1,
            },
            operation,
        }
    }
    /// Run a job and say why it was refused, or what it stored for its last
    /// action.
    async fn settle(&self, last: &Action, job: impl Future<Output = Result<Job>>) -> Result<Value> {
        let mut events = self.client.reactor().subscribe();
        let result = job.await.and_then(|job| job.ensure_success());
        let mut refused = None;
        while let Ok(event) = events.try_recv() {
            if let Event::SignatureRefused { code, .. } = event {
                refused = Some(code.to_string());
            }
        }
        if let (None, Err(error)) = (&refused, result) {
            let text = format!("{error:#}");
            refused = Some(if Fault::EXCESSIVE_RESHUFFLE.caused(&error) {
                "EXCESSIVE_RESHUFFLE".into()
            } else if text.contains("BigInt") {
                "NOT_JSON".into()
            } else {
                return Err(error);
            });
        }
        if refused.is_some() {
            return Ok(json!({"refused":refused,"error":null,"hash":null}));
        }
        let rows = self.rows(false).await?;
        let mut rows = rows.iter().rev().map(|row| &row.operation);
        let stored = rows
            .find(|operation| operation.action.id == last.id)
            .context("nothing was stored")?;
        let stored = observed(stored);
        Ok(json!({"refused":null,"error":stored["error"],"hash":stored["hash"]}))
    }
    async fn state(&self) -> Result<Value> {
        let document = self.client.read().require(&self.key).await?;
        Ok(json!({"global":document.state["global"],"local":document.state["local"]}))
    }
    async fn history(&self) -> Result<Value> {
        let rows = self.rows(true).await?;
        let of = |scope: &str| -> Value {
            rows.iter()
                .map(|row| &row.operation)
                .filter(|operation| operation.action.scope == scope)
                .map(observed)
                .collect()
        };
        let scopes = SCOPES.map(|scope| (scope.to_owned(), of(scope)));
        Ok(Map::from_iter(scopes).into())
    }
    fn actions(&mut self, request: &Value) -> Result<Vec<Action>> {
        let requested = request["actions"].as_array().context("missing actions")?;
        requested
            .iter()
            .map(|value| {
                // Two equal times would be sorted by the random ID.
                self.clock = now()?.max(self.clock + 1);
                let offset = value["offset"].as_u64();
                let time = offset.map_or(self.clock, |offset| self.began + offset);
                let mut action = Action::scoped(
                    field(value, "scope")?,
                    field(value, "type")?,
                    value["input"].clone(),
                );
                action.timestamp_utc_ms = ph_wire::millis_iso(time as i64)?;
                Ok(action)
            })
            .collect()
    }
    async fn handle(&mut self, request: &Value) -> Result<Value> {
        let op = field(request, "op")?;
        match op {
            "open" => {
                self.kind = field(request, "documentType")?.into();
                let version = request["version"].as_u64().context("missing version")?;
                let creation = Default::default();
                let created = self
                    .client
                    .create_at(&self.kind, Some(version as u32), creation)
                    .await?;
                self.key = DocumentKey::main(&created.document().await?.header.id);
                self.began = now()?;
                self.clock = self.began;
                self.state().await
            }
            "execute" => {
                let actions = self.actions(request)?;
                while now()? <= self.clock {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                let last = actions.last().context("missing actions")?.clone();
                let job = async {
                    self.client
                        .execute(&self.key, actions)
                        .await?
                        .readable()
                        .await
                };
                self.settle(&last, job).await
            }
            "receive" => {
                let mut rows = vec![];
                for mut action in self.actions(request)? {
                    let identity = self.client.reactor().identity();
                    identity.sign(&self.key.document_id, &mut action, "")?;
                    rows.push(self.row(&self.key, Operation::new(&self.key, action)));
                }
                let last = rows.last().context("missing actions")?;
                self.settle(&last.operation.action, self.ingest(&rows))
                    .await
            }
            "submit" | "load" => {
                self.key = DocumentKey::main(field(request, "documentId")?);
                self.kind = field(request, "documentType")?.into();
                let operation: Operation = serde_json::from_value(request["operation"].clone())?;
                let action = operation.action.clone();
                let created = action.input["documentId"].as_str();
                let key = created.map_or(self.key.clone(), DocumentKey::main);
                if op == "load" {
                    let rows = [self.row(&key, operation)];
                    return self.settle(&action, self.ingest(&rows)).await;
                }
                let caller = Admission::Client(Subject::default());
                let job = async {
                    let reactor = self.client.reactor();
                    let actions = vec![action.clone()];
                    let handle = reactor.submit_as(&key, actions, caller).await?;
                    handle.readable().await
                };
                self.settle(&action, job).await
            }
            "state" => self.state().await,
            "history" => self.history().await,
            "listing" => {
                let listing = self.client.drive(&self.key).listing().await?;
                let nodes = listing.list(None, None);
                Ok(nodes
                    .iter()
                    .map(|n| {
                        json!({"id":n.id,"name":n.name,"kind":n.kind,"parentFolder":n.parent_folder})
                    })
                    .collect())
            }
            "replicate" => {
                let mut other = Self::new()?;
                other.key = self.key.clone();
                for rows in self
                    .rows(false)
                    .await?
                    .chunk_by(|a, b| a.operation.action.scope == b.operation.action.scope)
                {
                    other.ingest(rows).await?.ensure_success()?;
                }
                Ok(json!({"state":other.state().await?,"history":other.history().await?}))
            }
            _ => bail!("unknown request {op}"),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut driver = Driver::new()?;
    let mut out = io::stdout().lock();
    for line in io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        ensure!(request["step"].is_u64(), "missing step number");
        let mut reply = match driver.handle(&request).await {
            Ok(value) => json!({"value":value}),
            Err(error) => json!({"driverError":format!("{error:#}")}),
        };
        reply["step"] = request["step"].clone();
        writeln!(out, "{reply}")?;
        out.flush()?;
    }
    Ok(())
}
