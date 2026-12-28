//! A factory with one processor for each drive, which writes down what it gets.
#![allow(dead_code, reason = "each test file uses its own part")]
use ph_processors::{
    Commit, Delivery, DriveFactory, FactoryHost, Processor, Result, Runner, Succession, Value,
    async_trait, json,
};
use ph_sdk::{Action, Client, DOCUMENT, DocumentKey, Reactor, Relationship};
use ph_store::Store;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

pub const FILE: &str = ph_examples::SPRINT;

pub type Log = Arc<Mutex<Vec<Value>>>;

pub struct Every {
    name: &'static str,
    driver: DriveFactory,
    log: Log,
    /// What the factory returns for each drive.
    record: Value,
}
#[async_trait]
impl Processor for Every {
    fn name(&self) -> &str {
        self.name
    }
    fn revision(&self) -> &str {
        self.record["revision"].as_str().unwrap_or("1")
    }
    fn succession(&self) -> Succession {
        match self.record["succession"].as_str() {
            Some("continue") => Succession::Continue,
            Some("rebuild") => Succession::Rebuild,
            _ => Succession::Refuse,
        }
    }
    fn initial(&self) -> Value {
        self.driver.initial()
    }
    async fn process(&self, _: &Delivery, _: &mut Value, _: &mut Commit) -> Result<()> {
        unreachable!("a factory delivers per drive")
    }
    fn factory(&self) -> Result<Option<Box<dyn FactoryHost + '_>>> {
        Ok(Some(Box::new(Guest(self))))
    }
    async fn clear(&self, _: &mut Commit) -> Result<()> {
        if self.succession() == Succession::Refuse {
            return Ok(());
        }
        let line = json!({"method":"clear","rows":[]});
        self.log.lock().unwrap().push(line);
        anyhow::ensure!(self.record["clear"] != "fails", "the tables are locked");
        Ok(())
    }
}
struct Guest<'a>(&'a Every);
#[async_trait]
impl FactoryHost for Guest<'_> {
    fn factory(&self) -> &DriveFactory {
        &self.0.driver
    }
    fn describe(&self) -> Result<Value> {
        Ok(json!({}))
    }
    fn on_demand(&self) -> Option<String> {
        self.0.record["onDemand"].as_str().map(str::to_owned)
    }
    fn positions(&self) -> bool {
        self.0.record["positions"] == true
    }
    async fn request(&self, payload: Value, _: Duration) -> Result<Value> {
        if payload["method"] == "openDrive" {
            if self.on_demand().is_some() {
                let drive = &payload["drive"]["id"];
                let line = json!({"method":"openDrive","drive":drive,"rows":[]});
                self.0.log.lock().unwrap().push(line);
            }
            if self.0.record["failsFor"] == payload["drive"]["id"] {
                return Ok(json!({"error":"the factory threw"}));
            }
            return Ok(json!({"records":[self.0.record]}));
        }
        let conflicts = {
            let mut log = self.0.log.lock().unwrap();
            let line = json!({"method":"conflict","rows":[]});
            let before = log.iter().filter(|call| **call == line).count() as u64;
            let more = self.0.record["conflicts"].as_u64().unwrap_or(0) > before;
            if more {
                log.push(line);
            }
            more
        };
        if conflicts {
            return Ok(json!({"error":"could not serialize","conflict":true}));
        }
        let calls = self.0.log.lock().unwrap().len() as u64;
        anyhow::ensure!(self.0.record["stopAt"] != calls, "the host stopped");
        let rows = payload["rows"].as_array().into_iter().flatten();
        let rows: Vec<_> = rows
            .map(|row| {
                let kind = &row["operation"]["action"]["type"];
                json!([
                    row["context"]["documentId"],
                    kind,
                    row["operation"]["index"]
                ])
            })
            .collect();
        self.0.log.lock().unwrap().push(json!({
            "method":payload["method"],"drive":payload["drive"]["id"],
            "purged":payload["purged"],"rows":rows,"position":payload["position"],
        }));
        Ok(json!({}))
    }
}
pub fn runner(name: &'static str, reactor: &Reactor, log: &Log) -> Result<Runner> {
    runner_with(name, reactor, log, json!({}))
}
/// `record` has the options of the processor, such as its filter. With
/// `stopAt`, the host is gone after so many calls. With `onDemand`, the
/// identity of its code, it should start only for work, and the log also tells
/// when the factory ran. The factory throws for the drive in `failsFor`. With `positions`, it keeps them with its rows.
/// The first `conflicts` calls end with a conflict in its tables.
/// `revision` and `succession` are those of the processor, and the log then
/// also tells about a `clear`.
pub fn runner_with(
    name: &'static str,
    reactor: &Reactor,
    log: &Log,
    record: Value,
) -> Result<Runner> {
    Runner::new(reactor.clone(), every(name, log, record)?)
}
pub fn every(name: &'static str, log: &Log, mut record: Value) -> Result<Every> {
    record["slot"] = json!("0");
    record["clearable"] = json!(true);
    record["shares"] = json!(["0"]);
    Ok(Every {
        name,
        driver: DriveFactory::new(&Value::Null)?,
        log: log.clone(),
        record,
    })
}
pub fn client(store: Arc<dyn Store>) -> Result<Client> {
    let mut registry = ph_examples::registry()?;
    ph_sdk::system_models::register(&mut registry)?;
    registry.register(ph_sdk::system_models::document_drive::model()?)?;
    let reactor = Reactor::builder(registry).store(store).build()?;
    Ok(Client::new(reactor))
}
pub fn link(kind: &str, from: &DocumentKey, to: &DocumentKey) -> Action {
    let edge = Relationship::new(from, &to.document_id, ph_drive::CHILD);
    edge.action(&format!("{kind}_RELATIONSHIP"))
}
pub async fn delete(client: &Client, key: &DocumentKey) -> Result<()> {
    let input = json!({"documentId":key.document_id});
    let action = Action::scoped(DOCUMENT, "DELETE_DOCUMENT", input);
    let job = client.reactor().execute(key, vec![action]).await?;
    job.ensure_applied()?;
    Ok(())
}
pub fn goal(goal: impl ToString) -> Action {
    Action::new("SET_GOAL", json!({"goal":goal.to_string()}))
}
/// What the processor of a drive got: document, action type and index.
pub fn received(log: &Log, drive: &DocumentKey) -> Vec<Value> {
    let log = log.lock().unwrap();
    let own = log.iter().filter(|call| call["drive"] == drive.document_id);
    own.flat_map(|call| call["rows"].as_array().unwrap().clone())
        .collect()
}
