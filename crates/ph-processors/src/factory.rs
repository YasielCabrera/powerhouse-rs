//! TypeScript processor factories have one set of records per drive. Keep
//! admission, membership, backfill and checkpoints on the Rust side.
use crate::{Delivery, Result, Value, async_trait, json};
use anyhow::{Context, ensure};
use ph_drive::{CHILD, DRIVE};
use ph_sdk::{
    Document, DocumentKey, Filter, OperationFilter,
    reactor::{Row, event_row},
};
use std::collections::{BTreeMap, BTreeSet};

/// Host services are subject-bound. A factory sees only the documents its
/// host can read, even during initial replay and historical corrections.
#[cfg_attr(target_arch="wasm32",async_trait(?Send))]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
pub trait FactoryHost: Sync {
    fn app_key(&self) -> &str;
    async fn find(&self, filter: &Filter) -> Result<Vec<Document>>;
    async fn may_deliver(&self, row: &Row) -> Result<bool>;
    async fn snapshot(&self, key: &DocumentKey) -> Result<Option<Document>>;
    async fn get(&self, key: &DocumentKey) -> Result<Option<Document>>;
    async fn operations(&self, key: &DocumentKey, filter: &OperationFilter) -> Result<Vec<Row>>;
    async fn request(&self, payload: Value) -> Result<Value>;
}

pub struct DriveFactory {
    types: BTreeSet<String>,
    opened: u64,
    app: String,
}
impl DriveFactory {
    pub fn new(options: &Value) -> Result<Self> {
        let types = options
            .get("driveTypes")
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()?
            .unwrap_or_else(|| {
                BTreeSet::from([
                    DRIVE.to_owned(),
                    ph_sdk::system_models::document_drive::ID.to_owned(),
                ])
            });
        let app = options["processorApp"].as_str().unwrap_or("switchboard");
        ensure!(
            matches!(app, "connect" | "switchboard") && !types.is_empty(),
            "invalid processor host"
        );
        Ok(Self {
            types,
            opened: 0,
            app: app.into(),
        })
    }
    pub fn installed_at(&mut self, ordinal: u64) {
        self.opened = ordinal;
    }
    pub fn initial(&self) -> Value {
        json!({"installedAt":self.opened,"positions":{},"last":0,"deliveries":0})
    }
    /// Reattach the records of approved drives on restart. A new guest
    /// cannot clear or purge previously derived data without these hooks.
    pub async fn prepare(&self, ctx: &dyn FactoryHost) -> Result<()> {
        for kind in &self.types {
            for drive in ctx
                .find(&Filter {
                    document_type: Some(kind.clone()),
                    include_deleted: true,
                    ..Default::default()
                })
                .await?
            {
                ctx.request(
                    json!({"method":"openDrive","app":self.app,"key":ctx.app_key(),
                  "drive":drive.as_ph_document()["header"]}),
                )
                .await?;
            }
        }
        Ok(())
    }
    async fn drives(
        &self,
        ctx: &dyn FactoryHost,
        key: &DocumentKey,
        state: &Value,
    ) -> Result<Vec<Document>> {
        let mut matches = BTreeMap::new();
        let mut parents = BTreeMap::<String, Vec<String>>::new();
        let mut drives = BTreeMap::new();
        for kind in &self.types {
            for doc in ctx
                .find(&Filter {
                    document_type: Some(kind.clone()),
                    branch: Some(key.branch.clone()),
                    ..Default::default()
                })
                .await?
            {
                for e in &doc.relationships {
                    if matches!(e.relationship_type.as_str(), "child" | CHILD) {
                        parents
                            .entry(e.target_id.clone())
                            .or_default()
                            .push(doc.header.id.clone());
                    }
                }
                drives.insert(doc.header.id.clone(), doc);
            }
        }
        let mut pending = vec![key.document_id.clone()];
        let mut seen = BTreeSet::new();
        while let Some(id) = pending.pop() {
            if !seen.insert(id.clone()) {
                continue;
            }
            if let Some(items) = parents.get(&id) {
                pending.extend(items.iter().cloned());
            }
            if let Some(doc) = drives.get(&id) {
                matches.insert(id, doc.clone());
            }
        }
        // A delete may have removed the link before its command reaches the
        // feed. A previously delivered document still owes a terminal event.
        if let Some(entries) = state["positions"].as_object() {
            for drive in drives.values() {
                let k = drive.key().storage_key();
                if entries
                    .get(&k)
                    .and_then(|v| v.get(&key.document_id))
                    .is_some()
                {
                    matches.insert(drive.header.id.clone(), drive.clone());
                }
            }
        }
        Ok(matches.into_values().collect())
    }

    async fn send(
        &self,
        ctx: &dyn FactoryHost,
        drive: &Document,
        row: &Row,
        replay: bool,
        installed: u64,
    ) -> Result<u64> {
        let mut item = json!(row);
        ph_wire::expand_signatures(&mut item["operation"]["action"])?;
        let request = json!({"method":"deliver","drive":drive.as_ph_document()["header"],
            "app":self.app,"key":ctx.app_key(),"row":item,"replay":replay,"installedAt":installed,"deliveryId":format!("{}:{}",drive.header.id,row.context.ordinal)});
        let result = ctx.request(request).await?;
        result.as_u64().context("invalid delivery count")
    }

    pub async fn process(
        &self,
        ctx: &dyn FactoryHost,
        delivery: &Delivery,
        state: &mut Value,
    ) -> Result<()> {
        let Some(event) = &delivery.event else {
            let id = &delivery.key.document_id;
            let entries = state["positions"]
                .as_object_mut()
                .context("missing processor cursor")?;
            for last in entries.values_mut() {
                if let Some(last) = last.as_object_mut() {
                    last.remove(id);
                }
            }
            entries.remove(&delivery.key.storage_key());
            ctx.request(json!({"method":"purgeProcessor","id":id}))
                .await?;
            return Ok(());
        };
        let row = event_row(event)?;
        if !ctx.may_deliver(&row).await? {
            return Ok(());
        }
        let current = event.ordinal;
        let installed = state["installedAt"]
            .as_u64()
            .context("missing processor install boundary")?;
        let last = state["last"].as_u64().unwrap_or_default();
        if last >= current {
            state["positions"] = json!({});
        }
        state["last"] = json!(current);
        let action = &row.operation.action;
        let link = matches!(
            action.input["relationshipType"].as_str(),
            Some("child" | CHILD)
        ) && row.operation.error.is_none()
            && row.operation.denied_reason.is_none();
        let mut drives = self
            .drives(
                ctx,
                &delivery.key,
                if action.kind == "DELETE_DOCUMENT" {
                    state
                } else {
                    &Value::Null
                },
            )
            .await?;
        if self.types.contains(&row.context.document_type)
            && !drives.iter().any(|d| d.key() == delivery.key)
            && let Some(doc) = ctx.snapshot(&delivery.key).await?
        {
            drives.push(doc);
        }
        for drive in drives {
            let k = drive.key().storage_key();
            let target = action.input["targetId"].as_str();
            let mut sent = 0;
            if link
                && action.kind == "ADD_RELATIONSHIP"
                && let Some(id) = target
            {
                let child = DocumentKey::new(id, &delivery.key.branch);
                let after = state["positions"][&k][id].as_u64().unwrap_or_default();
                if ctx.get(&child).await?.is_some() {
                    let mut rows = ctx.operations(&child, &OperationFilter::default()).await?;
                    rows.sort_by_key(|r| r.context.ordinal);
                    for old in rows
                        .into_iter()
                        .filter(|r| r.context.ordinal > after && r.context.ordinal < current)
                    {
                        sent += self.send(ctx, &drive, &old, true, installed).await?;
                        state["positions"][&k][id] = json!(old.context.ordinal);
                    }
                }
            }
            // The first-install barrier is durable. On restart a record that
            // starts at "current" must still receive edits made while offline.
            sent += self
                .send(ctx, &drive, &row, current <= self.opened, installed)
                .await?;
            state["deliveries"] = json!(state["deliveries"].as_u64().unwrap_or_default() + sent);
            state["positions"][&k][&delivery.key.document_id] = json!(current);
            if action.kind == "DELETE_DOCUMENT"
                && let Some(entries) = state["positions"][&k].as_object_mut()
            {
                entries.remove(&delivery.key.document_id);
            }
        }
        Ok(())
    }
}
