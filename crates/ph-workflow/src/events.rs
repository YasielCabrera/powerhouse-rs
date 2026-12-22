//! The three Reactor triggers are fed from committed operations. A trigger
//! only admits work to the durable journal. No piece runs in the feed reader.
use crate::{Engine, Result, Trigger, Value, async_trait, digest, json, pieces::Access};
use anyhow::{Context, ensure};
use ph_api::RequestContext;
use ph_extensions::{Delivery, Processor};
use ph_sdk::{DOCUMENT, DocumentKey, Filter, GLOBAL, reactor::event_row};
use ph_store::Commit;
use std::sync::Arc;

pub(crate) const REACTOR: &str = "@powerhousedao/piece-reactor";
const LIFECYCLE: &str = "workflow.document.lifecycle";
const INSTALL: &str = "workflow.document.registration";

pub(crate) fn kind(t: &Trigger) -> bool {
    t.piece_name == REACTOR
        && matches!(
            t.trigger_name.as_str(),
            "document-event" | "document-created" | "document-deleted"
        )
}
/// The documents that the payload of a trigger names.
pub(crate) fn documents(payload: &Value) -> impl Iterator<Item = String> {
    ["documentId", "driveId"]
        .into_iter()
        .filter_map(|name| Some(payload[name].as_str()?.to_owned()))
}
fn accepts(filter: &Value, name: Option<&str>) -> bool {
    if let Some(single) = filter.as_str() {
        return single.is_empty() || Some(single) == name;
    }
    let Some(list) = filter.as_array() else {
        return true;
    };
    !list.iter().any(Value::is_string)
        || list
            .iter()
            .filter_map(Value::as_str)
            .any(|s| Some(s) == name)
}
struct Feed {
    name: String,
    flow: String,
    trigger: Trigger,
    access: Access,
    engine: Engine,
    installed: u64,
}
impl Engine {
    pub async fn document_triggers(&self) -> Result<Vec<Arc<dyn Processor>>> {
        let mut list = vec![];
        for flow in self.flows.values() {
            let Some(t) = flow.definition.trigger.as_ref().filter(|t| kind(t)) else {
                continue;
            };
            let block = self
                .piece_triggers
                .get(&(
                    t.piece_name.clone(),
                    t.piece_version.clone(),
                    t.trigger_name.clone(),
                ))
                .context("install the Reactor piece before enabling document triggers")?;
            ensure!(
                block.descriptor["requireReactor"] == "read",
                "invalid Reactor trigger declaration"
            );
            let name = format!("workflow:{}", digest(&(&flow.id, t))?);
            let registered = self.store.get(INSTALL, &name).await?;
            let installed = if let Some(old) = registered.value {
                old.as_u64().context("invalid trigger registration")?
            } else {
                let start = self.store.head().await?;
                let mut batch = Commit::default();
                batch
                    .guard(INSTALL, &name, registered.revision)
                    .put(INSTALL, &name, json!(start));
                self.store.commit(batch).await?;
                start
            };
            let feed = Feed {
                name,
                flow: flow.id.clone(),
                trigger: t.clone(),
                access: block.access.clone(),
                engine: self.clone(),
                installed,
            };
            list.push(Arc::new(feed) as Arc<dyn Processor>);
        }
        Ok(list)
    }
}

const DOCUMENT_DRIVE: &str = ph_sdk::system_models::document_drive::ID;

impl Feed {
    async fn fire(&self, id: &str, payload: Value) -> Result<()> {
        if self.engine.parked().await?.contains(&self.flow) {
            return Ok(());
        }
        let key = format!("reactor/{}/{}", self.trigger.trigger_name, id);
        if self.engine.delivered(&self.flow, &key).await? {
            return Ok(());
        }
        self.engine.fire(&self.flow, &key, payload.clone()).await?;
        self.engine.previews.deliver(&self.flow, payload);
        Ok(())
    }
    async fn parent(
        &self,
        ctx: &RequestContext,
        key: &DocumentKey,
    ) -> Result<(Option<String>, Option<String>)> {
        let mut linked = None;
        for link in ctx.sources(key).await? {
            if !matches!(link.relationship_type.as_str(), "child" | "drive/child") {
                continue;
            }
            let source = DocumentKey::new(&link.source_id, &key.branch);
            let Some(drive) = ctx.get_bare(&source).await? else {
                continue;
            };
            let folder = link.metadata["parentFolderId"].as_str().map(str::to_owned);
            match drive.header.document_type.as_str() {
                ph_sdk::system_models::DRIVE => return Ok((Some(drive.header.id), folder)),
                DOCUMENT_DRIVE => {
                    linked.get_or_insert((Some(drive.header.id), folder));
                }
                _ => (),
            }
        }
        if let Some(parent) = linked {
            return Ok(parent);
        }
        // The state of this model can name a file without a relationship.
        let filter = Filter {
            branch: Some(key.branch.clone()),
            document_type: Some(DOCUMENT_DRIVE.into()),
            ..Default::default()
        };
        for doc in ctx.find(&filter).await? {
            if let Some(file) = doc.state[GLOBAL]["nodes"]
                .as_array()
                .and_then(|a| a.iter().find(|f| f["id"] == key.document_id))
            {
                return Ok((
                    Some(doc.header.id),
                    file["parentFolder"].as_str().map(str::to_owned),
                ));
            }
        }
        Ok((None, None))
    }
}
#[async_trait]
impl Processor for Feed {
    fn name(&self) -> &str {
        &self.name
    }
    fn accepts(&self, _ty: &str, scope: &str) -> bool {
        if self.trigger.trigger_name == "document-event" {
            scope == GLOBAL
        } else {
            matches!(scope, DOCUMENT | GLOBAL)
        }
    }
    async fn process(
        &self,
        delivery: &Delivery,
        _state: &mut Value,
        batch: &mut Commit,
    ) -> Result<()> {
        let Some(event) = &delivery.event else {
            self.engine
                .forget_document(&self.flow, &delivery.key.document_id)
                .await?;
            batch.delete(LIFECYCLE, digest(&(&self.name, &delivery.key.document_id))?);
            return Ok(());
        };
        if event.ordinal <= self.installed {
            return Ok(());
        }
        let row = event_row(event)?;
        let op = &row.operation;
        if op.error.is_some() || op.denied_reason.is_some() {
            return Ok(());
        }
        let action = op.action.kind.as_str();
        let input = &op.action.input;
        let ty = row.context.document_type.as_str();
        let config = &self.trigger.config;
        let kind = self.trigger.trigger_name.as_str();
        let key = &delivery.key;
        let at = json!({"index":op.index,"timestampUtcMs":op.timestamp_utc_ms});
        if kind == "document-event" {
            if !(accepts(&config["actionType"], Some(action))
                && accepts(&config["documentId"], Some(&key.document_id))
                && accepts(&config["documentType"], Some(ty)))
            {
                return Ok(());
            }
            let ctx = self.access.authorize(&self.flow, false).await?;
            if !ctx.may_deliver(&row).await? {
                return Ok(());
            }
            let payload = json!({"documentId":key.document_id,"documentType":ty,"branch":key.branch,
                "scope":event.stream.scope,"action":{"type":action,"input":input},"operation":at});
            let id = digest(&(key, &op.id))?;
            return self.fire(&id, payload).await;
        }
        let drive = matches!(ty, "powerhouse/document-drive" | "powerhouse/reactor-drive");
        let link = drive
            && matches!(
                input["relationshipType"].as_str(),
                Some("child" | "drive/child")
            );
        let created = kind == "document-created";
        let on_document = matches!(
            (action, created),
            ("CREATE_DOCUMENT", true) | ("DELETE_DOCUMENT", false)
        );
        let on_node = drive
            && matches!(
                (action, created),
                ("ADD_FILE", true) | ("DELETE_NODE", false)
            );
        let on_edge = link
            && matches!(
                (action, created),
                ("ADD_RELATIONSHIP", true) | ("REMOVE_RELATIONSHIP", false)
            );
        if !on_document && !on_node && !on_edge {
            return Ok(());
        }
        let ctx = self.access.authorize(&self.flow, false).await?;
        if !ctx.may_deliver(&row).await? {
            return Ok(());
        }
        let id = if on_document {
            Some(key.document_id.as_str())
        } else if on_edge {
            input["targetId"].as_str()
        } else {
            input["id"].as_str()
        };
        let Some(id) = id else { return Ok(()) };
        let mark = digest(&(&self.name, id))?;
        if self
            .engine
            .store
            .get(LIFECYCLE, &mark)
            .await?
            .value
            .is_some()
        {
            return Ok(());
        }
        let mut name = input["name"].as_str().map(str::to_owned);
        let (document_type, drive_id, parent) = if on_document {
            let (drive, parent) = self.parent(&ctx, key).await?;
            (Some(ty.to_owned()), drive, parent)
        } else {
            let target = DocumentKey::new(id, &key.branch);
            let Some(target) = ctx.processor_document(&target, None).await? else {
                return Ok(());
            };
            if name.is_none() {
                name = Some(target.header.name)
            }
            let folder = input["parentFolder"]
                .as_str()
                .or_else(|| input["metadata"]["parentFolderId"].as_str());
            (
                Some(target.header.document_type),
                Some(key.document_id.clone()),
                folder.map(str::to_owned),
            )
        };
        if !accepts(&config["driveId"], drive_id.as_deref())
            || !accepts(&config["documentType"], document_type.as_deref())
        {
            return Ok(());
        }
        let payload = json!({"documentId":id,"documentType":document_type,"driveId":drive_id,"name":name,"parentId":parent,"operation":at});
        self.fire(&mark, payload).await?;
        batch.put(LIFECYCLE, mark, json!(event.ordinal));
        Ok(())
    }
}
