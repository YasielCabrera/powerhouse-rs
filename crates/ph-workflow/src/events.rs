//! The three Reactor triggers are fed from committed operations. A trigger
//! only admits work to the durable journal. No piece runs in the feed reader.
use crate::{
    Engine, Result, Trigger, Value, Workflow, digest,
    erasure::{Erasure, named},
    journal::EVERY_QUEUE_FULL,
    json,
    pieces::Block,
};
use anyhow::{Context, ensure};
use ph_api::RequestContext;
use ph_extensions::{Delivery, Processor};
use ph_sdk::{
    DOCUMENT, DocumentKey, GLOBAL,
    reactor::{event_row, is_outage},
};
use ph_store::Commit;
use std::sync::Arc;

pub(crate) const REACTOR: &str = "@powerhousedao/piece-reactor";
const LIFECYCLE: &str = "workflow.document.lifecycle";
const INSTALL: &str = "workflow.document.registration";
const DOCUMENT_FEED: &str = "workflow-documents";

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
    engine: Engine,
    installed: u64,
}
impl Engine {
    pub async fn document_triggers(&self) -> Result<Vec<Arc<dyn Processor>>> {
        let mut list: Vec<Arc<dyn Processor>> = vec![Arc::new(Erasure(self.clone()))];
        if self.documents.is_some() {
            // A store can have enabled workflows from before the setting.
            let installed = self.installed_at(DOCUMENT_FEED).await?;
            list.push(Arc::new(DocumentFeed {
                engine: self.clone(),
                installed,
            }));
        }
        for flow in self.flows.values() {
            let Some(t) = flow.definition.trigger.as_ref().filter(|t| kind(t)) else {
                continue;
            };
            let mut feed = self.feed(flow, t)?;
            feed.installed = self.installed_at(&feed.name).await?;
            list.push(Arc::new(feed));
        }
        Ok(list)
    }
    /// Where the log ended when this feed was first installed.
    async fn installed_at(&self, name: &str) -> Result<u64> {
        loop {
            let registered = self.store.get(INSTALL, name).await?;
            if let Some(old) = registered.value {
                return old.as_u64().context("invalid trigger registration");
            }
            let start = self.store.head().await?;
            let mut batch = Commit::default();
            batch
                .guard(INSTALL, name, registered.revision)
                .put(INSTALL, name, json!(start));
            match self.store.commit(batch).await {
                // Another server starts too, and its place counts.
                Err(error) if error.is_conflict() => {}
                result => return Ok(result.map(|_| start)?),
            }
        }
    }
    fn feed(&self, flow: &Workflow, t: &Trigger) -> Result<Feed> {
        if !self.changing {
            self.reactor_trigger(t)?;
        }
        Ok(Feed {
            name: format!("workflow:{}", digest(&(&flow.id, t))?),
            flow: flow.id.clone(),
            trigger: t.clone(),
            engine: self.clone(),
            installed: 0,
        })
    }
    fn reactor_trigger(&self, t: &Trigger) -> Result<Arc<Block>> {
        let block = self
            .trigger_block(t)
            .context("install the Reactor piece before enabling document triggers")?;
        ensure!(
            block.descriptor["requireReactor"] == "read",
            "invalid Reactor trigger declaration"
        );
        Ok(block)
    }
}
/// The document triggers of all workflow documents. These come and go while
/// the server runs, so they share one place in the log.
struct DocumentFeed {
    engine: Engine,
    installed: u64,
}
#[ph_rt::async_trait]
impl Processor for DocumentFeed {
    fn name(&self) -> &str {
        DOCUMENT_FEED
    }
    fn accepts(&self, _ty: &str, scope: &str) -> bool {
        matches!(scope, DOCUMENT | GLOBAL)
    }
    async fn process(
        &self,
        delivery: &Delivery,
        state: &mut Value,
        batch: &mut Commit,
    ) -> Result<()> {
        let engine = &self.engine;
        let Some(docs) = &engine.documents else {
            return Ok(());
        };
        let Some(event) = &delivery.event else {
            let document = &delivery.key.document_id;
            docs.forget(document);
            if docs.covers(document) {
                engine.forget_triggers(document).await?;
            }
            for entry in docs.entries().values() {
                let trigger = entry.flow.as_ref().and_then(|flow| {
                    let trigger = flow.definition.trigger.as_ref().filter(|t| kind(t))?;
                    engine.feed(flow, trigger).ok()
                });
                if let Some(feed) = trigger {
                    batch.delete(LIFECYCLE, digest(&(&feed.name, document))?);
                }
            }
            return Ok(());
        };
        if event.ordinal <= self.installed {
            return Ok(());
        }
        if docs.through() < Some(event.ordinal) {
            engine.follow().await?;
        }
        for flow in engine.flows() {
            let Some(trigger) = flow.definition.trigger.as_ref().filter(|t| kind(t)) else {
                continue;
            };
            let entry = docs.entry(&flow.id);
            // What happened before somebody enabled the workflow starts no run.
            let Some((_, enabled)) = entry.as_ref().and_then(|e| e.enabled.as_ref()) else {
                continue;
            };
            if event.ordinal <= *enabled {
                continue;
            }
            // The event would be lost for this workflow.
            ensure!(
                engine.absent_trigger(trigger).is_none(),
                "the Reactor piece did not start yet"
            );
            let mut feed = engine.feed(&flow, trigger)?;
            feed.installed = *enabled;
            if !feed.accepts("", &event.stream.scope) {
                continue;
            }
            if let Err(error) = feed.process(delivery, state, batch).await {
                // Trying again helps only in these cases, and holds up the
                // other workflows.
                if is_outage(&error) || error.to_string() == EVERY_QUEUE_FULL {
                    return Err(error);
                }
                tracing::warn!(workflow = flow.id, %error, "a document trigger did not start a run");
            }
        }
        Ok(())
    }
}

const DOCUMENT_DRIVE: &str = ph_sdk::system_models::document_drive::ID;
/// How far from the creation or the deletion of a document its drive can name
/// it. The operations of one command are next to each other in the log.
const NEAR: u32 = 32;

impl Feed {
    async fn context(&self) -> Result<RequestContext> {
        let connection = self.trigger.reactor_connection_id.as_deref();
        let block = self.engine.reactor_trigger(&self.trigger)?;
        Ok(block
            .access
            .authorize(&self.flow, None, false, connection)
            .await?
            .0)
    }
    async fn fire(&self, id: &str, payload: Value) -> Result<()> {
        if self.engine.parked().await?.contains(&self.flow) {
            return Ok(());
        }
        let key = format!("reactor/{}/{}", self.trigger.trigger_name, id);
        let documents = named(&payload).map(str::to_owned).collect();
        // A repetition of this delivery has to look for a purge as well.
        if !self.engine.delivered(&self.flow, &key).await? {
            let given = self.engine.item(&self.flow, payload.clone().into())?;
            let size = given.too_large;
            self.engine.fire_with(&self.flow, &key, given).await?;
            if !self.engine.forget_erased(&documents).await? {
                let tests = &self.engine.previews;
                match size {
                    Some(size) => tests.refuse(&self.flow, &self.engine.loss(size)),
                    None => tests.deliver(&self.flow, payload),
                }
            }
            return Ok(());
        }
        self.engine.forget_erased(&documents).await?;
        Ok(())
    }
    async fn parent(
        &self,
        ctx: &RequestContext,
        key: &DocumentKey,
        ordinal: u64,
    ) -> Result<(Option<String>, Option<String>)> {
        // As in TypeScript, the operations next to this one tell it first, and
        // no drive is read: the drive that names the file, or else the last link.
        let start = ordinal.saturating_sub(u64::from(NEAR) + 1);
        let near = self.engine.store.feed(start, 2 * NEAR).await?;
        let mut link = None;
        for event in near.iter().rev() {
            if event.stream.branch != key.branch {
                continue;
            }
            let row = event_row(event)?;
            let op = &row.operation;
            let input = &op.action.input;
            let action = op.action.kind.as_str();
            let names = event.stream.scope == GLOBAL
                && event.payload["documentType"] == DOCUMENT_DRIVE
                && matches!(action, "ADD_FILE" | "DELETE_NODE")
                && input["id"] == key.document_id;
            let links = link.is_none()
                && event.stream.scope == DOCUMENT
                && matches!(action, "ADD_RELATIONSHIP" | "REMOVE_RELATIONSHIP")
                && matches!(
                    input["relationshipType"].as_str(),
                    Some("child" | "drive/child")
                )
                && input["targetId"] == key.document_id;
            if !(names || links)
                || op.error.is_some()
                || op.denied_reason.is_some()
                || !ctx.may_deliver(&row).await?
            {
                continue;
            }
            let text = |value: &Value| value.as_str().map(str::to_owned);
            if names {
                let drive = event.stream.document_id.clone();
                return Ok((Some(drive), text(&input["parentFolder"])));
            }
            link = Some((
                event.stream.document_id.clone(),
                text(&input["metadata"]["parentFolderId"]),
            ));
        }
        if let Some((source, folder)) = link {
            let parent = DocumentKey::new(&source, &key.branch);
            let parent = ctx.get_outline(&parent).await?;
            let is_drive = parent.is_some_and(|source| {
                let kind = source.header.document_type.as_str();
                matches!(kind, ph_sdk::system_models::DRIVE | DOCUMENT_DRIVE)
            });
            return Ok(match is_drive {
                true => (Some(source), folder),
                false => (None, Some(source)),
            });
        }
        let mut linked = None;
        for link in ctx.sources(key).await? {
            if !matches!(link.relationship_type.as_str(), "child" | "drive/child") {
                continue;
            }
            let source = DocumentKey::new(&link.source_id, &key.branch);
            let Some(drive) = ctx.get_outline(&source).await? else {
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
        Ok(linked.unwrap_or_default())
    }
}
#[ph_rt::async_trait]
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
            let ctx = self.context().await?;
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
        let ctx = self.context().await?;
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
            let (drive, parent) = self.parent(&ctx, key, event.ordinal).await?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Builder;
    use ph_store::{MemoryStore, Store};

    /// The cleanup of the purge can look for runs just before this.
    #[tokio::test]
    async fn an_event_of_an_erased_document_leaves_no_run() -> Result<()> {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let flow =
            serde_json::from_value(json!({"id":"flow","definition":{"steps":[],"edges":[]}}))?;
        let engine = Builder::new(store.clone()).workflow(flow)?.build()?;
        let feed = Feed {
            name: "feed".into(),
            flow: "flow".into(),
            trigger: serde_json::from_value(json!({"id":"start","pieceName":REACTOR,
                "pieceVersion":"1","triggerName":"document-created"}))?,
            engine: engine.clone(),
            installed: 0,
        };
        let mut purge = Commit::default();
        purge.purge("erased");
        store.commit(purge).await?;
        let payload = |document: &str| json!({"documentId":document,"driveId":"drive"});
        for _ in 0..2 {
            feed.fire("1", payload("erased")).await?;
            feed.fire("2", payload("other")).await?;
            let runs = engine.list(None, 10).await?;
            assert_eq!(runs.len(), 1);
            assert_eq!(runs[0].trigger, payload("other"));
        }
        Ok(())
    }

    /// Several servers can start with a new store at the same time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn each_server_of_a_first_start_gets_the_same_place() -> Result<()> {
        for _ in 0..100 {
            let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
            let start = Arc::new(tokio::sync::Barrier::new(4));
            let servers = (0..4).map(|_| {
                let (engine, start) = (Builder::new(store.clone()).build(), start.clone());
                tokio::spawn(async move {
                    start.wait().await;
                    engine?.installed_at("feed").await
                })
            });
            for server in futures::future::join_all(servers).await {
                assert_eq!(server??, 0);
            }
        }
        Ok(())
    }
}
