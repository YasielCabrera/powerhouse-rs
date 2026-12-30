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
    reactor::{event_row, is_outage, is_replay},
};
use ph_store::{Commit, Event, Store};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Mutex;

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
    copies: Arc<Mutex<Copies>>,
}
impl Engine {
    pub async fn document_triggers(&self) -> Result<Vec<Arc<dyn Processor>>> {
        let mut feeds = vec![];
        for flow in self.flows.values() {
            let Some(t) = flow.definition.trigger.as_ref().filter(|t| kind(t)) else {
                continue;
            };
            let mut feed = self.feed(flow, t)?;
            feed.installed = self.installed_at(&feed.name).await?;
            feeds.push(feed);
        }
        let documents = match self.documents.is_some() {
            // A store can have enabled workflows from before the setting.
            true => Some(self.installed_at(DOCUMENT_FEED).await?),
            false => None,
        };
        let installed = feeds.iter().map(|feed| feed.installed).chain(documents);
        let copies = Copies::new(installed.min().unwrap_or_default());
        let mut list: Vec<Arc<dyn Processor>> = vec![Arc::new(Erasure(self.clone()))];
        if let Some(installed) = documents {
            list.push(Arc::new(DocumentFeed {
                engine: self.clone(),
                installed,
                copies: copies.clone(),
            }));
        }
        for mut feed in feeds {
            feed.copies = copies.clone();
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
            copies: Copies::new(0),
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
    copies: Arc<Mutex<Copies>>,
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
            feed.copies = self.copies.clone();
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

/// The most documents and operations that [`Copies`] keeps. The newest document
/// always stays.
const KEPT: (usize, usize) = (64, 50_000);

/// The copies in the log of the operations of the last documents that got some.
/// All triggers share it, so that they read the log of a document once, and go
/// on from there with its next copies.
struct Copies {
    /// No trigger wants what happened before.
    from: u64,
    /// The last one is the newest.
    documents: Vec<(DocumentKey, Copied)>,
}
#[derive(Default)]
struct Copied {
    through: u64,
    operations: HashMap<String, Seen>,
}
#[derive(Default)]
struct Seen {
    /// Where the operation came, if that was not before `from`.
    came: Option<u64>,
    /// The first copy with an effect on the document.
    counted: Option<u64>,
}
impl Copies {
    fn new(from: u64) -> Arc<Mutex<Self>> {
        let documents = vec![];
        Arc::new(Mutex::new(Self { from, documents }))
    }
    /// What the log has about the operations of this document until `end`, or
    /// longer if another trigger is ahead.
    async fn read(&mut self, store: &dyn Store, key: &DocumentKey, end: u64) -> Result<&Copied> {
        let known = self.documents.iter().position(|(known, _)| known == key);
        // An error leaves the document out, and the next attempt reads it again.
        let (key, mut copied) = match known {
            Some(at) => self.documents.remove(at),
            None => {
                let through = self.from;
                let operations = HashMap::new();
                (
                    key.clone(),
                    Copied {
                        through,
                        operations,
                    },
                )
            }
        };
        while copied.through < end {
            let page = store.document(&key.document_id, &key.branch, copied.through, 256);
            let page = page.await?;
            copied.through = page.last().map_or(end, |last| last.ordinal);
            for event in page {
                let (came, ordinal) = (!is_replay(&event), event.ordinal);
                let counted = counts(&event);
                let copy = copied.operations.entry(event.operation_id).or_default();
                copy.came = copy.came.or(came.then_some(ordinal));
                copy.counted = copy.counted.or(counted.then_some(ordinal));
            }
        }
        self.documents.push((key, copied));
        self.forget(KEPT);
        let (_, copied) = self.documents.last().context("no document")?;
        Ok(copied)
    }
    /// Keep the newest documents within this limit.
    fn forget(&mut self, (documents, operations): (usize, usize)) {
        let mut count = 0;
        let newest = self.documents.iter().rev().take(documents);
        let fit = newest.take_while(|(_, copied)| {
            count += copied.operations.len();
            count <= operations
        });
        let kept = fit.count().max(1);
        let first = self.documents.len().saturating_sub(kept);
        self.documents.drain(..first);
    }
}
fn counts(event: &Event) -> bool {
    let op = &event.payload["operation"];
    op["error"].is_null() && op["deniedReason"].is_null()
}

impl Feed {
    /// Whether this event is the first copy of its operation that counts, and
    /// the operation is new since `installed`. A late edit or a changed group
    /// writes earlier operations to the log again. The run of an earlier copy
    /// can be gone from the history, so only the log tells what already had an
    /// effect.
    async fn is_news(&self, event: &Event, key: &DocumentKey) -> Result<bool> {
        if !is_replay(event) {
            return Ok(true);
        }
        let mut copies = self.copies.lock().await;
        let store = self.engine.store.as_ref();
        let copied = copies.read(store, key, event.ordinal).await?;
        let copy = copied.operations.get(&event.operation_id);
        Ok(copy.is_some_and(|copy| {
            copy.came.is_some_and(|came| came > self.installed)
                && copy.counted.is_none_or(|first| first >= event.ordinal)
        }))
    }
}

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
            if !self.is_news(event, key).await? {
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
        if !self.is_news(event, key).await? {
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
    use ph_store::MemoryStore;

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
            copies: Copies::new(0),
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

    /// The first copy that counts is news, and the log of each document is read
    /// once, also if the late edits of several documents alternate.
    #[tokio::test]
    async fn the_copies_of_several_documents_are_read_once() -> Result<()> {
        let store = MemoryStore::default();
        let documents = [DocumentKey::main("a"), DocumentKey::main("b")];
        let append = async |key: &DocumentKey, index: u64, id: &str, copy: bool, denied: bool| {
            let mut payload = json!({"operation":{"deniedReason":denied.then_some("no")}});
            if copy {
                payload["replayed"] = json!(true);
            }
            let mut batch = Commit::default();
            batch.append(ph_store::Append {
                stream: ph_store::Stream::new(&key.document_id, "main", GLOBAL),
                index,
                operation_id: id.into(),
                payload,
                source_peer: None,
            });
            store.commit(batch).await?;
            Ok::<_, anyhow::Error>(store.head().await?)
        };
        for key in &documents {
            append(key, 0, "first", false, false).await?;
            append(key, 1, "second", false, true).await?;
        }
        let mut copies = Copies {
            from: 0,
            documents: vec![],
        };
        let mut known = [0, 0];
        for round in 1..4 {
            for (at, key) in documents.iter().enumerate() {
                let end = append(key, 2 * round, "first", true, false).await?;
                let begin = copies.documents.iter().find(|(of, _)| of == key);
                assert_eq!(begin.map_or(0, |(_, copied)| copied.through), known[at]);
                let copied = copies.read(&store, key, end).await?;
                assert!(copied.operations["first"].counted < Some(end));
                let end = append(key, 2 * round + 1, "second", true, false).await?;
                let copied = copies.read(&store, key, end).await?;
                assert_eq!(copied.operations["second"].counted == Some(end), round == 1);
                known[at] = end;
            }
        }

        // The newest document stays, however long it is.
        copies.forget((2, 4));
        assert_eq!(copies.documents.len(), 2);
        copies.forget((2, 3));
        assert_eq!(copies.documents.len(), 1);
        copies.forget((2, 1));
        assert_eq!(copies.documents[0].0, documents[1]);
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
