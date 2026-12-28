//! Connect RPC protocol v4. The same dispatcher serves native test clients
//! and Wasm workers. The JavaScript edge handles MessagePorts and Web Locks.
pub mod attachments;
#[cfg(target_arch = "wasm32")]
mod browser;
mod drives;
mod erasures;
mod inspection;
mod jobs;
mod processors;
mod read;
mod sync;
mod write;
use anyhow::{Context, Result, ensure};
use ph_sdk::{Client, DocumentKey, Filter};
use ph_sync::SyncManager;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex},
};
use uuid::Uuid;

pub const PROTOCOL_VERSION: u32 = 4;
pub struct Service {
    files: attachments::Reservations,
    pub max_attachment_bytes: u64,
    /// This site cannot verify an account, so everyone edits as the guest. The
    /// page still names the account in its drafts.
    pub guests_only: bool,
    pub client: Client,
    pub sync: SyncManager,
    processors: processors::Processors,
    analytics: ph_analytics::Analytics,
    ports: Mutex<BTreeMap<String, ph_sync::LocalChannel>>,
    pages: Mutex<BTreeMap<String, Page>>,
    exchanges: sync::Exchanges,
    retractions: write::Retractions,
}
struct Page {
    method: String,
    args: Value,
    client: String,
}
fn text(value: &Value) -> Result<&str> {
    value
        .as_str()
        .filter(|s| !s.is_empty())
        .context("invalid string parameter")
}
fn key(identifier: &Value, branch: &Value) -> Result<DocumentKey> {
    let key = DocumentKey::new(
        text(identifier)?,
        branch
            .as_str()
            .or_else(|| branch["branch"].as_str())
            .unwrap_or("main"),
    );
    key.validate()?;
    Ok(key)
}
fn scopes(view: &Value) -> Result<Option<Vec<String>>> {
    Ok(serde_json::from_value(view["scopes"].clone())?)
}
/// As in TypeScript there is no maximum: the document cache of a page asks for
/// all documents that it shows in one page.
fn page_size(paging: &Value) -> Result<usize> {
    let limit = paging["limit"].as_u64().unwrap_or(100);
    ensure!(limit > 0, "invalid page size");
    Ok(limit.min(i32::MAX as u64) as usize)
}
/// The part of a list that the page asks for.
fn range(paging: &Value) -> Result<Range<usize>> {
    let start = match paging["cursor"].as_str().unwrap_or_default() {
        "" => 0,
        cursor => cursor.parse::<usize>().context("InvalidCursor")?,
    };
    Ok(start..start.saturating_add(page_size(paging)?))
}
fn search(args: &Value, view: &Value) -> Result<Filter> {
    Ok(Filter {
        branch: Some(view["branch"].as_str().unwrap_or("main").to_owned()),
        document_type: args["type"].as_str().map(str::to_owned),
        parent_id: args["parentId"].as_str().map(str::to_owned),
        scopes: scopes(view)?,
        include_deleted: false,
    })
}
struct Call<'a> {
    session: &'a str,
    method: &'a str,
    args: &'a Value,
    write: bool,
}
impl Service {
    pub fn new(client: Client) -> Self {
        let reactor = client.reactor();
        let files = attachments::Reservations::default();
        reactor.watch_erasures(Arc::new(erasures::Watcher {
            store: reactor.store().clone(),
            promised: files.promised.clone(),
        }));
        let sync = SyncManager::new(reactor.clone()).follow_erasures();
        let analytics = ph_analytics::Analytics::new(client.reactor().clone());
        Self {
            files,
            max_attachment_bytes: attachments::MAX_BYTES,
            guests_only: false,
            client,
            sync,
            processors: Default::default(),
            analytics,
            ports: Default::default(),
            pages: Default::default(),
            exchanges: Default::default(),
            retractions: Default::default(),
        }
    }
    pub fn models(&self) -> Value {
        Value::Array(
            self.client
                .reactor()
                .registry()
                .iter()
                .map(|m| json!({"id":m.id(),"version":m.version()}))
                .collect(),
        )
    }
    pub fn forget(&self, session: &str) {
        self.files.forget(session);
        if let Ok(mut pages) = self.pages.lock() {
            pages.retain(|_, page| page.client != session);
        }
    }
    fn page(&self, call: &Call<'_>, entries: Vec<Value>, slot: usize) -> Result<Value> {
        let range = range(&call.args[slot])?;
        let next = (range.end < entries.len()).then(|| range.end.to_string());
        let results = entries.into_iter().skip(range.start).take(range.len());
        self.result_page(call, slot, results.collect(), next)
    }
    fn result_page(
        &self,
        call: &Call<'_>,
        slot: usize,
        results: Vec<Value>,
        next: Option<String>,
    ) -> Result<Value> {
        let paging = &call.args[slot];
        let cursor = paging["cursor"].as_str().unwrap_or_default();
        let limit = paging["limit"].as_u64().unwrap_or(100);
        let mut output = json!({"results":results,"options":{"cursor":cursor,"limit":limit}});
        if let Some(next) = next {
            let token = Uuid::new_v4().to_string();
            let mut args = call.args.clone();
            let array = args.as_array_mut().context("expected arguments")?;
            if array.len() <= slot {
                array.resize(slot + 1, Value::Null);
            }
            array[slot] = json!({"cursor":next,"limit":limit});
            let mut pages = self
                .pages
                .lock()
                .map_err(|_| anyhow::anyhow!("cursor store unavailable"))?;
            if pages.len() >= 1024 {
                pages.pop_first();
            }
            pages.insert(
                token.clone(),
                Page {
                    method: call.method.to_owned(),
                    args,
                    client: call.session.to_owned(),
                },
            );
            output["nextToken"] = json!(token);
            output["nextCursor"] = json!(next);
        }
        Ok(output)
    }
    pub async fn next(&self, session: &str, token: &str) -> Result<Value> {
        let page = {
            let mut pages = self
                .pages
                .lock()
                .map_err(|_| anyhow::anyhow!("cursor store unavailable"))?;
            ensure!(
                pages.get(token).is_some_and(|p| p.client == session),
                "InvalidCursor"
            );
            pages.remove(token).context("InvalidCursor")?
        };
        self.call(session, &page.method, page.args).await
    }
    pub async fn call(&self, session: &str, method: &str, args: Value) -> Result<Value> {
        ensure!(args.is_array(), "invalid RPC arguments");
        let call = Call {
            session,
            method,
            args: &args,
            write: method.starts_with("write."),
        };
        let name = method
            .strip_prefix("read.")
            .or_else(|| method.strip_prefix("write."))
            .unwrap_or(method);
        if let Some(name) = name.strip_prefix("drives.") {
            return self.drive_call(&call, name).await;
        }
        if let Some(name) = name.strip_prefix("sync.") {
            return self.network(name, &args).await;
        }
        if let Some(name) = name.strip_prefix("inspection.") {
            return self.inspect(name, &args).await;
        }
        if method == "internal.change" {
            return self.change(&args[0], &args[1], &args[2]).await;
        }
        if method == "internal.summaries" {
            return self.summaries(&args[0], &args[1]).await;
        }
        if method == "internal.children" {
            return self.children(&args[0], &args[1]).await;
        }
        if method == "internal.parents" {
            return self.parents(&args[0]).await;
        }
        if method == "internal.history" {
            // A copy must know what is stored, also in a document that the
            // current account may not read.
            let target = key(&args[0], &args[1])?;
            let history = self.client.reactor().history(&target).await?;
            let rows = history.effective().into_iter();
            return Ok(rows.map(|op| json!({"id":op.id,"hash":op.hash})).collect());
        }
        if method == "internal.rebuildDrive" {
            let drive: ph_sdk::rebuild::EarlierDrive = serde_json::from_value(args[0].clone())?;
            return Ok(json!(drive.rebuild(&self.client).await?));
        }
        if method == "internal.analytics" {
            return self
                .analytics
                .local_call(text(&args[0])?, args[1].clone(), true)
                .await;
        }
        if method == "internal.processorState" {
            let request = &args[0];
            let key = key(&request["id"], &request["branch"])?;
            let read = self.client.read().unrestricted();
            return ph_processors::resulting_state(
                read.processor_state(&key, request["ordinal"].as_u64())
                    .await,
            );
        }
        if let Some(value) = self.read(&call, name).await? {
            return Ok(value);
        }
        ensure!(!method.starts_with("read."), "UnknownReadMethod: {name}");
        self.write(&call, name).await
    }
}
