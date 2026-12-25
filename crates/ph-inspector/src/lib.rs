//! Portable inspector views for a code-first Reactor. Storage and authority
//! stay with the host. Pass documents obtained through the caller's read gate.
use anyhow::{Context, Result, ensure};
use ph_drive::document_drive;
use ph_sdk::{Document, DocumentKey, DriveLayout, Filter, Registry};
use ph_sync::{Channel, Health, Role};
use ph_wire::Fault;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
};

pub fn models(registry: &Registry) -> Value {
    let mut families: BTreeMap<&str, Vec<u32>> = BTreeMap::new();
    for model in registry.iter() {
        families
            .entry(model.id())
            .or_default()
            .push(model.version());
    }
    Value::Array(
        families
            .into_iter()
            .filter_map(|(ty, versions)| {
                let model = registry.latest(ty)?;
                Some(
                    json!({"documentType":ty,"version":model.version(),"supportedVersions":versions,
            "name":model.definition()["model"]["name"].as_str().unwrap_or(ty)}),
                )
            })
            .collect(),
    )
}

/// The two types of a drive. `powerhouse/document-drive` keeps its files and
/// folders in its state, and `powerhouse/reactor-drive` in its history.
const DRIVES: [&str; 2] = [ph_drive::DRIVE, document_drive::ID];

/// One search for each type of drive.
pub fn drive_filters() -> [Filter; 2] {
    DRIVES.map(|document_type| Filter {
        document_type: Some(document_type.into()),
        ..Default::default()
    })
}

/// What a drive lists.
#[derive(Default)]
struct Entries<'a> {
    total: usize,
    /// The ID and the declared type of each file.
    files: Vec<(&'a str, &'a str)>,
    folders: usize,
    other: usize,
    unreadable: usize,
}
fn entries(drive: &Document) -> Result<Entries<'_>> {
    if drive.header.document_type == document_drive::ID {
        return Ok(declared(&drive.state["global"]["nodes"]));
    }
    let children = drive.relationships.iter();
    let files: BTreeMap<_, _> = children
        .filter(|e| matches!(e.relationship_type.as_str(), ph_drive::CHILD | "child"))
        .map(|e| {
            let ty = e.metadata["documentType"].as_str().unwrap_or_default();
            (e.target_id.as_str(), ty)
        })
        .collect();
    let folders = DriveLayout::read(drive)?.folders().list(None, None).len();
    Ok(Entries {
        total: files.len() + folders,
        files: files.into_iter().collect(),
        folders,
        ..Default::default()
    })
}
/// The nodes in the state of a document-drive. An old or damaged node is
/// counted and never fails the report.
fn declared(nodes: &Value) -> Entries<'_> {
    let nodes = nodes.as_array().map(Vec::as_slice).unwrap_or_default();
    let mut found = Entries {
        total: nodes.len(),
        ..Default::default()
    };
    for node in nodes {
        match (node["id"].as_str(), node["kind"].as_str()) {
            (Some(id), Some("file")) => {
                let ty = node["documentType"].as_str().unwrap_or_default();
                found.files.push((id, ty));
            }
            (Some(_), Some("folder")) => found.folders += 1,
            (Some(_), Some(_)) => found.other += 1,
            _ => found.unreadable += 1,
        }
    }
    found
}

pub fn page(mut rows: Vec<Value>, cursor: &Value, limit: &Value) -> Result<Value> {
    let start = cursor
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::parse::<usize>)
        .transpose()?
        .unwrap_or(0);
    let count = if limit.is_null() {
        50
    } else {
        limit
            .as_u64()
            .context(Fault::BAD_USER_INPUT.because("invalid page limit"))?
    };
    ensure!(
        count > 0,
        Fault::BAD_USER_INPUT.because("invalid page limit")
    );
    let end = start
        .saturating_add(count.min(100) as usize)
        .min(rows.len());
    let next = (end < rows.len()).then(|| end.to_string());
    let items = rows.drain(start.min(end)..end).collect::<Vec<_>>();
    Ok(json!({"results":items,"nextCursor":next}))
}

pub fn drives(mut docs: Vec<Document>, cursor: &Value, limit: &Value) -> Result<Value> {
    docs.sort_unstable_by(|a, b| a.header.id.cmp(&b.header.id));
    let rows = docs
        .into_iter()
        .filter(|d| DRIVES.contains(&d.header.document_type.as_str()))
        .map(|d| {
            let h = &d.header;
            let entries = entries(&d)?;
            let global = &d.state["global"];
            let name = global["name"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or(&h.name);
            Ok(json!({"driveId":h.id,"name":name, "branch":h.branch,
            "collectionId":ph_drive::collection(&h.id,&h.branch),"documentType":h.document_type,
            "nodeCount":entries.total,"fileCount":entries.files.len(),"folderCount":entries.folders,
            "otherNodeCount":entries.other,"unreadableNodeCount":entries.unreadable,
            "icon":global["icon"].as_str()}))
        })
        .collect::<Result<_>>()?;
    page(rows, cursor, limit)
}

/// A blocked child is deliberately indistinguishable from an absent one.
/// Do not ask the store directly even when called by the server inspector.
pub async fn integrity<F, Fut>(drive: &Document, registry: &Registry, mut read: F) -> Result<Value>
where
    F: FnMut(DocumentKey) -> Fut,
    Fut: Future<Output = Result<Option<Document>>>,
{
    ensure!(
        DRIVES.contains(&drive.header.document_type.as_str()),
        Fault::BAD_USER_INPUT.because("expected a drive")
    );
    let files = entries(drive)?.files;
    let mut missing = Vec::new();
    let mut unsupported = Vec::new();
    for &(id, declared) in &files {
        let found = read(DocumentKey::new(id, &drive.header.branch)).await?;
        let ty = found
            .as_ref()
            .map_or(declared, |d| d.header.document_type.as_str());
        let item = json!({"id":id,"documentType":ty});
        if found.is_none() {
            missing.push(item.clone())
        }
        if !ty.is_empty() && registry.latest(ty).is_none() {
            unsupported.push(item)
        }
    }
    Ok(
        json!({"driveId":drive.header.id, "checkedNodeCount":files.len(),
        "totalFileNodeCount":files.len(),"missingDocuments":missing,"unsupportedTypes":unsupported}),
    )
}

/// `health` is `None` if this process does not exchange with the peer itself.
pub fn remote(ch: &Channel, health: Option<&Health>, now: i64) -> Value {
    let info = ch.info();
    let p = &info.progress;
    let last = ch.last_exchange_at;
    let stale = last.map(|l| now.saturating_sub(l).max(0));
    let cursor = |kind: &str, ack: u64, latest: u64| {
        json!({"cursorType":kind,"cursorOrdinal":ack,
        "liveAckOrdinal":ack,"liveLatestOrdinal":latest,"lastSyncedAtUtcMs":last})
    };
    json!({"remoteName":ch.name,"remoteId":ch.id,
        "inboxCursor":cursor("inbox",p.processed,p.seen),"outboxCursor":cursor("outbox",p.acknowledged,p.emitted),
        "mailboxDepths":{"inbox":info.staged,"outbox":info.pending,"deadLetter":info.failed},
        "connection":{"neverSucceeded":last.is_none(),"stalenessMs":stale,
            "snapshot":snapshot(ch, health)},
        "meta":{"id":ch.id,"name":ch.name,"role":ch.role,"collectionId":ch.collection_id,"filter":ch.filter,
            "peerManifest":ch.peer, "held":info.held}})
}
/// The state of the connection in the words of TypeScript. `exchanged` is
/// whether the channel ever had an exchange.
pub fn connection(role: Role, exchanged: bool, health: Option<&Health>) -> &'static str {
    match (role, health) {
        (Role::Serve, _) if exchanged => "connected",
        (Role::Serve, _) => "connecting",
        (Role::Request, None) => "disconnected",
        (Role::Request, Some(h)) if h.failures > 0 => "error",
        (Role::Request, Some(h)) if h.last_success_at.is_some() => "connected",
        (Role::Request, Some(_)) => "connecting",
    }
}
/// The fields of TypeScript, and the reason of the last failure.
fn snapshot(ch: &Channel, health: Option<&Health>) -> Value {
    let state = connection(ch.role, ch.last_exchange_at.is_some(), health);
    let health = health.filter(|_| ch.role == Role::Request);
    let health = health.cloned().unwrap_or_default();
    json!({"state":state,"failureCount":health.failures,
        "lastSuccessUtcMs":health.last_success_at.or(ch.last_exchange_at).unwrap_or(0),
        "lastFailureUtcMs":health.last_failure_at.unwrap_or(0),
        "pushBlocked":health.push_failures>0,"pushFailureCount":health.push_failures,
        "receivingPages":false,"requiresAuth":health.requires_auth,"lastError":health.last_error})
}
pub fn select<'a>(channels: &'a [Channel], id: &str) -> Result<&'a Channel> {
    let mut selected = channels
        .iter()
        .filter(|c| c.name == id || c.id == id || c.storage_key() == id);
    let unknown = || Fault::REMOTE_NOT_FOUND.because(format!("Remote not found: {id}"));
    let one = selected.next().with_context(unknown)?;
    ensure!(
        selected.next().is_none(),
        Fault::BAD_USER_INPUT.because("specify role and channel ID")
    );
    Ok(one)
}
pub fn dead_letters(ch: &Channel, cursor: &Value, limit: &Value) -> Result<Value> {
    let rows = ch
        .dead_letters
        .iter()
        .map(|d| {
            json!({"id":d.job_id,"jobId":d.job_id,"documentId":d.document_id,
        "branch":d.branch,"scopes":d.scopes,"errorType":d.error_type,"errorMessage":d.error,
        "operationCount":d.operation_count})
        })
        .collect();
    let mut page = page(rows, cursor, limit)?;
    page["remoteName"] = json!(ch.name);
    Ok(page)
}

pub fn facts(
    engine: &str,
    persistence: &str,
    durable: bool,
    workflows: bool,
    admin: bool,
    sql: bool,
    channels: impl IntoIterator<Item = String>,
) -> Value {
    let names: BTreeSet<String> = channels.into_iter().collect();
    json!({"storage":{"engine":engine,"persistence":persistence,"durable":durable,"selfHeal":false},
        "workflows":workflows,"syncChannels":names,"access":admin.then(||json!({"admin":true,"sql":sql}))})
}

pub fn no_attachments() -> Value {
    json!({"present":false,"storeKind":"none","hasReplicator":false,"replicatorRunning":false,
        "backlogScanned":false,"refsSeen":0,"held":0,"bytesHeld":0,"queued":0,"fetching":0,"pendingFetches":0,
        "waiting":0,"notFound":0,"failed":0,"lastError":null})
}

pub fn no_telemetry() -> Value {
    json!({"enabled":false,"intervalMs":0,"consoleIntervalMs":0,"outputs":[],"samples":[]})
}
pub fn no_priority() -> Value {
    json!({"mode":"fixed","level":0,"settings":{"slots":0,"pageSize":0,"pauseMs":0,"giveWay":"none"},
        "reason":"No catch-up processors registered","sample":null})
}
pub async fn storage_health(reactor: &ph_sdk::Reactor) -> Value {
    json!({"tracked":true,"healthy":reactor.store().head().await.is_ok(),"everRecreated":false,"recreateCount":0})
}
