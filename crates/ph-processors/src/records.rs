//! What is stored for one processor factory in one drive. A row changes only
//! in the commit that also changes the factory's checkpoint, so the fence
//! and the revision of that checkpoint protect it.
use crate::{Result, Value, json};
use ph_sdk::{
    DocumentKey,
    reactor::{Operation, PurgeRecord, Row},
};
use ph_store::Store;
use ph_wire::Coordinates;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const DRIVES: &str = "processor.drive";

/// The last operation of each document that a drive's processors received.
/// A file that is linked again gets only what it missed.
pub(crate) type Positions = BTreeMap<String, u64>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Cursor {
    pub ordinal: u64,
    pub positions: Positions,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Failure {
    pub message: String,
    pub at_ms: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Record {
    pub index: usize,
    pub name: Option<String>,
    /// None follows the factory's checkpoint. A parked, replaying or
    /// interrupted record has its own place, before or after it.
    pub cursor: Option<Cursor>,
    pub error: Option<Failure>,
    pub floor: u64,
    pub run_from: u64,
    /// Purged documents this record has not erased yet, by marker ordinal.
    pub owed: BTreeMap<u64, String>,
}
impl Record {
    pub fn ordinal(&self, checkpoint: u64) -> u64 {
        self.cursor.as_ref().map_or(checkpoint, |c| c.ordinal)
    }
    /// Go back to an earlier position, apart from the factory's checkpoint.
    pub fn rewind(&mut self, from: u64, base: Positions, markers: &[PurgeRecord]) {
        let own = self.cursor.take().map(|c| c.positions);
        let mut positions = own.unwrap_or(base);
        forget_progress(&mut positions);
        self.replay(from, markers);
        self.cursor = Some(Cursor {
            ordinal: from,
            positions,
        });
    }
    /// Earlier purges cannot be read from the feed, so owe them again.
    pub fn replay(&mut self, from: u64, markers: &[PurgeRecord]) {
        self.error = None;
        self.run_from = from.max(self.floor);
        for marker in markers.iter().filter(|m| m.ordinal > from) {
            self.owed
                .insert(marker.ordinal, marker.document_id().to_owned());
        }
    }
    pub fn park(&mut self, message: String, now: u64, cursor: Cursor) {
        self.error = Some(Failure {
            message,
            at_ms: now,
        });
        self.cursor = Some(cursor);
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Drive {
    pub id: String,
    pub branch: String,
    pub document_type: String,
    pub positions: Positions,
    /// Where new records start, until the factory first returned some.
    pub joined: Option<Cursor>,
    /// The factory itself threw for this drive.
    pub failure: Option<Failure>,
    /// The deletion or purge of the drive. The row stays until every record
    /// received it as its last delivery.
    pub removal: Option<u64>,
    /// Purges for the records of a factory that has not returned any yet.
    pub owed: BTreeMap<u64, String>,
    pub records: BTreeMap<String, Record>,
}
impl Drive {
    pub fn new(key: &DocumentKey, document_type: &str, joined: Cursor) -> Self {
        Self {
            id: key.document_id.clone(),
            branch: key.branch.clone(),
            document_type: document_type.to_owned(),
            positions: joined.positions.clone(),
            joined: Some(joined),
            ..Default::default()
        }
    }
    pub fn key(&self) -> DocumentKey {
        DocumentKey::new(&self.id, &self.branch)
    }
    /// The id that TypeScript gives the same record.
    pub fn processor_id(&self, factory: &str, slot: &str) -> String {
        if self.branch == "main" {
            format!("{factory}:{}:{slot}", self.id)
        } else {
            format!("{factory}:{}@{}:{slot}", self.id, self.branch)
        }
    }
    /// A purged document's id may stay only where its erasure is owed.
    pub fn forget(&mut self, document: &str) {
        self.positions.remove(document);
        let own = self.records.values_mut().filter_map(|r| r.cursor.as_mut());
        for cursor in own.chain(self.joined.as_mut()) {
            cursor.positions.remove(document);
        }
    }
    /// What must outlast a clear: purges that a record has not confirmed.
    pub fn rebuilt(self) -> Option<Self> {
        let mut owed = self.owed;
        owed.extend(self.records.into_values().flat_map(|r| r.owed));
        (!owed.is_empty()).then(|| Self {
            id: self.id,
            branch: self.branch,
            document_type: self.document_type,
            joined: Some(Cursor::default()),
            owed,
            ..Default::default()
        })
    }
    /// Replay from an earlier position. A record that is even further behind
    /// keeps its place.
    pub fn rewind(&mut self, from: u64, markers: &[PurgeRecord]) {
        for record in self.records.values_mut() {
            let own = record.cursor.take();
            for id in own.iter().flat_map(|c| c.positions.keys()) {
                self.positions.entry(id.clone()).or_default();
            }
            let behind = own.filter(|c| c.ordinal < from);
            let start = behind.as_ref().map_or(from, |c| c.ordinal);
            record.replay(start, markers);
            record.cursor = behind;
        }
        forget_progress(&mut self.positions);
        if let Some(joined) = &mut self.joined {
            joined.ordinal = joined.ordinal.min(from);
            forget_progress(&mut joined.positions);
            for marker in markers.iter().filter(|m| m.ordinal > from) {
                self.owed
                    .insert(marker.ordinal, marker.document_id().to_owned());
            }
        }
    }
    /// The deletion also reaches a record that is parked. A purge after a
    /// deletion that a record refused leaves it parked.
    pub fn remove_at(&mut self, ordinal: u64) {
        if self.removal.replace(ordinal).is_none() {
            for record in self.records.values_mut() {
                record.error = None;
            }
        }
    }
}

/// Deliver every operation again, but keep which documents were delivered.
/// The deletion of one that has left the drive meanwhile is still owed.
pub(crate) fn forget_progress(positions: &mut Positions) {
    positions.values_mut().for_each(|at| *at = 0);
}

pub(crate) type Drives = BTreeMap<String, Drive>;

pub(crate) fn prefix(factory: &str) -> String {
    format!("{}/", hex::encode(Sha256::digest(factory)))
}
pub(crate) async fn load(store: &dyn Store, factory: &str) -> Result<Drives> {
    let prefix = prefix(factory);
    let mut drives = Drives::new();
    let mut after = None;
    loop {
        let page = store.scan(DRIVES, &prefix, after.as_deref(), 256).await?;
        let done = page.len() < 256;
        for entry in page {
            let key = entry.key[prefix.len()..].to_owned();
            drives.insert(key, serde_json::from_value(entry.value)?);
            after = Some(entry.key);
        }
        if done {
            return Ok(drives);
        }
    }
}

/// One of the processors that a factory returned for a drive.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Descriptor {
    pub slot: String,
    pub index: usize,
    pub name: Option<String>,
    pub filter: Selection,
    pub current: bool,
    pub clearable: bool,
    /// Whether the processor also has the `onPurge` hook of this port.
    pub on_purge: bool,
    /// The records that a clear of this one also clears.
    pub shares: Vec<String>,
}
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Selection {
    document_id: Option<BTreeSet<String>>,
    document_type: Option<BTreeSet<String>>,
    branch: Option<BTreeSet<String>>,
    scope: Option<BTreeSet<String>>,
}
impl Selection {
    pub fn matches(&self, row: &Coordinates) -> bool {
        let has = |values: &Option<BTreeSet<String>>, value: &str| {
            values
                .as_ref()
                .is_none_or(|v| v.is_empty() || v.contains(value))
        };
        (self
            .document_id
            .as_ref()
            .is_some_and(|ids| ids.contains("*"))
            || has(&self.document_id, &row.document_id))
            && has(&self.document_type, &row.document_type)
            && has(&self.branch, &row.branch)
            && has(&self.scope, &row.scope)
    }
}

/// A marker as the `PURGE_DOCUMENT` operation that TypeScript delivers.
pub(crate) fn marker_row(record: &PurgeRecord) -> Row {
    Row {
        context: Coordinates {
            document_id: record.document_id().to_owned(),
            document_type: record.document_type().to_owned(),
            branch: "main".into(),
            scope: ph_sdk::DOCUMENT.into(),
            ordinal: record.ordinal,
        },
        operation: record.marker.clone(),
    }
}
/// The drive of a purged row has no header left to pass to the factory.
pub(crate) fn erased_header(drive: &Drive) -> Value {
    let at = ph_wire::timestamp();
    json!({"id":drive.id,"documentType":drive.document_type,"branch":drive.branch,
        "slug":"","name":"","createdAtUtcIso":at,"lastModifiedAtUtcIso":at,"revision":{},
        "sig":{"publicKey":{},"nonce":""}})
}
pub(crate) fn applied(operation: &Operation) -> bool {
    operation.error.is_none() && operation.denied_reason.is_none()
}
/// Count a delivered row in the positions of its drive.
pub(crate) fn advance(positions: &mut Positions, row: &Row) {
    let id = &row.context.document_id;
    if row.operation.action.kind == "DELETE_DOCUMENT" {
        positions.remove(id);
    } else {
        positions.insert(id.clone(), row.context.ordinal);
    }
}
