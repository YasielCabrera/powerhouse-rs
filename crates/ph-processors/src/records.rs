//! What is stored for one processor factory in one drive. A row changes only
//! in the commit that also changes the factory's checkpoint, so the fence
//! and the revision of that checkpoint protect it.
use crate::{Commit, Value, earlier, json};
use ph_rt::time::Instant;
use ph_sdk::{
    DocumentKey,
    reactor::{Operation, PurgeRecord, Row},
};
use ph_wire::Coordinates;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const DRIVES: &str = "processor.drives";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Failure {
    pub message: String,
    pub at_ms: u64,
}

/// One processor of a drive. It gets every operation of the server that its
/// filter selects, so one position tells everything that it has received.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Record {
    pub index: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// None follows the factory's checkpoint. A parked, replaying or
    /// interrupted record has its own place, before or after it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<Failure>,
    pub floor: u64,
    pub run_from: u64,
    /// Purged documents this record has not erased yet, by marker ordinal.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub owed: BTreeMap<u64, String>,
    /// Up to here an earlier version delivered, and only the documents of the
    /// drive. See `earlier`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<u64>,
    /// It has a `clear`. Only stored for a host that runs on demand, because
    /// each other one opens its processors at the start.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub clearable: bool,
    /// The checkpoint when the factory first returned it, and a new number for
    /// each time that it went back. Tables outside of this store name both with
    /// a position, so one of an earlier run does not count for a later one.
    #[serde(skip_serializing_if = "is_zero")]
    pub born: u64,
    #[serde(skip_serializing_if = "is_zero")]
    pub run: u64,
    /// When its last call began, as far as this process knows.
    #[serde(skip)]
    pub turn: Option<Instant>,
}
/// A count would repeat itself after the store went back to an earlier moment.
pub(crate) fn new_run() -> u64 {
    uuid::Uuid::new_v4().as_u64_pair().0 | 1
}
#[allow(clippy::trivially_copy_pass_by_ref, reason = "serde gives a reference")]
fn is_zero(n: &u64) -> bool {
    *n == 0
}
impl Record {
    pub fn ordinal(&self, checkpoint: u64) -> u64 {
        self.cursor.unwrap_or(checkpoint)
    }
    /// Go back to an earlier position, apart from the factory's checkpoint.
    pub fn rewind(&mut self, from: u64, markers: &[PurgeRecord]) {
        self.replay(from, markers);
        self.run = new_run();
        self.cursor = Some(from);
    }
    /// Earlier purges cannot be read from the feed, so owe them again.
    pub fn replay(&mut self, from: u64, markers: &[PurgeRecord]) {
        self.error = None;
        self.run_from = from.max(self.floor);
        // Everything after `from` comes with the feed now.
        let before = self.before.map(|at| at.min(from));
        self.before = before.filter(|at| *at > self.floor);
        for marker in markers.iter().filter(|m| m.ordinal > from) {
            self.owed
                .insert(marker.ordinal, marker.document_id().to_owned());
        }
    }
    pub fn park(&mut self, message: String, now: u64, cursor: u64) {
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
    /// The first operation of the drive.
    pub created: u64,
    /// Where new records start, until the factory first returned some.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub joined: Option<u64>,
    /// The `before` of these records.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before: Option<u64>,
    /// The factory itself threw for this drive.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<Failure>,
    /// The deletion or purge of the drive. The row stays until every record
    /// received it as its last delivery.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub removal: Option<u64>,
    /// Purges for the records of a factory that has not returned any yet.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub owed: BTreeMap<u64, String>,
    pub records: BTreeMap<String, Record>,
    /// The row of an earlier version is still there.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub earlier: bool,
}
impl Drive {
    /// A drive that this factory has not seen. Its processors get the whole
    /// history of the server, with the purges that are part of it.
    pub fn new(key: &DocumentKey, document_type: &str, created: u64) -> Self {
        Self {
            id: key.document_id.clone(),
            branch: key.branch.clone(),
            document_type: document_type.to_owned(),
            created,
            joined: Some(0),
            ..Default::default()
        }
    }
    pub fn key(&self) -> DocumentKey {
        DocumentKey::new(&self.id, &self.branch)
    }
    pub fn earlier_key(&self) -> String {
        self.key().storage_key()
    }
    /// Whether a record still needs the row of an earlier version.
    pub fn needs_earlier(&self) -> bool {
        self.before.is_some() || self.records.values().any(|r| r.before.is_some())
    }
    /// The id that TypeScript gives the same record.
    pub fn processor_id(&self, factory: &str, slot: &str) -> String {
        if self.branch == "main" {
            format!("{factory}:{}:{slot}", self.id)
        } else {
            format!("{factory}:{}@{}:{slot}", self.id, self.branch)
        }
    }
    /// Owe a purge to every record. The id of the document may stay only there.
    pub fn owe(&mut self, marker: &PurgeRecord) {
        let id = marker.document_id();
        for record in self.records.values_mut() {
            record.owed.insert(marker.ordinal, id.to_owned());
        }
        if self.records.is_empty() {
            self.owed.insert(marker.ordinal, id.to_owned());
        }
    }
    /// Replay from an earlier position. A record that is even further behind
    /// keeps its place.
    pub fn rewind(&mut self, from: u64, markers: &[PurgeRecord]) {
        for record in self.records.values_mut() {
            let behind = record.cursor.filter(|at| *at < from);
            record.replay(behind.unwrap_or(from), markers);
            if behind.is_none() {
                record.run = new_run();
            }
            record.cursor = behind;
        }
        if let Some(joined) = &mut self.joined {
            *joined = from.min(*joined);
            self.before = self.before.map(|at| at.min(from)).filter(|at| *at > 0);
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

/// By the id of the drive.
pub(crate) type Drives = BTreeMap<String, Drive>;

/// Store a drive, and drop the row of an earlier version that it no longer needs.
pub(crate) fn put_drive(batch: &mut Commit, prefix: &str, key: &str, drive: &mut Drive) {
    if drive.earlier && !drive.needs_earlier() {
        batch.delete(earlier::DRIVES, format!("{prefix}{}", drive.earlier_key()));
        drive.earlier = false;
    }
    batch.put(DRIVES, format!("{prefix}{key}"), json!(drive));
}

pub(crate) fn prefix(factory: &str) -> String {
    format!("{}/", hex::encode(Sha256::digest(factory)))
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
    /// The name of its processor object. Records with the same one take turns.
    pub object: Option<String>,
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
