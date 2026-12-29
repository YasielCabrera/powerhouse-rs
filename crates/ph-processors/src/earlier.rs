//! The rows of earlier versions. They delivered to the processors of a drive
//! only the documents of that drive, and noted the last operation of each one.
//! A record that such a version left continues at its position. Before the
//! first new operation of a document it gets the older ones that it missed, so
//! the rows stay as they are, to tell which those are.
use crate::{
    Result, Runner,
    hold::Hold,
    json,
    processor::{Checkpoint, LAYOUT},
    records::{self, Drives, Failure, applied, prefix},
};
use ph_drive::CHILD;
use ph_sdk::{
    DocumentKey,
    reactor::{Row, event_row},
};
use ph_store::Commit;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(crate) const DRIVES: &str = "processor.drive";
/// How far each processor has the operations that it missed, by document. One
/// edit then changes one record, and not one of each drive.
pub(crate) const PROGRESS: &str = "processor.progress";
/// The most rows that one commit converts.
const STEP: usize = 64;

/// The id comes first, so a purge finds every branch of the document.
pub(crate) fn progress_key(document: &DocumentKey) -> String {
    DocumentKey::new(&document.branch, &document.document_id).storage_key()
}
pub(crate) fn progress_prefix(id: &str) -> String {
    progress_key(&DocumentKey::new(id, ""))
}
/// A drive that is erased must not stay in the records of other documents.
pub(crate) fn processor_key(drive: &str, slot: &str) -> String {
    hex::encode(&Sha256::digest(format!("{drive}/{slot}"))[..16])
}

type Positions = BTreeMap<String, u64>;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Cursor {
    ordinal: u64,
    positions: Positions,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Record {
    index: usize,
    name: Option<String>,
    cursor: Option<Cursor>,
    error: Option<Failure>,
    floor: u64,
    run_from: u64,
    owed: BTreeMap<u64, String>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct Drive {
    id: String,
    branch: String,
    document_type: String,
    positions: Positions,
    joined: Option<Cursor>,
    failure: Option<Failure>,
    removal: Option<u64>,
    owed: BTreeMap<u64, String>,
    records: BTreeMap<String, Record>,
}
impl Drive {
    fn key(&self) -> DocumentKey {
        DocumentKey::new(&self.id, &self.branch)
    }
    /// The last operation of a document that a record received.
    pub fn delivered(&self, slot: &str, key: &DocumentKey) -> u64 {
        if key.branch != self.branch {
            return 0;
        }
        let own = match self.records.get(slot) {
            Some(record) => record.cursor.as_ref(),
            None => self.joined.as_ref(),
        };
        let positions = own.map_or(&self.positions, |cursor| &cursor.positions);
        positions.get(&key.document_id).copied().unwrap_or_default()
    }
    /// The id of a purged document must not stay. True if it was there.
    pub fn forget(&mut self, id: &str) -> bool {
        let own = self.records.values_mut().filter_map(|r| r.cursor.as_mut());
        let mut all: Vec<_> = own
            .chain(self.joined.as_mut())
            .map(|cursor| &mut cursor.positions)
            .collect();
        all.push(&mut self.positions);
        let found = all.iter_mut().filter_map(|at| at.remove(id));
        found.count() > 0
    }
    /// The same drive in the present form. `at` is the checkpoint.
    fn converted(self, at: u64) -> records::Drive {
        let joined = self.joined.map(|cursor| cursor.ordinal);
        let records = self.records.into_iter().map(|(slot, old)| {
            let cursor = old.cursor.map(|cursor| cursor.ordinal);
            let record = records::Record {
                index: old.index,
                name: old.name,
                before: Some(cursor.unwrap_or(at)).filter(|n| *n > 0),
                cursor,
                error: old.error,
                floor: old.floor,
                run_from: old.run_from,
                owed: old.owed,
                clearable: false,
                born: 0,
                run: 0,
                turn: None,
            };
            (slot, record)
        });
        records::Drive {
            records: records.collect(),
            id: self.id,
            branch: self.branch,
            document_type: self.document_type,
            before: joined.filter(|n| *n > 0),
            joined,
            failure: self.failure,
            removal: self.removal,
            owed: self.owed,
            earlier: true,
            ..Default::default()
        }
    }
}

/// What the store has, in the present form.
pub(crate) struct Loaded {
    pub drives: Drives,
    /// The drives that only an earlier row describes, and that row if it has to
    /// be written first.
    converted: BTreeMap<String, Option<Drive>>,
    /// Rows of other branches of a drive, which nobody reads any more.
    dropped: Vec<String>,
}

impl Runner {
    /// The drives of this factory. It also reads a store that no start of this
    /// version has converted.
    pub(crate) async fn drives(&self, cp: &Checkpoint) -> Result<Loaded> {
        let store = self.reactor.store();
        let mut loaded = Loaded {
            drives: Drives::new(),
            converted: BTreeMap::new(),
            dropped: Vec::new(),
        };
        let prefix = prefix(self.name());
        for (key, value) in rows(store.as_ref(), records::DRIVES, &prefix).await? {
            loaded.drives.insert(key, serde_json::from_value(value)?);
        }
        if cp.layout >= LAYOUT {
            return Ok(loaded);
        }
        let mut old = Vec::new();
        for (_, value) in rows(store.as_ref(), DRIVES, &prefix).await? {
            old.push((serde_json::from_value::<Drive>(value)?, false));
        }
        if cp.state.get("positions").is_some() {
            let known: Vec<_> = old.iter().map(|(drive, _)| drive.id.clone()).collect();
            let first = self.first_layout(cp).await?;
            let new = first.into_iter().filter(|drive| !known.contains(&drive.id));
            old.extend(new.map(|drive| (drive, true)));
        }
        // A drive has one set of processors, as in TypeScript. Earlier versions
        // made another one for each branch of it.
        old.sort_by_key(|(drive, _)| drive.branch != "main");
        for (drive, missing) in old {
            let id = drive.id.clone();
            if loaded.drives.contains_key(&id) {
                if drive.branch != loaded.drives[&id].branch {
                    tracing::warn!(
                        factory = self.name(),
                        drive = id,
                        branch = drive.branch,
                        "a drive has one set of processors now, so the one of this branch ends"
                    );
                    loaded.dropped.push(drive.key().storage_key());
                }
                continue;
            }
            let row = missing.then(|| drive.clone());
            loaded
                .drives
                .insert(id.clone(), drive.converted(cp.ordinal));
            loaded.converted.insert(id, row);
        }
        Ok(loaded)
    }

    /// The same, and store the rows that are still in an earlier form. This is
    /// safe to stop at any time: the checkpoint says when all are done.
    pub(crate) async fn converted_drives(
        &self,
        lease: &mut Hold,
        revision: &mut u64,
        cp: &mut Checkpoint,
    ) -> Result<Drives> {
        let loaded = self.drives(cp).await?;
        if cp.layout >= LAYOUT {
            return Ok(loaded.drives);
        }
        let prefix = prefix(self.name());
        let rows: Vec<_> = loaded.converted.into_iter().collect();
        for step in rows.chunks(STEP) {
            let mut batch = Commit::default();
            for (id, row) in step {
                let drive = &loaded.drives[id];
                if let Some(row) = row {
                    batch.put(
                        DRIVES,
                        format!("{prefix}{}", drive.earlier_key()),
                        json!(row),
                    );
                }
                batch.put(records::DRIVES, format!("{prefix}{id}"), json!(drive));
            }
            self.persist(lease, revision, cp, batch).await?;
        }
        for step in loaded.dropped.chunks(STEP) {
            let mut batch = Commit::default();
            for name in step {
                batch.delete(DRIVES, format!("{prefix}{name}"));
            }
            self.persist(lease, revision, cp, batch).await?;
        }
        cp.layout = LAYOUT;
        if let Some(state) = cp.state.as_object_mut() {
            state.retain(|name, _| name == "installedAt");
        }
        self.persist(lease, revision, cp, Commit::default()).await?;
        Ok(loaded.drives)
    }

    /// The keys of the progress of a document, or with an empty name of all.
    pub(crate) async fn progress(&self, name: &str) -> Result<Vec<String>> {
        let prefix = format!("{}{name}", prefix(self.name()));
        let store = self.reactor.store();
        let page = store.scan(PROGRESS, &prefix, None, STEP as u32).await?;
        Ok(page.into_iter().map(|row| row.key).collect())
    }
    /// Without a row of an earlier version nobody needs the progress.
    pub(crate) async fn forget_progress(
        &self,
        lease: &mut Hold,
        revision: &mut u64,
        cp: &Checkpoint,
    ) -> Result<()> {
        loop {
            let keys = self.progress("").await?;
            if keys.is_empty() {
                return Ok(());
            }
            let mut batch = Commit::default();
            for key in keys {
                batch.delete(PROGRESS, key);
            }
            self.persist(lease, revision, cp, batch).await?;
        }
    }

    /// The first version kept one state for all drives, in the checkpoint.
    async fn first_layout(&self, cp: &Checkpoint) -> Result<Vec<Drive>> {
        let at = cp.ordinal;
        let old: BTreeMap<String, Positions> =
            serde_json::from_value(cp.state["positions"].clone())?;
        let mut drives = BTreeMap::new();
        let view = self.reactor.local().unrestricted();
        for (name, positions) in old {
            let key = DocumentKey::from_storage_key(&name)?;
            let mut drive = Drive::joined(&key, "", at, positions);
            // It skipped a deletion that no filter selected.
            if view.outline(&key, false).await?.is_none() {
                drive.removal = self.deleted_at(&key).await?.filter(|n| *n <= at);
            }
            drives.insert(name, drive);
        }
        let host = self.processor.factory()?;
        for marker in self.reactor.markers().await? {
            let types = host.as_ref().map(|host| &host.factory().types);
            if types.is_some_and(|types| types.contains(marker.document_type())) {
                let key = DocumentKey::main(marker.document_id());
                let positions = Positions::new();
                drives
                    .entry(key.storage_key())
                    .or_insert_with(|| Drive::joined(&key, marker.document_type(), at, positions));
            }
        }
        Ok(drives.into_values().collect())
    }
    pub(crate) async fn deleted_at(&self, key: &DocumentKey) -> Result<Option<u64>> {
        let store = self.reactor.store();
        let mut after = 0;
        let mut found = None;
        loop {
            let page = store
                .document(&key.document_id, &key.branch, after, 1024)
                .await?;
            let Some(last) = page.last() else {
                return Ok(found);
            };
            after = last.ordinal;
            for event in &page {
                let row = event_row(event)?;
                if row.operation.action.kind == "DELETE_DOCUMENT" && applied(&row.operation) {
                    found = Some(event.ordinal);
                }
            }
        }
    }
}
impl Drive {
    fn joined(key: &DocumentKey, document_type: &str, ordinal: u64, positions: Positions) -> Self {
        Self {
            id: key.document_id.clone(),
            branch: key.branch.clone(),
            document_type: document_type.to_owned(),
            positions: positions.clone(),
            joined: Some(Cursor { ordinal, positions }),
            ..Default::default()
        }
    }
}

/// The child that an operation links to its document.
pub(crate) fn is_link(row: &Row) -> Option<&str> {
    let action = &row.operation.action;
    let kind = action.input["relationshipType"].as_str();
    let linked = action.kind == "ADD_RELATIONSHIP" && matches!(kind, Some("child" | CHILD));
    (linked && applied(&row.operation))
        .then(|| action.input["targetId"].as_str())
        .flatten()
}

/// All rows below a prefix, by the rest of their key.
async fn rows(
    store: &dyn ph_store::Store,
    namespace: &str,
    prefix: &str,
) -> Result<Vec<(String, crate::Value)>> {
    let mut found = Vec::new();
    let mut after = None;
    loop {
        let page = store.scan(namespace, prefix, after.as_deref(), 256).await?;
        let done = page.len() < 256;
        for entry in page {
            found.push((entry.key[prefix.len()..].to_owned(), entry.value));
            after = Some(entry.key);
        }
        if done {
            return Ok(found);
        }
    }
}
