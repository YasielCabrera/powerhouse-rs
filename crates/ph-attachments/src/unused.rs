//! Remove files that no document has used for a number of days. This deletes
//! data of users, so it only runs when the operator asks for it, and every
//! doubt keeps the file.
//!
//! A document uses a file from the moment that an operation names it, in any
//! branch or scope, also after an undo or a deletion. The text of the
//! operation decides, so a missing model cannot hide a reference. Only the
//! erasure of the document ends the use.
use crate::{HEADER, Header, OWNERS, Service, Status};
use anyhow::{Context, Result, ensure};
use ph_rt::duty::Budget;
use ph_store::{Commit, Entry, Lease};
use ph_wire::parse_millis;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// `<hash>/<document id>` for each document with an operation that names it.
const NAMES: &str = "attachments.names";
const CURSOR: &str = "attachments.names.position";
/// Available files that no document uses, and since when.
const UNUSED: &str = "attachments.unused";
const LEASE: &str = "attachments.unused";
const LEASE_MS: u64 = 10 * 60_000;
const DAY_MS: u64 = 24 * 60 * 60 * 1000;
const PAGE: u32 = 512;
const REMOVALS: u32 = 64;

/// Accepted or received operations that are not in the history yet, and what
/// workflow runs can still read. A name in one of them keeps the file.
const WAITING: &[&str] = &[
    "reactor.input",
    "reactor.dispatch",
    "sync.inbox",
    "sync.quarantine",
    "workflow.runs",
    "workflow.progress",
    "workflow.steps",
    "workflow.waits",
    "workflow.definitions",
    "workflow.links",
    "workflow.callbacks",
    // Sealed, with the names of the files next to it.
    "workflow.run.values.v1",
    "workflow.call.values.v1",
    "workflow.samples",
    "workflow.test.samples",
    "workflow.piece.values",
    "workflow.piece.files",
    "workflow.sources.inbox",
    "workflow.sources.calls",
];

#[derive(Serialize, Deserialize)]
struct Unused {
    since: u64,
    /// The file is no longer available, and its bytes go next. The row stays
    /// until that is done, so that an interrupted removal is continued.
    #[serde(default)]
    removing: bool,
    /// A document with it was erased, so it need not wait if nobody else uses
    /// it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    erased: bool,
}

/// Every hash that the text names, also inside JSON in a string and with
/// other letters than `reference` writes.
pub(crate) fn names(value: &Value) -> BTreeSet<String> {
    let text = value.to_string().to_ascii_lowercase();
    text.match_indices("v1:")
        .filter_map(|(at, mark)| text.get(at + mark.len()..at + mark.len() + 64))
        .filter(|hash| crate::validate_hash(hash).is_ok())
        .map(str::to_owned)
        .collect()
}

/// A removal on its way. It has the lease until `Service::end_removal`.
pub(crate) struct Removal {
    lease: Lease,
    stage: Stage,
    /// Files of erased documents.
    erased: Vec<(String, u64)>,
    /// The files whose time is over.
    due: Vec<String>,
    removed: usize,
}
enum Stage {
    Names,
    Watch {
        after: Option<String>,
        erased: BTreeSet<String>,
    },
    Files,
}
pub(crate) enum Start {
    /// The option is off, and no file is left from an earlier removal.
    Nothing,
    /// Another server does it, or stopped in the middle of it.
    Elsewhere,
    Begun(Removal),
}

impl Service {
    /// Remove the files that no document used during `unused_days`. A pass
    /// starts to watch new files, so the first removal comes after that time.
    /// None if another server does it, or stopped in the middle of it. Without
    /// the option this only returns the files of an interrupted removal.
    pub async fn remove_unused(&self) -> Result<Option<usize>> {
        let mut removal = match self.start_removal().await? {
            Start::Nothing => return Ok(Some(0)),
            Start::Elsewhere => return Ok(None),
            Start::Begun(removal) => removal,
        };
        let budget = Budget::unlimited();
        let removed = async {
            while !self.remove_some(&mut removal, &budget).await? {}
            anyhow::Ok(removal.removed)
        }
        .await;
        let released = self.end_removal(&removal).await;
        let removed = removed?;
        released?;
        Ok(Some(removed))
    }
    pub(crate) async fn start_removal(&self) -> Result<Start> {
        if self.unused_days == 0 {
            let (closed, erased) = self.noted_files().await?;
            if closed.is_empty() && erased.is_empty() {
                return Ok(Start::Nothing);
            }
        }
        let store = self.reactor.store();
        let owner = uuid::Uuid::new_v4().to_string();
        let lease = match store.acquire_lease(LEASE, &owner, LEASE_MS).await {
            Err(error) if error.is_conflict() => return Ok(Start::Elsewhere),
            lease => lease?,
        };
        let mut removal = Removal {
            lease,
            stage: Stage::Names,
            erased: vec![],
            due: vec![],
            removed: 0,
        };
        match self.noted_files().await {
            Ok((closed, erased)) => {
                if self.unused_days == 0 && erased.is_empty() {
                    removal.stage = Stage::Files;
                }
                (removal.due, removal.erased) = (closed, erased);
            }
            Err(error) => {
                let _ = self.end_removal(&removal).await;
                return Err(error);
            }
        }
        Ok(Start::Begun(removal))
    }
    pub(crate) async fn end_removal(&self, removal: &Removal) -> Result<()> {
        let store = self.reactor.store();
        Ok(store.release_lease(&removal.lease).await?)
    }
    /// The next step of a removal: a page of operations, a page of files, or
    /// the deletion of some files. True after the last one. The deletion reads
    /// everything that waits, so its reads can be more than the budget.
    pub(crate) async fn remove_some(&self, removal: &mut Removal, budget: &Budget) -> Result<bool> {
        let lease = &mut removal.lease;
        budget.item();
        match &mut removal.stage {
            Stage::Names => {
                let rows = budget.page(256);
                budget.rows(rows as usize);
                if !self.read_page(lease, rows).await? {
                    let erased = self.erased().await?;
                    for (hash, revision) in std::mem::take(&mut removal.erased) {
                        if self.is_used(&hash, &erased).await? {
                            self.forget_erased(&hash, revision, lease).await?;
                        } else {
                            removal.due.push(hash);
                        }
                    }
                    removal.stage = match self.unused_days {
                        0 => Stage::Files,
                        _ => Stage::Watch {
                            after: None,
                            erased,
                        },
                    };
                }
            }
            Stage::Watch { after, erased } => {
                let rows = budget.page(PAGE);
                budget.rows(rows as usize);
                let from = after.take();
                let last = self.watch(lease, from, erased, rows, &mut removal.due);
                match last.await? {
                    None => removal.stage = Stage::Files,
                    last => *after = last,
                }
            }
            Stage::Files => {
                let count = (budget.page(REMOVALS) as usize).min(removal.due.len());
                budget.rows(count);
                let hashes: Vec<_> = removal.due.drain(..count).collect();
                if !hashes.is_empty() {
                    removal.removed += self.remove_files(&hashes, lease).await?;
                }
                return Ok(removal.due.is_empty());
            }
        }
        Ok(false)
    }
    /// Files that an interrupted pass was about to remove, and the ones of
    /// erased documents with the revisions of their notes.
    async fn noted_files(&self) -> Result<(Vec<String>, Vec<(String, u64)>)> {
        let (mut closed, mut erased) = (vec![], vec![]);
        self.scan_all(UNUSED, |row| {
            if row.value["removing"] == true {
                closed.push(row.key);
            } else if row.value["erased"] == true {
                erased.push((row.key, row.revision));
            }
        })
        .await?;
        Ok((closed, erased))
    }
    /// A document that names this file is about to go.
    pub(crate) async fn note_erased(&self, batch: &mut Commit, hash: &str) -> Result<()> {
        let store = self.reactor.store();
        let note = store.get(UNUSED, hash).await?;
        let mut unused = match note.value {
            Some(value) => serde_json::from_value(value)?,
            None => Unused {
                since: store.now_ms().await?,
                removing: false,
                erased: true,
            },
        };
        unused.erased = true;
        batch
            .guard(UNUSED, hash, note.revision)
            .put(UNUSED, hash, json!(unused));
        Ok(())
    }
    /// Another document uses the file too. A newer note is about the erasure of
    /// one more document, so it stays for the next pass.
    async fn forget_erased(&self, hash: &str, revision: u64, lease: &Lease) -> Result<()> {
        let mut batch = Commit::default();
        batch
            .fence(lease)
            .guard(UNUSED, hash, revision)
            .delete(UNUSED, hash);
        match self.reactor.store().commit(batch).await {
            Err(error) if error.is_conflict() => Ok(()),
            result => Ok(result.map(drop)?),
        }
    }
    async fn renew(&self, lease: &mut Lease) -> Result<()> {
        let store = self.reactor.store();
        if lease.expires_at_ms < store.now_ms().await? + LEASE_MS / 2 {
            *lease = store.renew_lease(lease, LEASE_MS).await?;
        }
        Ok(())
    }
    /// Read the operations since the last call. The first call reads all.
    async fn read_names(&self, lease: &mut Lease) -> Result<()> {
        while self.read_page(lease, 256).await? {}
        Ok(())
    }
    /// Whether there can be more operations after this page.
    async fn read_page(&self, lease: &mut Lease, rows: u32) -> Result<bool> {
        let store = self.reactor.store();
        loop {
            self.renew(lease).await?;
            let record = store.get(CURSOR, "feed").await?;
            let after = record.value.and_then(|v| v.as_u64()).unwrap_or(0);
            let events = store.feed(after, rows).await?;
            let Some(last) = events.last() else {
                return Ok(false);
            };
            let mut batch = Commit::default();
            batch
                .fence(lease)
                .guard(CURSOR, "feed", record.revision)
                .put(CURSOR, "feed", json!(last.ordinal));
            let mut found = BTreeSet::new();
            for event in &events {
                for hash in names(&event.payload) {
                    found.insert((hash, &event.stream.document_id));
                }
            }
            let hashes: BTreeSet<_> = found.iter().map(|(hash, _)| hash.as_str()).collect();
            for (hash, id) in &found {
                batch.put(NAMES, format!("{hash}/{id}"), json!({}));
            }
            // The time without a use starts again, also if the document is
            // erased before the next pass. After an erasure, the end of this
            // pass decides about the file.
            let hashes: Vec<_> = hashes.into_iter().collect();
            for row in store.lookup(UNUSED, &hashes).await? {
                let unused: Unused = serde_json::from_value(row.value)?;
                if !unused.removing && !unused.erased {
                    batch
                        .guard(UNUSED, &row.key, row.revision)
                        .delete(UNUSED, &row.key);
                }
            }
            match store.commit(batch).await {
                // A reservation used one of the files. Read the page again.
                Err(error) if error.is_conflict() => continue,
                result => result?,
            };
            return Ok(events.len() >= rows as usize);
        }
    }
    async fn erased(&self) -> Result<BTreeSet<String>> {
        let mut erased = BTreeSet::new();
        self.scan_all(ph_sdk::reactor::PURGED, |row| {
            erased.insert(row.key);
        })
        .await?;
        Ok(erased)
    }
    pub(crate) async fn scan_all(
        &self,
        namespace: &str,
        mut each: impl FnMut(Entry),
    ) -> Result<()> {
        let mut after = None::<String>;
        loop {
            let store = self.reactor.store();
            let page = store.scan(namespace, "", after.as_deref(), 64).await?;
            let done = page.len() < 64;
            after = page.last().map(|row| row.key.clone());
            page.into_iter().for_each(&mut each);
            if done {
                return Ok(());
            }
        }
    }
    /// Note since when each file of a page has no use, and collect those whose
    /// time is over. Returns where the next page begins.
    async fn watch(
        &self,
        lease: &mut Lease,
        after: Option<String>,
        erased: &BTreeSet<String>,
        rows: u32,
        due: &mut Vec<String>,
    ) -> Result<Option<String>> {
        let store = self.reactor.store();
        self.renew(lease).await?;
        let page = store.scan(HEADER, "", after.as_deref(), rows).await?;
        let Some(last) = page.last().map(|row| row.key.clone()) else {
            return Ok(None);
        };
        let used = self.used(after.as_deref(), &last, erased).await?;
        let hashes: Vec<_> = page.iter().map(|row| row.key.as_str()).collect();
        let noted = store.lookup(UNUSED, &hashes).await?;
        let noted: BTreeMap<_, _> = noted
            .into_iter()
            .map(|row| (row.key.clone(), row))
            .collect();
        let now = store.now_ms().await?;
        for row in &page {
            let header: Header = serde_json::from_value(row.value.clone())?;
            let used = used.contains(&row.key);
            let mut batch = Commit::default();
            batch.fence(lease);
            match noted.get(&row.key) {
                _ if header.status != Status::Available => continue,
                None if used => continue,
                None => {
                    let note = Unused {
                        since: now,
                        removing: false,
                        erased: false,
                    };
                    batch.put(UNUSED, &row.key, json!(note));
                }
                Some(note) => {
                    let unused: Unused = serde_json::from_value(note.value.clone())?;
                    if unused.removing || unused.erased {
                        continue;
                    }
                    if !used {
                        if self.is_due(&header, unused.since, now)? {
                            due.push(row.key.clone());
                        }
                        continue;
                    }
                    batch
                        .guard(UNUSED, &note.key, note.revision)
                        .delete(UNUSED, &note.key);
                }
            }
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => {}
                result => {
                    result?;
                }
            }
        }
        Ok((page.len() >= rows as usize).then_some(last))
    }
    /// Somebody who read the file lately can still need it.
    fn is_due(&self, header: &Header, since: u64, now: u64) -> Result<bool> {
        let read = u64::try_from(parse_millis(&header.last_accessed_at_utc)?)?;
        let time = u64::from(self.unused_days) * DAY_MS;
        Ok(now.saturating_sub(since.max(read)) >= time)
    }
    /// The hashes in (after, last] that a document names.
    async fn used(
        &self,
        after: Option<&str>,
        last: &str,
        erased: &BTreeSet<String>,
    ) -> Result<BTreeSet<String>> {
        let mut used = BTreeSet::new();
        // `0` follows `/`, so this is behind every name of that hash.
        let mut position = after.map(|hash| format!("{hash}0"));
        loop {
            let store = self.reactor.store();
            let page = store.scan(NAMES, "", position.as_deref(), PAGE).await?;
            for row in &page {
                let (hash, id) = row.key.split_once('/').context("invalid name")?;
                if hash > last {
                    return Ok(used);
                }
                if !erased.contains(id) {
                    used.insert(hash.to_owned());
                }
            }
            if page.len() < PAGE as usize {
                return Ok(used);
            }
            position = page.last().map(|row| row.key.clone());
        }
    }
    async fn is_used(&self, hash: &str, erased: &BTreeSet<String>) -> Result<bool> {
        let store = self.reactor.store();
        let prefix = format!("{hash}/");
        let mut after = None::<String>;
        loop {
            let page = store.scan(NAMES, &prefix, after.as_deref(), PAGE).await?;
            if page
                .iter()
                .any(|row| !erased.contains(&row.key[prefix.len()..]))
            {
                return Ok(true);
            }
            if page.len() < PAGE as usize {
                return Ok(false);
            }
            after = page.last().map(|row| row.key.clone());
        }
    }
    async fn waiting(&self) -> Result<BTreeSet<String>> {
        let mut waiting = BTreeSet::new();
        for namespace in WAITING {
            self.scan_all(namespace, |row| waiting.extend(names(&row.value)))
                .await?;
        }
        Ok(waiting)
    }
    /// First end the use of a file, so that a new upload stores its own bytes.
    /// Then look again for a document that started to use it, and only then
    /// remove the bytes.
    async fn remove_files(&self, hashes: &[String], lease: &mut Lease) -> Result<usize> {
        let store = self.reactor.store();
        self.renew(lease).await?;
        let waiting = self.waiting().await?;
        let mut closed = vec![];
        for hash in hashes {
            let current = store.get(HEADER, hash).await?;
            let note = store.get(UNUSED, hash).await?;
            let Some(value) = note.value else {
                continue;
            };
            let mut unused: Unused = serde_json::from_value(value)?;
            if unused.removing {
                closed.push((hash, unused));
                continue;
            }
            let Some(value) = current.value else {
                continue;
            };
            let mut header: Header = serde_json::from_value(value)?;
            let now = store.now_ms().await?;
            if waiting.contains(hash)
                || header.status != Status::Available
                || !(unused.erased || self.is_due(&header, unused.since, now)?)
            {
                continue;
            }
            header.status = Status::Evicted;
            unused.removing = true;
            let mut batch = Commit::default();
            batch
                .fence(lease)
                .guard(HEADER, hash, current.revision)
                .guard(UNUSED, hash, note.revision)
                .put(HEADER, hash, json!(header))
                .put(UNUSED, hash, json!(unused));
            self.discount(&mut batch, &header).await?;
            match store.commit(batch).await {
                // Somebody reads or stores the file. The next pass sees it.
                Err(error) if error.is_conflict() => continue,
                result => result?,
            };
            closed.push((hash, unused));
        }
        if closed.is_empty() {
            return Ok(0);
        }
        // An operation goes from the first of these to the second.
        let off = self.unused_days == 0;
        let waiting = self.waiting().await?;
        if !off || closed.iter().any(|(_, note)| note.erased) {
            self.read_names(lease).await?;
        }
        // Before the list of erased documents, so that a later note stays.
        let hashes: Vec<_> = closed.iter().map(|(hash, _)| hash.as_str()).collect();
        let notes = store.lookup(UNUSED, &hashes).await?;
        let notes: BTreeMap<_, _> = notes.iter().map(|n| (&n.key, n.revision)).collect();
        let erased = self.erased().await?;
        let mut removed = 0;
        for (hash, note) in closed {
            let keep = off && !note.erased;
            let used = keep || waiting.contains(hash) || self.is_used(hash, &erased).await?;
            let bytes = self.settle(hash, used, note.erased, lease).await?;
            if let Some(revision) = notes.get(hash) {
                self.forget_erased(hash, *revision, lease).await?;
            }
            if let Some(bytes) = bytes {
                removed += 1;
                if note.erased {
                    tracing::info!(hash, bytes, "removed an attachment of an erased document");
                    continue;
                }
                let unused_since = ph_wire::millis_iso(i64::try_from(note.since)?)?;
                let days = self.unused_days;
                tracing::info!(
                    hash,
                    bytes,
                    unused_since,
                    "removed an attachment that no document used for {days} days"
                );
            }
        }
        Ok(removed)
    }
    /// Remove a closed file, or open it again. Returns the size of a file that
    /// this removed.
    async fn settle(
        &self,
        hash: &str,
        used: bool,
        erased: bool,
        lease: &Lease,
    ) -> Result<Option<u64>> {
        let store = self.reactor.store();
        loop {
            let current = store.get(HEADER, hash).await?;
            let header = current.value.map(serde_json::from_value::<Header>);
            let Some(mut header) = header.transpose()? else {
                // An earlier pass stopped after it removed the metadata.
                if let Some(name) = self.blobs.place(hash) {
                    self.blobs.delete(&self.blobs.aside(&name)).await?;
                }
                return Ok(None);
            };
            if header.status == Status::Available {
                // It was stored again.
                self.blobs.put_back(&self.place(hash).await?).await?;
                return Ok(None);
            }
            if !used {
                let bytes = header.size_bytes;
                let mut batch = Commit::default();
                batch
                    .guard(HEADER, hash, current.revision)
                    .delete(HEADER, hash)
                    .delete(OWNERS, hash);
                let removed = self.take_away(hash, batch, erased).await?;
                return Ok(removed.then_some(bytes));
            }
            // Without a place, somebody evicted it meanwhile.
            let Some(name) = self.find_place(hash).await? else {
                return Ok(None);
            };
            self.blobs.put_back(&name).await?;
            ensure!(self.blobs.exists(&name).await?, "attachment store busy");
            header.status = Status::Available;
            let mut batch = Commit::default();
            batch
                .fence(lease)
                .guard(HEADER, hash, current.revision)
                .put(HEADER, hash, json!(header));
            self.recover(&mut batch, &header).await?;
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => {}
                result => {
                    result?;
                    tracing::info!(hash, "kept an attachment that a document started to use");
                    return Ok(None);
                }
            }
        }
    }
    /// A file that is stored again gets its full time. A removal that has begun
    /// notices the new metadata by itself.
    pub(crate) async fn start_again(&self, batch: &mut Commit, hash: &str) -> Result<()> {
        let note = self.reactor.store().get(UNUSED, hash).await?;
        if note.value.is_some_and(|value| value["removing"] != true) {
            batch
                .guard(UNUSED, hash, note.revision)
                .delete(UNUSED, hash);
        }
        Ok(())
    }
    /// An answer that the file exists promises it to a new document. Start its
    /// time again. False if the file went away meanwhile.
    pub(crate) async fn promise(&self, hash: &str) -> Result<bool> {
        let store = self.reactor.store();
        loop {
            let note = store.get(UNUSED, hash).await?;
            let header = store.get(HEADER, hash).await?.value;
            if header.is_none_or(|header| header["status"] != "available") {
                return Ok(false);
            }
            if !self.is_stored(hash).await? {
                return Ok(false);
            }
            if note.value.is_none_or(|note| note["removing"] == true) {
                return Ok(true);
            }
            let mut batch = Commit::default();
            batch
                .guard(UNUSED, hash, note.revision)
                .delete(UNUSED, hash);
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => {}
                result => {
                    result?;
                    return Ok(true);
                }
            }
        }
    }
    /// Remove the bytes of an upload that did not become a file.
    pub(crate) async fn take_back(&self, hash: &str, name: &str) -> Result<()> {
        if self.own_names {
            if self.is_known(name).await? {
                return Ok(());
            }
            return self.blobs.delete(name).await;
        }
        let store = self.reactor.store();
        let note = store.get(UNUSED, hash).await?;
        let current = store.get(HEADER, hash).await?;
        let status = current.value.as_ref().map(|header| &header["status"]);
        // The file is there, or its removal decides about the bytes.
        if status.is_some_and(|status| status == "available")
            || note.value.is_some_and(|note| note["removing"] == true)
        {
            return Ok(());
        }
        let mut batch = Commit::default();
        batch.guard(HEADER, hash, current.revision);
        match current.value {
            Some(header) => batch.put(HEADER, hash, header),
            None => batch.delete(HEADER, hash),
        };
        self.take_away(hash, batch, false).await?;
        Ok(())
    }
    /// Remove the bytes of a file that is not available. They move away first
    /// and can return, because another server can store the same file at any
    /// moment. The batch then conflicts, because it guards and changes the
    /// header.
    async fn take_away(&self, hash: &str, mut batch: Commit, at_once: bool) -> Result<bool> {
        let name = self.find_place(hash).await?;
        if let Some(name) = &name {
            self.leave_place(&mut batch, hash, name, at_once).await?;
            self.blobs.put_aside(name).await?;
        }
        let removed = match self.reactor.store().commit(batch).await {
            Err(error) if error.is_conflict() => false,
            result => {
                result?;
                true
            }
        };
        if let Some(name) = &name {
            match removed {
                true => self.discard(hash, &self.blobs.aside(name), at_once).await?,
                false => self.blobs.put_back(name).await?,
            }
        }
        Ok(removed)
    }
}
