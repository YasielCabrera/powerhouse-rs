//! The check of a store. It reads every document, goes on after a problem and
//! repairs nothing. It works in pages, and the store can be in use.
use crate::{
    DocumentKey, HEAD, PROJECT, Reactor, VIEW,
    admission::check_signature,
    execution::{Head, Log},
    index::{ACCESS, CARD, DRIVE, RECENT},
    links::{INCOMING, Source, TYPES},
    maintenance::REBUILDS,
    protocol::SETTINGS,
};
use anyhow::{Result, ensure};
use ph_drive::document_drive;
use ph_history::{Document, Link, Projection};
use ph_rt::time::Duration;
use ph_store::{Commit, Entry, Event, StoreError, Stream};
use ph_wire::{DOCUMENT, Operation, is_operation_time};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
};

/// How many hashes of one document a report names.
const NAMED: usize = 20;
/// How many earlier points of one document are replayed to judge its hashes.
const REPLAYS: usize = 32;
/// How often to look at something that others change, and the first pause.
const LOOKS: u32 = 6;
const PAUSE: Duration = Duration::from_millis(20);

pub(crate) const RELATIONSHIPS: &str = "the index of relationships";
pub(crate) const TYPES_LABEL: &str = "the index of types";
pub(crate) const ACCESS_LABEL: &str = "the index of permissions";
pub(crate) const PAGES: &str = "the index of pages";
const LOST_VIEW: &str = "a read view has no document";

/// The records that belong to a document and can stay behind without it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Kept {
    Links,
    Types,
    Access,
    Cards,
    Drives,
    Recent,
    Views,
}
impl Kept {
    const FIRST: Self = Self::Links;
    fn next(self) -> Option<Self> {
        Some(match self {
            Self::Links => Self::Types,
            Self::Types => Self::Access,
            Self::Access => Self::Cards,
            Self::Cards => Self::Drives,
            Self::Drives => Self::Recent,
            Self::Recent => Self::Views,
            Self::Views => return None,
        })
    }
    fn space(self) -> &'static str {
        match self {
            Self::Links => INCOMING,
            Self::Types => TYPES,
            Self::Access => ACCESS,
            Self::Cards => CARD,
            Self::Drives => DRIVE,
            Self::Recent => RECENT,
            Self::Views => VIEW,
        }
    }
}

/// What is wrong, and where. The scope and the index name an operation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Problem {
    pub document: DocumentKey,
    pub position: Option<(String, u64)>,
    pub reason: String,
}
impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let DocumentKey {
            document_id,
            branch,
        } = &self.document;
        write!(f, "document {document_id}, branch {branch}")?;
        if let Some((scope, index)) = &self.position {
            write!(f, ", operation {index} of scope {scope}")?;
        }
        write!(f, ": {}", self.reason)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Check {
    pub documents: usize,
    pub problems: Vec<Problem>,
    /// Saved state hashes of operations that the replay does not confirm.
    pub hashes: Vec<Problem>,
    /// Hashes that differ, but that an earlier version could have written.
    pub uncertain: Vec<Problem>,
    /// Documents that a server would still check after a change of a group.
    /// Their stored results are not compared.
    pub waiting: Vec<Problem>,
    /// Documents with a time that this server reads, and TypeScript refuses.
    pub times: Vec<Problem>,
    /// How many more there are, if the report is a short one.
    pub more: usize,
}
impl Check {
    /// Fail with every problem, including the wrong hashes.
    pub fn passed(&self) -> Result<()> {
        none(self.problems.iter().chain(&self.hashes))
    }
    /// Keep only so many entries of each list, and count the others.
    pub fn shorten(&mut self, most: usize) {
        for list in [
            &mut self.problems,
            &mut self.hashes,
            &mut self.uncertain,
            &mut self.waiting,
            &mut self.times,
        ] {
            self.more += list.len().saturating_sub(most);
            list.truncate(most);
        }
    }
    /// Whether nothing needs another look.
    fn is_clean(&self) -> bool {
        self.problems.is_empty()
            && self.hashes.is_empty()
            && self.uncertain.is_empty()
            && self.waiting.is_empty()
    }
    fn append(&mut self, other: Check) {
        self.problems.extend(other.problems);
        self.hashes.extend(other.hashes);
        self.uncertain.extend(other.uncertain);
        self.times.extend(other.times);
        self.waiting.extend(other.waiting);
    }
    fn add(&mut self, document: &DocumentKey, reason: impl Into<String>) {
        self.problems.push(Problem {
            document: document.clone(),
            position: None,
            reason: reason.into(),
        });
    }
    fn at(&mut self, stream: &Stream, index: u64, reason: impl Into<String>) {
        self.problems.push(Problem {
            document: DocumentKey::new(&stream.document_id, &stream.branch),
            position: Some((stream.scope.clone(), index)),
            reason: reason.into(),
        });
    }
}

/// Fail with one line for each problem.
fn none<'a>(problems: impl IntoIterator<Item = &'a Problem>) -> Result<()> {
    let lines = problems.into_iter().map(|problem| format!("\n  {problem}"));
    let lines: Vec<_> = lines.collect();
    let count = lines.len();
    ensure!(count == 0, "found {count} problems:{}", lines.concat());
    Ok(())
}

/// A parser quotes the value that it refuses, and a report has no content.
fn cause(error: &anyhow::Error) -> String {
    if error.chain().any(|cause| cause.is::<serde_json::Error>()) {
        return "a stored value has an unexpected form".into();
    }
    format!("{error:#}")
}

/// The key of a record, also if it is not a document key.
fn named(key: &str) -> DocumentKey {
    DocumentKey::from_storage_key(key).unwrap_or_else(|_| DocumentKey::new(key, "unknown"))
}

/// Where [`Reactor::check_part`] goes on.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Checking {
    part: Part,
    /// The last key of this part that was looked at.
    after: Option<String>,
    /// The same for the log.
    ordinal: u64,
    /// The documents without a replay. Nothing is known about their entries.
    unread: BTreeSet<String>,
    /// The entries that the report already has.
    named: BTreeSet<(String, String)>,
}
impl Checking {
    pub fn is_done(&self) -> bool {
        self.part == Part::Done
    }
}
/// First each document with all that belongs to it, and then what is left
/// without one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Part {
    #[default]
    Documents,
    Log,
    Entries(Kept),
    Done,
}

/// The operations of one document, as far as the check has read them.
#[derive(Default)]
struct Rows {
    any: bool,
    /// The document cannot be replayed.
    damaged: bool,
    lengths: HashMap<Stream, u64>,
}
impl Rows {
    fn read(&mut self, event: &Event, check: &mut Check) {
        let stream = &event.stream;
        let key = DocumentKey::new(&stream.document_id, &stream.branch);
        self.any = true;
        let expected = self.lengths.entry(stream.clone()).or_default();
        if event.index != *expected {
            check.at(stream, *expected, "the operation is missing");
            self.damaged = true;
        }
        *expected = event.index + 1;
        let checked = crate::event_row(event)
            .and_then(|row| Ok(check_signature(&key, &row.operation.action, None)?));
        if let Err(error) = checked {
            check.at(stream, event.index, cause(&error));
            self.damaged = true;
        }
    }
}

/// What the log says about the result of an operation.
pub(crate) struct Saved {
    ordinal: u64,
    hash: String,
    denied: Option<String>,
    upgrade: bool,
}
pub(crate) struct SavedRows(BTreeMap<String, Vec<Saved>>);

impl SavedRows {
    pub fn read(log: &Log) -> Self {
        let scopes = log.history.streams.iter().map(|(scope, rows)| {
            let ordinals = log.ordinals.get(scope).into_iter().flatten();
            let rows = rows.iter().zip(ordinals).map(|(op, ordinal)| Saved {
                ordinal: *ordinal,
                hash: op.hash.clone(),
                denied: op.denied_reason.clone(),
                upgrade: op.action.kind == "UPGRADE_DOCUMENT",
            });
            (scope.clone(), rows.collect())
        });
        Self(scopes.collect())
    }
    fn get(&self, op: &Operation) -> Option<&Saved> {
        self.0.get(&op.action.scope)?.get(op.index as usize)
    }
    /// Whether the log and the head agree about a state that the reducer of
    /// today does not produce. Then the store has no damage. A changed group
    /// also gives another state, but it refuses or accepts another operation.
    pub fn reducer_changed(&self, stored: &Document, replayed: &Projection) -> bool {
        let differs = self.0.iter().any(|(scope, rows)| {
            rows.last().is_some_and(|last| {
                last.hash == stored.hash(scope) && last.hash != replayed.document.hash(scope)
            })
        });
        let denied = |op: &Operation| {
            let saved = self.get(op).map(|saved| &saved.denied);
            saved.is_some_and(|saved| *saved != op.denied_reason)
        };
        differs && !replayed.rows.iter().any(denied)
    }
    /// The rows whose hash is not the one of this replay, in its order.
    fn differing(&self, rows: &[Operation]) -> Vec<Differing> {
        let mut latest = 0;
        // Another decision about an upgrade can move it behind these rows.
        let mut other_decision = rows.iter().any(|op| {
            op.action.kind == "UPGRADE_DOCUMENT"
                && self
                    .get(op)
                    .is_some_and(|saved| saved.denied != op.denied_reason)
        });
        let mut found = vec![];
        for op in rows {
            let Some(saved) = self.get(op) else {
                latest = u64::MAX;
                continue;
            };
            let settled = latest <= saved.ordinal;
            latest = latest.max(saved.ordinal);
            other_decision |= saved.denied != op.denied_reason;
            // An earlier version stored no hash for any row of this scope.
            let unhashed = op.action.scope == DOCUMENT && saved.hash.is_empty();
            if saved.hash != op.hash && !unhashed {
                found.push(Differing {
                    scope: op.action.scope.clone(),
                    index: op.index.into(),
                    ordinal: saved.ordinal,
                    settled,
                    other_decision,
                    reason: format!(
                        "the saved hash of {} is {:?}, and the replay gives {:?}",
                        op.action.kind, saved.hash, op.hash
                    ),
                });
            }
        }
        found
    }
}

struct Differing {
    scope: String,
    index: u64,
    ordinal: u64,
    /// Nothing that was written later sorts before this row, so the replay of
    /// the complete log is also the replay at the time of the write.
    settled: bool,
    /// This row or one before it was refused in only one of both.
    other_decision: bool,
    reason: String,
}
impl Differing {
    fn among<'a>(&self, rows: &'a [Differing]) -> Option<&'a Differing> {
        let mut rows = rows.iter();
        rows.find(|row| (&row.scope, row.index) == (&self.scope, self.index))
    }
}

/// The last ordinal whose hashes an earlier reducer could have written.
/// Versions before the check of the hashes stored only that a rebuild ran.
pub(crate) fn rebuilt_through(value: Option<&Value>) -> u64 {
    match value {
        None => 0,
        Some(value) => value.as_u64().unwrap_or(u64::MAX),
    }
}

/// Another one follows when somebody writes to the log or to the document.
#[derive(PartialEq)]
struct Moment {
    /// No job has still to publish its result.
    quiet: bool,
    /// The end of the log.
    end: u64,
    /// The revisions of its head and its view.
    document: [u64; 2],
}

impl Reactor {
    /// Compare all branches and scopes with a replay, including deleted and
    /// protected documents. The report has no content of a document.
    pub async fn check(&self) -> Result<Check> {
        let mut check = Check::default();
        let mut place = Checking::default();
        while !place.is_done() {
            self.check_part(&mut place, 256, &mut check).await?;
        }
        Ok(check)
    }
    /// As [`Reactor::check`], but look at the next records of this number.
    /// `place` is where the next call goes on, and `check` is for all calls.
    /// Gives how many records it looked at.
    ///
    /// Others can write meanwhile. So a problem counts only if it is there
    /// while nobody writes, or again and again while nobody changes this
    /// document.
    pub async fn check_part(
        &self,
        place: &mut Checking,
        rows: u32,
        check: &mut Check,
    ) -> Result<usize> {
        self.verify_profile().await?;
        // A changed group must not change its documents during the check.
        let _turn = self.0.refreshing.lock().await;
        match place.part {
            Part::Documents => {
                // A document can be large, and a page is in the memory as a
                // whole.
                let after = place.after.as_deref();
                let page = self.store().scan(HEAD, "", after, rows.min(8)).await?;
                let names: Vec<_> = page.into_iter().map(|entry| entry.key).collect();
                for name in &names {
                    self.check_alone(name, place, check).await?;
                }
                match names.last() {
                    Some(last) => place.after = Some(last.clone()),
                    None => (place.part, place.after) = (Part::Log, None),
                }
                Ok(names.len())
            }
            Part::Log => self.check_log(place, rows, check).await,
            Part::Entries(kept) => {
                let after = place.after.as_deref();
                let page = self.store().scan(kept.space(), "", after, rows).await?;
                let count = page.len();
                place.after = page.last().map(|row| row.key.clone());
                if place.after.is_none() {
                    place.part = kept.next().map_or(Part::Done, Part::Entries);
                }
                let mut source = None;
                for row in page {
                    let stray = self.stray(kept, row, &mut source).await?;
                    if let Some((document, label)) = stray {
                        self.name_entry(place, check, document, label);
                    }
                }
                Ok(count)
            }
            Part::Done => Ok(0),
        }
    }
    fn name_entry(
        &self,
        place: &mut Checking,
        check: &mut Check,
        document: DocumentKey,
        label: &str,
    ) {
        let name = document.storage_key();
        if !place.unread.contains(&name) && place.named.insert((name, label.to_owned())) {
            check.add(
                &document,
                match label {
                    LOST_VIEW => LOST_VIEW.to_owned(),
                    PAGES | ACCESS_LABEL => format!("{label} differs from the document"),
                    _ => format!("{label} differs from the replay"),
                },
            );
        }
    }
    /// Check one document and its entries, and again if somebody writes.
    async fn check_alone(&self, name: &str, place: &mut Checking, check: &mut Check) -> Result<()> {
        let mut last = None;
        for n in 0..LOOKS {
            let before = self.moved_at(name).await?;
            let mut found = Check::default();
            let mut entries = BTreeSet::new();
            let Some(read) = self.check_whole(name, &mut found, &mut entries).await? else {
                // A purge removed it.
                return Ok(());
            };
            let clean = found.is_clean() && entries.is_empty();
            let after = self.moved_at(name).await?;
            let still = before.quiet && before == after;
            // Others can write all the time. But if this document changed, its
            // records are from different moments, and so they always differ.
            let same = before.document == after.document
                && last.as_ref() == Some(&(found.clone(), entries.clone()));
            if clean || still || (same && n + 1 == LOOKS) {
                check.documents += 1;
                check.append(found);
                if !read {
                    place.unread.insert(name.to_owned());
                }
                for label in entries {
                    self.name_entry(place, check, named(name), label);
                }
                return Ok(());
            }
            last = Some((found, entries));
            ph_rt::time::sleep(PAUSE * (1 << n)).await;
        }
        check.waiting.push(Problem {
            document: named(name),
            position: None,
            reason:
                "it changed again and again during the check. Check the store at a quieter time"
                    .into(),
        });
        Ok(())
    }
    async fn moved_at(&self, name: &str) -> Result<Moment> {
        let store = self.store();
        let quiet = store.scan(PROJECT, "", None, 1).await?.is_empty();
        let end = store.head().await?;
        // The change of a group calculates a document again without an operation.
        let head = store.get(HEAD, name).await?.revision;
        let view = store.get(VIEW, name).await?.revision;
        Ok(Moment {
            quiet,
            end,
            document: [head, view],
        })
    }
    /// Whether the document can be replayed. `None` if it does not exist.
    async fn check_whole(
        &self,
        name: &str,
        check: &mut Check,
        entries: &mut BTreeSet<&'static str>,
    ) -> Result<Option<bool>> {
        let Some(value) = self.store().get(HEAD, name).await?.value else {
            return Ok(None);
        };
        let key = named(name);
        let mut log = Rows::default();
        let rows = self.check_rows(&key, &mut log, check).await;
        if let Err(error) = self.readable(rows).await? {
            let cause = cause(&error);
            // The rows that it could read say nothing about the others.
            *check = Check::default();
            check.add(&key, format!("the operations cannot be read: {cause}"));
            (log.any, log.damaged) = (true, true);
        }
        let head = match serde_json::from_value::<Head>(value) {
            Ok(head) if head.document.key() == key => head,
            Ok(_) => {
                check.add(&key, "the head is of another document");
                return Ok(Some(false));
            }
            Err(_) => {
                check.add(&key, "the head cannot be read");
                return Ok(Some(false));
            }
        };
        if !log.any {
            check.add(&key, "the operations are missing");
        }
        let view = self.store().get(VIEW, name).await?.value.is_some();
        if !view {
            check.add(&key, "the read view is missing");
        }
        // The first problem of the log explains every other difference.
        if !log.any || log.damaged {
            return Ok(Some(false));
        }
        let Some((document, links)) = self.check_document(&key, head, view, check).await? else {
            return Ok(Some(false));
        };
        entries.extend(self.differing_links(&document, &links).await?);
        entries.extend(Box::pin(self.differing_pages(name)).await?);
        Ok(Some(true))
    }

    /// Find the operations of documents that have no head.
    async fn check_log(&self, place: &mut Checking, rows: u32, check: &mut Check) -> Result<usize> {
        let page = self.store().feed(place.ordinal, rows).await;
        let page = match self.readable(page.map_err(Into::into)).await? {
            Ok(page) => page,
            // One damaged row stops the feed. Its document has a problem then.
            Err(error) => {
                if place.unread.is_empty() {
                    return Err(error);
                }
                vec![]
            }
        };
        let Some(last) = page.last() else {
            (place.part, place.after) = (Part::Entries(Kept::FIRST), None);
            return Ok(0);
        };
        place.ordinal = last.ordinal;
        let keys = page.iter().map(|event| {
            let stream = &event.stream;
            DocumentKey::new(&stream.document_id, &stream.branch).storage_key()
        });
        for name in keys.collect::<BTreeSet<_>>() {
            if place.unread.contains(&name) || self.store().get(HEAD, &name).await?.value.is_some()
            {
                continue;
            }
            let key = named(&name);
            let mut found = Check::default();
            let mut log = Rows::default();
            let read = self.check_rows(&key, &mut log, &mut found).await;
            self.readable(read).await?.ok();
            // A purge removed it meanwhile.
            if log.any {
                check.append(found);
                check.add(&key, "the head is missing");
                place.unread.insert(name);
            }
        }
        Ok(page.len())
    }
    /// The document whose entry this is, if it has no such entry. `source` is
    /// what the last call read.
    async fn stray(
        &self,
        kept: Kept,
        row: Entry,
        source: &mut Option<Source>,
    ) -> Result<Option<(DocumentKey, &'static str)>> {
        let (space, key) = (kept.space(), row.key.clone());
        let mut value = row.value;
        for n in 0..LOOKS {
            let found = match kept {
                Kept::Views => self.stray_view(&key).await?,
                Kept::Types | Kept::Links => self.stray_link(space, &key, &value, source).await?,
                Kept::Access | Kept::Cards | Kept::Drives | Kept::Recent => {
                    self.stray_page(space, &key, &value).await?
                }
            };
            if found.is_none() || n + 1 == LOOKS {
                return Ok(found);
            }
            // Somebody can have changed both since the page was read.
            *source = None;
            match self.store().get(space, &key).await?.value {
                Some(now) if now == value && n > 0 => return Ok(found),
                Some(now) => value = now,
                None => return Ok(None),
            }
        }
        Ok(None)
    }
    async fn stray_view(&self, name: &str) -> Result<Option<(DocumentKey, &'static str)>> {
        let head = self.store().get(HEAD, name).await?.value;
        Ok(head.is_none().then(|| (named(name), LOST_VIEW)))
    }

    /// A record that cannot be read is a problem of its document. A store that
    /// does not answer ends the work.
    pub(crate) async fn readable<T>(&self, result: Result<T>) -> Result<Result<T>> {
        match result {
            Err(e) if e.is::<StoreError>() && self.store().head().await.is_err() => Err(e),
            result => Ok(result),
        }
    }

    async fn check_rows(&self, key: &DocumentKey, log: &mut Rows, check: &mut Check) -> Result<()> {
        let mut after = 0;
        loop {
            let page = self
                .store()
                .document(&key.document_id, &key.branch, after, 512);
            let page = page.await?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = last.ordinal;
            page.iter().for_each(|event| log.read(event, check));
        }
    }

    /// Returns what the links must be if the document can be replayed.
    async fn check_document(
        &self,
        key: &DocumentKey,
        head: Head,
        view: bool,
        check: &mut Check,
    ) -> Result<Option<(Document, Vec<Link>)>> {
        let mut document = head.document.clone();
        match self
            .readable(self.link(&mut document, head.links).await)
            .await?
        {
            Ok(true) => (),
            Ok(false) => check.add(key, "links are missing"),
            Err(error) => check.add(key, format!("the links cannot be read: {}", cause(&error))),
        }
        match self.readable(self.keyframe_issues(key).await).await? {
            Ok(issues) => {
                for issue in issues {
                    check.add(key, format!("a keyframe is damaged: {issue}"));
                }
            }
            Err(error) => check.add(
                key,
                format!("the keyframes cannot be read: {}", cause(&error)),
            ),
        }
        let log = match self.readable(self.log(key, Some(&head)).await).await? {
            Ok(log) => log,
            Err(error) => {
                check.add(
                    key,
                    format!("the operations cannot be read: {}", cause(&error)),
                );
                return Ok(None);
            }
        };
        let operations = log.history.streams.values().flatten();
        let mut foreign = operations.filter(|op| !is_operation_time(&op.action.timestamp_utc_ms));
        if let Some(first) = foreign.next() {
            check.times.push(Problem {
                document: key.clone(),
                position: Some((first.action.scope.clone(), first.index.into())),
                reason: format!(
                    "its time \"{}\" is not UTC with a Z at the end, as in {} more operations. A TypeScript server refuses the document",
                    first.action.timestamp_utc_ms,
                    foreign.count()
                ),
            });
        }
        let saved = SavedRows::read(&log);
        let is_group = document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE;
        let this = match is_group && self.keeps_earlier_groups().await? {
            true => self.with_earlier_groups(),
            false => self.clone(),
        };
        let derived = this.derive(key, log, &mut Commit::default()).await;
        let (replayed, next) = match self.readable(derived).await? {
            Ok(derived) => derived,
            Err(error) => {
                check.add(key, format!("the replay fails: {}", cause(&error)));
                return Ok(None);
            }
        };
        let complete = replayed.document.clone().joined()?;
        if self
            .readable(document.clone().joined())
            .await?
            .ok()
            .as_ref()
            != Some(&complete)
        {
            if self.readable(self.waits_for_group(&head).await).await?? {
                check.waiting.push(Problem {
                    document: key.clone(),
                    position: None,
                    reason: "a group of its permissions changed, and a running server still has \
                             to calculate the document again"
                        .into(),
                });
                return Ok(None);
            }
            check.add(key, "the head differs from the replay");
        }
        if is_group && key.branch == "main" {
            let members = self.member_changes(&key.document_id).await;
            match self.readable(members).await? {
                Ok(members) if members == replayed.membership => (),
                Ok(_) => check.add(key, "the members differ from the replay"),
                Err(error) => check.add(
                    key,
                    format!("the members cannot be read: {}", cause(&error)),
                ),
            }
        }
        if view {
            match self
                .readable(self.linked_view(&key.storage_key()).await)
                .await?
            {
                Ok((_, Some(view))) if view.clone().joined().is_ok_and(|v| v == complete) => (),
                Ok(_) => check.add(key, "the read view differs from the replay"),
                Err(error) => check.add(
                    key,
                    format!("the read view cannot be read: {}", cause(&error)),
                ),
            }
        }
        // One changed reducer can change every hash. The head reported it.
        if !saved.reducer_changed(&document, &replayed) {
            // A changed group decides again about earlier operations, and so
            // does the account of a signer that the host learned later.
            let decides_again =
                !next.groups.is_empty() || !self.earlier_accounts(key, None).await?.is_empty();
            self.compare_hashes(key, &replayed, &saved, decides_again, check)
                .await?;
        }
        Ok(Some((replayed.document.without_links(), replayed.links)))
    }

    /// A complete replay before a write replaces a state of an earlier reducer
    /// as a rebuild does, and it leaves the hashes of the rows before it.
    pub(crate) async fn note_reducer(
        &self,
        key: &DocumentKey,
        head: &Head,
        saved: &SavedRows,
        replayed: &Projection,
        batch: &mut Commit,
    ) -> Result<()> {
        let rows = saved.differing(&replayed.rows);
        let rows = rows.iter().filter(|row| row.settled && !row.other_decision);
        let Some(last) = rows.map(|row| row.ordinal).max() else {
            return Ok(());
        };
        let (revision, through) = self.record::<Value>(SETTINGS, REBUILDS).await?;
        if rebuilt_through(through.as_ref()) >= last {
            return Ok(());
        }
        let log = self.log(key, Some(head)).await?;
        let (before, _) = self.derive(key, log, &mut Commit::default()).await?;
        if saved.reducer_changed(&head.document, &before) {
            batch.guard(SETTINGS, REBUILDS, revision).put(
                SETTINGS,
                REBUILDS,
                json!(self.store().head().await?),
            );
        }
        Ok(())
    }

    /// A late operation can change the state after the rows that sort behind
    /// it, also in a scope whose rows are not written again. Those rows keep
    /// the hash of their time. So a hash that differs is compared again with
    /// the replay of the log as it was after the write of that row.
    /// Returns the hashes that are wrong, and those that nothing explains.
    async fn search(
        &self,
        key: &DocumentKey,
        replayed: &Projection,
        saved: &SavedRows,
    ) -> Result<(Vec<Differing>, Vec<Differing>)> {
        let rows = saved.differing(&replayed.rows);
        if rows.is_empty() {
            return Ok((vec![], vec![]));
        }
        let (mut wrong, mut open): (Vec<_>, Vec<_>) = rows.into_iter().partition(|r| r.settled);
        open.sort_by_key(|row| row.ordinal);
        let upgrades = saved.0.values().flatten().filter(|row| row.upgrade);
        let upgrades: Vec<_> = upgrades.map(|row| row.ordinal).collect();
        let mut uncertain = vec![];
        for _ in 0..REPLAYS {
            let Some(row) = open.pop() else { break };
            let mut then = self.differing_at(key, saved, row.ordinal).await?;
            // An upgrade that was written together with this row can sort
            // before it and come after it in the log.
            if let Some(rows) = &then
                && row.among(rows).is_some()
                && let Some(upgrade) = upgrades.iter().filter(|at| **at > row.ordinal).min()
                && let Some(later) = self.differing_at(key, saved, *upgrade).await?
                && row.among(&later).is_none()
            {
                then = Some(later);
            }
            let Some(then) = then else {
                uncertain.push(row);
                continue;
            };
            if let Some(found) = row.among(&then) {
                wrong.push(Differing {
                    other_decision: found.other_decision,
                    ..row
                });
            }
            open.retain(|row| row.among(&then).is_some());
        }
        uncertain.append(&mut open);
        Ok((wrong, uncertain))
    }

    async fn compare_hashes(
        &self,
        key: &DocumentKey,
        replayed: &Projection,
        saved: &SavedRows,
        decides_again: bool,
        check: &mut Check,
    ) -> Result<()> {
        let mut upgrades = saved.0.values().flatten().filter(|row| row.upgrade);
        let upgraded_twice = upgrades.nth(1).is_some();
        let (mut wrong, mut uncertain) = self.search(key, replayed, saved).await?;
        // The hashes that an earlier version stored for a group.
        if replayed.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE
            && !(wrong.is_empty() && uncertain.is_empty())
        {
            let earlier = self.with_earlier_groups();
            let replayed = earlier.replay(key).await?;
            let (still, unsure) = Box::pin(earlier.search(key, &replayed, saved)).await?;
            uncertain.extend(wrong.extract_if(.., |row| row.among(&still).is_none()));
            uncertain.retain(|row| row.among(&still).or(row.among(&unsure)).is_some());
        }
        // This version decided once again about the upgraded documents.
        let decided = match upgraded_twice {
            false => 0,
            true => self.decided_through().await?,
        };
        let expected =
            |row: &Differing| row.other_decision && (decides_again || row.ordinal <= decided);
        wrong.retain(|row| !expected(row));
        uncertain.retain(|row| !expected(row));

        let through = self.store().get(SETTINGS, REBUILDS).await?.value;
        let through = rebuilt_through(through.as_ref());
        // An earlier version stored other nodes in this drive. A saved hash
        // of a new node that is right was written by the reducer of today.
        let drive = replayed.document.header.document_type == document_drive::ID;
        let current = replayed.rows.iter().filter_map(|op| {
            let adds = matches!(op.action.kind.as_str(), "ADD_FILE" | "ADD_FOLDER");
            let saved = saved.get(op)?;
            (adds && op.error.is_none() && op.denied_reason.is_none() && saved.hash == op.hash)
                .then_some(saved.ordinal)
        });
        let current = if drive { current.min() } else { Some(0) };
        let (mut wrong, unsure): (Vec<_>, Vec<_>) = wrong.into_iter().partition(|row| {
            row.ordinal > through && current.is_some_and(|first| first <= row.ordinal)
        });
        uncertain.extend(unsure);
        wrong.sort_by_key(|row| row.ordinal);
        uncertain.sort_by_key(|row| row.ordinal);
        for (rows, report) in [
            (wrong, &mut check.hashes),
            (uncertain, &mut check.uncertain),
        ] {
            let more = rows.len().saturating_sub(NAMED);
            report.extend(rows.into_iter().take(NAMED).map(|row| Problem {
                document: key.clone(),
                position: Some((row.scope, row.index)),
                reason: row.reason,
            }));
            if more > 0 {
                report.push(Problem {
                    document: key.clone(),
                    position: None,
                    reason: format!("{more} more saved hashes differ"),
                });
            }
        }
        Ok(())
    }

    /// Compare with the replay of the log up to this ordinal. `None` if that
    /// part has no replay.
    async fn differing_at(
        &self,
        key: &DocumentKey,
        saved: &SavedRows,
        ordinal: u64,
    ) -> Result<Option<Vec<Differing>>> {
        let past = self.replay_through(key, ordinal).await;
        let past = self.readable(past).await?;
        Ok(past.ok().map(|past| saved.differing(&past.rows)))
    }

    /// Fail with every problem. A saved hash that differs is only logged,
    /// because no later replay reads it and it must not stop a recovery.
    pub async fn verify_projections(&self) -> Result<usize> {
        let check = self.check().await?;
        none(&check.problems)?;
        let open = check.hashes.iter().chain(&check.uncertain);
        for problem in open.chain(&check.waiting) {
            tracing::warn!("{problem}");
        }
        Ok(check.documents)
    }
}
