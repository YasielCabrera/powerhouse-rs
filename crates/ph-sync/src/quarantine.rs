//! Received rows that this reactor cannot apply yet. Each document waits on
//! its own, so the other documents of the channel continue. The rows stay in
//! the order in which they arrived. Those of the dead letter come first.
use crate::{
    Channel, DeadLetter, HASH_MISMATCH, ProgressReceipt, Role, Row, STATE, SyncManager,
    received::{pack, unpack},
    unchecked::Unchecked,
};
use anyhow::{Context, Result};
use ph_reactor::{Answers, UnknownSigner};
use ph_rt::time::{Duration, Instant};
use ph_store::{Commit, Damage, Space, StoreError, scan_around};
use ph_wire::{Action, Fault, Refusal, Weight, parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

pub(crate) const QUARANTINE: &str = "sync.quarantine";
/// The type of a dead letter for rows that the channel did not ask for.
const UNREQUESTED: &str = "OUTSIDE_FILTER";
/// The type of a dead letter for a row that was dropped, because its signature
/// does not verify. It stays until the row arrives with a valid one.
pub(crate) const SIGNATURE: &str = "SIGNATURE_INVALID";
/// The receiver does not take the erasure of a document.
pub(crate) const MARKER_REFUSED: &str = "MARKER_REFUSED";
/// A peer wrote a document of a protocol that it does not announce.
pub(crate) const PEER_UNSUPPORTED: &str = "PEER_PROTOCOL_UNSUPPORTED";
/// This side cannot run the protocol of the document.
pub(crate) const UNSUPPORTED: &str = "UNSUPPORTED_PROTOCOL";
/// This side has no model of the document.
const NO_MODEL: &str = "MODEL_UNAVAILABLE";
/// Letters of an earlier version have `SYNC_OPERATION_FAILED` here. Nothing
/// decides with either of the two.
pub(crate) const UNCLASSIFIED: &str = "UNCLASSIFIED";
/// The most dead letters of a channel, as in TypeScript. More documents can
/// wait. A reset of the channel reports the next ones. The letters about an
/// outage of the sign-in service have the same limit for themselves, and so do
/// the erasures that a server refused and the drives that differ at the peer.
const MAX_LETTERS: usize = 100;
/// The most bytes of the error in a letter of the peer, and of each of its names.
const ERROR_BYTES: usize = 4096;
const NAME_BYTES: usize = 512;
/// Newer rows join the last part up to this size, except for the first part,
/// which holds the rows of the dead letter.
const PART_ROWS: usize = 256;
const PART_BYTES: usize = 256 * 1024;
/// A start applies this many documents before others can use the channel, or
/// more if very many wait.
const GROUP: usize = 8;

/// With so many waiting documents, a channel that a client opened here has no
/// room for more. Its record names all of them. The channel then applies no part
/// that adds one, and refuses each push.
pub(crate) const MAX_WAITING: usize = 10_000;
/// How long a channel without room waits before it tries again. Each attempt
/// begins the whole part again, so the pause doubles up to the second time.
const CROWDED: (Duration, Duration) = (Duration::from_secs(60), Duration::from_secs(3600));
/// The changes of waiting rows are saved when they have so many bytes or records.
const SAVED: (usize, usize) = (1024 * 1024, 1024);

/// Changes of waiting rows that the store does not have. The state of their
/// channel tells of them, so one commit has both.
#[derive(Default)]
pub(crate) struct Unsaved {
    /// The new rows of each part, or none for a part that is gone.
    parts: BTreeMap<String, Option<Value>>,
    bytes: usize,
    changed: bool,
    /// A save failed, so the store does not have what the channel in memory
    /// tells. Another save would store it without its rows.
    lost: bool,
}
impl Unsaved {
    fn put(&mut self, key: String, rows: Option<&[Row]>) -> Result<()> {
        self.changed = true;
        self.bytes += rows.map_or(Ok(0), |rows| {
            Ok::<_, serde_json::Error>(Weight::measure(&rows)?.bytes())
        })?;
        self.parts.insert(key, rows.map(pack).transpose()?);
        Ok(())
    }
    /// The state of the channel itself has a change.
    pub fn note(&mut self) {
        self.changed = true;
    }
    pub fn is_changed(&self) -> bool {
        self.changed
    }
    fn is_large(&self) -> bool {
        self.bytes >= SAVED.0 || self.parts.len() >= SAVED.1
    }
    pub fn take(&mut self) -> Commit {
        let mut batch = Commit::default();
        (self.bytes, self.changed) = (0, false);
        for (key, rows) in std::mem::take(&mut self.parts) {
            match rows {
                Some(rows) => batch.put(QUARANTINE, key, rows),
                None => batch.delete(QUARANTINE, key),
            };
        }
        batch
    }
}

/// The next part of a channel has no room. Its channel has all changes of this
/// attempt in the store.
#[derive(Debug)]
pub(crate) struct NoRoom;
impl std::fmt::Display for NoRoom {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the channel has no room")
    }
}

/// A channel whose next part had no room.
struct Crowd {
    since: Instant,
    pause: Duration,
    /// The number of its waiting documents at that time.
    waiting: usize,
}
/// These channels of this process.
#[derive(Clone, Default)]
pub(crate) struct Crowds(Arc<Mutex<BTreeMap<String, Crowd>>>);
impl Crowds {
    fn channels(&self) -> MutexGuard<'_, BTreeMap<String, Crowd>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub fn refuse(&self, ch: &Channel) -> anyhow::Error {
        let waiting = ch.quarantined.len();
        tracing::error!(
            channel = ch.name,
            id = ch.id,
            waiting,
            "too many received documents wait for a repair, so the channel takes no more operations"
        );
        self.note(ch.storage_key(), waiting);
        Self::refusal().context(NoRoom)
    }
    fn note(&self, key: String, waiting: usize) {
        let mut channels = self.channels();
        let last = channels.get(&key).filter(|last| waiting >= last.waiting);
        let pause = last.map_or(CROWDED.0, |last| (last.pause * 2).min(CROWDED.1));
        let since = Instant::now();
        channels.insert(
            key,
            Crowd {
                since,
                pause,
                waiting,
            },
        );
    }
    pub fn refusal() -> anyhow::Error {
        Fault::SERVER_BUSY
            .because(
                "Too many documents of this channel wait on the server for a repair. It takes more operations after that.",
            )
            .into()
    }
    /// This stays until a part of the channel was applied. It does not end after
    /// a time, because the stored part must stay too.
    pub fn has(&self, key: &str) -> bool {
        self.channels().contains_key(key)
    }
    /// Whether it is too early for the next attempt of a channel with so many
    /// waiting documents.
    pub fn rests(&self, key: &str, waiting: usize) -> bool {
        let channels = self.channels();
        channels
            .get(key)
            .is_some_and(|last| waiting >= last.waiting && last.since.elapsed() < last.pause)
    }
    pub fn forget(&self, key: &str) {
        self.channels().remove(key);
    }
}

/// The rows of a waiting part. Nobody can read a damaged one, but its key still
/// tells its place.
type Part = std::result::Result<Vec<Row>, Damage>;

/// The waiting rows of one document are in numbered parts of the store.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Quarantine {
    /// The job of its dead letter.
    pub job: String,
    /// The number of the next part.
    next: u64,
    /// Newer rows of the document can repair the failure, so they retry it.
    #[serde(default)]
    retry: bool,
    /// The document is new, and the store had no room for it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    full: bool,
    /// The protocols of a new document that this side could not run. A later
    /// version can support them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    protocols: Option<Value>,
    /// Nobody could check the signer of the first row, or a record is damaged.
    /// The later rows wait behind it, and none of them asks again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unchecked: Option<Unchecked>,
    /// The erasure of the document, which waits for the repair of a record. It
    /// comes before all waiting rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    marker: Option<Box<Row>>,
}

/// The protocols of the document that these rows create.
fn unsupported(letter: &DeadLetter, rows: &[Row]) -> Option<Value> {
    let mut actions = rows.iter().map(|row| &row.operation.action);
    let created = actions.find(|action| action.kind == "CREATE_DOCUMENT");
    created
        .filter(|_| letter.error_type == UNSUPPORTED)
        .map(|action| action.input["protocolVersions"].clone())
}

/// What a repair does with the document of a dead letter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Remedy {
    /// Its received operations wait here. A retry applies them, and a clear
    /// drops them.
    Apply,
    /// The peer refused it. A retry and a clear both send it again.
    Send,
    /// Only a report, for example of a failure at the peer. A retry fails, and
    /// a clear removes the report.
    Report,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Cause {
    /// The peer takes nothing for the document.
    #[default]
    Refused,
    /// Some operations failed at the peer. It still takes later ones, because
    /// they can repair the failure.
    Repairable,
    /// The peer holds back the document and does not say why.
    Unconfirmed,
}

/// A document that the peer refuses. Access can be granted at any time, so an
/// exchange tries it again now and then.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Rejection {
    /// The job of its dead letter.
    pub job: String,
    /// The channel sends the document at the moment.
    pub open: bool,
    attempts: u32,
    pub next_attempt: i64,
    #[serde(default)]
    pub cause: Cause,
    /// The peer keeps the document stopped until somebody repairs it there. A
    /// TypeScript peer parks everything that arrives for it meanwhile, and then
    /// confirms no later operation of the channel.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reported: bool,
    /// What the channel sent of the document before it stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scopes: Option<BTreeSet<String>>,
}
impl Rejection {
    /// The channel sends nothing for the document at the moment.
    pub fn stops(&self) -> bool {
        !self.open && self.cause != Cause::Repairable
    }
}

/// The rows of a document that failed, and why.
pub(crate) struct Failure {
    pub rows: Vec<Row>,
    pub error: anyhow::Error,
}

/// A refused signature. The rest of its message has names from the peer, which
/// must not select another type.
fn is_signature(message: &str) -> bool {
    message.starts_with("InvalidSignatureError")
}

/// The type of a dead letter. A TypeScript peer reads it to decide whether to
/// stop the document as well. The names of errors are the ones of
/// `classifyJobFailure` in TypeScript, besides the first two and `Forbidden`.
pub(crate) fn classify(message: &str) -> &'static str {
    const TYPES: [(&str, &str); 18] = [
        ("ModelUnavailable", NO_MODEL),
        ("missing genesis", "MISSING_OPERATIONS"),
        ("AuthTimestampNotMonotonic", "AUTH_TIMESTAMP_NOT_MONOTONIC"),
        ("DocumentNotFound", "MISSING_OPERATIONS"),
        ("UnsupportedProtocolVersionError", UNSUPPORTED),
        (PEER_UNSUPPORTED, PEER_UNSUPPORTED),
        ("InvalidOperationTimestampError", "INVALID_TIMESTAMP"),
        ("InvalidSignatureError", SIGNATURE),
        ("ExcessiveReshuffleError", "EXCESSIVE_SHUFFLE"),
        ("HashMismatchError", HASH_MISMATCH),
        ("DocumentPurgedError", "DOCUMENT_PURGED"),
        ("DocumentNotDeletedError", "PURGE_PRECONDITION"),
        ("GroupInUseError", "PURGE_PRECONDITION"),
        ("PurgeTooLargeError", "PURGE_PRECONDITION"),
        ("ReservedActionError", "RESERVED_ACTION"),
        ("SubmittedUndoRefusedError", "RESERVED_ACTION"),
        ("UndoOperationRefusedError", "RESERVED_ACTION"),
        ("Forbidden", "FORBIDDEN"),
    ];
    if is_signature(message) {
        return SIGNATURE;
    }
    // The text after the first name can come from a peer.
    let found = TYPES
        .iter()
        .filter_map(|(name, kind)| Some((message.find(name)?, *kind)));
    found.min().map_or(UNCLASSIFIED, |(_, kind)| kind)
}
/// As in TypeScript, the traffic that a full stop would hold back can repair
/// these failures.
fn repairable(kind: &str) -> bool {
    matches!(
        kind,
        "AUTH_TIMESTAMP_NOT_MONOTONIC" | "MISSING_OPERATIONS" | UNSUPPORTED | PEER_UNSUPPORTED
    )
}
/// The background work can also open a closed group at any time.
fn retries(letter: &DeadLetter) -> bool {
    repairable(&letter.error_type) || letter.error.contains(&Fault::GROUP_CLOSED.to_string())
}
/// What a dead letter of a TypeScript server, which writes the error in this
/// form, means for its document. The server holds back everything for it until
/// somebody repairs it there, unless later traffic can repair the failure. A
/// Rust server keeps the operations in order and continues by itself.
fn cause(letter: &DeadLetter) -> Option<Cause> {
    if !letter.error.starts_with("ChannelError[") {
        return None;
    }
    match letter.error_type.as_str() {
        "DOCUMENT_PURGED" | "PURGE_PRECONDITION" | MARKER_REFUSED => None,
        kind if repairable(kind) => Some(Cause::Repairable),
        _ => Some(Cause::Refused),
    }
}
/// The letter of a document that goes on by itself when somebody can tell who
/// signed its operations.
fn is_unchecked(letter: &DeadLetter) -> bool {
    letter.error.contains(&Fault::TRUST_UNAVAILABLE.to_string())
}
/// The failure is not about the rows. The same page can succeed later.
pub(crate) fn temporary(error: &anyhow::Error) -> bool {
    // This is about one signer, so only the documents of that one wait.
    if error.downcast_ref::<UnknownSigner>().is_some() {
        return false;
    }
    ph_reactor::is_outage(error)
        || [
            Fault::REACTOR_BUSY,
            Fault::SERVER_BUSY,
            Fault::JOB_TIMEOUT,
            Fault::CONSISTENCY_TIMEOUT,
            // An erasure waits for the writes before it.
            Fault::PURGE_BUSY,
            // Another part of this server does not answer.
            Fault::TRUST_UNAVAILABLE,
            Fault::DRIVE_MOVING,
        ]
        .iter()
        .any(|fault| fault.caused(error))
}

/// The dead letters in an answer of the peer, with short texts. At most so many
/// as a channel has count, and all refusals of markers besides them, because
/// nothing else tells that the peer still has the document.
pub(crate) fn received(letters: Vec<serde_json::Value>) -> Result<Vec<DeadLetter>> {
    let is_marker = |letter: &serde_json::Value| letter["errorType"] == MARKER_REFUSED;
    let (mut taken, others): (Vec<_>, Vec<_>) = letters.into_iter().partition(is_marker);
    if others.len() > MAX_LETTERS {
        let reported = others.len();
        tracing::warn!(reported, "only the first {MAX_LETTERS} dead letters count");
    }
    taken.extend(others.into_iter().take(MAX_LETTERS));
    let cut = |text: &mut String, most| text.truncate(text.floor_char_boundary(most));
    let letters = taken.into_iter().map(|letter| {
        let mut letter: DeadLetter = serde_json::from_value(letter)?;
        cut(&mut letter.error, ERROR_BYTES);
        letter.scopes.truncate(MAX_LETTERS);
        let names = [
            &mut letter.document_id,
            &mut letter.error_type,
            &mut letter.job_id,
            &mut letter.branch,
        ];
        for name in names.into_iter().chain(&mut letter.scopes) {
            cut(name, NAME_BYTES);
        }
        Ok(letter)
    });
    letters.collect()
}

/// The letters with a limit for themselves. An outage must not hide what needs a
/// person, and neither must the erasures that the peer refuses.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Erasure,
    /// Nothing waits for a repair, see `HASH_MISMATCH`.
    Differs,
    Unchecked,
    Other,
}
impl Kind {
    fn of(letter: &DeadLetter) -> Self {
        match letter.error_type.as_str() {
            MARKER_REFUSED => Self::Erasure,
            HASH_MISMATCH => Self::Differs,
            _ if is_unchecked(letter) => Self::Unchecked,
            _ => Self::Other,
        }
    }
}

pub(crate) fn letter(rows: &[Row], error: &anyhow::Error) -> Result<DeadLetter> {
    let first = rows.first().context("empty dead letter")?;
    let error = match ph_reactor::damage(error) {
        // The peer can read it, and it must not learn which record this is.
        Some(_) => Fault::RECORD_DAMAGED.to_string(),
        None => format!("{error:#}"),
    };
    let scopes: BTreeSet<_> = rows.iter().map(|r| r.context.scope.clone()).collect();
    Ok(DeadLetter {
        document_id: first.context.document_id.clone(),
        branch: first.context.branch.clone(),
        scopes: scopes.into_iter().collect(),
        error_type: classify(&error).into(),
        error,
        job_id: first.operation.id.clone(),
        operation_count: rows.len(),
    })
}

impl Channel {
    /// Keep a marker that a damaged record stops.
    pub(crate) fn keep_marker(&mut self, marker: &Row, error: &anyhow::Error) -> Result<()> {
        let id = &marker.context.document_id;
        let entry = self.quarantined.entry(id.clone());
        let entry = entry.or_insert_with(|| Quarantine {
            job: marker.operation.id.clone(),
            next: 0,
            retry: false,
            full: false,
            protocols: None,
            unchecked: None,
            marker: None,
        });
        entry.unchecked = Unchecked::after(error, entry.unchecked.as_ref())?;
        entry.marker = Some(Box::new(marker.clone()));
        Ok(())
    }
    /// The marker is refused for good. Older rows of the document go on.
    pub(crate) fn drop_marker(&mut self, id: &str) {
        if let Some(entry) = self.quarantined.get_mut(id) {
            entry.marker = None;
            if entry.next == 0 {
                self.quarantined.remove(id);
            }
        }
    }
    /// Names cannot contain control characters, so no prefix is ambiguous.
    fn quarantine_prefix(&self, id: Option<&str>) -> String {
        let key = self.storage_key();
        id.map_or(format!("{key}\n"), |id| format!("{key}\n{id}\n"))
    }
    fn quarantine_key(&self, id: &str, part: u64) -> String {
        format!("{}{part:020}", self.quarantine_prefix(Some(id)))
    }
    /// Remove the dead letters about received rows of a document. A drive that
    /// differs and a document that the peer refuses are separate problems. Returns
    /// whether there was one.
    pub(crate) fn forget_letters(&mut self, id: &str) -> bool {
        let rejected = self.rejected.get(id).map(|r| &r.job);
        let waiting = self.quarantined.get(id).map(|q| &q.job);
        let before = self.dead_letters.len();
        self.dead_letters.retain(|d| {
            d.document_id != id
                || matches!(d.error_type.as_str(), HASH_MISMATCH | UNREQUESTED)
                || d.error_type == SIGNATURE && Some(&d.job_id) != waiting
                || Some(&d.job_id) == rejected
        });
        self.dead_letters.len() < before
    }
    /// No operation waits for a repair here. A TypeScript client would stop the
    /// document, so only the operator of this side sees the report.
    pub(crate) fn is_local_report(&self, letter: &DeadLetter) -> bool {
        let entry = self.quarantined.get(&letter.document_id);
        let waiting = entry.filter(|entry| entry.job == letter.job_id);
        letter.error_type == HASH_MISMATCH
            || letter.error_type == SIGNATURE && waiting.is_none()
            // It goes on by itself. But the peer must know that an erasure waits.
            || letter.error_type != MARKER_REFUSED
                && waiting.is_some_and(|entry| entry.unchecked.is_some())
    }
    /// The letter of a document with a waiting part that nobody can read. What
    /// the last one said about its operations is still true.
    fn unread_letter(&self, id: &str) -> DeadLetter {
        let job = self.quarantined.get(id).map(|entry| &entry.job);
        let mut letters = self.dead_letters.iter();
        let last = letters.find(|d| d.document_id == id && Some(&d.job_id) == job);
        let error = Fault::RECORD_DAMAGED.to_string();
        DeadLetter {
            document_id: id.to_owned(),
            branch: self.filter.branch.clone(),
            scopes: last.map_or_else(Vec::new, |last| last.scopes.clone()),
            error_type: classify(&error).into(),
            error,
            job_id: job.cloned().unwrap_or_default(),
            operation_count: last.map_or(0, |last| last.operation_count),
        }
    }
    pub(crate) fn report(&mut self, letter: DeadLetter) {
        self.forget_letters(&letter.document_id);
        self.add_letter(letter);
    }
    fn is_full(&self, kind: Kind) -> bool {
        let letters = self.dead_letters.iter();
        letters.filter(|d| Kind::of(d) == kind).count() >= MAX_LETTERS
    }
    /// A report about a dropped row makes place for a newer one.
    fn oldest_dropped(&self) -> Option<usize> {
        self.dead_letters.iter().position(|d| {
            let waiting = self.quarantined.get(&d.document_id);
            matches!(d.error_type.as_str(), SIGNATURE | UNREQUESTED)
                && waiting.is_none_or(|entry| entry.job != d.job_id)
        })
    }
    /// Whether there was room for it.
    pub(crate) fn add_letter(&mut self, letter: DeadLetter) -> bool {
        let kind = Kind::of(&letter);
        if self.is_full(kind) {
            if kind != Kind::Other {
                return false;
            }
            let Some(oldest) = self.oldest_dropped() else {
                return false;
            };
            self.dead_letters.remove(oldest);
        }
        self.dead_letters.push(letter);
        true
    }
    /// Tell the operator about a row that was dropped.
    pub(crate) fn report_signature(&mut self, row: &Row, error: &anyhow::Error) {
        let Row { context, operation } = row;
        self.forget_signature(&operation.id);
        self.add_letter(DeadLetter {
            document_id: context.document_id.clone(),
            branch: context.branch.clone(),
            scopes: vec![context.scope.clone()],
            error: format!(
                "{error:#} (operation {}, {} in {})",
                operation.id, operation.action.kind, context.scope
            ),
            error_type: SIGNATURE.into(),
            job_id: operation.id.clone(),
            operation_count: 1,
        });
    }
    /// The row is valid now, or a newer report replaces this one.
    pub(crate) fn forget_signature(&mut self, operation: &str) {
        self.dead_letters
            .retain(|d| d.error_type != SIGNATURE || d.job_id != operation);
    }
}

impl SyncManager {
    /// Whether the channel has no room for these more waiting documents. The
    /// last part before the limit can go over it, so any room is of use. The
    /// owner of this host chose the servers that it follows, so only the
    /// channels of clients have a limit.
    pub(crate) fn is_crowded(&self, ch: &Channel, more: usize) -> bool {
        more > 0 && ch.role == Role::Serve && ch.quarantined.len() >= self.max_waiting
    }
    /// The next waiting parts of a document, as they are after the save of
    /// `unsaved`. No caller adds a part and reads the same document again before
    /// that save, and this would not find the new part.
    async fn parts(
        &self,
        ch: &Channel,
        id: &str,
        after: Option<&str>,
        unsaved: &Unsaved,
    ) -> Result<Vec<(String, Part)>> {
        let prefix = ch.quarantine_prefix(Some(id));
        let store = self.reactor.store();
        let mut after = after.map(str::to_owned);
        loop {
            // A part is at most one internal page.
            let store = store.as_ref();
            let page = scan_around(store, QUARANTINE, &prefix, after.as_deref(), 8).await?;
            let sound = page.entries.into_iter();
            let sound = sound.map(|row| (row.key, row.revision, Some(row.value)));
            let damaged = page.damaged.into_iter();
            let damaged = damaged.map(|row| (row.key, row.revision, None));
            let mut found: Vec<_> = sound.chain(damaged).collect();
            found.sort_by(|(a, ..), (b, ..)| a.cmp(b));
            let Some((last, ..)) = found.last() else {
                let mut changed = unsaved.parts.keys();
                debug_assert!(!changed.any(|key| {
                    key.starts_with(&prefix) && after.as_ref().is_none_or(|after| key > after)
                }));
                return Ok(vec![]);
            };
            after = Some(last.clone());
            let now = |(key, revision, stored): (String, u64, Option<Value>)| {
                let value = match unsaved.parts.get(&key) {
                    Some(changed) => Some(changed.clone()?),
                    None => stored,
                };
                let rows = value.and_then(|value| unpack(value).ok());
                let damage = || Damage::new(QUARANTINE, &key, revision);
                let rows = rows.ok_or_else(damage);
                Some((key, rows))
            };
            let found: Vec<_> = found.into_iter().filter_map(now).collect();
            if !found.is_empty() {
                return Ok(found);
            }
        }
    }
    /// Save the channel with the changes of its waiting rows, also after a
    /// failure. Each of them is complete, and a crash before this repeats them.
    /// Nothing follows a save that failed.
    pub(crate) async fn save_all<T>(
        &self,
        ch: &mut Channel,
        mut unsaved: Unsaved,
        done: Result<T>,
    ) -> Result<T> {
        if unsaved.changed && !unsaved.lost {
            self.save_now(ch, &mut unsaved).await?;
        }
        done
    }
    async fn save_now(&self, ch: &mut Channel, unsaved: &mut Unsaved) -> Result<()> {
        let saved = self.save(ch, unsaved.take()).await;
        unsaved.lost = saved.is_err();
        saved
    }
    /// Only one commit for many documents, because each has the whole channel.
    async fn save_large(&self, ch: &mut Channel, unsaved: &mut Unsaved) -> Result<()> {
        match unsaved.is_large() {
            true => self.save_now(ch, unsaved).await,
            false => Ok(()),
        }
    }
    /// The key and the rows of the next part of a waiting document. There is none
    /// behind a damaged one, because its rows wait for the repair.
    pub(crate) async fn next_part(
        &self,
        ch: &Channel,
        id: &str,
        after: Option<&str>,
    ) -> Result<Option<(String, Vec<Row>)>> {
        let prefix = ch.quarantine_prefix(Some(id));
        let store = self.reactor.store();
        let page = scan_around(store.as_ref(), QUARANTINE, &prefix, after, 1).await?;
        let part = page.entries.into_iter().next();
        Ok(part.and_then(|part| Some((part.key, unpack(part.value).ok()?))))
    }
    /// Keep the rows of a failure and report it. The channel continues after
    /// the caller has saved the batch.
    pub(crate) fn quarantine(
        &self,
        ch: &mut Channel,
        failure: Failure,
        batch: &mut Commit,
    ) -> Result<()> {
        let letter = letter(&failure.rows, &failure.error)?;
        let unchecked = Unchecked::after(&failure.error, None)?;
        if let Some(damage) = ph_reactor::damage(&failure.error) {
            self.reactor.leave_out(damage);
        }
        // The reactor has told of the signer, once for all of its documents.
        if unchecked.is_none() {
            tracing::error!(
                channel = ch.name,
                document = letter.document_id,
                operations = letter.operation_count,
                "received operations wait for a retry: {}",
                ph_wire::redact(&letter.error)
            );
        }
        let id = letter.document_id.clone();
        let entry = Quarantine {
            job: letter.job_id.clone(),
            next: 1,
            retry: retries(&letter),
            full: Fault::STORE_FULL.caused(&failure.error),
            protocols: unsupported(&letter, &failure.rows),
            unchecked,
            marker: None,
        };
        batch.put(QUARANTINE, ch.quarantine_key(&id, 0), pack(&failure.rows)?);
        ch.report(letter);
        ch.ask_for_a_hold(&id);
        ch.quarantined.insert(id, entry);
        Ok(())
    }
    /// Newer rows of a waiting document follow the older ones. When they can
    /// repair the failure, they run first, and the older ones after them.
    pub(crate) async fn park(
        &self,
        ch: &mut Channel,
        id: &str,
        mut rows: Vec<Row>,
        receipt: &mut ProgressReceipt,
        unsaved: &mut Unsaved,
    ) -> Result<()> {
        // A peer sends rows again after a lost reply or a restart.
        let (mut after, mut first) = (None, None);
        let mut last: Option<(String, Vec<Row>)> = None;
        loop {
            let parts = self.parts(ch, id, after.as_deref(), unsaved).await?;
            if parts.is_empty() {
                break;
            }
            for (key, part) in parts {
                first.get_or_insert_with(|| key.clone());
                after = Some(key.clone());
                last = part.ok().map(|known| {
                    let ids: BTreeSet<_> = known.iter().map(|r| r.operation.id.as_str()).collect();
                    rows.retain(|r| !ids.contains(r.operation.id.as_str()));
                    (key, known)
                });
            }
        }
        if rows.is_empty() {
            ch.ask_for_a_hold(id);
            return Ok(());
        }
        let retry = ch.quarantined.get(id).is_some_and(|entry| entry.retry);
        if retry {
            match self.apply(ch, rows, false, None, receipt).await? {
                None => {
                    self.release(ch, id, None, receipt, unsaved).await?;
                    return Ok(());
                }
                Some(failure) => rows = failure.rows,
            }
        }
        ch.ask_for_a_hold(id);
        let mut key = None;
        if let Some((name, mut known)) = last
            && Some(&name) != first.as_ref()
            && known.len() + rows.len() <= PART_ROWS
        {
            known.extend(rows.iter().cloned());
            if Weight::measure(&known)?.bytes() <= PART_BYTES {
                (key, rows) = (Some(name), known);
            }
        }
        let entry = ch.quarantined.get_mut(id).context("missing quarantine")?;
        let part = entry.next;
        entry.next += u64::from(key.is_none());
        let key = key.unwrap_or_else(|| ch.quarantine_key(id, part));
        unsaved.put(key, Some(&rows))?;
        self.save_large(ch, unsaved).await
    }
    /// Apply the waiting rows of a document in their order. Without a result
    /// some of them still wait, and the dead letter names the reason. With
    /// `answers`, this asks nobody else about a signer. The caller saves the
    /// channel.
    pub(crate) async fn release(
        &self,
        ch: &mut Channel,
        id: &str,
        answers: Option<&Answers>,
        receipt: &mut ProgressReceipt,
        unsaved: &mut Unsaved,
    ) -> Result<bool> {
        let waiting = ch.quarantined.get(id);
        if let Some(marker) = waiting.and_then(|entry| entry.marker.clone()) {
            Box::pin(self.finish_marker(ch, &marker, 0, receipt)).await?;
            unsaved.note();
            let entry = ch.quarantined.get(id);
            if entry.is_none_or(|entry| entry.marker.is_some()) {
                return Ok(!ch.quarantined.contains_key(id));
            }
        }
        let mut after = None;
        let mut failed: Option<DeadLetter> = None;
        let mut full = false;
        let mut protocols = None;
        let mut unchecked = None;
        let last_try = ch.quarantined.get(id).and_then(|q| q.unchecked.clone());
        let mut progress = false;
        'parts: loop {
            let parts = self.parts(ch, id, after.as_deref(), unsaved).await?;
            let Some((last, _)) = parts.last() else {
                // A later part can bring what an earlier one missed.
                if failed.is_none() || !progress {
                    break;
                }
                (after, failed, progress) = (None, None, false);
                unchecked = None;
                continue;
            };
            after = Some(last.clone());
            for (key, part) in parts {
                let rows = match part {
                    Ok(rows) => rows,
                    // The later rows can need the ones that nobody can read.
                    Err(damage) => {
                        self.reactor.leave_out(&damage);
                        let error = StoreError::from(damage).into();
                        if unchecked.is_none() {
                            unchecked = Unchecked::after(&error, last_try.as_ref())?;
                        }
                        failed.get_or_insert_with(|| ch.unread_letter(id));
                        break 'parts;
                    }
                };
                let count = rows.len();
                let failure = self.apply(ch, rows, false, answers, receipt).await?;
                let mut stop = false;
                match failure {
                    None => {
                        unsaved.put(key, None)?;
                        progress = true;
                    }
                    Some(failure) => {
                        if failure.rows.len() < count {
                            unsaved.put(key, Some(&failure.rows))?;
                        }
                        let letter = letter(&failure.rows, &failure.error)?;
                        stop = !repairable(&letter.error_type);
                        if unchecked.is_none() {
                            unchecked = Unchecked::after(&failure.error, last_try.as_ref())?;
                        }
                        if failed.is_none() {
                            full = Fault::STORE_FULL.caused(&failure.error);
                            protocols = unsupported(&letter, &failure.rows);
                            failed = Some(letter);
                        }
                    }
                }
                self.save_large(ch, unsaved).await?;
                if stop {
                    break 'parts;
                }
            }
        }
        let done = failed.is_none();
        match failed {
            Some(letter) => {
                if !ch.dead_letters.contains(&letter) {
                    unsaved.changed |= ch.forget_letters(id);
                    unsaved.changed |= ch.add_letter(letter.clone());
                }
                if let Some(entry) = ch.quarantined.get_mut(id) {
                    let now = Quarantine {
                        next: entry.next,
                        retry: retries(&letter),
                        full,
                        protocols,
                        unchecked,
                        marker: None,
                        job: letter.job_id,
                    };
                    unsaved.changed |= *entry != now;
                    *entry = now;
                }
            }
            None => {
                unsaved.changed = true;
                ch.forget_letters(id);
                ch.quarantined.remove(id);
                ch.refusals
                    .retain(|r| r.document_id != id || r.kind.is_some());
            }
        }
        Ok(done)
    }
    /// Give each waiting document one more attempt, in both directions.
    pub(crate) async fn retry_documents(&self, ch: &mut Channel) -> Result<usize> {
        ch.forget_attempts();
        self.prepare_retry(ch)?;
        self.save(ch, Commit::default()).await?;
        let mut count = 0;
        for ids in ch.retried().chunks(ch.group(GROUP)) {
            let mut unsaved = Unsaved::default();
            let work = async {
                for id in ids {
                    let receipt = &mut Default::default();
                    let done = self.release(ch, id, None, receipt, &mut unsaved).await?;
                    count += usize::from(done);
                }
                Ok(())
            };
            let done = work.await;
            self.save_all(ch, unsaved, done).await?;
        }
        Ok(count)
    }
    /// The same at a start, for the next group of documents after `last`, or
    /// until it is `stopped`. Returns how many were applied, and whether there
    /// can be more. Many documents can wait for room or for a model. While that
    /// is missing, each start would try all of them for nothing.
    pub(crate) async fn retry_at_start(
        &self,
        ch: &mut Channel,
        last: &mut Option<String>,
        stopped: &(dyn Fn() -> bool + Sync),
    ) -> Result<(usize, bool)> {
        if last.is_none() {
            let before = ch.state();
            self.prepare_retry(ch)?;
            if ch.state() != before {
                self.save(ch, Commit::default()).await?;
            }
        }
        let space = self.reactor.store().space();
        let full = space.is_some_and(|space| space.is_over(Space::FULL));
        let mut unsaved = Unsaved::default();
        let work = self.retry_group(ch, last, stopped, full, &mut unsaved);
        let done = work.await;
        self.save_all(ch, unsaved, done).await
    }
    async fn retry_group(
        &self,
        ch: &mut Channel,
        last: &mut Option<String>,
        stopped: &(dyn Fn() -> bool + Sync),
        full: bool,
        unsaved: &mut Unsaved,
    ) -> Result<(usize, bool)> {
        let (mut count, mut tried) = (0, 0);
        let mut waiting = ch.retried();
        waiting.retain(|id| last.as_ref().is_none_or(|last| id > last));
        let group = ch.group(GROUP);
        for id in waiting {
            if tried >= group || stopped() {
                return Ok((count, !stopped()));
            }
            let entry = ch.quarantined.get(&id);
            let vain = full && entry.is_some_and(|entry| entry.full);
            if !vain && !self.is_vain(ch, &id).await? {
                let receipt = &mut Default::default();
                let done = self.release(ch, &id, None, receipt, unsaved).await?;
                count += usize::from(done);
                tried += 1;
            }
            *last = Some(id);
        }
        Ok((count, false))
    }
    fn prepare_retry(&self, ch: &mut Channel) -> Result<()> {
        ch.offer_again();
        // The questions about signers can take long, so they come later.
        ch.ask_soon()
    }
    /// Whether another attempt can only end as the last one: this version still
    /// lacks the protocol or the model of the first waiting rows, and the channel
    /// says so already or has no place for a report. A document that waits for
    /// the version of a later upgrade has an attempt at each start.
    async fn is_vain(&self, ch: &Channel, id: &str) -> Result<bool> {
        let Some(entry) = ch.quarantined.get(id) else {
            return Ok(false);
        };
        let protocols = entry.protocols.as_ref();
        let reason = if protocols.is_some_and(|p| ph_wire::check_protocol(p).is_err()) {
            UNSUPPORTED
        } else if self.needs_model(ch, id).await? {
            NO_MODEL
        } else {
            return Ok(false);
        };
        let mut letters = ch.dead_letters.iter();
        let letter = letters.find(|d| d.document_id == id && d.job_id == entry.job);
        Ok(match letter {
            Some(letter) => letter.error_type == reason,
            None => ch.is_full(Kind::Other) && ch.oldest_dropped().is_none(),
        })
    }
    async fn needs_model(&self, ch: &Channel, id: &str) -> Result<bool> {
        let Some((_, rows)) = self.next_part(ch, id, None).await? else {
            return Ok(false);
        };
        let Some(first) = rows.first() else {
            return Ok(false);
        };
        // A later upgrade can be a refused one, whose version nobody needs.
        let is_later = |a: &Action| a.kind == "UPGRADE_DOCUMENT" && a.input["fromVersion"] != 0;
        let actions = rows.iter().map(|row| &row.operation.action);
        let actions: Vec<_> = actions.filter(|action| !is_later(action)).collect();
        self.reactor
            .needs_model(&first.context.key(), &actions)
            .await
    }
    /// Give up the rows of the dead letter and continue after them.
    pub(crate) async fn skip(&self, ch: &mut Channel, id: &str) -> Result<()> {
        let mut unsaved = Unsaved::default();
        let entry = ch.quarantined.get(id);
        if entry.is_some_and(|entry| entry.marker.is_some()) {
            // The erasure comes before the rows, which stay.
            ch.drop_marker(id);
        } else if let Some((key, _)) = self.parts(ch, id, None, &unsaved).await?.first() {
            unsaved.put(key.clone(), None)?;
        }
        ch.forget_letters(id);
        self.save(ch, unsaved.take()).await?;
        self.release_now(ch, id, None).await?;
        Ok(())
    }
    /// The same as [`Self::release`], with a save of the channel.
    pub(crate) async fn release_now(
        &self,
        ch: &mut Channel,
        id: &str,
        answers: Option<&Answers>,
    ) -> Result<bool> {
        let (mut receipt, mut unsaved) = Default::default();
        let done = self
            .release(ch, id, answers, &mut receipt, &mut unsaved)
            .await;
        self.save_all(ch, unsaved, done).await
    }
    /// Delete the waiting rows of a purged document.
    pub(crate) async fn discard(&self, ch: &Channel, id: &str) -> Result<()> {
        self.clear(QUARANTINE, &ch.quarantine_prefix(Some(id)), 8)
            .await
    }
    pub(crate) async fn clear(&self, table: &str, prefix: &str, page: u32) -> Result<()> {
        self.clear_while(table, prefix, page, None).await
    }
    /// Delete these records, also damaged ones, only while the state of this
    /// channel is at this revision.
    pub(crate) async fn clear_while(
        &self,
        table: &str,
        prefix: &str,
        page: u32,
        channel: Option<(&str, u64)>,
    ) -> Result<()> {
        loop {
            let store = self.reactor.store();
            let found = scan_around(store.as_ref(), table, prefix, None, page).await?;
            let sound = found.entries.into_iter().map(|row| row.key);
            let damaged = found.damaged.into_iter().map(|row| row.key);
            let mut batch = Commit::default();
            for key in sound.chain(damaged) {
                batch.delete(table, key);
            }
            if batch.changes.is_empty() {
                return Ok(());
            }
            if let Some((key, revision)) = channel {
                batch.guard(STATE, key, revision);
            }
            store.commit(batch).await?;
        }
    }
    /// The peer refuses a local document. Stop sending it, so that the others
    /// arrive. Its operations stay in the local history.
    pub(crate) async fn reject(
        &self,
        ch: &mut Channel,
        rows: &[Row],
        error: &anyhow::Error,
    ) -> Result<()> {
        let letter = letter(rows, error)?;
        if rows
            .iter()
            .any(|r| r.operation.action.kind == ph_reactor::PURGE_ACTION)
        {
            // A confirmation of later rows must not count for the marker.
            ch.add_marker_refusal(letter.document_id.clone())?;
            let error_type = MARKER_REFUSED.into();
            ch.dead_letters.retain(|d| d.job_id != letter.job_id);
            ch.add_letter(DeadLetter {
                error_type,
                ..letter
            });
            return self.save(ch, Commit::default()).await;
        }
        self.reject_letter(ch, letter, Cause::Refused, false).await
    }
    pub(crate) async fn reject_letter(
        &self,
        ch: &mut Channel,
        letter: DeadLetter,
        cause: Cause,
        reported: bool,
    ) -> Result<()> {
        ch.reject(letter, cause, reported)?;
        self.save(ch, Commit::default()).await
    }
}

impl Channel {
    /// The peer stopped these documents. Stop them here too, as a TypeScript
    /// client does. The peer never confirms the operations that failed.
    /// The end of the exchange saves the channel. Until then the peer reports
    /// them again.
    pub(crate) fn reject_reported(&mut self, reported: &[DeadLetter]) -> Result<()> {
        for (id, rejection) in &mut self.rejected {
            let mut causes = reported
                .iter()
                .filter(|d| d.document_id == *id)
                .filter_map(cause)
                .peekable();
            // Somebody repaired the other failures of the document, and later
            // operations can repair the ones that are left.
            if rejection.reported
                && causes.peek().is_some()
                && causes.all(|cause| cause == Cause::Repairable)
            {
                rejection.cause = Cause::Repairable;
            }
        }
        for letter in reported {
            let Some(cause) = cause(letter) else { continue };
            self.drop_failed(letter);
            let id = &letter.document_id;
            let known = |r: &Rejection| {
                let refused = r.cause == Cause::Refused;
                let same = r.reported && (refused || r.cause == cause);
                // The peer can also refuse the calls for this document.
                !r.open && (same || refused && cause == Cause::Repairable)
            };
            if self.rejected.get(id).is_some_and(known) {
                continue;
            }
            if cause == Cause::Refused {
                self.leave(u64::MAX, Some(id));
            }
            self.reject(letter.clone(), cause, true)?;
        }
        Ok(())
    }
    /// Stop the document of the letter. The caller saves the channel.
    fn reject(&mut self, letter: DeadLetter, cause: Cause, reported: bool) -> Result<()> {
        tracing::error!(
            channel = self.name,
            document = letter.document_id,
            "the peer does not accept a document: {}",
            ph_wire::redact(&letter.error)
        );
        let id = letter.document_id.clone();
        let previous = self.rejected.get(&id).cloned();
        let attempts = previous.as_ref().map_or(0, |r| r.attempts) + 1;
        // Soon at first, then after 4, 8 and at most 600 seconds.
        let seconds = if attempts == 1 {
            0
        } else {
            (1_i64 << attempts.min(10)).min(600)
        };
        let rejection = Rejection {
            job: letter.job_id.clone(),
            open: false,
            attempts,
            next_attempt: parse_millis(&timestamp())? + seconds * 1000,
            cause,
            reported,
            scopes: (cause == Cause::Unconfirmed)
                .then(|| self.visible.get(&id).cloned())
                .flatten(),
        };
        if let Some(previous) = previous {
            self.dead_letters
                .retain(|d| d.document_id != id || d.job_id != previous.job);
        }
        self.dead_letters
            .retain(|d| d.document_id != id || d.job_id != letter.job_id);
        self.rejected.insert(id, rejection);
        self.add_letter(letter);
        Ok(())
    }
    /// How many documents belong to one save of the channel, and at least so
    /// many. The record of the channel grows with the waiting documents, so all
    /// saves together have only some times its size. A failed save repeats its
    /// group, so a group has an end too.
    pub(crate) fn group(&self, least: usize) -> usize {
        least.max((self.quarantined.len() / 32).min(512))
    }
    /// The waiting documents without an open question about a signer.
    fn retried(&self) -> Vec<String> {
        let waiting = self.quarantined.iter();
        let waiting = waiting.filter(|(_, entry)| entry.unchecked.is_none());
        waiting.map(|(id, _)| id.clone()).collect()
    }
    /// Send the whole history of a refused document again. The peer skips what
    /// it has. The positions of its rows can already be acknowledged.
    fn send_again(&mut self, id: &str) {
        self.outbox.retain(|p| p.marker || p.id != id);
        self.catch_up.insert(id.to_owned(), 0);
    }
    /// Whether a new start can continue something here.
    pub(crate) fn waits(&self) -> bool {
        self.parts > 0 || !self.quarantined.is_empty() || !self.rejected.is_empty()
    }
    /// Try all documents that the peer refused once more.
    pub(crate) fn offer_again(&mut self) {
        self.offer(|_| true);
        for rejection in self.rejected.values_mut() {
            rejection.attempts = 0;
        }
    }
    pub(crate) fn offer_due(&mut self) -> Result<()> {
        let now = parse_millis(&timestamp())?;
        self.offer(|r| r.next_attempt <= now);
        Ok(())
    }
    fn offer(&mut self, due: impl Fn(&Rejection) -> bool) {
        let mut offered = vec![];
        for (id, rejection) in &mut self.rejected {
            let stays = rejection.reported || rejection.cause == Cause::Unconfirmed;
            if !rejection.open && !stays && due(rejection) {
                rejection.open = true;
                offered.push(id.clone());
            }
        }
        for id in offered {
            self.send_again(&id);
        }
    }
    /// An operator lets the document go again, without its dead letter.
    pub(crate) fn offer_document(&mut self, id: &str) {
        if let Some(rejection) = self.rejected.remove(id) {
            self.forget_rejection(id, &rejection);
            self.send_again(id);
        }
    }
    /// Everything was sent and confirmed, so the peer accepts the documents now.
    pub(crate) fn settle_offers(&mut self) {
        let open = |r: &&String| self.rejected[*r].open && !self.unconfirmed.holds(r);
        for id in self
            .rejected
            .keys()
            .filter(open)
            .cloned()
            .collect::<Vec<_>>()
        {
            if let Some(rejection) = self.rejected.remove(&id) {
                self.forget_rejection(&id, &rejection);
            }
        }
    }
    pub(crate) fn forget_rejection(&mut self, id: &str, rejection: &Rejection) {
        self.dead_letters
            .retain(|d| d.document_id != id || d.job_id != rejection.job);
    }
    /// The peer refuses the document, and no attempt runs at the moment.
    pub fn remedy(&self, letter: &DeadLetter) -> Remedy {
        let document = letter.document_id.as_str();
        let refused = |r: &Rejection| r.job == letter.job_id && !r.reported;
        let waits = |q: &Quarantine| q.job == letter.job_id;
        if self.rejected.get(document).is_some_and(refused) {
            Remedy::Send
        } else if self.quarantined.get(document).is_some_and(waits) {
            Remedy::Apply
        } else {
            Remedy::Report
        }
    }
    /// The server holds a document that this side cannot run. It sends the
    /// document again to a new channel and after each new manifest, so the
    /// request is repeated then.
    fn ask_for_a_hold(&mut self, id: &str) {
        if let Some(letter) = self.unsupported(id) {
            let branch = letter.branch.clone();
            self.refuse(Refusal {
                document_id: id.into(),
                branch,
                kind: None,
            });
        }
    }
    fn unsupported(&self, id: &str) -> Option<&DeadLetter> {
        let refused = |d: &&DeadLetter| d.document_id == id && d.error_type == UNSUPPORTED;
        let mut letters = self.dead_letters.iter();
        letters.find(|letter| refused(letter) && !self.is_stale(letter))
    }
    /// Whether this version can run a document that an earlier one refused. As in
    /// TypeScript, its peer must not hold the document again. The waiting rows
    /// follow at the next retry.
    pub(crate) fn is_stale(&self, letter: &DeadLetter) -> bool {
        let waiting = self.quarantined.get(&letter.document_id);
        let protocols = waiting.and_then(|entry| entry.protocols.as_ref());
        letter.error_type == UNSUPPORTED
            && protocols.is_some_and(|protocols| ph_wire::check_protocol(protocols).is_ok())
    }
    /// An earlier version can have left a request that nobody needs any more.
    pub(crate) fn drop_stale_refusals(&mut self) {
        let mut refusals = std::mem::take(&mut self.refusals);
        refusals.retain(|r| r.kind.is_some() || self.unsupported(&r.document_id).is_some());
        self.refusals = refusals;
    }
    pub(crate) fn is_rejected(&self, id: &str) -> bool {
        self.rejected.get(id).is_some_and(Rejection::stops)
    }
    /// A server cannot refuse what it has received. Report rows that nobody
    /// asked for, without keeping them.
    pub(crate) fn report_unrequested(&mut self, row: &Row) {
        debug_assert!(self.role == Role::Request);
        let id = &row.context.document_id;
        let known = |d: &DeadLetter| d.error_type == UNREQUESTED && &d.document_id == id;
        if self.dead_letters.iter().any(known) {
            return;
        }
        self.add_letter(DeadLetter {
            document_id: id.clone(),
            branch: row.context.branch.clone(),
            scopes: vec![row.context.scope.clone()],
            error: "operation outside channel filter".into(),
            error_type: UNREQUESTED.into(),
            job_id: row.operation.id.clone(),
            operation_count: 1,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refused_markers_count_besides_the_other_letters() {
        let letter = |id: usize, kind: &str| {
            serde_json::json!({"documentId":id.to_string(),"branch":"main","scopes":[],
                "errorType":kind,"error":"","jobId":"","operationCount":1})
        };
        let more = 2 * MAX_LETTERS;
        let letters = (0..more).map(|n| letter(n, UNCLASSIFIED));
        let markers = (0..more).map(|n| letter(n, MARKER_REFUSED));
        let letters = received(letters.chain(markers).collect()).unwrap();
        let markers = letters.iter().filter(|l| l.error_type == MARKER_REFUSED);
        assert_eq!((markers.count(), letters.len()), (more, more + MAX_LETTERS));
    }

    /// The names of the errors as TypeScript reads them in `classifyJobFailure`.
    #[test]
    fn a_dead_letter_has_the_type_of_typescript() {
        for (message, kind) in [
            ("ModelUnavailable: lab/sprint", "MODEL_UNAVAILABLE"),
            ("Forbidden: no permission", "FORBIDDEN"),
            ("InvalidSignatureError: a: Forbidden", "SIGNATURE_INVALID"),
            ("HashMismatchError: a", "HASH_MISMATCH"),
            ("ExcessiveReshuffleError: a", "EXCESSIVE_SHUFFLE"),
            (
                "AuthTimestampNotMonotonic: a",
                "AUTH_TIMESTAMP_NOT_MONOTONIC",
            ),
            (
                "InvalidOperationTimestampError: \"AuthTimestampNotMonotonic\"",
                "INVALID_TIMESTAMP",
            ),
            (
                "apply: UnsupportedProtocolVersionError: a",
                "UNSUPPORTED_PROTOCOL",
            ),
            ("PEER_PROTOCOL_UNSUPPORTED", "PEER_PROTOCOL_UNSUPPORTED"),
            ("DocumentPurgedError: a", "DOCUMENT_PURGED"),
            ("missing genesis", "MISSING_OPERATIONS"),
            ("DocumentNotFoundError: a", "MISSING_OPERATIONS"),
            ("DocumentNotDeletedError: a", "PURGE_PRECONDITION"),
            ("GroupInUseError: a", "PURGE_PRECONDITION"),
            ("PurgeTooLargeError: a", "PURGE_PRECONDITION"),
            ("ReservedActionError: a", "RESERVED_ACTION"),
            ("SubmittedUndoRefusedError: a", "RESERVED_ACTION"),
            ("UndoOperationRefusedError: a", "RESERVED_ACTION"),
            ("something else", "UNCLASSIFIED"),
        ] {
            assert_eq!(classify(message), kind, "{message}");
        }
    }
    #[test]
    fn a_stored_letter_of_an_earlier_version_still_waits_for_a_person() {
        for kind in ["SYNC_OPERATION_FAILED", UNCLASSIFIED] {
            let letter: DeadLetter = serde_json::from_value(serde_json::json!({
                "documentId": "a", "branch": "main", "scopes": ["global"],
                "error": "ChannelError[inbox]: a", "errorType": kind,
                "jobId": "b", "operationCount": 1,
            }))
            .unwrap();
            assert!(!retries(&letter));
            assert!(cause(&letter) == Some(Cause::Refused));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_channel_without_room_tries_less_and_less_often() {
        let (crowds, key) = (super::Crowds::default(), "serve:a".to_owned());
        let minute = std::time::Duration::from_secs(60);
        let mut pauses = vec![];
        for _ in 0..8 {
            crowds.note(key.clone(), 5);
            let mut pause = 0;
            while crowds.rests(&key, 5) {
                // One document less can make room.
                assert!(!crowds.rests(&key, 4));
                tokio::time::advance(minute).await;
                pause += 1;
            }
            assert!(crowds.has(&key));
            pauses.push(pause);
        }
        assert_eq!(pauses, [1, 2, 4, 8, 16, 32, 60, 60]);
        crowds.note(key.clone(), 4);
        tokio::time::advance(minute).await;
        assert!(!crowds.rests(&key, 4));
    }
}
