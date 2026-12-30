use crate::{
    Channel, DeadLetter, Envelope, EnvelopeType, INBOX, Role, Row, STATE, SyncManager,
    quarantine::{Failure, PEER_UNSUPPORTED, UNCLASSIFIED, UNSUPPORTED, Unsaved, temporary},
    received::{pack, unpack},
    state::Ended,
    undecided,
};
use anyhow::{Result, anyhow, ensure};
use futures::stream::{self, StreamExt};
use ph_reactor::{Answers, Arrival, Reactor};
use ph_store::Commit;
use ph_wire::Fault;
use ph_wire::{DocumentKey, GLOBAL, LOCAL, Operation, Weight, protocols, validate_name};
use serde::{Deserialize, Serialize};
use std::{
    borrow::{Borrow, Cow},
    collections::{BTreeMap, BTreeSet, VecDeque},
    hash::{DefaultHasher, Hash, Hasher},
};

/// How many documents of a page run at the same time, if the store can put
/// their commits in one write. Otherwise as many as there are executors.
const TOGETHER: usize = 16;
/// The job of a dead letter for a stored page that cannot be read.
const UNREADABLE: &str = "inbox";
/// Say it to the peer, which has the operations. It must never read `true`.
const LOST: &str = "The server does not have all of these operations any more. Send them again.";
/// The replay of a document has the same words.
const NO_BEGINNING: &str = "missing genesis upgrade";
const OUTSIDE_FILTER: &str = "operation outside channel filter";

/// Keys are scoped to a transport batch. TypeScript restarts numbering at 0
/// on each push, so deduplication across batches uses signed operation ids.
pub fn ordered(envelopes: &[Envelope]) -> Result<Vec<usize>> {
    let mut keys = BTreeMap::new();
    for (idx, envelope) in envelopes.iter().enumerate() {
        if let Some(key) = &envelope.key {
            ensure!(
                !key.is_empty() && keys.insert(key.as_str(), idx).is_none(),
                "duplicate envelope key"
            );
        }
    }
    let mut counts = vec![0; envelopes.len()];
    let mut children = vec![vec![]; envelopes.len()];
    let mut ready = VecDeque::new();
    for (idx, envelope) in envelopes.iter().enumerate() {
        for dep in envelope.depends_on.iter().flatten() {
            // A job of an earlier page is already processed. TypeScript still
            // names it when a history does not fit in one page.
            let Some(&parent) = keys.get(dep.as_str()) else {
                continue;
            };
            counts[idx] += 1;
            children[parent].push(idx);
        }
        if counts[idx] == 0 {
            ready.push_back(idx);
        }
    }
    let mut result = vec![];
    while let Some(idx) = ready.pop_front() {
        result.push(idx);
        for &next in &children[idx] {
            counts[next] -= 1;
            if counts[next] == 0 {
                ready.push_back(next)
            }
        }
    }
    ensure!(
        result.len() == envelopes.len(),
        "cyclic envelope dependency"
    );
    Ok(result)
}

/// The rows of each document. `rows` has the ones of each envelope.
fn group_page<T: Borrow<Row>>(order: &[usize], mut rows: Vec<Vec<T>>) -> Vec<Vec<T>> {
    let mut groups = Vec::<Vec<T>>::new();
    let mut index = BTreeMap::<DocumentKey, usize>::new();
    for &envelope in order {
        for row in std::mem::take(&mut rows[envelope]) {
            let key = row.borrow().context.key();
            let i = *index.entry(key).or_insert_with(|| {
                groups.push(vec![]);
                groups.len() - 1
            });
            groups[i].push(row);
        }
    }
    // A referenced group's time line can affect decisions even when it
    // appears later in the transport. Group commits also invalidate old views.
    for rows in &mut groups {
        rows.sort_by_key(|row| row.borrow().context.ordinal);
    }
    groups
}

/// One internal page is one durable step. A larger push takes several, so that
/// no step holds a long write transaction.
const PAGE: (usize, usize) = (512, 4 * 1024 * 1024);

/// The stored form of a step.
#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct Part {
    pub envelopes: Vec<Envelope>,
    /// Every row up to this position is in this step or an earlier one.
    processed: u64,
}

/// What the steps need to know about a received row.
pub(crate) trait Weighed {
    fn ordinal(&self) -> u64;
    /// The bytes of its JSON.
    fn size(&self) -> Result<usize>;
}
impl<T: Borrow<Row>> Weighed for T {
    fn ordinal(&self) -> u64 {
        self.borrow().context.ordinal
    }
    fn size(&self) -> Result<usize> {
        Ok(Weight::measure(self.borrow())?.bytes())
    }
}
/// The rows of a step by document, and its last processed position.
pub(crate) type Step<T> = (Vec<Vec<T>>, u64);

/// Cut the documents of a page into steps. The order stays the same as when
/// the whole page is processed at once.
pub(crate) fn steps<T: Weighed>(
    groups: Vec<Vec<T>>,
    high: u64,
    (most_rows, most_bytes): (usize, usize),
) -> Result<Vec<Step<T>>> {
    let mut steps = vec![];
    let mut step = Vec::<Vec<T>>::new();
    let (mut count, mut bytes) = (0, 0);
    for rows in groups {
        let mut part = vec![];
        for row in rows {
            let size = row.size()?;
            if count == most_rows || count > 0 && bytes + size > most_bytes {
                step.push(std::mem::take(&mut part));
                steps.push(std::mem::take(&mut step));
                (count, bytes) = (0, 0);
            }
            count += 1;
            bytes += size;
            part.push(row);
        }
        step.push(part);
    }
    steps.push(step);
    // A later step can hold an earlier position, because one document follows
    // another. The peer must not take such a row as processed.
    let mut limit = high;
    let mut result = Vec::with_capacity(steps.len());
    for mut step in steps.into_iter().rev() {
        step.retain(|rows| !rows.is_empty());
        let first = step.iter().flatten().map(Weighed::ordinal).min();
        result.push((step, limit));
        limit = first.map_or(limit, |first| limit.min(first - 1));
    }
    result.reverse();
    Ok(result)
}
impl Part {
    pub fn new(channel: &str, (documents, processed): Step<Row>) -> Self {
        let envelope =
            |(key, rows): (usize, _)| Envelope::operations(channel, key.to_string(), vec![], rows);
        let envelopes = documents.into_iter().enumerate().map(envelope).collect();
        Self {
            envelopes,
            processed,
        }
    }
}
/// A part whose rows still belong to the received page.
#[derive(serde::Serialize)]
struct PartView<'a> {
    envelopes: Vec<EnvelopeView<'a>>,
    processed: u64,
}
/// An envelope as [`Part::new`] makes it.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct EnvelopeView<'a> {
    #[serde(rename = "type")]
    kind: EnvelopeType,
    channel_meta: ph_wire::ChannelMeta,
    operations: Vec<&'a Row>,
    key: String,
    depends_on: [&'a str; 0],
}
impl<'a> PartView<'a> {
    fn new(channel: &str, (documents, processed): Step<&'a Row>) -> Self {
        let envelope = |(key, operations): (usize, _)| EnvelopeView {
            kind: EnvelopeType::Operations,
            channel_meta: ph_wire::ChannelMeta { id: channel.into() },
            operations,
            key: key.to_string(),
            depends_on: [],
        };
        Self {
            envelopes: documents.into_iter().enumerate().map(envelope).collect(),
            processed,
        }
    }
}
/// What [`SyncManager::stage`] stored.
pub(crate) struct Staged {
    /// For each row of each envelope, whether it was accepted.
    kept: Vec<Vec<bool>>,
    order: Vec<usize>,
    /// The number of the refused rows.
    refused: usize,
    high: u64,
}
impl Staged {
    /// The rows of a page that needed only one part.
    fn part(self, channel: &str, envelopes: Vec<Envelope>) -> Part {
        let rows = envelopes
            .into_iter()
            .zip(self.kept)
            .map(|(envelope, kept)| {
                let rows = envelope.operations.into_iter().flatten().zip(kept);
                rows.filter_map(|(row, kept)| kept.then_some(row)).collect()
            });
        let groups = group_page(&self.order, rows.collect());
        Part::new(channel, (groups, self.high))
    }
}
/// The parts of one page. Several servers can store a page for a channel at the
/// same time. Each page has a name, and only the one that the state names
/// counts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Stored {
    pub name: String,
    /// The first part that is not processed.
    next: u64,
}
impl Stored {
    /// For a page that is stored while its channel is at this revision. Only
    /// the next revision can name it.
    pub fn new(revision: u64) -> Self {
        let name = format!("{}{}", names_at(revision), uuid::Uuid::new_v4());
        Self { name, next: 0 }
    }
}
/// How the names begin that a page gets at this revision of its channel. They
/// have the order of the revisions, after the parts of an earlier version.
fn names_at(revision: u64) -> String {
    format!("page:{revision:020}-")
}
/// Names of channels cannot contain control characters, so no prefix is
/// ambiguous.
fn inbox_prefix(channel: &str) -> String {
    format!("{channel}\n")
}
impl Channel {
    pub(crate) fn inbox_prefix(&self) -> String {
        inbox_prefix(&self.storage_key())
    }
    pub(crate) fn inbox_key(&self, page: &str, part: u64) -> String {
        format!("{}{page}\n{part:020}", self.inbox_prefix())
    }
    /// The keys of the parts that wait. `None` if an earlier version stored
    /// them, which had no other parts of this channel.
    pub(crate) fn inbox_keys(&self) -> Option<Vec<String>> {
        let page = self.inbox.as_ref()?;
        let parts = page.next..page.next + self.parts;
        Some(parts.map(|part| self.inbox_key(&page.name, part)).collect())
    }
}
/// Whether a part of a page was not in the store any more.
fn is_lost(error: &anyhow::Error) -> bool {
    Fault::of(error).is_some_and(|fault| fault.detail() == Some(LOST))
}
fn lost() -> anyhow::Error {
    Fault::SERVER_BUSY.because(LOST).into()
}

/// Signature checks take long. Let other tasks run between them.
async fn pause() {
    ph_rt::yield_now().await;
}

/// The type of a dead letter for a drive whose state differs at the peer.
/// Its rows are stored here, so nothing waits for a repair.
pub const HASH_MISMATCH: &str = "HASH_MISMATCH";

/// Report a drive whose state differs at the peer. A received row carries the
/// hash of the peer's state after it. The index of a row counts the rows before
/// it, so while both indexes grow by the same number, both peers have the same
/// rows, and the hashes must be equal. Concurrent edits give a row another
/// index at the peer. Nothing is compared then until a hash is equal again.
fn compare_states(state: &mut Channel, received: &[Row], stored: &[Operation]) {
    let stored: BTreeMap<_, _> = stored.iter().map(|op| (op.id.as_str(), op)).collect();
    for Row { context, operation } in received {
        let model = context.document_type.as_str();
        if !matches!(model, ph_drive::DRIVE | ph_drive::document_drive::ID) {
            return;
        }
        let key = context.key();
        let stream = |scope: &str| format!("{}/{scope}", key.storage_key());
        if operation.action.kind == "UPGRADE_DOCUMENT" && operation.action.input["fromVersion"] != 0
        {
            // It replaces the state of both scopes.
            state.agreed.insert(stream(GLOBAL), None);
            state.agreed.insert(stream(LOCAL), None);
        }
        let scope = context.scope.as_str();
        let Some(local) = stored.get(operation.id.as_str()) else {
            continue;
        };
        if !matches!(scope, GLOBAL | LOCAL) || operation.hash.is_empty() {
            continue;
        }
        let reported = |letter: &DeadLetter| {
            letter.error_type == HASH_MISMATCH
                && letter.document_id == key.document_id
                && letter.branch == key.branch
                && letter.scopes == [scope]
        };
        let stream = stream(scope);
        if operation.hash == local.hash {
            let position = (operation.index, local.index);
            state.agreed.insert(stream, Some(position));
            state.dead_letters.retain(|letter| !reported(letter));
            continue;
        }
        // Rows that this peer wrote in between are in both streams.
        let same_rows = match state.agreed.insert(stream, None) {
            Some(Some((remote, here))) => {
                operation.index.checked_sub(remote) == local.index.checked_sub(here)
                    && operation.index > remote
            }
            Some(None) => false,
            None => operation.index == local.index,
        };
        if !same_rows
            || operation.skip != 0
            || local.skip != 0
            || operation.denied_reason.is_some()
            || local.denied_reason.is_some()
            || matches!(operation.action.kind.as_str(), "NOOP" | "RETRACT")
        {
            continue;
        }
        tracing::warn!(
            document = key.document_id,
            scope,
            operation = operation.id,
            action = operation.action.kind,
            "the drive state differs from the peer"
        );
        state.dead_letters.retain(|letter| !reported(letter));
        state.add_letter(DeadLetter {
            document_id: key.document_id.clone(),
            branch: key.branch.clone(),
            scopes: vec![scope.into()],
            error: format!(
                "HashMismatchError: the state after {} {} has hash {} at the peer and {} here",
                operation.action.kind, operation.id, operation.hash, local.hash
            ),
            error_type: HASH_MISMATCH.into(),
            job_id: operation.id.clone(),
            operation_count: 1,
        });
    }
}

fn check_created_protocol(row: &Row) -> Result<()> {
    let action = &row.operation.action;
    if action.kind == "CREATE_DOCUMENT" {
        ph_wire::check_protocol(&action.input["protocolVersions"])?;
    }
    Ok(())
}

/// Enough to notice two operations at one position by mistake.
fn digest(id: &str) -> u64 {
    let mut hasher = DefaultHasher::new();
    id.hash(&mut hasher);
    hasher.finish()
}

/// What the checks of a page learn from one envelope to the next.
pub(crate) struct Admission {
    /// The highest position so far.
    pub high: u64,
    /// The hash of the operation at each position.
    positions: BTreeMap<u64, u64>,
    /// The documents of another protocol, and the ones with an operation that
    /// nobody can read. Their signatures can have another form too, so one
    /// report about the document says more than one for each row.
    foreign: BTreeSet<DocumentKey>,
    checked: usize,
    signatures: usize,
    unrequested: usize,
}
impl Admission {
    pub fn new(state: &Channel) -> Self {
        let letters = state.dead_letters.iter();
        Self {
            high: state.progress.processed,
            positions: BTreeMap::new(),
            foreign: letters
                .filter(|letter| [UNSUPPORTED, PEER_UNSUPPORTED].contains(&&*letter.error_type))
                .map(|letter| DocumentKey::new(&letter.document_id, &letter.branch))
                .collect(),
            checked: 0,
            signatures: 0,
            unrequested: 0,
        }
    }
    /// Count the refusals in the channel. Returns their number.
    pub fn end(&self, state: &mut Channel) -> usize {
        let total = &mut state.progress.signature_refusals;
        *total = total.saturating_add(self.signatures as u64);
        self.signatures + self.unrequested
    }
}

impl SyncManager {
    pub(crate) fn check_count(&self, operations: usize, envelopes: usize) -> Result<()> {
        let limit = self.max_push;
        ensure!(
            operations.max(envelopes) <= limit,
            Fault::BAD_USER_INPUT.because(format!("the push has {operations} operations in {envelopes} envelopes, and the limit is {limit} (server.limits.maxPushOperations)"))
        );
        Ok(())
    }
    /// Check a page before anything of it is stored. An error refuses the whole
    /// page. A server answers it with that error, so the sender knows. What
    /// fails later concerns one document.
    async fn admit_page(&self, state: &mut Channel, envelopes: &[Envelope]) -> Result<Staged> {
        let total: usize = envelopes.iter().map(|e| e.rows().len()).sum();
        self.check_count(total, envelopes.len())?;
        let order = ordered(envelopes)?;
        let rows: Vec<_> = envelopes.iter().flat_map(Envelope::rows).collect();
        self.reactor.check_page(&rows).await?;
        let mut admission = Admission::new(state);
        let mut kept = Vec::with_capacity(envelopes.len());
        for envelope in envelopes {
            kept.push(self.admit(state, &mut admission, envelope).await?);
        }
        Ok(Staged {
            kept,
            order,
            refused: admission.end(state),
            high: admission.high,
        })
    }
    /// Check one envelope of a page, or a part of its rows. The result tells
    /// for each row whether it was accepted.
    pub(crate) async fn admit(
        &self,
        state: &mut Channel,
        seen: &mut Admission,
        envelope: &Envelope,
    ) -> Result<Vec<bool>> {
        ensure!(
            envelope.channel_meta.id == state.transport_id(),
            "channel mismatch"
        );
        if envelope.kind == EnvelopeType::Ack {
            ensure!(envelope.rows().is_empty(), "ACK cannot contain operations");
            return Ok(vec![]);
        }
        ensure!(!envelope.rows().is_empty(), "empty operation envelope");
        let mut kept = Vec::with_capacity(envelope.rows().len());
        for row in envelope.rows() {
            kept.push(self.admit_row(state, seen, row).await?);
        }
        Ok(kept)
    }
    async fn admit_row(
        &self,
        state: &mut Channel,
        seen: &mut Admission,
        row: &Row,
    ) -> Result<bool> {
        seen.checked += 1;
        if seen.checked.is_multiple_of(32) {
            pause().await;
        }
        let key = row.context.key();
        // A server answers with the error. A client cannot, and without its
        // confirmation the server would send the same page for ever.
        let readable = match row.check_target() {
            Err(error) if state.role == Role::Serve => return Err(error),
            result => result.is_ok(),
        };
        // The position of a row and what the filter reads must be right.
        key.validate()?;
        validate_name(&row.context.scope)?;
        ensure!(
            row.context.scope == row.operation.action.scope,
            "operation scope mismatch"
        );
        ensure!(
            row.context.ordinal <= i32::MAX as u64,
            "ordinal exceeds GraphQL Int"
        );
        ensure!(
            row.context.branch == state.filter.branch,
            "branch outside channel filter"
        );
        ensure!(row.context.ordinal > 0, "invalid operation ordinal");
        let operation = digest(&row.operation.id);
        if let Some(prior) = seen.positions.insert(row.context.ordinal, operation) {
            ensure!(prior == operation, "conflicting ordinal in page");
        }
        let action = &row.operation.action;
        if action.kind == ph_reactor::PURGE_ACTION {
            let supported = self.manifest.supports("document-purge", 1);
            ensure!(
                supported || state.role == Role::Request,
                Fault::PEER_PROTOCOL_UNSUPPORTED
            );
            ensure!(
                state.role != Role::Serve
                    || self
                        .access
                        .read(&state.owner, &key.document_id)
                        .map_err(undecided)?
                    || self.reactor.store().is_purged(&key.document_id).await?,
                crate::responder::hidden()
            );
            seen.high = seen.high.max(row.context.ordinal);
            // As in TypeScript, nobody has to be trusted for a second time.
            let trusted = self.follows(state)
                || self.is_authority(action)
                || self.reactor.store().is_purged(&key.document_id).await?;
            if !supported
                || key.branch != "main"
                || action.input["documentType"] != row.context.document_type
                || ph_reactor::validate_marker(&key.document_id, &row.operation).is_err()
                || !trusted
            {
                self.refuse_marker(state, &key.document_id, &row.operation.id);
                seen.signatures += 1;
                return Ok(false);
            }
            // This side decides again, and that can take a while.
            state.forget_refused_marker(&key.document_id);
            return Ok(true);
        }
        if !state.filter.matches(&key, &row.context.scope) {
            ensure!(state.role == Role::Request, OUTSIDE_FILTER);
            seen.high = seen.high.max(row.context.ordinal);
            state.report_unrequested(row);
            seen.unrequested += 1;
            return Ok(false);
        }
        if let Err(error) = self.check_access(state, row) {
            if temporary(&error) {
                return Err(error);
            }
            // The permissions are gone with an erased document. These rows
            // are refused later, without the rest of the page.
            ensure!(
                self.reactor.store().is_purged(&key.document_id).await?,
                error.context(
                    Fault::FORBIDDEN
                        .because("Forbidden: insufficient permissions to write to this document")
                )
            );
        }
        seen.high = seen.high.max(row.context.ordinal);
        if !readable || check_created_protocol(row).is_err() {
            seen.foreign.insert(key.clone());
        }
        if seen.foreign.contains(&key) {
            // `apply` checks the signatures again.
            return Ok(true);
        }
        if let Err(error) = self.reactor.verify_received(row) {
            state.report_signature(row, &error);
            seen.signatures += 1;
            return Ok(false);
        }
        state.forget_signature(&row.operation.id);
        Ok(true)
    }
    fn check_access(&self, state: &Channel, row: &Row) -> Result<()> {
        let key = row.context.key();
        let copied = row.context.document_type == ph_policy::GROUP_DOCUMENT_TYPE
            && self.reactor.copies_groups();
        ensure!(!copied, ph_reactor::group_elsewhere());
        ensure!(
            state.role != Role::Serve
                || self
                    .access
                    .allow_operation(&state.owner, &key, &row.operation.action)
                    .map_err(undecided)?,
            "Forbidden"
        );
        Ok(())
    }

    /// Used by both wire roles and the portable conformance driver. Receive
    /// and process are separate durable steps. A crash in the middle retries
    /// the same signed work and has no duplicate logical effects.
    pub async fn receive(
        &self,
        role: Role,
        id: &str,
        envelopes: &[Envelope],
    ) -> Result<ProgressReceipt> {
        let _guard = self.lock(&role.key(id)).await;
        let mut state = self.load(role, id).await?;
        self.accept_page(&mut state, envelopes.into()).await
    }
    pub(crate) async fn accept_page(
        &self,
        state: &mut Channel,
        envelopes: Cow<'_, [Envelope]>,
    ) -> Result<ProgressReceipt> {
        self.settle(state, false).await?;
        self.settled(state)?;
        let staged = self.stage(state, &envelopes).await?;
        self.finish(state, envelopes, staged).await
    }
    /// Check a page and store all of it, one part in each commit. The commit of
    /// the channel comes last, so a crash before it leaves nothing to resume.
    pub(crate) async fn stage(
        &self,
        state: &mut Channel,
        envelopes: &[Envelope],
    ) -> Result<Staged> {
        let staged = self.admit_page(state, envelopes).await?;
        if envelopes.is_empty() {
            return Ok(staged);
        }
        let rows = envelopes.iter().zip(&staged.kept).map(|(envelope, kept)| {
            let rows = envelope.rows().iter().zip(kept);
            rows.filter_map(|(row, kept)| kept.then_some(row)).collect()
        });
        let groups = group_page(&staged.order, rows.collect());
        let ended = state.ending.page.as_ref().map(|page| page.name.as_str());
        self.clear_inbox(&state.storage_key(), state.revision, ended)
            .await?;
        let page = Stored::new(state.revision);
        let mut batch = Commit::default();
        (state.parts, state.staged) = (0, 0);
        for step in steps(groups, staged.high, PAGE)? {
            if state.parts > 0 {
                let batch = std::mem::take(&mut batch);
                self.reactor.store().commit(batch).await?;
            }
            let part = PartView::new(state.transport_id(), step);
            let key = state.inbox_key(&page.name, state.parts);
            batch.put(INBOX, key, pack(&part)?);
            state.parts += 1;
            state.staged += part.envelopes.len();
        }
        state.inbox = Some(page);
        state.progress.seen = state.progress.seen.max(staged.high);
        self.save(state, batch).await?;
        Ok(staged)
    }
    /// Remove the parts that no state names, now or later. A page that another
    /// server stores at this revision of the channel can still get its state.
    /// `named` is the page of the state at this revision, also one that has ended.
    pub(crate) async fn clear_inbox(
        &self,
        channel: &str,
        revision: u64,
        named: Option<&str>,
    ) -> Result<()> {
        let store = self.reactor.store();
        let prefix = inbox_prefix(channel);
        let shared = store.shared().is_some();
        let end = shared.then(|| format!("{prefix}{}", names_at(revision)));
        let named = named.map(|name| format!("{prefix}{name}\n"));
        let mut after: Option<String> = None;
        loop {
            let entries = store.scan(INBOX, &prefix, after.as_deref(), 8).await?;
            let Some(last) = entries.last() else {
                return Ok(());
            };
            after = Some(last.key.clone());
            let mut batch = Commit::default();
            for entry in entries {
                if end.as_ref().is_some_and(|end| entry.key >= *end) {
                    after = None;
                    break;
                }
                if !named.as_ref().is_some_and(|n| entry.key.starts_with(n)) {
                    batch.delete(INBOX, entry.key);
                }
            }
            if !batch.changes.is_empty() {
                store.commit(batch).await?;
            }
            if after.is_none() {
                return Ok(());
            }
        }
    }
    /// Apply what `stage` stored of these envelopes. More than one part comes
    /// from the store again, one after the other, so that the memory has either
    /// the page or a part of it.
    pub(crate) async fn finish(
        &self,
        state: &mut Channel,
        envelopes: Cow<'_, [Envelope]>,
        staged: Staged,
    ) -> Result<ProgressReceipt> {
        let mut receipt = ProgressReceipt {
            rejected: staged.refused,
            ..Default::default()
        };
        if state.parts == 1
            && let Some(key) = state.inbox_keys().and_then(|mut keys| keys.pop())
        {
            let part = staged.part(state.transport_id(), envelopes.into_owned());
            self.finish_page(state, part, key, true, &mut receipt)
                .await?;
            return Ok(receipt);
        }
        drop(envelopes);
        while self.resume_step(state, true, &mut receipt).await?.is_some() {}
        Ok(receipt)
    }
    /// The answer of a push after an attempt to apply this stored page. It is
    /// `true` only if the store has all of it, or if somebody applied it.
    pub(crate) async fn answer_push(
        &self,
        state: &Channel,
        page: Option<Stored>,
        applied: Result<()>,
    ) -> Result<bool> {
        match applied {
            // The operations are stored, and the next poll continues. A
            // TypeScript client gives them up when it gets an error.
            Err(error) if temporary(&error) && !is_lost(&error) => {
                if let Some(page) = page
                    && self.reactor.store().shared().is_some()
                {
                    self.check_stored(state, &page.name).await?;
                }
                tracing::warn!(
                    channel = state.name,
                    "received operations wait for the next poll: {}",
                    ph_wire::reason(&error)
                );
            }
            result => result?,
        }
        Ok(true)
    }
    /// Another server can apply this page at the same time, or find that a part
    /// of it is missing.
    async fn check_stored(&self, state: &Channel, page: &str) -> Result<()> {
        let store = self.reactor.store();
        loop {
            let (revision, channel) = self.maybe(state.role, &state.id).await?;
            let channel = channel.ok_or_else(lost)?;
            ensure!(channel.lost.as_deref() != Some(page), lost());
            let waits = channel.inbox.as_ref().is_some_and(|p| p.name == page);
            let mut whole = true;
            for key in channel.inbox_keys().filter(|_| waits).unwrap_or_default() {
                whole &= store.get(INBOX, &key).await?.value.is_some();
            }
            if whole {
                return Ok(());
            }
            let state = store.get(STATE, &state.storage_key()).await?;
            ensure!(state.revision != revision, lost());
        }
    }
    pub(crate) async fn resume_inbox(&self, state: &mut Channel, fresh: bool) -> Result<bool> {
        // An earlier version stored a page as a whole.
        let key = state.storage_key();
        let pending = self.reactor.store().get(INBOX, &key).await?;
        let mut resumed = false;
        if let Some(data) = pending.value {
            let page = serde_json::from_value(data).map(|envelopes| Part {
                envelopes,
                processed: state.progress.seen,
            });
            let receipt = &mut Default::default();
            self.resume_page(state, page, key, false, receipt).await?;
            resumed = true;
        }
        let receipt = &mut Default::default();
        while self.resume_step(state, fresh, receipt).await?.is_some() {
            resumed = true;
        }
        Ok(resumed)
    }
    /// Apply the first stored step. Returns its number of rows, or `None` if
    /// there is none.
    pub(crate) async fn resume_step(
        &self,
        state: &mut Channel,
        fresh: bool,
        receipt: &mut ProgressReceipt,
    ) -> Result<Option<usize>> {
        if state.parts == 0 {
            return Ok(None);
        }
        let store = self.reactor.store();
        let found = if let Some(page) = &state.inbox {
            let key = state.inbox_key(&page.name, page.next);
            let value = store.get(INBOX, &key).await?.value;
            value.map(|value| (key, value))
        } else {
            let first = store.scan(INBOX, &state.inbox_prefix(), None, 1).await?;
            first.into_iter().next().map(|part| (part.key, part.value))
        };
        let Some((key, value)) = found else {
            // The peer has to send all of it again. The server that stored the
            // page finds here that it was not applied as a whole.
            (state.parts, state.staged) = (0, 0);
            state.lost = state.inbox.take().map(|page| page.name);
            state.progress.seen = state.progress.processed;
            self.save(state, Commit::default()).await?;
            return Err(lost());
        };
        let page: serde_json::Result<Part> = unpack(value);
        let envelopes = page.iter().flat_map(|part| &part.envelopes);
        let rows = envelopes.map(|envelope| envelope.rows().len()).sum();
        self.resume_page(state, page, key, fresh, receipt).await?;
        Ok(Some(rows))
    }
    async fn resume_page(
        &self,
        state: &mut Channel,
        page: serde_json::Result<Part>,
        key: String,
        fresh: bool,
        receipt: &mut ProgressReceipt,
    ) -> Result<()> {
        let page = page
            .map_err(anyhow::Error::from)
            .and_then(|page| ordered(&page.envelopes).map(|_| page));
        let part = match page {
            Ok(part) => part,
            Err(error) => {
                let error = error.context("unreadable inbox");
                self.report_unreadable(state, &error).await?;
                return Err(error);
            }
        };
        state.dead_letters.retain(|d| d.job_id != UNREADABLE);
        self.finish_page(state, part, key, fresh, receipt).await
    }
    /// A stored page that cannot be read stays in the inbox and stops its
    /// channel, because nothing tells which documents it holds.
    async fn report_unreadable(&self, state: &mut Channel, error: &anyhow::Error) -> Result<()> {
        let letter = DeadLetter {
            document_id: state.drive.clone(),
            branch: state.filter.branch.clone(),
            scopes: vec![],
            error_type: UNCLASSIFIED.into(),
            error: format!("{error:#}"),
            job_id: UNREADABLE.into(),
            operation_count: 0,
        };
        if state.dead_letters.contains(&letter) {
            return Ok(());
        }
        state.dead_letters.retain(|d| d.job_id != UNREADABLE);
        state.dead_letters.push(letter);
        self.save(state, Commit::default()).await
    }
    /// `fresh` rows passed the checks of `admit_page` just now. Access and trust
    /// can have changed since a stored page was admitted.
    async fn finish_page(
        &self,
        state: &mut Channel,
        part: Part,
        stored: String,
        fresh: bool,
        receipt: &mut ProgressReceipt,
    ) -> Result<()> {
        let (staged, processed) = (part.envelopes.len(), part.processed);
        let mut unsaved = Unsaved::default();
        let applied = self
            .apply_part(state, part, fresh, receipt, &mut unsaved)
            .await;
        let failures = match applied {
            Ok(failures) if !self.is_crowded(state, failures.len()) => failures,
            // The part stays. The next attempt skips what this one did.
            Ok(_) => {
                self.save_all(state, unsaved, Ok(())).await?;
                return Err(self.crowds.refuse(state));
            }
            Err(error) => return self.save_all(state, unsaved, Err(error)).await,
        };
        let known = state.confirmable();
        state.progress.processed = state.progress.processed.max(processed);
        state.parts = state.parts.saturating_sub(1);
        if state.parts == 0 {
            state.staged = 0;
            let page = state.inbox.take();
            if let Some(page) = page.filter(|_| state.ending.follows)
                && failures.is_empty()
                && !unsaved.is_changed()
            {
                state.ending.page = Some(Ended {
                    name: page.name,
                    key: stored,
                    stored: known,
                });
                self.crowds.forget(&state.storage_key());
                return Ok(());
            }
        } else {
            state.staged = state.staged.saturating_sub(staged);
            if let Some(page) = &mut state.inbox {
                page.next += 1;
            }
        }
        let mut batch = unsaved.take();
        for failure in failures {
            self.quarantine(state, failure, &mut batch)?;
        }
        batch.delete(INBOX, stored);
        self.save(state, batch).await?;
        self.crowds.forget(&state.storage_key());
        Ok(())
    }
    /// Apply the documents of a part. Returns the ones that have to wait now.
    async fn apply_part(
        &self,
        state: &mut Channel,
        part: Part,
        fresh: bool,
        receipt: &mut ProgressReceipt,
        unsaved: &mut Unsaved,
    ) -> Result<Vec<Failure>> {
        let mut failures = vec![];
        // The page of an earlier session is checked in its order.
        let mut ready = vec![];
        let order = ordered(&part.envelopes)?;
        let rows = part.envelopes.into_iter();
        let rows = rows.map(|envelope| envelope.operations.unwrap_or_default());
        for rows in group_page(&order, rows.collect()) {
            let context = &rows[0].context;
            let id = context.document_id.clone();
            // The rules for other documents can depend on these two.
            let shared =
                id == state.drive || context.document_type == ph_policy::GROUP_DOCUMENT_TYPE;
            if shared || !fresh {
                self.apply_all(state, &mut ready, fresh, receipt, &mut failures)
                    .await?;
            }
            let marker = rows
                .iter()
                .find(|r| r.operation.action.kind == ph_reactor::PURGE_ACTION);
            if let Some(marker) = marker {
                self.finish_marker(state, marker, rows.len(), receipt)
                    .await?;
            } else if self.reactor.store().is_purged(&id).await? {
                // Stale pre-erasure mail is harmless. The real marker is
                // scheduled independently for this peer on its next poll.
                self.note_copy(state, &id).await?;
                receipt.refused += rows.len();
            } else if state.quarantined.contains_key(&id) {
                self.park(state, &id, rows, receipt, unsaved).await?;
            } else {
                ready.push(rows);
                if shared {
                    self.apply_all(state, &mut ready, fresh, receipt, &mut failures)
                        .await?;
                }
            }
        }
        self.apply_all(state, &mut ready, fresh, receipt, &mut failures)
            .await?;
        Ok(failures)
    }
    /// `rows` is how many rows the peer sent with the marker. Without any, this
    /// is another attempt, and the peer knows that the erasure waits.
    pub(crate) async fn finish_marker(
        &self,
        state: &mut Channel,
        marker: &Row,
        rows: usize,
        receipt: &mut ProgressReceipt,
    ) -> Result<()> {
        let id = &marker.context.document_id;
        let already = self.reactor.store().is_purged(id).await?;
        let record = match self.accept_marker(state, marker, already).await {
            Ok(record) => record,
            Err(error) if temporary(&error) => return Err(error),
            // Nobody sends it again after the repair. Until then the peer hears
            // that this side still has the document.
            Err(ref error) if let Some(damage) = ph_reactor::damage(error) => {
                self.reactor.leave_out(damage);
                state.keep_marker(marker, error)?;
                if rows > 0 {
                    self.refuse_marker(state, id, &marker.operation.id);
                    receipt.rejected += rows;
                }
                return Ok(());
            }
            Err(error) => {
                state.drop_marker(id);
                tracing::error!(
                    document = id,
                    "refused a purge marker: {}",
                    ph_wire::reason(&error)
                );
                self.refuse_marker(state, id, &marker.operation.id);
                receipt.rejected += rows;
                return Ok(());
            }
        };
        match self.waiting {
            Some(_) => self.reactor.purge_later(),
            None => self.reactor.finish_purges().await?,
        }
        self.discard(state, id).await?;
        state.quarantined.remove(id);
        state.rejected.remove(id);
        state.unconfirmed.forget(id);
        state.dead_letters.retain(|d| &d.document_id != id);
        state.refusals.retain(|r| &r.document_id != id);
        state.holds.remove(id);
        state.outbox.retain(|p| &p.id != id);
        state.catch_up.remove(id);
        state.learn_from_peer(&record.into());
        receipt.applied += usize::from(!already);
        receipt.duplicates += usize::from(already);
        receipt.refused += rows.saturating_sub(1);
        Ok(())
    }
    /// What one document needs before its rows can run. Returns how many of
    /// them come before the first one that nobody can read.
    fn check_document(&self, state: &Channel, rows: &[Row], fresh: bool) -> Result<usize> {
        ensure!(
            self.manifest.held(&protocols()).is_none(),
            Fault::PEER_PROTOCOL_UNSUPPORTED
        );
        for (index, row) in rows.iter().enumerate() {
            let key = row.context.key();
            let action = &row.operation.action;
            check_created_protocol(row)?;
            if row.check_target().is_err() {
                return Ok(index);
            }
            if !fresh {
                ensure!(
                    state.filter.matches(&key, &row.context.scope),
                    OUTSIDE_FILTER
                );
                self.check_access(state, row)?;
                self.reactor.verify_received(row)?;
            }
            if action.kind == "CREATE_DOCUMENT" {
                ensure!(
                    action.input["model"] == row.context.document_type,
                    "model mismatch"
                );
                ph_wire::check_genesis(&key, action)?;
            }
        }
        Ok(rows.len())
    }
    /// Store the rows of one document. A returned failure holds the rows from
    /// the first one that could not be stored. An error is not about them.
    /// Runs the rows of several documents at the same time.
    async fn apply_all(
        &self,
        state: &mut Channel,
        documents: &mut Vec<Vec<Row>>,
        fresh: bool,
        receipt: &mut ProgressReceipt,
        failures: &mut Vec<Failure>,
    ) -> Result<()> {
        let mut checked = vec![];
        for rows in std::mem::take(documents) {
            match self.check_document(state, &rows, fresh) {
                Ok(readable) => checked.push((rows, readable)),
                Err(error) if temporary(&error) => return Err(error),
                Err(error) => {
                    receipt.rejected += rows.len();
                    failures.push(Failure { rows, error });
                }
            }
        }
        let unknown = self.without_beginning(&checked).await?;
        let is_lost = |(rows, _): &mut (Vec<Row>, usize)| unknown.contains(&rows[0].context.key());
        for (rows, _) in checked.extract_if(.., is_lost) {
            receipt.rejected += rows.len();
            let error = anyhow!(NO_BEGINNING);
            failures.push(Failure { rows, error });
        }
        let channel = state.storage_key();
        // A search has the documents in the order of the page, and not in the
        // one in which they end.
        let last = |rows: &[Row]| rows.last().map(|row| row.context.ordinal);
        let mut order: Vec<_> = (0..checked.len()).collect();
        order.sort_by_key(|n| last(&checked[*n].0));
        let mut arrived = vec![None; checked.len()];
        for n in order {
            arrived[n] = Some(self.reactor.arrival());
        }
        // All of them end, also after an error. A write that loses its caller
        // closes the store.
        let runs = checked
            .into_iter()
            .zip(arrived)
            .map(|((rows, readable), arrived)| self.run_apart(&channel, rows, readable, arrived));
        let runs: Vec<_> = runs.collect();
        let together = match self.reactor.store().ahead() {
            Some(_) => TOGETHER,
            None => self.reactor.config().executors.max(1),
        };
        let runs: Vec<_> = stream::iter(runs).buffered(together).collect().await;
        for run in runs {
            let (rows, run) = run?;
            let id = rows[0].context.document_id.clone();
            match self.record(state, rows, run, receipt) {
                Some(failure) => {
                    receipt.rejected += failure.rows.len();
                    failures.push(failure);
                }
                None => {
                    state.forget_letters(&id);
                }
            }
        }
        Ok(())
    }
    /// The documents whose creation is neither here nor in their rows. A job for
    /// them would only fail, and leave its record in the store.
    async fn without_beginning(
        &self,
        documents: &[(Vec<Row>, usize)],
    ) -> Result<BTreeSet<DocumentKey>> {
        let begins = |row: &Row| row.operation.action.kind == "CREATE_DOCUMENT";
        let documents = documents.iter();
        let documents =
            documents.filter(|(rows, readable)| *readable > 0 && !rows.iter().any(begins));
        let keys: Vec<_> = documents.map(|(rows, _)| rows[0].context.key()).collect();
        match keys.is_empty() {
            true => Ok(BTreeSet::new()),
            false => self.reactor.unknown(keys).await,
        }
    }
    pub(crate) async fn apply(
        &self,
        state: &mut Channel,
        rows: Vec<Row>,
        fresh: bool,
        answers: Option<&Answers>,
        receipt: &mut ProgressReceipt,
    ) -> Result<Option<Failure>> {
        let readable = match self.check_document(state, &rows, fresh) {
            Ok(readable) => readable,
            Err(error) if temporary(&error) => return Err(error),
            Err(error) => return Ok(Some(Failure { rows, error })),
        };
        let document = [(rows, readable)];
        let lost = !self.without_beginning(&document).await?.is_empty();
        let [(rows, _)] = document;
        if lost {
            let error = anyhow!(NO_BEGINNING);
            return Ok(Some(Failure { rows, error }));
        }
        let channel = state.storage_key();
        let run = run_rows(&self.reactor, &channel, &rows, readable, answers, None).await?;
        Ok(self.record(state, rows, run, receipt))
    }
    /// The rows of one document in a task of their own, because most of the
    /// work needs a processor.
    async fn run_apart(
        &self,
        channel: &str,
        rows: Vec<Row>,
        readable: usize,
        arrived: Option<Arrival>,
    ) -> Result<(Vec<Row>, Run)> {
        let (reactor, channel) = (self.reactor.clone(), channel.to_owned());
        let run = async move {
            let run = run_rows(&reactor, &channel, &rows, readable, None, arrived).await?;
            anyhow::Ok((rows, run))
        };
        ph_rt::spawn(ph_reactor::handed(ph_store::Share::now(), run)).await?
    }
    fn record(
        &self,
        state: &mut Channel,
        mut rows: Vec<Row>,
        run: Run,
        receipt: &mut ProgressReceipt,
    ) -> Option<Failure> {
        let mut done = 0;
        for (length, job) in run.jobs {
            let chunk = &rows[done..][..length];
            done += length;
            if let Some(result) = job.result {
                receipt.duplicates += result.duplicates;
                receipt.applied += result.operations.len() - result.duplicates;
                receipt.rejected += result
                    .outcomes
                    .values()
                    .filter(|o| !matches!(o, ph_reactor::Outcome::Applied))
                    .count();
                // Without the model nothing was computed here. A stored hash
                // can be older than the current rules.
                if !result.read_only {
                    compare_states(state, chunk, &result.operations);
                }
            }
            for row in chunk {
                if row.operation.action.kind == "CREATE_DOCUMENT" {
                    state.created.insert(row.context.document_id.clone());
                }
            }
        }
        run.error.map(|error| Failure {
            rows: rows.split_off(done),
            error,
        })
    }
}
/// Run the readable rows. The next one is a failure.
async fn run_rows(
    reactor: &Reactor,
    channel: &str,
    rows: &[Row],
    readable: usize,
    answers: Option<&Answers>,
    arrived: Option<Arrival>,
) -> Result<Run> {
    let mut run = Run::default();
    let config = reactor.config();
    for chunk in chunks(
        &rows[..readable],
        config.max_actions,
        config.max_state_bytes,
    )? {
        let job = match reactor.ingest_with(channel, chunk, answers, arrived).await {
            Ok(job) => job,
            Err(error) if temporary(&error) => return Err(error),
            Err(error) => {
                run.error = Some(error);
                return Ok(run);
            }
        };
        reactor.wait_for(&job.consistency_token).await?;
        run.jobs.push((chunk.len(), job));
    }
    run.error = rows.get(readable).and_then(|row| row.check_target().err());
    Ok(run)
}
/// The rows of each job. One job can also weigh only half as much as a state,
/// so that a job of small edits finds room beside every state.
fn chunks(mut rows: &[Row], most: usize, state: Option<usize>) -> Result<Vec<&[Row]>> {
    let Some(state) = state else {
        return Ok(rows.chunks(most).collect());
    };
    let (mut chunks, mut count, mut weight) = (vec![], 0, 0);
    while let Some(row) = rows.get(count) {
        let more = Weight::measure(&row.operation.action)?.total() + BETWEEN;
        if count == most || count > 0 && weight + more > state / 2 {
            let (chunk, rest) = rows.split_at(count);
            chunks.push(chunk);
            (rows, count, weight) = (rest, 0, 0);
        }
        count += 1;
        weight += more;
    }
    chunks.extend((count > 0).then_some(rows));
    Ok(chunks)
}
/// More than two actions of a list have between them.
const BETWEEN: usize = 64;
/// The jobs of the rows of one document with the number of their rows, and why
/// the next one failed.
#[derive(Default)]
struct Run {
    jobs: Vec<(usize, ph_reactor::Job)>,
    error: Option<anyhow::Error>,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ProgressReceipt {
    pub applied: usize,
    pub rejected: usize,
    pub duplicates: usize,
    pub refused: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_job_takes_only_so_many_rows_and_so_much_weight() -> Result<()> {
        let page: ph_wire::Page =
            serde_json::from_str(include_str!("../../../contracts/v1/ledger.json"))?;
        let rows = vec![page.envelopes[0].rows()[0].clone(); 10];
        let each = Weight::measure(&rows[0].operation.action)?.total() + BETWEEN;
        for (most, state, expected) in [
            (4, None, vec![4, 4, 2]),
            (4, Some(100 * each), vec![4, 4, 2]),
            (4, Some(6 * each), vec![3, 3, 3, 1]),
            // Its job then says that it is too large.
            (4, Some(each), vec![1; 10]),
        ] {
            let chunks = chunks(&rows, most, state)?;
            let sizes: Vec<_> = chunks.iter().map(|chunk| chunk.len()).collect();
            assert_eq!(sizes, expected);
        }
        assert!(chunks(&[], 4, Some(1))?.is_empty());
        Ok(())
    }

    #[test]
    fn no_step_acknowledges_a_position_of_a_later_one() -> Result<()> {
        let page: ph_wire::Page =
            serde_json::from_str(include_str!("../../../contracts/v1/ledger.json"))?;
        let sample = page.envelopes[0].rows()[0].clone();
        let row = |ordinal: usize| {
            let mut row = sample.clone();
            row.context.ordinal = ordinal as u64;
            row
        };
        // Two documents take turns in the positions 1 to 3000.
        let odd: Vec<_> = (1..3000).step_by(2).map(row).collect();
        let even: Vec<_> = (2..=3000).step_by(2).map(row).collect();
        let order: Vec<_> = odd.iter().chain(&even).cloned().collect();
        let steps = steps(vec![odd, even], 3000, PAGE)?;
        assert_eq!(steps.len(), 3000usize.div_ceil(PAGE.0));
        let parts: Vec<Vec<Row>> = steps.iter().map(|(rows, _)| rows.concat()).collect();
        assert!(parts.iter().all(|part| part.len() <= PAGE.0));
        assert_eq!(parts.concat(), order);
        for (n, step) in steps.iter().enumerate() {
            let mut later = parts[n + 1..].iter().flatten();
            assert!(later.all(|row| row.context.ordinal > step.1));
        }
        assert_eq!(steps[0].1, 1);
        assert_eq!(steps.last().map(|step| step.1), Some(3000));
        Ok(())
    }
}
