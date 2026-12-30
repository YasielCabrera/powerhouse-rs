use crate::check::SavedRows;
use crate::damage::parse;
use crate::{
    ACCOUNTS, Boxed, ConsistencyToken, Document, DocumentKey, Edge, HEAD, History, Job, JobStatus,
    Projection, Reactor, ResultSet, Targets, admission::Input, links::Linked,
    members::OTHER_REFERENCES, parents,
};
use anyhow::{Context, Result, bail, ensure};
use ph_history::{Contents, DOCUMENT_DELETED, Evidence, Replay, SubjectBindings};
use ph_policy::{GROUP_DOCUMENT_TYPE, mentioned_group_ids, referenced_group_ids};
use ph_store::{Append, Commit, Event as Stored, Stream};
use ph_wire::Fault;
use ph_wire::{
    AUTH, Action, Coordinate, Coordinates, DOCUMENT, GLOBAL, LOCAL, Operation, Row, Weight,
    parse_millis, timestamp,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::Arc,
};

pub(crate) const DISPATCH: &str = "reactor.dispatch";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Head {
    /// Without its links, unless `linked_head` read them.
    #[serde(serialize_with = "crate::links::serialize")]
    pub document: Document,
    pub links: Linked,
    /// Earlier versions kept the account of every operation here. The next
    /// write or `compact` moves them to `ACCOUNTS`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub bindings: SubjectBindings,
    pub targets: BTreeMap<String, Targets>,
    pub groups: BTreeSet<String>,
    /// Scopes embedded in immutable signed snapshots. A new replica must
    /// be authorized for every one before it can replay this history.
    #[serde(default)]
    pub snapshot_scopes: Option<BTreeSet<String>>,
    pub last_auth: Option<i64>,
    /// The time of the newest operation, if no checkpoint tells it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub newest: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<ph_history::Checkpoint>,
}

/// What a job does to one document.
pub(crate) struct Made {
    pub head: Head,
    /// The place of its last operation in `batch.appends`.
    pub last: usize,
    /// Whether it got another place among the parents, see [`parents::same_place`].
    pub moved: bool,
    /// The last entries of its links, which only this commit has.
    pub added: Vec<ph_history::Link>,
}

pub(crate) fn reference_key(group: &str, source: &str) -> String {
    format!("{}:{group}:{source}", group.len())
}
impl Made {
    /// The names of the heads that have the same place among the parents as before.
    pub fn quiet(made: &[Self]) -> Vec<String> {
        let quiet = made.iter().filter(|made| !made.moved);
        quiet
            .map(|made| made.head.document.key().storage_key())
            .collect()
    }
}
impl Head {
    /// The times of the newest operation, as far as the head knows it, and of
    /// the newest one that changed permissions.
    pub(crate) fn newest(&self) -> [Option<i64>; 2] {
        let checkpoint = self.checkpoint.as_ref();
        let newest = checkpoint.map(|checkpoint| checkpoint.through());
        [newest.or(self.newest), self.last_auth]
    }
    pub(crate) fn index_references(&self, batch: &mut Commit, remove: bool) {
        let h = &self.document.header;
        let (namespace, name) = if h.branch != "main" || h.document_type == GROUP_DOCUMENT_TYPE {
            (OTHER_REFERENCES, self.document.key().storage_key())
        } else {
            (crate::REFERENCES, h.id.clone())
        };
        for group in &self.groups {
            let slot = reference_key(group, &name);
            if remove {
                batch.delete(namespace, slot);
            } else {
                batch.put(namespace, slot, json!(name));
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Dispatch {
    pub key: DocumentKey,
    pub operation_id: String,
    pub index: usize,
    pub body: Value,
}

/// How many documents to remember whose log lacks a decision.
const MAX_TOO_LONG: usize = 1_024;

const REPLAYED: &str = "replayed";
/// The account that the signer was verified for at admission. The log keeps it
/// beside the operation because nothing can derive it again later. A replayed
/// copy has it too, or null, so that a replay can start behind the first event.
const ACCOUNT: &str = "account";
pub(crate) fn account(event: &Stored) -> Option<&str> {
    event.payload[ACCOUNT].as_str()
}
/// Whether an earlier version wrote this copy. Only the first event of the
/// operation then tells if it has an account.
pub(crate) fn lacks_account(event: &Stored) -> bool {
    is_replay(event) && event.payload.get(ACCOUNT).is_none()
}

/// What new actions add to a document.
pub(crate) struct Evaluated {
    pub delta: Added,
    pub projection: Projection,
    pub head: Head,
    /// The accounts of the operations that the actions move.
    pub moved: SubjectBindings,
    /// The result only extends the head, and `links` and `membership` of the
    /// projection have just their entries.
    pub appended: bool,
    /// The log also gets operations with a new decision again.
    pub again: bool,
}
/// Where a row is in its document.
pub(crate) struct Place {
    pub id: String,
    pub scope: String,
    pub index: u32,
}
impl Place {
    pub fn of(row: &Operation) -> Self {
        Self {
            id: row.id.clone(),
            scope: row.action.scope.clone(),
            index: row.index,
        }
    }
}
/// The new rows of a [`ph_history::Delta`]. The projection has their content,
/// which can need much memory.
#[derive(Default)]
pub(crate) struct Added {
    pub rows: Vec<Place>,
    pub incoming: BTreeSet<String>,
}
impl Added {
    /// The scopes that get rows, and the next index of each one until now.
    pub fn touched(&self) -> BTreeMap<String, u32> {
        let mut touched = BTreeMap::new();
        for row in &self.rows {
            touched.entry(row.scope.clone()).or_insert(row.index);
        }
        touched
    }
}
impl From<ph_history::Delta> for Added {
    fn from(delta: ph_history::Delta) -> Self {
        Self {
            rows: delta.rows.iter().map(Place::of).collect(),
            incoming: delta.incoming,
        }
    }
}
/// Append these rows to the log. The batch fails if somebody else did it first.
pub(crate) fn append_rows(
    batch: &mut Commit,
    document: &Document,
    delta: &Added,
    by_id: &HashMap<&str, &Operation>,
    accounts: [&SubjectBindings; 2],
    source_peer: Option<&str>,
) -> Result<()> {
    let key = document.key();
    let stream = |scope: &str| Stream::new(&key.document_id, &key.branch, scope);
    for (scope, next) in delta.touched() {
        batch.expect_stream(stream(&scope), next.into());
    }
    let [incoming, moved] = accounts;
    for row in &delta.rows {
        let op = by_id
            .get(row.id.as_str())
            .context("missing effective operation")?;
        let mut payload = json!({"documentType":document.header.document_type,"operation":op});
        if !delta.incoming.contains(&op.id) {
            payload[REPLAYED] = json!(true);
            payload[ACCOUNT] = json!(moved.get(&op.id));
        } else if let Some(address) = incoming.get(&op.id) {
            payload[ACCOUNT] = json!(address);
        }
        batch.append(Append {
            stream: stream(&op.action.scope),
            index: op.index.into(),
            operation_id: op.id.clone(),
            payload,
            source_peer: source_peer.map(str::to_owned),
        });
    }
    Ok(())
}
/// A replay whose log also has the operations with another decision again.
pub(crate) struct Again {
    pub delta: Added,
    pub projection: Projection,
    pub head: Head,
    pub moved: SubjectBindings,
}
pub(crate) fn moved_accounts(
    delta: &ph_history::Delta,
    accounts: &SubjectBindings,
) -> SubjectBindings {
    let moved = delta.rows.iter().map(|row| &row.id);
    let moved = moved.filter(|id| !delta.incoming.contains(*id));
    moved
        .filter_map(|id| Some((id.clone(), accounts.get(id)?.clone())))
        .collect()
}

/// A physical log and the evidence that its replay needs.
#[derive(Default)]
pub(crate) struct Log {
    pub history: History,
    pub accounts: SubjectBindings,
    /// Where each row of a scope is in the log of the store.
    pub ordinals: BTreeMap<String, Vec<u64>>,
}

/// Whether this event only repositions an operation the log already holds.
/// A late operation re-appends every operation that sorts after it. A changed
/// decision does the same with its operation and the later ones.
pub fn is_replay(event: &Stored) -> bool {
    event.payload[REPLAYED] == true
}

pub fn event_row(event: &Stored) -> Result<Row> {
    let row = Row {
        context: Coordinates {
            document_id: event.stream.document_id.clone(),
            branch: event.stream.branch.clone(),
            scope: event.stream.scope.clone(),
            ordinal: event.ordinal,
            document_type: event.payload["documentType"]
                .as_str()
                .context("missing event document type")?
                .to_owned(),
        },
        operation: Operation::deserialize(&event.payload["operation"])?,
    };
    row.check()?;
    ensure!(
        row.operation.id == event.operation_id && u64::from(row.operation.index) == event.index,
        "invalid persisted operation"
    );
    Ok(row)
}

/// What the edits of the model made. The other scopes only have what the server
/// needs, so permissions and the end of a document are never too large.
fn state_weight(document: &Document) -> Result<usize> {
    let scopes = [GLOBAL, LOCAL].iter();
    let scopes = scopes.filter_map(|scope| document.state.get(scope));
    scopes
        .map(|state| Ok(Weight::measure(state)?.total()))
        .sum()
}

/// The error of a new write that the document does not permit.
fn refuse_denied(key: &DocumentKey, op: &Operation, bindings: &SubjectBindings) -> Result<()> {
    let Some(reason) = &op.denied_reason else {
        return Ok(());
    };
    let id = &key.document_id;
    ensure!(
        reason != DOCUMENT_DELETED,
        Fault::DOCUMENT_DELETED.because(format!("Document {id} has been deleted"))
    );
    let author = bindings.get(&op.id).map_or("anonymous", String::as_str);
    let Action { kind, scope, .. } = &op.action;
    bail!(Fault::ACTION_DENIED.because(format!(
        "Authorization denied: {author} may not execute {kind} in scope \"{scope}\" of document {id}: {reason}. Nothing was stored. An account that can change the permissions of the document can add a grant"
    )))
}

/// The work of a job: its actions times the weight of the state that each of
/// them reads, compares and writes. Above this, the job is large. A model in
/// WebAssembly needs about half a second for as much, the others much less.
const MUCH: usize = 16 * 1024 * 1024;

impl Reactor {
    /// Take a place among the large jobs for the job of this handle. False if
    /// none is free now.
    pub(crate) fn enter_large(&self) -> bool {
        let answers = self.3.as_ref();
        answers.is_none_or(|answers| answers.enter_large(&self.0.scheduler))
    }
    /// A job with much work needs a place among the large ones. If none is free,
    /// this fails before the model reads this state, and the job starts again
    /// when it has one.
    fn check_room(&self, previous: &Head, actions: usize) -> Result<()> {
        if self.3.as_ref().is_none_or(|answers| answers.is_large()) {
            return Ok(());
        }
        let most = MUCH / actions.max(1);
        let state = &previous.document.state;
        let mut scopes = [GLOBAL, LOCAL].iter().filter_map(|scope| state.get(scope));
        let left = scopes.try_fold(most, |left, state| Weight::leaves(state, left));
        ensure!(
            left.is_some() || self.enter_large(),
            "the job waits for a place among the large ones"
        );
        Ok(())
    }
    pub(crate) async fn head(&self, key: &DocumentKey) -> Result<(u64, Option<Head>)> {
        self.verify_profile().await?;
        let name = key.storage_key();
        let head = self.latest(HEAD, &name).await?;
        let document = head
            .value
            .map(|value| parse(HEAD, &name, head.revision, value));
        Ok((head.revision, document.transpose()?))
    }
    /// Internal, unfiltered physical history for trusted projection and sync
    /// adapters. Public application reads must go through `View`.
    pub async fn history(&self, key: &DocumentKey) -> Result<History> {
        Ok(self.read_log(key, u64::MAX).await?.history)
    }
    /// The complete log for a replay. Read `head` before you call this: a
    /// concurrent write can move the accounts that it still holds.
    pub(crate) async fn log(&self, key: &DocumentKey, head: Option<&Head>) -> Result<Log> {
        self.log_through(key, head, u64::MAX).await
    }
    pub(crate) async fn log_through(
        &self,
        key: &DocumentKey,
        head: Option<&Head>,
        ordinal: u64,
    ) -> Result<Log> {
        let mut log = self.read_log(key, ordinal).await?;
        log.accounts.extend(self.earlier_accounts(key, head).await?);
        Ok(log)
    }
    /// Who signed the operations of a document: their keys, and the accounts
    /// that this server verified. An account that only the operation claims is
    /// not in it. This is for trusted host code.
    pub async fn signers(&self, key: &DocumentKey) -> Result<Evidence> {
        let (_, head) = self.head(key).await?;
        let log = self.log(key, head.as_ref()).await?;
        Ok(Evidence {
            bindings: log.accounts,
            ..Default::default()
        })
    }
    /// Accounts outside the log: from an earlier version, or learned after the
    /// operation was stored.
    pub(crate) async fn earlier_accounts(
        &self,
        key: &DocumentKey,
        head: Option<&Head>,
    ) -> Result<SubjectBindings> {
        let (_, moved) = self
            .record::<SubjectBindings>(ACCOUNTS, &key.storage_key())
            .await?;
        let mut accounts = moved.unwrap_or_default();
        accounts.extend(head.map(|h| h.bindings.clone()).unwrap_or_default());
        Ok(accounts)
    }
    /// Move them out of a head in the commit that replaces this head. `found`
    /// has the accounts of stored operations that had none.
    pub(crate) async fn move_accounts(
        &self,
        head: &Head,
        found: &SubjectBindings,
        batch: &mut Commit,
    ) -> Result<()> {
        if !head.bindings.is_empty() || !found.is_empty() {
            let slot = head.document.key().storage_key();
            let revision = self.store().get(ACCOUNTS, &slot).await?.revision;
            let mut accounts = self
                .earlier_accounts(&head.document.key(), Some(head))
                .await?;
            accounts.extend(found.clone());
            batch
                .guard(ACCOUNTS, &slot, revision)
                .put(ACCOUNTS, &slot, json!(accounts));
        }
        Ok(())
    }
    /// The operations that first arrived from this peer.
    async fn rows_from(&self, key: &DocumentKey, peer: &str) -> Result<HashSet<String>> {
        let (mut first, mut found) = (HashSet::new(), HashSet::new());
        let mut after = 0;
        loop {
            let store = self.store();
            let rows = store
                .document(&key.document_id, &key.branch, after, 1024)
                .await?;
            let done = rows.len() < 1024;
            for event in rows {
                after = event.ordinal;
                let from_peer = event.source_peer.as_deref() == Some(peer);
                if first.insert(event.operation_id.clone()) && from_peer {
                    found.insert(event.operation_id);
                }
            }
            if done {
                return Ok(found);
            }
        }
    }
    async fn read_log(&self, key: &DocumentKey, ordinal: u64) -> Result<Log> {
        self.verify_profile().await?;
        let mut log = Log::default();
        let mut after = 0;
        loop {
            let rows = self
                .store()
                .document(&key.document_id, &key.branch, after, 1024)
                .await?;
            let done = rows.len() < 1024;
            for event in rows {
                if event.ordinal > ordinal {
                    return Ok(log);
                }
                after = event.ordinal;
                if let Some(account) = account(&event) {
                    log.accounts
                        .insert(event.operation_id.clone(), account.to_owned());
                }
                log.history.push(event_row(&event)?.operation)?;
                let ordinals = log.ordinals.entry(event.stream.scope).or_default();
                ordinals.push(event.ordinal);
                if after == ordinal {
                    return Ok(log);
                }
            }
            if done {
                return Ok(log);
            }
        }
    }
    /// As in TypeScript, operations with another decision than the one in the
    /// log are appended again, with all later ones of their scope. So everyone
    /// who follows the log corrects what they made of them. `added` has the rows
    /// that go into the same commit, and `seen` the revisions of the log from
    /// which the decisions come. The first replay is over by then, so that only
    /// one is in memory.
    pub(crate) async fn write_again(
        &self,
        key: &DocumentKey,
        head: Option<&Head>,
        accounts: &SubjectBindings,
        mut added: ph_history::Delta,
        seen: &BTreeMap<String, u32>,
        changed: &BTreeMap<String, u32>,
    ) -> Result<Again> {
        let mut log = self.log(key, head).await?;
        if log.history.revisions() != *seen {
            return Err(ph_store::StoreError::Conflict("history advanced".into()).into());
        }
        log.accounts.extend(accounts.clone());
        for row in &added.rows {
            log.history.push(row.clone())?;
        }
        log.history.write_again(&mut added, changed)?;
        let moved = moved_accounts(&added, &log.accounts);
        // The caller has the guards of the groups already.
        let mut guards = Commit::default();
        let (projection, head) = Box::pin(self.derive(key, log, &mut guards)).await?;
        Ok(Again {
            delta: added.into(),
            projection,
            head,
            moved,
        })
    }
    /// From which operation of each scope on the log needs the present decisions
    /// of these rows. A scope that is too long for one commit stays as it is.
    pub(crate) fn to_write_again(
        &self,
        key: &DocumentKey,
        saved: &SavedRows,
        rows: &[Operation],
    ) -> BTreeMap<String, u32> {
        let mut changed = saved.decided_again(rows);
        let left = ph_history::leave_too_long(rows, &mut changed);
        let mut too_long = self.too_long();
        let name = key.storage_key();
        if left.is_empty() {
            too_long.remove(&name);
        } else {
            if too_long.len() >= MAX_TOO_LONG {
                too_long.clear();
            }
            if too_long.insert(name) {
                tracing::warn!(document = %key.storage_key(), scopes = ?left, "a changed decision is not in the log, because too many operations follow. Replay the processors that show this document");
            }
        }
        changed
    }
    /// The documents whose log lacks a decision for that reason, as far as this
    /// process knows. Only a complete replay gives the result of a late edit.
    pub(crate) fn too_long(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        let documents = self.0.too_long.lock();
        documents.unwrap_or_else(|e| e.into_inner())
    }
    pub(crate) async fn derive(
        &self,
        key: &DocumentKey,
        log: Log,
        batch: &mut Commit,
    ) -> Result<(Projection, Head)> {
        let Log {
            history, accounts, ..
        } = log;
        let mut referenced = BTreeSet::new();
        let mut last_auth = None;
        for op in history.stream(AUTH) {
            referenced.extend(mentioned_group_ids(&json!(op.action)));
            last_auth = Some(parse_millis(&op.timestamp_utc_ms)?);
        }
        let mut snapshot_scopes = BTreeSet::new();
        for op in history.stream(DOCUMENT) {
            for field in ["initialState", "state"] {
                if op.action.kind == "UPGRADE_DOCUMENT"
                    && let Some(obj) = op.action.input[field].as_object()
                {
                    snapshot_scopes.extend(obj.keys().cloned());
                }
                referenced.extend(referenced_group_ids(&op.action.input[field]["auth"]));
            }
        }
        let evidence = Evidence {
            bindings: accounts,
            groups: self.memberships(&referenced, batch).await?,
        };
        let marks = evidence.marks();
        let registry = self.registry();
        let key = key.clone();
        let options = self.config().replay;
        let document_type = history.document_type().map(str::to_owned);
        let projection = self
            .compute_for(document_type.as_deref(), move || {
                let replay = Replay {
                    registry: &registry,
                    options,
                };
                replay.derive_apart(&key, &history, &evidence)
            })
            .await?;
        let checkpoint = ph_history::Checkpoint::from_projection(&projection, options, marks)?;
        let mut newest = None;
        if checkpoint.is_none() {
            for row in &projection.rows {
                newest = newest.max(Some(parse_millis(&row.timestamp_utc_ms)?));
            }
        }
        let head = Head {
            checkpoint,
            newest,
            document: projection.document.without_links(),
            links: Linked::default(),
            targets: projection.targets.clone(),
            groups: referenced,
            snapshot_scopes: Some(snapshot_scopes),
            bindings: SubjectBindings::new(),
            last_auth,
        };
        Ok((projection, head))
    }
    /// Whether the log has a later event of the same document.
    pub async fn has_later(&self, event: &Stored) -> Result<bool> {
        let (store, stream) = (self.store(), &event.stream);
        let ids = [&*stream.document_id];
        let through = store.head().await?;
        let later = store.collection(&ids, &stream.branch, event.ordinal, through, 1);
        Ok(!later.await?.is_empty())
    }
    /// Trusted materializers can read the committed head before publication.
    /// Never serve this method to clients in place of an authorized view.
    ///
    /// The batch commits only if the document is still as it was read. But if
    /// the document already has a later event, that one corrects what the batch
    /// writes, and edits without a pause must not hold up the caller. So a
    /// caller must get every event of the document. Nothing corrects a row after
    /// an erasure, so the batch then always fails.
    pub async fn projection_input(
        &self,
        event: &Stored,
        batch: &mut Commit,
    ) -> Result<Option<Document>> {
        let stream = &event.stream;
        let key = DocumentKey::new(&stream.document_id, &stream.branch);
        batch.guard(crate::PURGED, &key.document_id, 0);
        let corrected = self.has_later(event).await?;
        let (revision, head) = self.linked_head(&key).await?;
        if !corrected {
            batch.guard(HEAD, key.storage_key(), revision);
        }
        head.map(|h| h.document)
            .filter(|d| d.ready() && !d.deleted())
            .map(Document::joined)
            .transpose()
    }

    pub async fn replay(&self, key: &DocumentKey) -> Result<Projection> {
        self.replay_through(key, u64::MAX).await
    }
    /// Rebuild the physical prefix visible to an ordinal-based consumer.
    /// Rewrites and retractions after the requested event are excluded.
    pub fn replay_through<'a>(
        &'a self,
        key: &'a DocumentKey,
        ordinal: u64,
    ) -> Boxed<'a, Projection> {
        Box::pin(self.replay_prefix(key, ordinal))
    }
    async fn replay_prefix(&self, key: &DocumentKey, ordinal: u64) -> Result<Projection> {
        let (_, head) = self.head(key).await?;
        let head = head.context(Fault::DOCUMENT_NOT_FOUND)?;
        let log = self.log_through(key, Some(&head), ordinal).await?;
        let (mut projection, _) = self.derive(key, log, &mut Commit::default()).await?;
        projection.document.join()?;
        Ok(projection)
    }

    async fn are_new(&self, key: &DocumentKey, actions: &[ph_wire::Action]) -> Result<bool> {
        let ids: Vec<_> = actions.iter().map(|a| a.operation_id(key)).collect();
        let distinct = ids.iter().collect::<BTreeSet<_>>().len() == ids.len();
        let (id, branch) = (&key.document_id, &key.branch);
        Ok(distinct && !self.store().has_operations(id, branch, &ids).await?)
    }
    async fn are_stored(&self, key: &DocumentKey, actions: &[ph_wire::Action]) -> Result<bool> {
        let (id, branch) = (&key.document_id, &key.branch);
        for action in actions {
            let ids = [action.operation_id(key)];
            if !self.store().has_operations(id, branch, &ids).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }
    /// What the document of a head needs for these next rows: the relationships
    /// that they name, and its nodes if a row can use them. `None` if only a
    /// complete replay gives the nodes the right place.
    async fn append_base(
        &self,
        head: &Head,
        actions: &[ph_wire::Action],
    ) -> Result<Option<(Vec<Edge>, Option<Contents>)>> {
        if !head.document.fits(&self.registry()) {
            return Ok(None);
        }
        let mut contents = None;
        if head.document.lacks_nodes() && actions.iter().any(|action| action.scope == GLOBAL) {
            // Without its nodes, the state of a drive is small.
            let mut document = head.document.clone();
            if !self.fill(&mut document, head.links).await? {
                return Ok(None);
            }
            contents = document.contents().cloned();
        }
        let edges = self.named_edges(&head.document.key(), actions).await?;
        Ok(Some((edges, contents)))
    }

    /// The new rows and their result.
    async fn evaluate_input(
        &self,
        input: &Input,
        previous: Option<&Arc<Head>>,
        actions: &[ph_wire::Action],
        batch: &mut Commit,
    ) -> Result<Evaluated> {
        let key = &input.key;
        if let Some(head) = previous
            && let Some(checkpoint) = head.checkpoint.as_ref()
            && head.document.key() == *key
            && self.are_new(key, actions).await?
        {
            if !checkpoint.can_append(self.config().replay, actions) {
                let late = Box::pin(self.insert_late(input, head, actions, batch));
                if let Some(evaluated) = late.await? {
                    return Ok(evaluated);
                }
            } else if let Some(groups) = self
                .memberships_after(checkpoint, &head.document.state, actions, batch)
                .await?
                && let Some((edges, contents)) = Box::pin(self.append_base(head, actions)).await?
            {
                let registry = self.registry();
                let options = self.config().replay;
                let evidence = Evidence {
                    bindings: input.bindings.clone(),
                    groups,
                };
                let (base, suffix) = (head.clone(), actions.to_vec());
                let document_type = Some(head.document.header.document_type.as_str());
                if let Some(suffix) = self
                    .compute_for(document_type, move || {
                        let replay = Replay {
                            registry: &registry,
                            options,
                        };
                        let Some(checkpoint) = &base.checkpoint else {
                            return Ok(None);
                        };
                        let mut document = base.document.clone();
                        document.relationships.clone_from(&edges);
                        if let Some(contents) = &contents {
                            document.set_contents(contents.clone());
                        }
                        replay.append_new(checkpoint, document, &base.targets, &suffix, &evidence)
                    })
                    .await?
                {
                    let mut projection = suffix.projection;
                    let head = Head {
                        document: projection.document.take_without_links(),
                        links: head.links,
                        bindings: SubjectBindings::new(),
                        targets: projection.targets.clone(),
                        groups: head.groups.clone(),
                        snapshot_scopes: head.snapshot_scopes.clone(),
                        last_auth: head.last_auth,
                        newest: head.newest,
                        checkpoint: Some(suffix.next),
                    };
                    return Ok(Evaluated {
                        delta: suffix.delta.into(),
                        projection,
                        head,
                        moved: SubjectBindings::new(),
                        appended: true,
                        again: false,
                    });
                }
            }
        }
        let previous = previous.map(Arc::as_ref);
        let mut log = self.log(key, previous).await?;
        let saved = SavedRows::read(&log);
        let history = &log.history;
        if let Some(head) = &previous
            && history.revisions() != head.document.revisions
        {
            return Err(ph_store::StoreError::Conflict("history advanced".into()).into());
        }
        let incoming = || match input.source_peer {
            Some(_) => history.without_repeats(key, actions),
            None => actions.to_vec(),
        };
        let limit = self.config().max_rewind;
        let mut delta = match (history.plan(key, incoming(), limit), &input.source_peer) {
            // The peer put its edit before the operations that it sent earlier.
            // A new replica and an import must get that order as well, so only
            // the other operations count.
            (Err(error), Some(peer)) if Fault::EXCESSIVE_RESHUFFLE.caused(&error) => {
                let shared = self.rows_from(key, peer).await?;
                history.plan_after(key, incoming(), limit, &shared)?
            }
            (delta, _) => delta?,
        };
        // Local commands carry a precondition. Accepted peer history carries
        // an immutable replay boundary which may precede our latest edits.
        if input.source_peer.is_none() {
            for action in actions.iter().filter(|a| {
                a.scope == DOCUMENT
                    && a.kind == "UPGRADE_DOCUMENT"
                    && a.input["fromVersion"] != 0
                    && delta.incoming.contains(&a.operation_id(key))
            }) {
                let doc = &previous
                    .as_ref()
                    .context(Fault::UPGRADE_PRECONDITION_FAILED)?
                    .document;
                let from = doc.version();
                let to = action.input["toVersion"]
                    .as_u64()
                    .and_then(|n| u32::try_from(n).ok())
                    .context("invalid upgrade target")?;
                ensure!(
                    action.input["fromVersion"] == from,
                    Fault::UPGRADE_PRECONDITION_FAILED.because("model version changed")
                );
                ensure!(to > from, Fault::DOWNGRADE_NOT_SUPPORTED);
                ensure!(
                    self.registry()
                        .has_upgrade_path(&doc.header.document_type, from, to),
                    "missing upgrade path"
                );
                if let Some(snapshot) = action.input.get("revision") {
                    let revisions: BTreeMap<String, u32> = serde_json::from_value(snapshot.clone())
                        .context(Fault::UPGRADE_PRECONDITION_FAILED.because("invalid revision"))?;
                    for scope in revisions.keys().chain(doc.revisions.keys()) {
                        ensure!(
                            revisions.get(scope).copied().unwrap_or_default()
                                == doc.revision(scope),
                            Fault::UPGRADE_PRECONDITION_FAILED
                                .because(format!("scope {scope} changed"))
                        );
                    }
                }
            }
        }
        let accounts = input.bindings.iter();
        let accounts = accounts.filter(|(id, _)| delta.incoming.contains(*id));
        let accounts: SubjectBindings = accounts.map(|(id, at)| (id.clone(), at.clone())).collect();
        log.accounts.extend(accounts.clone());
        let mut moved = moved_accounts(&delta, &log.accounts);
        let seen = log.history.revisions();
        let rows = std::mem::take(&mut delta.rows);
        let mut delta = Added {
            rows: rows.iter().map(Place::of).collect(),
            incoming: delta.incoming,
        };
        for row in rows {
            log.history.push(row)?;
        }
        let (mut projection, mut head) = Box::pin(self.derive(key, log, batch)).await?;
        // Without a new row nothing is stored, and the document goes on waiting
        // for its group.
        let changed = match delta.rows.is_empty() {
            true => BTreeMap::new(),
            false => self.to_write_again(key, &saved, &projection.rows),
        };
        let again = !changed.is_empty();
        if again {
            let new: HashSet<_> = delta.rows.iter().map(|row| row.id.as_str()).collect();
            projection.rows.retain(|row| new.contains(row.id.as_str()));
            let added = ph_history::Delta {
                rows: projection.rows,
                incoming: delta.incoming,
            };
            drop((projection.document, head));
            let all = self.write_again(key, previous, &accounts, added, &seen, &changed);
            Again {
                delta,
                projection,
                head,
                moved,
            } = Box::pin(all).await?;
        }
        if let Some(previous) = previous {
            self.note_reducer(key, previous, &saved, &projection, batch)
                .await?;
        }
        Ok(Evaluated {
            delta,
            projection,
            head,
            moved,
            appended: false,
            again,
        })
    }

    /// Decide about a job. `made` gets what it does to each document.
    pub(crate) fn execute_input<'a>(
        &'a self,
        input: &'a Input,
        job: &'a mut Job,
        batch: &'a mut Commit,
        made: &'a mut Vec<Made>,
    ) -> Boxed<'a, ()> {
        Box::pin(self.decide_input(input, job, batch, made))
    }
    async fn decide_input(
        &self,
        input: &Input,
        job: &mut Job,
        batch: &mut Commit,
        made: &mut Vec<Made>,
    ) -> Result<()> {
        self.execute_streams(input, job, batch, made).await?;
        self.sign_log(job, batch);
        if let Some(creation) = &input.creation {
            // A receipt always describes a successful new creation. Even an
            // exact duplicate cannot confer ownership a second time.
            job.ensure_applied()?;
            if let Some(value) = &creation.receipt {
                let id = &input.key.document_id;
                let pending = self.store().get(crate::CREATED, id).await?;
                ensure!(pending.value.is_none(), "UnclaimedCreationError");
                batch.guard(crate::CREATED, id, pending.revision).put(
                    crate::CREATED,
                    id,
                    value.clone(),
                );
            }
        }
        Ok(())
    }
    async fn execute_streams(
        &self,
        input: &Input,
        job: &mut Job,
        batch: &mut Commit,
        made: &mut Vec<Made>,
    ) -> Result<()> {
        if input
            .actions
            .iter()
            .all(|a| a.write_key(&input.key) == input.key)
        {
            return self.execute_stream(input, job, batch, made).await;
        }
        ensure!(
            input.source_peer.is_none() && input.model_version.is_none(),
            Fault::INVALID_SIGNATURE.because("redirected stream")
        );
        // A single ticket can create a child and add a relationship on its
        // parent. Derive all heads against their own history and ACL. Nothing
        // reaches storage or becomes observable until every stream succeeds.
        let mut parts = Vec::<Input>::new();
        let mut indexes = BTreeMap::new();
        let mut order = BTreeMap::new();
        for (n, a) in input.actions.iter().enumerate() {
            let key = a.write_key(&input.key);
            let id = a.operation_id(&key);
            let at = *indexes.entry(key.clone()).or_insert_with(|| {
                let index = parts.len();
                parts.push(Input {
                    creation: if key == input.key {
                        input.creation.clone()
                    } else {
                        None
                    },
                    key,
                    actions: vec![],
                    bindings: SubjectBindings::new(),
                    source_peer: None,
                    document_type: None,
                    parents: vec![],
                    successors: vec![],
                    model_version: None,
                    submitter: None,
                    arrived: None,
                    head: None,
                    import: false,
                });
                index
            });
            if let Some(address) = input.bindings.get(&id) {
                parts[at].bindings.insert(id.clone(), address.clone());
            }
            order.insert(id, n);
            parts[at].actions.push(a.clone());
        }
        let mut result = ResultSet::default();
        let mut token = ConsistencyToken::default();
        for part in parts {
            let mut segment = job.clone();
            self.execute_stream(&part, &mut segment, batch, made)
                .await?;
            let current = segment.result.context("missing stream result")?;
            for op in &current.operations {
                if op.action.scope == DOCUMENT {
                    ensure!(
                        op.denied_reason.is_none(),
                        "OperationRejectedError: document operation denied"
                    );
                    ensure!(
                        op.error.is_none(),
                        "OperationRejectedError: invalid document operation"
                    );
                }
            }
            result.operations.extend(current.operations);
            result.outcomes.extend(current.outcomes);
            result.appended += current.appended;
            result.duplicates += current.duplicates;
            result.read_only |= current.read_only;
            token
                .coordinates
                .extend(segment.consistency_token.coordinates);
        }
        result
            .operations
            .sort_by_key(|op| order.get(&op.id).copied());
        job.result = Some(result);
        job.consistency_token = token;
        job.status = JobStatus::WriteReady;
        job.completed_at = Some(timestamp());
        Ok(())
    }

    /// Refuse an edit that needs too much memory beside the state that it
    /// changes. Both are in the memory several times while it runs. A small one
    /// can always run, so that a state above the limit can shrink.
    async fn check_edit(
        &self,
        key: &DocumentKey,
        previous: Option<&Head>,
        actions: &[ph_wire::Action],
    ) -> Result<()> {
        let Some(most) = self.config().max_state_bytes else {
            return Ok(());
        };
        let edit = Weight::measure(&actions)?.total();
        if edit <= most / 8 {
            return Ok(());
        }
        let state = previous.map(|head| state_weight(&head.document));
        let state = state.transpose()?.unwrap_or_default();
        // A peer can send again what is stored already.
        ensure!(
            state + edit <= most + most / 2 || self.are_stored(key, actions).await?,
            Fault::WRITE_REFUSED.because(self.exceeded(
                format!("an edit of {edit} bytes is too large beside a state of {state} bytes, with 32 more for each value and 320 for each object"),
                "maxStateBytes",
                most
            ))
        );
        Ok(())
    }
    /// Refuse a state that is too large for the memory of this server. A state
    /// that is larger already can still shrink.
    fn check_state(&self, previous: Option<&Head>, next: &Document) -> Result<()> {
        let Some(most) = self.config().max_state_bytes else {
            return Ok(());
        };
        let size = state_weight(next)?;
        if size <= most {
            return Ok(());
        }
        let before = previous.map(|head| state_weight(&head.document));
        ensure!(
            before.transpose()?.is_some_and(|before| size <= before),
            Fault::WRITE_REFUSED.because(self.exceeded(
                format!(
                    "the state of the document would have {size} bytes, with 32 more for each value and 320 for each object"
                ),
                "maxStateBytes",
                most
            ))
        );
        Ok(())
    }
    /// The outcome of a peer page that the log already holds completely. A
    /// repeated delivery needs no reducer.
    async fn stored_result(
        &self,
        input: &Input,
        actions: &[ph_wire::Action],
    ) -> Result<Option<ResultSet>> {
        if input.source_peer.is_none() {
            return Ok(None);
        }
        let history = self.history(&input.key).await?;
        let stored: HashMap<_, _> = history
            .streams
            .values()
            .flatten()
            .map(|op| (op.id.as_str(), op))
            .collect();
        let mut result = ResultSet {
            duplicates: actions.len(),
            read_only: true,
            ..Default::default()
        };
        for action in actions {
            let id = action.operation_id(&input.key);
            let Some(op) = stored.get(id.as_str()) else {
                return Ok(None);
            };
            result.add(id, op, input.import);
        }
        Ok(Some(result))
    }

    async fn execute_stream(
        &self,
        input: &Input,
        job: &mut Job,
        batch: &mut Commit,
        made: &mut Vec<Made>,
    ) -> Result<()> {
        let key = &input.key;
        ensure!(
            !self.store().is_purged(&key.document_id).await?,
            Fault::purged(&key.document_id)
        );
        let (rev, previous) = match &input.head {
            Some((revision, head)) => (*revision, Some(head.clone())),
            None => {
                let (revision, head) = self.head(key).await?;
                (revision, head.map(Arc::new))
            }
        };
        batch.guard(HEAD, key.storage_key(), rev);
        ensure!(
            input.creation.is_none() || previous.is_none(),
            Fault::DOCUMENT_ALREADY_EXISTS.because(&key.document_id)
        );
        if let Some(expected) = &input.model_version {
            let doc = &previous
                .as_ref()
                .context(Fault::DOCUMENT_NOT_FOUND)?
                .document;
            ensure!(
                doc.header.document_type == expected.id && doc.version() == expected.version,
                "ModelVersionMismatchError: expected {} v{}, found {} v{}",
                expected.id,
                expected.version,
                doc.header.document_type,
                doc.version()
            );
            expected.resolve(&self.registry())?;
        }
        if previous.is_none() {
            ensure!(
                input.actions.iter().any(|a| a.kind == "CREATE_DOCUMENT"),
                Fault::DOCUMENT_NOT_FOUND
            );
        }
        let does_something = |action: &&Action| {
            !(action.scope == DOCUMENT
                && action.kind == "UPGRADE_DOCUMENT"
                && action.input["fromVersion"].as_u64().is_some_and(|n| n > 0)
                && action.input["fromVersion"] == action.input["toVersion"])
        };
        let actions: Cow<[Action]> = match input.actions.iter().all(|a| does_something(&a)) {
            true => Cow::Borrowed(&input.actions),
            false => {
                let some = input.actions.iter().filter(does_something);
                Cow::Owned(some.cloned().collect())
            }
        };
        if let Some(head) = &previous
            && let Err(missing) = self.check_writable(head)
        {
            // Header, link and permission changes could apply without the
            // reducer, but a document that is half writable is harder to
            // explain than one that is read only.
            return match self.stored_result(input, &actions).await? {
                Some(result) => {
                    job.result = Some(result);
                    job.status = JobStatus::WriteReady;
                    job.completed_at = Some(timestamp());
                    Ok(())
                }
                None => Err(missing.into()),
            };
        }
        // The size of its file already limits the memory of an import.
        if !input.import {
            self.check_edit(&input.key, previous.as_deref(), &actions)
                .await?;
        }
        if let Some(head) = &previous {
            self.check_room(head, actions.len())?;
        }
        let result = self.evaluate_input(input, previous.as_ref(), &actions, batch);
        let Evaluated {
            delta,
            mut projection,
            mut head,
            moved,
            appended,
            again,
        } = Box::pin(result).await?;
        self.check_state(previous.as_deref(), &head.document)?;
        let new = |op: &&Operation| delta.incoming.contains(&op.id);
        let mut added = projection.rows.iter().filter(new);
        self.note_unnamed(input, previous.as_deref(), &head, &mut added, batch)
            .await?;
        if input.source_peer.is_none() {
            // Only history that a peer accepted keeps a denied operation.
            for op in projection.rows.iter().filter(new) {
                refuse_denied(key, op, &input.bindings)?;
            }
            // A local RETRACT is a conditional write. Reject a stale target
            // before committing even one action of its job. Peer rows are
            // history and may arrive before the operations they reference.
            if actions.iter().any(|action| action.kind == "RETRACT") {
                for (index, row) in projection.rows.iter().enumerate() {
                    if row.action.kind != "RETRACT" || !delta.incoming.contains(&row.id) {
                        continue;
                    }
                    let rows: Vec<_> = projection
                        .rows
                        .iter()
                        .enumerate()
                        .filter(|(i, other)| {
                            other.action.scope == row.action.scope
                                && (*i < index || !delta.incoming.contains(&other.id))
                        })
                        .map(|(_, op)| op)
                        .collect();
                    let target = row.action.input["target"]
                        .as_str()
                        .context("missing retraction target")?;
                    ensure!(
                        rows.iter().any(|other| other.action.id == target),
                        "RetractionRefusedError: target-missing"
                    );
                    ensure!(
                        !ph_history::Retractions::resolve(&rows)
                            .suppressed
                            .contains(target),
                        "RetractionRefusedError: target-retracted"
                    );
                }
            }
            let old_groups = previous.as_ref().map(|h| &h.groups);
            let related = actions
                .iter()
                .filter(|a| a.kind == "ADD_RELATIONSHIP")
                .filter_map(|a| a.input["targetId"].as_str());
            for id in head
                .groups
                .iter()
                .filter(|id| !old_groups.is_some_and(|g| g.contains(*id)))
                .map(String::as_str)
                .chain(related)
            {
                ensure!(
                    !self.store().is_purged(id).await?,
                    Fault::DOCUMENT_PURGED.because("referenced document")
                );
                batch
                    .guard(crate::PURGED, id, 0)
                    .put(crate::ADMISSIONS, id, json!(true));
            }
        }
        let document_type = head.document.header.document_type.clone();
        ensure!(
            input
                .document_type
                .as_ref()
                .is_none_or(|v| v == &document_type),
            "document type mismatch"
        );
        let by_id: HashMap<_, _> = projection.rows.iter().map(|r| (r.id.as_str(), r)).collect();
        let accounts = [&input.bindings, &moved];
        let peer = input.source_peer.as_deref();
        append_rows(batch, &head.document, &delta, &by_id, accounts, peer)?;
        if let Some(anchor) = delta.rows.last() {
            let links = std::mem::take(&mut projection.links);
            let mut added = vec![];
            if appended {
                self.append_links(&mut head, &links, batch)?;
                added = links;
            } else {
                self.replace_links(previous.as_deref(), &mut head, links, batch)
                    .await?;
            }
            self.0.contents.keep(&projection.document, head.links);
            self.write_keyframes(
                previous.as_deref(),
                &head,
                delta.touched().keys(),
                anchor,
                batch,
            )
            .await?;
            let new = by_id.values().copied();
            let new = new.filter(|op| delta.incoming.contains(&op.id));
            let client = input.source_peer.is_none();
            self.claim_slug(key, previous.as_deref(), &head, new, client, batch)
                .await?;
            if previous
                .as_ref()
                .is_none_or(|old| old.groups != head.groups)
            {
                head.index_references(batch, false);
            }
            if let Some(previous) = &previous {
                self.move_accounts(previous, &SubjectBindings::new(), batch)
                    .await?;
            }
            Self::index_access(previous.as_deref(), &head, batch);
            batch.put(HEAD, key.storage_key(), json!(head));
            if document_type == GROUP_DOCUMENT_TYPE && key.branch == "main" {
                let changes = &projection.membership;
                self.write_members(&key.document_id, changes, appended, batch)
                    .await?;
            }
            let kept = self.config().store_dispatches;
            for (id, dispatches) in projection.dispatches.iter().filter(|_| kept) {
                // A replay reconstructs effects, but never schedules old ones.
                if !delta.incoming.contains(id) || input.source_peer.is_some() {
                    continue;
                }
                for (index, body) in dispatches.iter().enumerate() {
                    let dispatch = Dispatch {
                        key: key.clone(),
                        operation_id: id.clone(),
                        index,
                        body: body.clone(),
                    };
                    batch.put(DISPATCH, format!("{id}:{index:08}"), json!(dispatch));
                }
            }
            // The states in memory have the nodes that the store has apart.
            if let Some(contents) = projection.document.contents() {
                head.document.set_contents(contents.clone());
            }
            let old = previous.as_deref();
            made.push(Made {
                last: batch.appends.len() - 1,
                moved: old.is_none_or(|old| !parents::same_place(old, &head)),
                added,
                head,
            });
        }
        let mut result = ResultSet {
            appended: delta.rows.len(),
            duplicates: actions.len() - delta.incoming.len(),
            ..Default::default()
        };
        for action in actions.iter() {
            let id = action.operation_id(key);
            let op = *by_id
                .get(id.as_str())
                .context("operation not present in result")?;
            result.add(id, op, input.import);
        }
        // A job describes each physical append, including any replayed
        // suffix. Only combining separate jobs reduces to per-stream maxima. An
        // import, and the operations with a new decision, can be too many.
        let mut token = ConsistencyToken::default();
        let mut last = BTreeMap::new();
        for (n, row) in delta.rows.iter().enumerate() {
            last.insert(&row.scope, n);
        }
        for (n, row) in delta.rows.iter().enumerate() {
            let many = input.import || again && !delta.incoming.contains(&row.id);
            if many && last.get(&row.scope) != Some(&n) {
                continue;
            }
            token.coordinates.push(Coordinate {
                document_id: key.document_id.clone(),
                branch: key.branch.clone(),
                scope: row.scope.clone(),
                operation_index: row.index,
            });
        }
        job.result = Some(result);
        job.status = JobStatus::WriteReady;
        job.completed_at = Some(timestamp());
        job.consistency_token = token;
        Ok(())
    }
    /// Durable outgoing model messages, if [`Config::store_dispatches`] is on.
    /// Call `ack_dispatch` only after an idempotent consumer has committed its
    /// effect.
    pub async fn dispatches(&self, limit: u32) -> Result<Vec<(String, Dispatch)>> {
        self.store()
            .scan(DISPATCH, "", None, limit)
            .await?
            .into_iter()
            .map(|e| Ok((e.key, serde_json::from_value(e.value)?)))
            .collect()
    }
    pub async fn ack_dispatch(&self, id: &str) -> Result<()> {
        let mut batch = Commit::default();
        batch.delete(DISPATCH, id);
        self.store().commit(batch).await?;
        Ok(())
    }
}
