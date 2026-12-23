use crate::check::SavedRows;
use crate::{
    ACCOUNTS, ConsistencyToken, Document, DocumentKey, GROUP, GROUP_DIRTY, HEAD, History, Job,
    JobStatus, Outcome, Projection, Reactor, ResultSet, SLUG, Targets, admission::Input,
    links::Linked,
};
use anyhow::{Context, Result, ensure};
use ph_history::{Evidence, MemberChange, Replay, SubjectBindings};
use ph_policy::{GROUP_DOCUMENT_TYPE, mentioned_group_ids, referenced_group_ids};
use ph_store::{Append, Commit, Event as Stored, Stream};
use ph_wire::Fault;
use ph_wire::{AUTH, Coordinate, Coordinates, DOCUMENT, GLOBAL, Row, parse_millis, timestamp};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<ph_history::Checkpoint>,
}

pub(crate) fn reference_key(group: &str, source: &str) -> String {
    format!("{}:{group}:{source}", group.len())
}
impl Head {
    pub(crate) fn index_references(&self, batch: &mut Commit, remove: bool) {
        let h = &self.document.header;
        if h.branch != "main" || h.document_type == GROUP_DOCUMENT_TYPE {
            return;
        }
        for group in &self.groups {
            let slot = reference_key(group, &h.id);
            if remove {
                batch.delete(crate::REFERENCES, slot);
            } else {
                batch.put(crate::REFERENCES, slot, json!(h.id));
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

const REPLAYED: &str = "replayed";
/// The account that the signer was verified for at admission. The log keeps it
/// beside the operation because nothing can derive it again later.
const ACCOUNT: &str = "account";
pub(crate) fn account(event: &Stored) -> Option<&str> {
    event.payload[ACCOUNT].as_str()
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
/// A late operation re-appends every operation that sorts after it.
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
        operation: serde_json::from_value(event.payload["operation"].clone())?,
    };
    row.check()?;
    ensure!(
        row.operation.id == event.operation_id && u64::from(row.operation.index) == event.index,
        "invalid persisted operation"
    );
    Ok(row)
}

impl Reactor {
    pub async fn resolve(&self, key: &DocumentKey) -> Result<DocumentKey> {
        key.validate()?;
        let head = self.latest(HEAD, &key.storage_key()).await?;
        if head.value.is_some() {
            return Ok(key.clone());
        }
        let (_, id) = self.record::<String>(SLUG, &key.storage_key()).await?;
        Ok(id
            .map(|id| DocumentKey::new(id, &key.branch))
            .unwrap_or_else(|| key.clone()))
    }
    pub(crate) async fn head(&self, key: &DocumentKey) -> Result<(u64, Option<Head>)> {
        self.verify_profile().await?;
        let head = self.latest(HEAD, &key.storage_key()).await?;
        let document = head.value.map(serde_json::from_value).transpose()?;
        Ok((head.revision, document))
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
    async fn log_through(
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
    /// Accounts that an earlier version stored outside the log.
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
    /// Move them out of a head in the commit that replaces this head.
    pub(crate) async fn move_accounts(&self, head: &Head, batch: &mut Commit) -> Result<()> {
        if !head.bindings.is_empty() {
            let slot = head.document.key().storage_key();
            let revision = self.store().get(ACCOUNTS, &slot).await?.revision;
            let accounts = self
                .earlier_accounts(&head.document.key(), Some(head))
                .await?;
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
        let mut evidence = Evidence {
            bindings: accounts,
            groups: BTreeMap::new(),
        };
        if self.config().replay.auth_groups {
            for group in &referenced {
                let (rev, values) = self.record::<Vec<MemberChange>>(GROUP, group).await?;
                batch.guard(GROUP, group, rev);
                evidence
                    .groups
                    .insert(group.clone(), values.unwrap_or_default());
            }
        }
        let registry = self.registry();
        let key = key.clone();
        let options = self.config().replay;
        let projection = self
            .compute(move || {
                let replay = Replay {
                    registry: &registry,
                    options,
                };
                replay.derive(&key, &history, &evidence)
            })
            .await?;
        let head = Head {
            checkpoint: if referenced.is_empty() {
                ph_history::Checkpoint::from_projection(&projection, self.config().replay)?
            } else {
                None
            },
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
    /// Trusted materializers can read the committed head before publication.
    /// If a writer changes it in the meantime, the derived transaction must
    /// retry. Never serve this method to clients in place of an authorized view.
    pub async fn projection_input(
        &self,
        key: &DocumentKey,
        batch: &mut Commit,
    ) -> Result<Option<Document>> {
        let (revision, head) = self.linked_head(key).await?;
        batch.guard(HEAD, key.storage_key(), revision);
        Ok(head
            .map(|h| h.document)
            .filter(|d| d.ready() && !d.deleted()))
    }

    pub async fn replay(&self, key: &DocumentKey) -> Result<Projection> {
        self.replay_through(key, u64::MAX).await
    }
    /// Rebuild the physical prefix visible to an ordinal-based consumer.
    /// Rewrites and retractions after the requested event are excluded.
    pub async fn replay_through(&self, key: &DocumentKey, ordinal: u64) -> Result<Projection> {
        let (_, head) = self.head(key).await?;
        let head = head.context(Fault::DOCUMENT_NOT_FOUND)?;
        let log = self.log_through(key, Some(&head), ordinal).await?;
        let (projection, _) = self.derive(key, log, &mut Commit::default()).await?;
        Ok(projection)
    }

    pub(crate) async fn aliases(
        &self,
        batch: &mut Commit,
        key: &DocumentKey,
        previous: Option<&Head>,
        current: &Head,
    ) -> Result<()> {
        let before = previous
            .filter(|h| !h.document.deleted() || h.document.keep_slug)
            .map(|h| h.document.header.slug.as_str())
            .unwrap_or("");
        let after = if current.document.deleted() && !current.document.keep_slug {
            ""
        } else {
            &current.document.header.slug
        };
        if before == after {
            return Ok(());
        }
        if !before.is_empty() {
            let old = DocumentKey::new(before, &key.branch).storage_key();
            let (r, existing) = self.record::<String>(SLUG, &old).await?;
            if existing.as_ref() == Some(&key.document_id) {
                batch.guard(SLUG, &old, r).delete(SLUG, &old);
            }
        }
        if !after.is_empty() {
            let slug = DocumentKey::new(after, &key.branch).storage_key();
            let (r, existing) = self.record::<String>(SLUG, &slug).await?;
            ensure!(
                existing.is_none_or(|id| id == key.document_id),
                "DocumentSlugAlreadyExistsError"
            );
            if after != key.document_id {
                let doc = self.store().get(HEAD, &slug).await?;
                ensure!(doc.value.is_none(), "DocumentSlugAlreadyExistsError");
                batch.guard(HEAD, &slug, doc.revision);
            }
            batch
                .guard(SLUG, &slug, r)
                .put(SLUG, &slug, json!(key.document_id));
        }
        Ok(())
    }

    /// The new rows and their result. True if they only extend the head, and
    /// `links` of the projection then has just their entries.
    async fn evaluate_input(
        &self,
        input: &Input,
        previous: Option<&Head>,
        actions: &[ph_wire::Action],
        batch: &mut Commit,
    ) -> Result<(ph_history::Delta, Projection, Head, bool)> {
        let key = &input.key;
        if let Some(head) = previous
            && let Some(checkpoint) = head.checkpoint.as_ref()
            && head.groups.is_empty()
            && head.document.key() == *key
            && checkpoint.can_append(self.config().replay, actions)
        {
            let ids: Vec<_> = actions.iter().map(|a| a.operation_id(key)).collect();
            let distinct = ids.iter().collect::<BTreeSet<_>>().len() == ids.len();
            if distinct
                && !self
                    .store()
                    .has_operations(&key.document_id, &key.branch, &ids)
                    .await?
                && let Some(mut membership) = self.membership(head, batch).await?
            {
                let registry = self.registry();
                let options = self.config().replay;
                let evidence = Evidence {
                    bindings: input.bindings.clone(),
                    groups: Default::default(),
                };
                let mut next = head.clone();
                next.bindings.clear();
                next.document.relationships = self.named_edges(key, actions).await?;
                let suffix = actions.to_vec();
                if let Some((delta, mut projection, head)) = self
                    .compute(move || {
                        let replay = Replay {
                            registry: &registry,
                            options,
                        };
                        let Some(checkpoint) = next.checkpoint.take() else {
                            return Ok(None);
                        };
                        let Some(suffix) = replay.append_new(
                            &checkpoint,
                            &next.document,
                            &next.targets,
                            &suffix,
                            &evidence,
                        )?
                        else {
                            return Ok(None);
                        };
                        next.document = suffix.projection.document.without_links();
                        next.targets.clone_from(&suffix.projection.targets);
                        next.checkpoint = Some(suffix.next);
                        Ok(Some((suffix.delta, suffix.projection, next)))
                    })
                    .await?
                {
                    membership.append(&mut projection.membership);
                    projection.membership = membership;
                    return Ok((delta, projection, head, true));
                }
            }
        }
        let mut log = self.log(key, previous).await?;
        let saved = SavedRows::read(&log);
        let history = &mut log.history;
        if let Some(head) = &previous
            && history.revisions() != head.document.revisions
        {
            return Err(ph_store::StoreError::Conflict("history advanced".into()).into());
        }
        let incoming = match input.source_peer {
            Some(_) => history.without_repeats(key, actions),
            None => actions.to_vec(),
        };
        let limit = self.config().max_rewind;
        let delta = match (
            history.plan(key, incoming.clone(), limit),
            &input.source_peer,
        ) {
            // The peer put its edit before the operations that it sent earlier.
            // A new replica and an import must get that order as well, so only
            // the other operations count.
            (Err(error), Some(peer)) if Fault::EXCESSIVE_RESHUFFLE.caused(&error) => {
                let shared = self.rows_from(key, peer).await?;
                history.plan_after(key, incoming, limit, &shared)?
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
        for (id, address) in &input.bindings {
            if delta.incoming.contains(id) {
                log.accounts.insert(id.clone(), address.clone());
            }
        }
        for row in &delta.rows {
            log.history.push(row.clone())?;
        }
        let (projection, head) = self.derive(key, log, batch).await?;
        if let Some(previous) = previous {
            self.note_reducer(key, previous, &saved, &projection, batch)
                .await?;
        }
        Ok((delta, projection, head, false))
    }

    /// The member changes that precede an append. Documents that rely on a
    /// group read them from its record. `None` asks for a full replay, because
    /// the record does not end where the head does.
    async fn membership(
        &self,
        head: &Head,
        batch: &mut Commit,
    ) -> Result<Option<Vec<MemberChange>>> {
        let document = &head.document;
        let key = document.key();
        if document.header.document_type != GROUP_DOCUMENT_TYPE || key.branch != "main" {
            return Ok(Some(vec![]));
        }
        let (revision, changes) = self
            .record::<Vec<MemberChange>>(GROUP, &key.document_id)
            .await?;
        let changes = changes.unwrap_or_default();
        let current = match changes.last() {
            Some(last) => {
                last.operation.index.checked_add(1) == Some(document.revision(GLOBAL))
                    && last.state == document.state[GLOBAL]
            }
            None => document.revision(GLOBAL) == 0,
        };
        if !current {
            return Ok(None);
        }
        batch.guard(GROUP, &key.document_id, revision);
        Ok(Some(changes))
    }

    pub(crate) async fn execute_input(
        &self,
        input: &Input,
        job: &mut Job,
        batch: &mut Commit,
    ) -> Result<()> {
        self.execute_streams(input, job, batch).await?;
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
    ) -> Result<()> {
        if input
            .actions
            .iter()
            .all(|a| a.write_key(&input.key) == input.key)
        {
            return self.execute_stream(input, job, batch).await;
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
            self.execute_stream(&part, &mut segment, batch).await?;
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
        let mut changed_slugs = BTreeSet::new();
        for (ns, k, _) in &batch.changes {
            ensure!(
                ns != SLUG || changed_slugs.insert(k),
                "DocumentSlugAlreadyExistsError"
            );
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
            result.outcomes.insert(id, Outcome::from(*op));
            result.operations.push((*op).clone());
        }
        Ok(Some(result))
    }

    async fn execute_stream(&self, input: &Input, job: &mut Job, batch: &mut Commit) -> Result<()> {
        let key = &input.key;
        ensure!(
            !self.store().is_purged(&key.document_id).await?,
            Fault::purged(&key.document_id)
        );
        let (rev, previous) = self.head(key).await?;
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
        let actions: Vec<_> = input
            .actions
            .iter()
            .filter(|action| {
                !(action.scope == DOCUMENT
                    && action.kind == "UPGRADE_DOCUMENT"
                    && action.input["fromVersion"].as_u64().is_some_and(|n| n > 0)
                    && action.input["fromVersion"] == action.input["toVersion"])
            })
            .cloned()
            .collect();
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
        let (delta, mut projection, mut head, appended) = self
            .evaluate_input(input, previous.as_ref(), &actions, batch)
            .await?;
        let mut touched = BTreeMap::new();
        for row in &delta.rows {
            touched.entry(row.action.scope.clone()).or_insert(row.index);
        }
        if input.source_peer.is_none() {
            // A local RETRACT is a conditional write. Reject a stale target
            // before committing even one action of its job. Peer rows are
            // history and may arrive before the operations they reference.
            if actions.iter().any(|action| action.kind == "RETRACT") {
                for (index, row) in projection.rows.iter().enumerate() {
                    if row.action.kind != "RETRACT"
                        || row.denied_reason.is_some()
                        || !delta.incoming.contains(&row.id)
                    {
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
        for (scope, next) in &touched {
            batch.expect_stream(
                Stream::new(&key.document_id, &key.branch, scope),
                (*next).into(),
            );
        }
        for row in &delta.rows {
            let op = by_id
                .get(row.id.as_str())
                .context("missing effective operation")?;
            let mut payload = json!({"documentType":document_type,"operation":op});
            // The first event of a replayed operation has its account.
            if !delta.incoming.contains(&op.id) {
                payload[REPLAYED] = json!(true);
            } else if let Some(address) = input.bindings.get(&op.id) {
                payload[ACCOUNT] = json!(address);
            }
            batch.append(Append {
                stream: Stream::new(&key.document_id, &key.branch, &op.action.scope),
                index: op.index.into(),
                operation_id: op.id.clone(),
                payload,
                source_peer: input.source_peer.clone(),
            });
        }
        if let Some(anchor) = delta.rows.last() {
            let links = std::mem::take(&mut projection.links);
            if appended {
                self.append_links(&mut head, &links, batch)?;
            } else {
                self.replace_links(previous.as_ref(), &mut head, links, batch)
                    .await?;
            }
            self.write_keyframes(&head, touched.keys(), anchor, batch)
                .await?;
            self.aliases(batch, key, previous.as_ref(), &head).await?;
            if previous
                .as_ref()
                .is_none_or(|old| old.groups != head.groups)
            {
                head.index_references(batch, false);
            }
            if let Some(previous) = &previous {
                self.move_accounts(previous, batch).await?;
            }
            batch.put(HEAD, key.storage_key(), json!(head));
            if document_type == GROUP_DOCUMENT_TYPE && key.branch == "main" {
                batch
                    .put(GROUP, &key.document_id, json!(projection.membership))
                    .put(GROUP_DIRTY, &key.document_id, json!(job.id));
            }
            for (id, dispatches) in &projection.dispatches {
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
        }
        let mut result = ResultSet {
            appended: delta.rows.len(),
            duplicates: actions.len() - delta.incoming.len(),
            ..Default::default()
        };
        for action in &actions {
            let id = action.operation_id(key);
            let op = *by_id
                .get(id.as_str())
                .context("operation not present in result")?;
            result.outcomes.insert(id, Outcome::from(op));
            result.operations.push(op.clone());
        }
        // A job describes each physical append, including any replayed
        // suffix. Only combining separate jobs reduces to per-stream maxima.
        let mut token = ConsistencyToken::default();
        for op in &delta.rows {
            token.coordinates.push(Coordinate {
                document_id: key.document_id.clone(),
                branch: key.branch.clone(),
                scope: op.action.scope.clone(),
                operation_index: op.index,
            });
        }
        job.result = Some(result);
        job.status = JobStatus::WriteReady;
        job.completed_at = Some(timestamp());
        job.consistency_token = token;
        Ok(())
    }
    /// Durable outgoing model messages. Call `ack_dispatch` only after an
    /// idempotent consumer has committed its effect.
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
