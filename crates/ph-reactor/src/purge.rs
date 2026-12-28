//! Permanent erasure is a privileged operation. A signed main/document
//! marker replaces the log on every branch, including on a cold replica.
use crate::{
    ACCOUNTS, ADMISSIONS, Action, DocumentKey, Event, HEAD, HELD, INPUT, JOB, Job, MAX_TRIES,
    Operation, PROJECT, PURGED, QUEUE, Reactor, SLUG, VIEW, check_signature, conflict,
    execution::{DISPATCH, Dispatch, Head},
    index::Index,
    links::is_child,
    news::Told,
    over_limit,
    unnamed::UNNAMED,
};
use anyhow::{Context, Result, ensure};
use ph_store::Commit;
use ph_wire::Fault;
use ph_wire::{DOCUMENT, validate_name};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

pub const PURGE_ACTION: &str = "PURGE_DOCUMENT";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PurgeOptions {
    pub request_id: String,
    pub max_operations: u64,
    pub allow_large: bool,
}
impl Default for PurgeOptions {
    fn default() -> Self {
        Self {
            request_id: uuid::Uuid::now_v7().to_string(),
            max_operations: 200_000,
            allow_large: false,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PurgeCandidate {
    pub document_type: String,
    pub operation_count: u64,
    pub live: bool,
    pub group_referencers: BTreeSet<String>,
    pub children: BTreeSet<String>,
    pub parents: BTreeSet<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PurgeRecord {
    pub ordinal: u64,
    pub marker: Operation,
    pub source_peer: Option<String>,
    /// Historical collection membership, including a node removed before
    /// the logical delete. No old state, operations or attachment bytes.
    pub collections: BTreeSet<String>,
    /// How many operations this store deleted. An earlier version did not
    /// count them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operations: Option<u64>,
}
impl PurgeRecord {
    pub fn document_id(&self) -> &str {
        self.marker.action.input["documentId"]
            .as_str()
            .unwrap_or_default()
    }
    pub fn document_type(&self) -> &str {
        self.marker.action.input["documentType"]
            .as_str()
            .unwrap_or_default()
    }
    pub fn request_id(&self) -> &str {
        self.marker.action.input["requestId"]
            .as_str()
            .unwrap_or_default()
    }
}

/// Caller authority is a separate channel policy. A signature authenticates
/// the marker's origin, never an unauthenticated request for an erasure.
pub fn validate_marker(id: &str, operation: &Operation) -> Result<()> {
    let action = &operation.action;
    let input = &action.input;
    let key = DocumentKey::main(id);
    operation.validate(&key)?;
    ensure!(
        action.scope == DOCUMENT
            && action.kind == PURGE_ACTION
            && input["documentId"] == id
            && input["purgedAtUtcIso"] == action.timestamp_utc_ms
            && operation.index == 0
            && operation.skip == 0
            && operation.hash.is_empty()
            && operation.error.is_none()
            && operation.denied_reason.is_none(),
        "InvalidPurgeMarkerError"
    );
    validate_name(
        input["documentType"]
            .as_str()
            .context("purged document type")?,
    )?;
    validate_name(input["requestId"].as_str().context("erasure request id")?)?;
    ensure!(
        input.as_object().is_some_and(|o| o.len() == 4),
        "unexpected marker payload"
    );
    check_signature(&key, action, None).context(Fault::INVALID_SIGNATURE)?;
    Ok(())
}

/// Somebody with data that belongs to a document, outside of the reactor.
#[async_trait::async_trait]
pub trait Erasure: Send + Sync {
    /// The operations of the document go with this commit. Add to it what must
    /// not be forgotten. After a conflict the reactor calls this again.
    async fn erase(&self, id: &str, branches: &[String], batch: &mut Commit) -> Result<()>;
    /// The commit is done.
    fn erased(&self);
}

impl Reactor {
    /// Tell `watcher` about each erasure. Only the first one counts.
    pub fn watch_erasures(&self, watcher: std::sync::Arc<dyn Erasure>) {
        let _ = self.0.erasure.set(watcher);
    }
    /// Trusted administrative metadata, independent of the caller's read view.
    pub async fn purge_inventory(&self) -> Result<BTreeMap<String, PurgeCandidate>> {
        let mut entries = BTreeMap::<String, PurgeCandidate>::new();
        let mut closed = Vec::new();
        let mut live = BTreeSet::new();
        self.verify_profile().await?;
        let mut after = Some(String::new());
        while let Some(page) = self.next_entries(HEAD, &mut after).await? {
            for row in page {
                let head: Head = serde_json::from_value(row.value)?;
                let doc = head.document;
                let id = &doc.header.id;
                let entry = entries.entry(id.clone()).or_default();
                entry.document_type.clone_from(&doc.header.document_type);
                entry.live |= !doc.deleted();
                entry.operation_count += doc.revisions.values().map(|v| u64::from(*v)).sum::<u64>();
                for group in head.groups {
                    entries
                        .entry(group)
                        .or_default()
                        .group_referencers
                        .insert(id.clone());
                }
                if !doc.deleted() {
                    live.insert(row.key);
                }
            }
        }
        for (_, link) in self.all_incoming().await? {
            if !is_child(&link.kind) {
                continue;
            }
            let source = link.source.document_id.clone();
            // A tombstone retains its outgoing edges for replay. They are
            // evidence for a later erasure, never live ownership of a file
            // the caller deliberately orphaned.
            if link.edge.is_some() && live.contains(&link.source.storage_key()) {
                let owner = entries.entry(source.clone()).or_default();
                owner.children.insert(link.target.clone());
                let file = entries.entry(link.target.clone()).or_default();
                file.parents.insert(source.clone());
            }
            closed.push((source, link.target));
        }
        entries.retain(|_, v| !v.document_type.is_empty());
        for (parent, child) in closed {
            if entries
                .get(&child)
                .is_some_and(|c| !c.live && c.parents.is_empty())
                && let Some(container) = entries.get_mut(&parent)
            {
                container.children.insert(child);
            }
        }
        let existing: BTreeSet<_> = entries.keys().cloned().collect();
        for v in entries.values_mut() {
            v.children.retain(|id| existing.contains(id));
        }
        Ok(entries)
    }

    pub async fn marker(&self, id: &str) -> Result<Option<PurgeRecord>> {
        Ok(self.record::<PurgeRecord>(PURGED, id).await?.1)
    }
    pub async fn markers(&self) -> Result<Vec<PurgeRecord>> {
        self.entries(PURGED)
            .await?
            .into_iter()
            .map(|e| serde_json::from_value(e.value).map_err(Into::into))
            .collect()
    }
    pub async fn purge(&self, id: &str) -> Result<()> {
        self.purge_with(id, PurgeOptions::default()).await?;
        Ok(())
    }
    pub async fn purge_with(&self, id: &str, options: PurgeOptions) -> Result<PurgeRecord> {
        let record = self.purge_in_pages(id, options).await?;
        self.finish_purges().await?;
        Ok(record)
    }
    /// The first step of a purge, for a host whose passes are short. The
    /// document is then gone for everybody. The store can still have rows of a
    /// long one, so call [`ph_store::Store::purge_rest`] until it is false.
    pub async fn purge_in_pages(&self, id: &str, options: PurgeOptions) -> Result<PurgeRecord> {
        validate_name(&options.request_id)?;
        self.erase(id, &options, None).await
    }
    /// Delete all rows that purges left.
    pub async fn finish_purges(&self) -> Result<()> {
        while self.store().purge_rest().await? {}
        Ok(())
    }
    /// Leave them to the background work of this host.
    pub fn purge_later(&self) {
        self.0.purges.notify_one();
    }
    /// Ends when a purge left rows for the background work.
    pub async fn purge_waits(&self) {
        self.0.purges.notified().await;
    }
    /// Only a trusted host calls this method after verifying the channel and
    /// pinning the authority. A receiver may be missing the delete or genesis.
    /// Then call [`Reactor::finish_purges`] or [`Reactor::purge_later`].
    pub async fn accept_marker(
        &self,
        id: &str,
        operation: &Operation,
        channel: &str,
        drive: &str,
        authorities: &BTreeSet<String>,
    ) -> Result<PurgeRecord> {
        validate_marker(id, operation)?;
        ensure!(
            operation
                .action
                .signer_key()
                .is_some_and(|key| authorities.contains(key)),
            "UntrustedPurgeAuthorityError"
        );
        let record = PurgeRecord {
            ordinal: 0,
            marker: operation.clone(),
            source_peer: Some(channel.to_owned()),
            collections: BTreeSet::from([drive.to_owned()]),
            operations: None,
        };
        self.erase(id, &PurgeOptions::default(), Some(record)).await
    }
    /// Take a marker from a store that the operator moves here. The operator
    /// trusts that store, so no authority is pinned. `drives` are the ones that
    /// listed the document, and their peers receive the marker.
    pub async fn import_marker(
        &self,
        id: &str,
        operation: &Operation,
        drives: BTreeSet<String>,
    ) -> Result<PurgeRecord> {
        validate_marker(id, operation)?;
        let record = PurgeRecord {
            ordinal: 0,
            marker: operation.clone(),
            source_peer: None,
            collections: drives,
            operations: None,
        };
        let options = PurgeOptions::default();
        let record = self.erase(id, &options, Some(record)).await?;
        self.finish_purges().await?;
        Ok(record)
    }
    async fn erase(
        &self,
        id: &str,
        options: &PurgeOptions,
        peer: Option<PurgeRecord>,
    ) -> Result<PurgeRecord> {
        validate_name(id)?;
        let _entering = self.enter([id.to_owned()])?;
        for _ in 0..MAX_TRIES {
            if let Some(stored) = self.marker(id).await? {
                return Ok(stored);
            }
            match self.erase_once(id, options, peer.clone()).await {
                Err(e) if conflict(&e) => continue,
                Err(err) => return Err(err),
                Ok((record, applied_deletion)) => {
                    self.0.states.forget(id);
                    self.erased_held(id).await?;
                    if let Some(watcher) = self.0.erasure.get() {
                        watcher.erased();
                    }
                    self.emit(Event::Purged {
                        id: id.to_owned(),
                        document_type: record.document_type().to_owned(),
                        applied_deletion,
                    });
                    self.refresh_later().await;
                    return Ok(record);
                }
            }
        }
        Err(over_limit())
    }
    async fn erase_once(
        &self,
        id: &str,
        options: &PurgeOptions,
        from_peer: Option<PurgeRecord>,
    ) -> Result<(PurgeRecord, bool)> {
        let mut batch = Commit::default();
        let mut applied_deletion = false;
        let admission = self.store().get(ADMISSIONS, id).await?;
        let receipt = self.store().get(crate::CREATED, id).await?;
        if receipt.value.is_some() {
            batch
                .guard(crate::CREATED, id, receipt.revision)
                .delete(crate::CREATED, id);
        }
        batch
            .guard(ADMISSIONS, id, admission.revision)
            .guard(PURGED, id, 0);
        // Capture job versions before inspecting heads. New branches conflict
        // on ADMISSIONS and new jobs cannot appear after a successful erase.
        let mut releases = BTreeMap::<String, usize>::new();
        let mut needed = BTreeSet::new();
        let mut erased = BTreeSet::new();
        self.settle_held().await?;
        let entries = self.entries(JOB).await?;
        let doomed = self.held_dependents(id).await?;
        for entry in entries {
            let job: Job = serde_json::from_value(entry.value)?;
            if !doomed.contains(&entry.key)
                && job.document_id != id
                && !job
                    .consistency_token
                    .coordinates
                    .iter()
                    .any(|c| c.document_id == id)
            {
                if !job.status.finished() {
                    let pending = self
                        .record::<crate::admission::Input>(INPUT, &entry.key)
                        .await?
                        .1;
                    if let Some(pending) = pending {
                        ensure!(
                            !pending.queues().iter().any(|k| k.document_id == id),
                            "PurgeBusyError: pending writes"
                        );
                        needed.extend(pending.parents);
                    }
                }
                continue;
            }
            ensure!(
                job.status.finished() || doomed.contains(&entry.key),
                "PurgeBusyError: pending writes"
            );
            erased.insert(entry.key.clone());
            if job.meta.batch_job_ids.is_empty() {
                *releases.entry(job.meta.batch_id).or_default() += 1;
            }
            batch
                .guard(JOB, &entry.key, entry.revision)
                .forget(JOB, &entry.key)
                .forget(INPUT, &entry.key)
                .delete(HELD, &entry.key)
                .forget(PROJECT, &entry.key);
        }
        ensure!(
            erased.is_disjoint(&needed),
            "PurgeBusyError: pending dependents"
        );
        self.release_batches(releases, &mut batch).await?;
        let local = from_peer.is_none();
        let mut collections = BTreeSet::from([id.to_owned()]);
        let mut kind = None;
        let mut count = 0u64;
        let mut referenced = BTreeSet::new();
        let mut live = BTreeSet::new();
        let mut historical = BTreeMap::<String, BTreeSet<String>>::new();
        let mut index = Index::new(self);
        let mut branches = vec![];
        let mut after = Some(String::new());
        while let Some(page) = self.next_entries(HEAD, &mut after).await? {
            for entry in page {
                let head: Head = serde_json::from_value(entry.value)?;
                let doc = &head.document;
                let other = &doc.header.id;
                if !doc.deleted() {
                    live.insert(entry.key.clone());
                }
                if other != id {
                    if local {
                        ensure!(
                            !head.groups.contains(id),
                            Fault::GROUP_IN_USE.because(other.to_string())
                        );
                    }
                    continue;
                }
                ensure!(
                    !local || doc.deleted(),
                    Fault::DOCUMENT_NOT_DELETED.because("delete all branches before purge")
                );
                applied_deletion |= doc.ready() && !doc.deleted();
                kind = Some(doc.header.document_type.clone());
                head.index_references(&mut batch, true);
                self.purge_keyframes(&doc.key(), &mut batch).await?;
                self.purge_links(doc, &mut batch).await?;
                self.0.contents.forget(&entry.key);
                index.purge(doc, &mut batch).await?;
                branches.push(doc.header.branch.clone());
                count += doc.revisions.values().map(|n| u64::from(*n)).sum::<u64>();
                let q = self.store().get(QUEUE, &entry.key).await?;
                ensure!(q.value.is_none(), "PurgeBusyError: pending writes");
                batch
                    .guard(QUEUE, &entry.key, q.revision)
                    .guard(HEAD, &entry.key, entry.revision)
                    .delete(HEAD, &entry.key)
                    .delete(ACCOUNTS, &entry.key)
                    .delete(UNNAMED, &entry.key)
                    .delete(VIEW, &entry.key);
                let slug = DocumentKey::new(&doc.header.slug, &doc.header.branch).storage_key();
                let (rev, bound) = self.record::<String>(SLUG, &slug).await?;
                if bound.as_deref() == Some(id) {
                    batch.guard(SLUG, &slug, rev).delete(SLUG, &slug);
                }
                if doc.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE {
                    self.purge_members(id, &mut batch).await?;
                }
            }
        }
        index.finish(&mut batch).await?;
        for (key, link) in self.all_incoming().await? {
            let source = &link.source.document_id;
            if source == id {
                self.purge_incoming(&key, &mut batch);
            }
            if is_child(&link.kind) {
                let parents = historical.entry(link.target.clone()).or_default();
                parents.insert(source.clone());
                if source != id && link.edge.is_some() && live.contains(&link.source.storage_key())
                {
                    referenced.insert(link.target);
                }
            }
        }
        if local {
            ensure!(
                count <= options.max_operations || options.allow_large,
                "PurgeTooLargeError: {count} operations"
            );
            let inventory = self.purge_inventory().await?;
            if let Some(item) = inventory.get(id) {
                for child in &item.children {
                    ensure!(
                        referenced.contains(child),
                        Fault::DOCUMENT_NOT_DELETED
                            .because(format!("erase exclusive child {child} first"))
                    );
                }
            }
        }
        // Use historical accepted links as well as active links. A parent can
        // detach its child in the same operation group that requested deletion.
        let mut todo = vec![id.to_owned()];
        while let Some(child) = todo.pop() {
            for parent in historical.get(&child).into_iter().flatten() {
                if collections.insert(parent.clone()) {
                    todo.push(parent.clone());
                }
            }
        }
        for entry in self.entries(DISPATCH).await? {
            let dispatch: Dispatch = serde_json::from_value(entry.value)?;
            if dispatch.key.document_id == id {
                batch.delete(DISPATCH, &entry.key);
            }
        }
        let mut record = if let Some(mut incoming) = from_peer {
            ensure!(
                kind.as_deref()
                    .is_none_or(|ty| ty == incoming.document_type()),
                "MarkerDocumentTypeMismatchError"
            );
            incoming.collections.extend(collections);
            incoming
        } else {
            let kind = kind.context(Fault::DOCUMENT_NOT_FOUND)?;
            let mut action = Action::scoped(
                DOCUMENT,
                PURGE_ACTION,
                json!({
                    "documentId":id,"documentType":kind,"requestId":options.request_id
                }),
            );
            action.input["purgedAtUtcIso"] = json!(action.timestamp_utc_ms);
            self.check_author()?;
            self.identity().sign(id, &mut action, "")?;
            let marker = Operation::new(&DocumentKey::main(id), action);
            validate_marker(id, &marker)?;
            PurgeRecord {
                ordinal: 0,
                marker,
                collections,
                source_peer: None,
                operations: None,
            }
        };
        record.operations = Some(count);
        if let Some(watcher) = self.0.erasure.get() {
            watcher.erase(id, &branches, &mut batch).await?;
        }
        let head = self.store().head().await?;
        record.ordinal = head.checked_add(1).context("ordinal overflow")?;
        batch
            .marker_after(head)
            .purge(id)
            .put(PURGED, id, json!(record))
            .delete(ADMISSIONS, id);
        let kind = record.document_type().to_owned();
        let told = Told::Purged(id.to_owned(), kind, applied_deletion);
        self.commit_heads(batch, &[told]).await?;
        Ok((record, applied_deletion))
    }
}
