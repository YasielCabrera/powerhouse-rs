//! Permanent erasure is a privileged operation. A signed main/document
//! marker replaces the log on every branch, including on a cold replica.
use crate::{
    ACCOUNTS, ADMISSIONS, Action, BATCH, DocumentKey, Event, GROUP, GROUP_DIRTY, HEAD, HELD, INPUT,
    JOB, Job, MAX_TRIES, Operation, PROJECT, PURGED, QUEUE, Reactor, SLUG, VIEW, check_signature,
    conflict,
    execution::{DISPATCH, Dispatch, Head},
    over_limit,
};
use anyhow::{Context, Result, ensure};
use ph_store::Commit;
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
    check_signature(&key, action, None).context("InvalidSignatureError")?;
    Ok(())
}

fn child(kind: &str) -> bool {
    matches!(kind, "child" | ph_drive::CHILD)
}

impl Reactor {
    /// Trusted administrative metadata, independent of the caller's read view.
    pub async fn purge_inventory(&self) -> Result<BTreeMap<String, PurgeCandidate>> {
        let mut entries = BTreeMap::<String, PurgeCandidate>::new();
        let mut closed = Vec::new();
        for row in self.entries(HEAD).await? {
            let head: Head = serde_json::from_value(row.value)?;
            let doc = head.document;
            let id = &doc.header.id;
            closed.extend(
                head.historical_children
                    .into_iter()
                    .map(|child| (id.clone(), child)),
            );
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
            for edge in doc
                .relationships
                .iter()
                .filter(|r| child(&r.relationship_type))
            {
                // A tombstone retains its outgoing edges for replay. They are
                // evidence for a later erasure, never live ownership of a file
                // the caller deliberately orphaned.
                if doc.deleted() {
                    closed.push((id.clone(), edge.target_id.clone()));
                    continue;
                }
                entries
                    .entry(id.clone())
                    .or_default()
                    .children
                    .insert(edge.target_id.clone());
                entries
                    .entry(edge.target_id.clone())
                    .or_default()
                    .parents
                    .insert(id.clone());
            }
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
        validate_name(&options.request_id)?;
        self.erase(id, &options, None).await
    }
    /// Only a trusted host calls this method after verifying the channel and
    /// pinning the authority. A receiver may be missing the delete or genesis.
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
        let mut collections = BTreeSet::new();
        collections.insert(drive.to_owned());
        self.erase(
            id,
            &PurgeOptions::default(),
            Some(PurgeRecord {
                ordinal: 0,
                marker: operation.clone(),
                source_peer: Some(channel.to_owned()),
                collections,
            }),
        )
        .await
    }
    async fn erase(
        &self,
        id: &str,
        options: &PurgeOptions,
        peer: Option<PurgeRecord>,
    ) -> Result<PurgeRecord> {
        validate_name(id)?;
        for _ in 0..MAX_TRIES {
            if let Some(stored) = self.marker(id).await? {
                return Ok(stored);
            }
            match self.erase_once(id, options, peer.clone()).await {
                Err(e) if conflict(&e) => continue,
                Err(err) => return Err(err),
                Ok((record, applied_deletion)) => {
                    self.erased_held(id).await?;
                    self.refresh_groups().await?;
                    self.emit(Event::Purged {
                        id: id.to_owned(),
                        document_type: record.document_type().to_owned(),
                        applied_deletion,
                    });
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
                .delete(JOB, &entry.key)
                .delete(INPUT, &entry.key)
                .delete(HELD, &entry.key)
                .delete(PROJECT, &entry.key);
        }
        ensure!(
            erased.is_disjoint(&needed),
            "PurgeBusyError: pending dependents"
        );
        for (batch_id, removed) in releases {
            let (rev, index) = self
                .record::<crate::jobs::BatchIndex>(BATCH, &batch_id)
                .await?;
            let mut index = index.context("missing batch index")?;
            index.remaining = index
                .remaining
                .checked_sub(removed)
                .context("invalid batch member count")?;
            batch.guard(BATCH, &batch_id, rev);
            if index.remaining == 0 {
                batch.delete(BATCH, &batch_id);
            } else {
                batch.put(BATCH, &batch_id, json!(index));
            }
        }
        let local = from_peer.is_none();
        let mut collections = BTreeSet::from([id.to_owned()]);
        let mut kind = None;
        let mut count = 0u64;
        let mut references = BTreeMap::<String, BTreeSet<String>>::new();
        let mut historical = BTreeMap::<String, BTreeSet<String>>::new();
        for entry in self.entries(HEAD).await? {
            let head: Head = serde_json::from_value(entry.value)?;
            let doc = &head.document;
            let other = &doc.header.id;
            for child in &head.historical_children {
                historical
                    .entry(child.clone())
                    .or_default()
                    .insert(other.clone());
            }
            if other != id {
                if local {
                    ensure!(!head.groups.contains(id), "GroupInUseError: {other}");
                }
                for edge in doc
                    .relationships
                    .iter()
                    .filter(|e| child(&e.relationship_type))
                {
                    let links = if doc.deleted() {
                        &mut historical
                    } else {
                        &mut references
                    };
                    links
                        .entry(edge.target_id.clone())
                        .or_default()
                        .insert(other.clone());
                }
                continue;
            }
            ensure!(
                !local || doc.deleted(),
                "DocumentNotDeletedError: delete all branches before purge"
            );
            applied_deletion |= doc.ready() && !doc.deleted();
            kind = Some(doc.header.document_type.clone());
            head.index_references(&mut batch, true);
            self.purge_keyframes(&doc.key(), &mut batch).await?;
            count += doc.revisions.values().map(|n| u64::from(*n)).sum::<u64>();
            let q = self.store().get(QUEUE, &entry.key).await?;
            ensure!(q.value.is_none(), "PurgeBusyError: pending writes");
            batch
                .guard(QUEUE, &entry.key, q.revision)
                .guard(HEAD, &entry.key, entry.revision)
                .delete(HEAD, &entry.key)
                .delete(ACCOUNTS, &entry.key)
                .delete(VIEW, &entry.key);
            let slug = DocumentKey::new(&doc.header.slug, &doc.header.branch).storage_key();
            let (rev, bound) = self.record::<String>(SLUG, &slug).await?;
            if bound.as_deref() == Some(id) {
                batch.guard(SLUG, &slug, rev).delete(SLUG, &slug);
            }
            if doc.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE {
                batch.delete(GROUP, id).put(GROUP_DIRTY, id, json!("purge"));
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
                        references.get(child).is_some_and(|other| !other.is_empty()),
                        "DocumentNotDeletedError: erase exclusive child {child} first"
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
            let kind = kind.context("DocumentNotFoundError")?;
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
            }
        };
        let head = self.store().head().await?;
        record.ordinal = head.checked_add(1).context("ordinal overflow")?;
        batch
            .marker_after(head)
            .purge(id)
            .put(PURGED, id, json!(record))
            .delete(ADMISSIONS, id);
        self.commit_heads(batch).await?;
        Ok((record, applied_deletion))
    }
}
