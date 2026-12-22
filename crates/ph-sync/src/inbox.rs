use crate::{Channel, DeadLetter, Envelope, EnvelopeType, INBOX, Role, Row, SyncManager};
use anyhow::{Result, bail, ensure};
use ph_store::{Commit, StoreError};
use ph_wire::{DocumentKey, GLOBAL, LOCAL, Operation, protocols};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// The job of a dead letter for a stored page that cannot be read.
const UNREADABLE: &str = "inbox";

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

fn group_page(envelopes: &[Envelope]) -> Result<Vec<Vec<Row>>> {
    let mut groups = Vec::<Vec<Row>>::new();
    let mut index = BTreeMap::<DocumentKey, usize>::new();
    for idx in ordered(envelopes)? {
        for row in envelopes[idx].rows() {
            let key = row.context.key();
            let i = *index.entry(key).or_insert_with(|| {
                groups.push(vec![]);
                groups.len() - 1
            });
            groups[i].push(row.clone());
        }
    }
    // A referenced group's time line can affect decisions even when it
    // appears later in the transport. Group commits also invalidate old views.
    for rows in &mut groups {
        rows.sort_by_key(|a| a.context.ordinal);
    }
    Ok(groups)
}

/// An error whose dead letter is already saved on the channel. It displays the
/// type of that dead letter.
#[derive(Debug)]
struct Refused(&'static str);
impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

fn forget_refusal(state: &mut Channel, envelopes: &[Envelope]) {
    let rows = envelopes.iter().flat_map(|e| e.rows());
    let jobs: BTreeSet<_> = rows.map(|r| r.operation.id.as_str()).collect();
    state.dead_letters.retain(|d| {
        d.error_type == HASH_MISMATCH || d.job_id != UNREADABLE && !jobs.contains(d.job_id.as_str())
    });
}

fn classify(message: &str) -> &'static str {
    if message.contains("ModelUnavailable") {
        "MODEL_UNAVAILABLE"
    } else if message.contains("AuthTimestampNotMonotonic") {
        "AUTH_QUARANTINED"
    } else if message.contains("missing genesis") || message.contains("DocumentNotFound") {
        "DEPENDENCY_MISSING"
    } else if message.contains("Forbidden") {
        "FORBIDDEN"
    } else {
        "SYNC_OPERATION_FAILED"
    }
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
        state.dead_letters.push(DeadLetter {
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

impl SyncManager {
    fn admit_page(
        &self,
        state: &mut Channel,
        envelopes: &[Envelope],
    ) -> Result<(u64, Vec<Envelope>, usize)> {
        let mut high = state.progress.processed;
        ensure!(
            envelopes.len() <= self.max_buffered,
            "incoming page too large"
        );
        ordered(envelopes)?;
        let mut count = 0;
        let mut refused = 0;
        let mut admitted = Vec::with_capacity(envelopes.len());
        let mut positions = BTreeMap::new();
        for envelope in envelopes {
            ensure!(
                envelope.channel_meta.id == state.transport_id(),
                "channel mismatch"
            );
            if envelope.kind == EnvelopeType::Ack {
                ensure!(envelope.rows().is_empty(), "ACK cannot contain operations");
                admitted.push(envelope.clone());
                continue;
            }
            ensure!(!envelope.rows().is_empty(), "empty operation envelope");
            let mut valid = Vec::with_capacity(envelope.rows().len());
            for row in envelope.rows() {
                count += 1;
                ensure!(count <= self.max_buffered, "incoming page too large");
                row.check()?;
                let key = row.context.key();
                ensure!(
                    row.context.branch == state.filter.branch,
                    "branch outside channel filter"
                );
                ensure!(row.context.ordinal > 0, "invalid operation ordinal");
                if let Some(prior) = positions.insert(row.context.ordinal, &row.operation.id) {
                    ensure!(prior == &row.operation.id, "conflicting ordinal in page");
                }
                let action = &row.operation.action;
                if action.kind == ph_reactor::PURGE_ACTION {
                    ensure!(
                        self.manifest.supports("document-purge", 1),
                        "PEER_PROTOCOL_UNSUPPORTED"
                    );
                    ensure!(
                        state.role != Role::Serve
                            || self.access.read(&state.owner, &key.document_id),
                        "Forbidden"
                    );
                    high = high.max(row.context.ordinal);
                    if key.branch != "main"
                        || action.input["documentType"] != row.context.document_type
                        || ph_reactor::validate_marker(&key.document_id, &row.operation).is_err()
                        || !action
                            .signer_key()
                            .is_some_and(|s| self.purge_authorities.contains(s))
                    {
                        self.refuse_marker(state, &key.document_id, &row.operation.id);
                        refused += 1;
                        continue;
                    }
                    valid.push(row.clone());
                    continue;
                }
                ensure!(
                    state.filter.matches(&key, &row.context.scope),
                    "operation outside channel filter"
                );
                if state.role == Role::Serve {
                    ensure!(
                        self.access.allow_operation(&state.owner, &key, action),
                        "Forbidden"
                    );
                }
                high = high.max(row.context.ordinal);
                if self.reactor.verify_submission(&key, action, true).is_err() {
                    refused += 1;
                    continue;
                }
                if action.kind == "CREATE_DOCUMENT" {
                    ensure!(
                        action.input["model"] == row.context.document_type,
                        "model mismatch"
                    );
                    ensure!(
                        self.manifest()
                            .held(&action.input["protocolVersions"])
                            .is_none(),
                        "PEER_PROTOCOL_UNSUPPORTED"
                    );
                    ph_wire::check_genesis(&key, action)?;
                }
                valid.push(row.clone());
            }
            // Preserve dependency keys even if every row in a batch was refused.
            admitted.push(Envelope {
                kind: if valid.is_empty() {
                    EnvelopeType::Ack
                } else {
                    EnvelopeType::Operations
                },
                operations: Some(valid),
                ..envelope.clone()
            });
        }
        Ok((high, admitted, refused))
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
        self.accept_page(&mut state, envelopes).await
    }
    pub(crate) async fn accept_page(
        &self,
        state: &mut Channel,
        envelopes: &[Envelope],
    ) -> Result<ProgressReceipt> {
        self.resume_inbox(state).await?;
        if envelopes.is_empty() {
            return Ok(ProgressReceipt::default());
        }
        let (high, admitted, refused) = self.admit_page(state, envelopes)?;
        state.staged = admitted.iter().filter(|e| !e.rows().is_empty()).count();
        state.progress.seen = state.progress.seen.max(high);
        state.progress.signature_refusals = state
            .progress
            .signature_refusals
            .saturating_add(refused as u64);
        let mut batch = Commit::default();
        batch.put(INBOX, state.storage_key(), json!(admitted));
        self.save(state, batch).await?;
        let mut receipt = self.finish_page(state, &admitted).await?;
        receipt.rejected += refused;
        Ok(receipt)
    }
    pub(crate) async fn resume_inbox(&self, state: &mut Channel) -> Result<bool> {
        let pending = self
            .reactor
            .store()
            .get(INBOX, &state.storage_key())
            .await?;
        let Some(data) = pending.value else {
            return Ok(false);
        };
        let page = serde_json::from_value::<Vec<Envelope>>(data);
        let envelopes = page.as_deref().unwrap_or_default();
        let result = match &page {
            Ok(envelopes) => self.resume_page(state, envelopes).await,
            Err(error) => Err(anyhow::anyhow!("unreadable inbox: {error}")),
        };
        if let Err(error) = result {
            if !error.is::<StoreError>() && !error.is::<Refused>() {
                self.refuse_page(state, envelopes, &error).await?;
            }
            return Err(error);
        }
        Ok(true)
    }
    async fn resume_page(&self, state: &mut Channel, envelopes: &[Envelope]) -> Result<()> {
        let (_, _, refused) = self.admit_page(state, envelopes)?;
        ensure!(refused == 0, "corrupt signed inbox");
        // The page is admitted now, so an earlier refusal of it is over.
        forget_refusal(state, envelopes);
        self.finish_page(state, envelopes).await?;
        Ok(())
    }
    /// Report a staged page that is refused before its first operation, for
    /// example because access was tightened. The page stays in the inbox.
    async fn refuse_page(
        &self,
        state: &mut Channel,
        envelopes: &[Envelope],
        error: &anyhow::Error,
    ) -> Result<()> {
        let letter = self.page_letter(state, envelopes, format!("{error:#}"));
        if state.dead_letters.contains(&letter) {
            return Ok(());
        }
        state.dead_letters.retain(|d| {
            d.document_id != letter.document_id
                || d.branch != letter.branch
                || d.error_type == HASH_MISMATCH
        });
        state.dead_letters.push(letter);
        self.save(state, Commit::default()).await
    }
    /// Name the first operation that is refused on its own, or else the first
    /// operation of the page.
    fn page_letter(&self, state: &Channel, envelopes: &[Envelope], error: String) -> DeadLetter {
        let mut scratch = state.clone();
        let mut refused = |envelope: &Envelope, row: &Row| {
            let single = Envelope {
                kind: envelope.kind.clone(),
                channel_meta: envelope.channel_meta.clone(),
                operations: Some(vec![row.clone()]),
                cursor: None,
                key: None,
                depends_on: None,
            };
            !matches!(self.admit_page(&mut scratch, &[single]), Ok((_, _, 0)))
        };
        let mut rows = vec![];
        for envelope in envelopes {
            rows.extend(envelope.rows().iter().map(|row| (envelope, row)));
        }
        let found = rows.iter().find(|(envelope, row)| refused(envelope, row));
        let mut letter = DeadLetter {
            document_id: state.drive.clone(),
            branch: state.filter.branch.clone(),
            scopes: vec![],
            error_type: classify(&error).into(),
            error,
            job_id: UNREADABLE.into(),
            operation_count: rows.len(),
        };
        if let Some((_, row)) = found.or(rows.first()) {
            letter.document_id = row.context.document_id.clone();
            letter.branch = row.context.branch.clone();
            letter.scopes = vec![row.context.scope.clone()];
            letter.job_id = row.operation.id.clone();
        }
        letter
    }
    async fn finish_page(
        &self,
        state: &mut Channel,
        envelopes: &[Envelope],
    ) -> Result<ProgressReceipt> {
        let groups = group_page(envelopes)?;
        let mut receipt = ProgressReceipt::default();
        for rows in groups {
            let first = &rows[0];
            let key = first.context.key();
            let id = key.document_id.clone();
            if let Some(marker) = rows
                .iter()
                .find(|r| r.operation.action.kind == ph_reactor::PURGE_ACTION)
            {
                let already = self.reactor.store().is_purged(&id).await?;
                self.reactor
                    .accept_marker(
                        &id,
                        &marker.operation,
                        &state.storage_key(),
                        &state.drive,
                        &self.purge_authorities,
                    )
                    .await?;
                state.dead_letters.retain(|d| d.document_id != id);
                state.holds.remove(&id);
                state.outbox.retain(|p| p.id != id);
                state.catch_up.remove(&id);
                receipt.applied += usize::from(!already);
                receipt.duplicates += usize::from(already);
                receipt.refused += rows.len() - 1;
                continue;
            }
            if self.reactor.store().is_purged(&id).await? {
                // Stale pre-erasure mail is harmless. The real marker is
                // scheduled independently for this peer on its next poll.
                receipt.refused += rows.len();
                continue;
            }
            if self.manifest.held(&protocols()).is_some() {
                bail!("PEER_PROTOCOL_UNSUPPORTED")
            }
            for chunk in rows.chunks(self.reactor.config().max_actions) {
                match self.reactor.ingest(&state.storage_key(), chunk).await {
                    Ok(job) => {
                        self.reactor.wait_for(&job.consistency_token).await?;
                        // Rows that were stored earlier do not repair a
                        // difference. Only an equal state does.
                        state.dead_letters.retain(|d| {
                            d.document_id != id
                                || d.branch != key.branch
                                || d.error_type == HASH_MISMATCH
                        });
                        if let Some(result) = job.result {
                            receipt.duplicates += result.duplicates;
                            receipt.applied += result.operations.len() - result.duplicates;
                            receipt.rejected += result
                                .outcomes
                                .values()
                                .filter(|o| !matches!(o, ph_reactor::Outcome::Applied))
                                .count();
                            // Without the model nothing was computed here. A
                            // stored hash can be older than the current rules.
                            if !result.read_only {
                                compare_states(state, chunk, &result.operations);
                            }
                        }
                        if chunk
                            .iter()
                            .any(|row| row.operation.action.kind == "CREATE_DOCUMENT")
                        {
                            state.created.insert(id.clone());
                        }
                    }
                    Err(error) => {
                        let message = format!("{error:#}");
                        let classification = classify(&message);
                        let scopes: BTreeSet<_> =
                            chunk.iter().map(|r| r.context.scope.clone()).collect();
                        let dead = DeadLetter {
                            document_id: id.clone(),
                            branch: key.branch.clone(),
                            scopes: scopes.into_iter().collect(),
                            error: message,
                            error_type: classification.into(),
                            job_id: first.operation.id.clone(),
                            operation_count: chunk.len(),
                        };
                        state.dead_letters.retain(|d| {
                            d.document_id != id
                                || d.branch != key.branch
                                || d.error_type == HASH_MISMATCH
                        });
                        state.dead_letters.push(dead);
                        self.save(state, Commit::default()).await?;
                        return Err(error.context(Refused(classification)));
                    }
                }
            }
        }
        state.progress.processed = state.progress.seen;
        state.staged = 0;
        let mut batch = Commit::default();
        batch.delete(INBOX, state.storage_key());
        self.save(state, batch).await?;
        Ok(receipt)
    }
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ProgressReceipt {
    pub applied: usize,
    pub rejected: usize,
    pub duplicates: usize,
    pub refused: usize,
}
