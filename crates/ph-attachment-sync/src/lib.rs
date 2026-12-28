//! Replicate bytes only after the signed operation stream is acknowledged.
//! Transfer receipts never count as channel acknowledgements. Missing bytes
//! remain retryable across restarts, even after the operations have settled.
use anyhow::{Result, ensure};
use ph_attachment_core::{Error, applied_references, hash};
use ph_sdk::{
    DocumentKey, Reactor,
    reactor::{ModelUnavailable, unless_closed},
};
use ph_store::Commit;
use ph_sync::{Channel, Role};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeSet;
use std::time::Duration;

const RECEIPTS: &str = "attachments.replication";
/// A file can arrive at the peer after the operation that names it. It counts
/// as a failure when it is still missing after this number of attempts.
const MISSING_ATTEMPTS: u64 = 5;

/// A transfer whose last attempt failed. It has neither content nor credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailedTransfer {
    pub id: String,
    pub document_id: String,
    pub hash: String,
    pub upload: bool,
    /// The causes of the error, without values of the request.
    pub reason: String,
    pub attempts: u64,
    /// Times in milliseconds since 1970, by the clock of the store.
    pub failed_at: u64,
    pub next_attempt_at: u64,
}
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TransferMode {
    Off,
    Download,
    /// Download readable references. Upload only locally signed references
    /// when a credential is configured for this peer.
    #[default]
    Auto,
}
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TransferReport {
    pub downloaded: usize,
    pub uploaded: usize,
    pub pending: usize,
    pub failed: usize,
    pub cached: usize,
    /// The transfers that wait for another attempt after a failure.
    #[serde(skip)]
    pub failures: Vec<FailedTransfer>,
    /// When the next transfer can begin, in milliseconds since 1970. This time
    /// is over if the call ended at its limit.
    #[serde(skip)]
    pub next_at: Option<u64>,
}
impl TransferReport {
    fn wait_until(&mut self, at: u64) {
        self.next_at = Some(self.next_at.map_or(at, |next| next.min(at)));
    }
}

/// One side-effect of an already authorized document operation. Missing
/// content and provider outages leave the operation's acknowledgement intact.
pub enum Outcome {
    Uploaded,
    Downloaded,
    Pending(Duration),
}

#[ph_rt::async_trait]
pub trait Transport {
    fn origin(&self) -> &str;
    fn authenticated(&self) -> bool;
    async fn cached(&self, digest: &str) -> Result<bool>;
    async fn exchange(&self, document_id: &str, digest: &str, upload: bool) -> Result<Outcome>;
}

/// Repeat the authorization check at the byte boundary. Databases and
/// credentials can change while the caller waits for a network response.
pub async fn grant(
    reactor: &Reactor,
    channel: &Channel,
    id: &str,
    digest: &str,
    upload: bool,
) -> Result<()> {
    ensure!(
        channel.role == Role::Request
            && channel.owner == reactor.subject()
            && channel.filter.branch == "main",
        Error::Missing
    );
    let allowed = channel
        .candidates()
        .find(|v| v.0 == id)
        .ok_or(Error::Missing)?
        .1;
    let key = DocumentKey::main(id);
    let mut scopes = reactor.local().access(&key).await?;
    scopes.retain(|scope| {
        allowed.contains(scope)
            && (channel.filter.scope.is_empty() || channel.filter.scope.contains(scope))
    });
    ensure!(!scopes.is_empty(), Error::Missing);
    let refs = applied_references(reactor, &key, Some(&scopes)).await?;
    ensure!(
        refs.get(digest).is_some_and(|local| !upload || *local),
        Error::Missing
    );
    Ok(())
}

/// Apply the same scope filtering, signer checks, concurrency budget,
/// durable upload receipts and retry policy to native and browser stores.
pub async fn reconcile(
    reactor: &Reactor,
    channel: &Channel,
    transport: &impl Transport,
    mode: TransferMode,
    budget: usize,
) -> Result<TransferReport> {
    let budget = budget.clamp(1, 1024);
    let mut report = TransferReport::default();
    let store = reactor.store().as_ref();
    if mode == TransferMode::Off {
        return Ok(report);
    }
    ensure!(
        channel.role == Role::Request && channel.owner == reactor.subject(),
        "unexpected attachment channel owner"
    );
    // The v1 retrieval contract names documents on main.
    if channel.filter.branch != "main" {
        return Ok(report);
    }
    let view = reactor.local();
    let registry = view.reactor().registry();
    let types: BTreeSet<_> = registry
        .iter()
        .filter(|model| {
            let spec = model.specification();
            spec["types"]
                .as_array()
                .into_iter()
                .flatten()
                .chain(
                    spec["modules"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .flat_map(|m| m["operations"].as_array().into_iter().flatten())
                        .map(|op| &op["input"]),
                )
                .any(|ty| {
                    ty["fields"].as_array().into_iter().flatten().any(|field| {
                        let mut kind = &field["type"];
                        while kind["kind"] == "list" {
                            kind = &kind["item"]
                        }
                        kind["name"] == "AttachmentRef"
                    })
                })
        })
        .map(|model| model.id())
        .collect();
    if types.is_empty() {
        return Ok(report);
    }
    // A local port gets a new channel id in each session.
    let peer = match channel.local_peer() {
        Some(peer) => (peer, ""),
        None => (transport.origin(), channel.id.as_str()),
    };
    let mut requests = 0;
    let mut completed = BTreeSet::new();
    for (id, allowed) in channel.candidates() {
        let key = DocumentKey::main(id);
        let Some(doc) = unless_closed(view.get(&key).await)?.flatten() else {
            continue;
        };
        if !types.contains(doc.header.document_type.as_str()) {
            continue;
        }
        let mut scopes = view.access(&key).await?;
        scopes.retain(|s| {
            allowed.contains(s)
                && (channel.filter.scope.is_empty() || channel.filter.scope.contains(s))
        });
        if scopes.is_empty() {
            continue;
        }
        // Without its model, the references of a document are unknown. Other
        // documents keep their transfers.
        let refs = match applied_references(reactor, &key, Some(&scopes)).await {
            Err(error) if error.is::<ModelUnavailable>() => continue,
            refs => refs?,
        };
        for (digest, local) in refs {
            if completed.contains(&digest) {
                continue;
            }
            let upload = local && mode == TransferMode::Auto && transport.authenticated();
            let cached = transport.cached(&digest).await?;
            if cached && !upload {
                report.cached += 1;
                continue;
            }
            let now = store.now_ms().await?;
            let slot = hash(&serde_json::to_vec(&(
                peer.0,
                peer.1,
                &channel.owner,
                id,
                &digest,
                cached,
            ))?);
            let record = store.get(RECEIPTS, &slot).await?;
            let last = record.value.unwrap_or_default();
            // The last failure stays in the report until an attempt succeeds.
            let known = last["reason"].as_str().map(|reason| FailedTransfer {
                id: slot.clone(),
                document_id: id.into(),
                hash: digest.clone(),
                upload: cached,
                reason: reason.into(),
                attempts: last["attempts"].as_u64().unwrap_or(0),
                failed_at: last["failedAt"].as_u64().unwrap_or(0),
                next_attempt_at: last["next"].as_u64().unwrap_or(0),
            });
            if let Some(next) = last["next"].as_u64().filter(|next| *next > now) {
                if last["sent"] == true {
                    report.cached += 1;
                    completed.insert(digest);
                } else {
                    report.pending += 1;
                    report.wait_until(next);
                    report.failures.extend(known);
                }
                continue;
            }
            if requests >= budget {
                report.pending += 1;
                report.wait_until(now);
                report.failures.extend(known);
                continue;
            }
            requests += 1;
            let result = transport.exchange(id, &digest, cached).await;
            let mut attempts = 0;
            let mut sent = false;
            let mut failure = None;
            let next = match result {
                Ok(Outcome::Downloaded) => {
                    report.downloaded += 1;
                    completed.insert(digest);
                    if record.revision > 0 {
                        let mut batch = Commit::default();
                        batch
                            .guard(RECEIPTS, &slot, record.revision)
                            .delete(RECEIPTS, &slot);
                        if let Err(e) = store.commit(batch).await
                            && !e.is_conflict()
                        {
                            return Err(e.into());
                        }
                    }
                    continue;
                }
                Ok(Outcome::Pending(retry_after)) => {
                    report.pending += 1;
                    retry_after
                }
                Ok(Outcome::Uploaded) => {
                    sent = true;
                    report.uploaded += 1;
                    completed.insert(digest.clone());
                    Duration::from_secs(24 * 60 * 60)
                }
                Err(e) => {
                    attempts = last["attempts"].as_u64().unwrap_or(0).saturating_add(1);
                    let missing = matches!(
                        e.downcast_ref::<Error>(),
                        Some(Error::Missing | Error::AlreadyExists(_))
                    );
                    if missing {
                        report.pending += 1;
                    } else {
                        report.failed += 1;
                    }
                    if !missing || attempts >= MISSING_ATTEMPTS {
                        failure = Some(ph_wire::reason(&e));
                    }
                    Duration::from_secs(1 << attempts.min(8))
                }
            };
            let mut batch = Commit::default();
            let next = now.saturating_add(next.as_millis() as u64);
            if !sent {
                report.wait_until(next);
            }
            let mut receipt = json!({"sent":sent,"attempts":attempts,"next":next});
            if let Some(reason) = failure {
                receipt["reason"] = json!(reason);
                receipt["failedAt"] = json!(now);
                report.failures.push(FailedTransfer {
                    id: slot.clone(),
                    document_id: id.into(),
                    hash: digest,
                    upload: cached,
                    reason,
                    attempts,
                    failed_at: now,
                    next_attempt_at: next,
                });
            }
            batch
                .guard(RECEIPTS, &slot, record.revision)
                .put(RECEIPTS, &slot, receipt);
            if let Err(e) = store.commit(batch).await
                && !e.is_conflict()
            {
                return Err(e.into());
            }
        }
    }
    Ok(report)
}
