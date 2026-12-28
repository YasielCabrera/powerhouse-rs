//! Replicate bytes only after the signed operation stream is acknowledged.
//! Transfer receipts never count as channel acknowledgements. Missing bytes
//! remain retryable across restarts, even after the operations have settled.
use anyhow::{Result, ensure};
use ph_attachment_core::{Error, Files, Uses, hash, records};
use ph_sdk::{DocumentKey, Fault, Reactor, reactor::unless_closed};
use ph_store::Commit;
use ph_sync::{Channel, Role};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{
    BTreeMap, BTreeSet,
    btree_map::Entry::{Occupied, Vacant},
};
use std::{
    sync::{Mutex, PoisonError},
    time::Duration,
};

const RECEIPTS: &str = "attachments.replication";
/// A file can arrive at the peer after the operation that names it. It counts
/// as a failure when it is still missing after this number of attempts.
const MISSING_ATTEMPTS: u64 = 5;
/// One call reads so much of the log. The next one goes on.
const ROWS: u32 = 4096;
const PAGE: u32 = 256;
/// Documents whose files are looked up together.
const DOCUMENTS: usize = 64;
/// Look at all files again after this time. Another server can have removed one,
/// and the host can have other rules for access.
const LOOK_AGAIN_MS: u64 = 60_000;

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

/// The last call that found nothing to do. Until something changes, the next
/// ones do not look at each file.
#[derive(Default)]
pub struct Rest(Mutex<Option<Rested>>);
struct Rested {
    basis: Value,
    until: u64,
    report: TransferReport,
}
impl Rest {
    fn last(&self, basis: &Value, now: u64) -> Option<TransferReport> {
        let last = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let last = last.as_ref()?;
        (last.basis == *basis && now < last.until).then(|| last.report.clone())
    }
    fn keep(&self, basis: Value, now: u64, report: &TransferReport) {
        let until = now.saturating_add(LOOK_AGAIN_MS);
        let rested = (report.downloaded + report.uploaded == 0).then(|| Rested {
            basis,
            until: report.next_at.map_or(until, |next| next.min(until)),
            report: report.clone(),
        });
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = rested;
    }
}

#[ph_rt::async_trait]
pub trait Transport: Sync {
    fn origin(&self) -> &str;
    fn authenticated(&self) -> bool;
    async fn cached(&self, digest: &str) -> Result<bool>;
    /// Which of these files are here.
    async fn cached_of(&self, digests: &BTreeSet<&str>) -> Result<BTreeSet<String>> {
        let mut cached = BTreeSet::new();
        for digest in digests {
            if self.cached(digest).await? {
                cached.insert((*digest).to_owned());
            }
        }
        Ok(cached)
    }
    /// The memory of the last call, and a number that changes together with the
    /// files that are here. Without it, each call looks at every file.
    fn rest(&self) -> Option<(&Rest, u64)> {
        None
    }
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
    scopes.retain(|scope| allowed.contains(scope) && carries(channel, scope));
    ensure!(!scopes.is_empty(), Error::Missing);
    let live = reactor.stored_type(&key).await?;
    ensure!(live.is_some(), Error::Missing);
    let files = Files::new(reactor.clone());
    let is_named = files.is_named(id, digest, Some(&scopes), upload);
    ensure!(is_named.await?, Error::Missing);
    Ok(())
}
fn carries(channel: &Channel, scope: &String) -> bool {
    channel.filter.scope.is_empty() || channel.filter.scope.contains(scope)
}
/// Bring the index of the files up to date. False if the log has more.
async fn follow(files: &Files) -> Result<bool> {
    for _ in 0..ROWS / files.page(PAGE) {
        match files.advance(PAGE).await {
            Ok(true) => {}
            Ok(false) => return Ok(true),
            Err(error) if Fault::DRIVE_MOVING.caused(&error) => return Ok(false),
            Err(error) => return Err(error),
        }
    }
    Ok(false)
}

/// When the next attempt of this receipt may begin, if that is later.
fn waits(receipt: &Value, now: u64) -> Option<u64> {
    receipt["next"].as_u64().filter(|next| *next > now)
}

/// A file that a document of the channel names.
struct Reference {
    document: String,
    digest: String,
    uses: Uses,
    /// The scopes of the channel.
    scopes: BTreeSet<String>,
    cached: bool,
    /// The key of its receipt.
    slot: String,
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
    let has_files = registry.iter().any(|model| {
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
    });
    if !has_files {
        return Ok(report);
    }
    // A local port gets a new channel id in each session.
    let peer = match channel.local_peer() {
        Some(peer) => (peer, ""),
        None => (transport.origin(), channel.id.as_str()),
    };
    let sends = mode == TransferMode::Auto && transport.authenticated();
    let files = Files::new(reactor.clone());
    let mut rest = None;
    if !follow(&files).await? {
        report.wait_until(store.now_ms().await?);
    } else if let Some((memory, changes)) = transport.rest()
        && let Some(candidates) = channel.candidates_version()
    {
        let user = reactor.identity().user();
        let user = json!([user.address, user.network_id, user.chain_id]);
        let place = (files.position().await?, changes);
        let basis = json!([peer, candidates, channel.filter, mode, sends, user, place]);
        let now = store.now_ms().await?;
        if let Some(last) = memory.last(&basis, now) {
            return Ok(last);
        }
        rest = Some((memory, basis, now));
    }
    let mut requests = 0;
    let mut completed = BTreeSet::new();
    let candidates: Vec<_> = channel.candidates().collect();
    for candidates in candidates.chunks(DOCUMENTS) {
        let allowed: BTreeMap<_, _> = candidates
            .iter()
            .map(|(id, scopes)| (*id, scopes))
            .collect();
        let ids: Vec<_> = allowed.keys().copied().collect();
        let mut references = vec![];
        for (document, digest, uses) in files.of_documents(&ids).await? {
            let scopes = allowed[&*document].iter();
            let scopes = scopes.filter(|scope| carries(channel, scope));
            let scopes = scopes.cloned().collect();
            if uses.is_in(&registry, Some(&scopes)) {
                references.push((document, digest, uses, scopes));
            }
        }
        let digests = references.iter().map(|(_, digest, ..)| &**digest);
        let cached = transport.cached_of(&digests.collect()).await?;
        let references = references
            .into_iter()
            .map(|(document, digest, uses, scopes)| {
                let cached = cached.contains(&digest);
                let name = (peer.0, peer.1, &channel.owner, &document, &digest, cached);
                let slot = hash(&serde_json::to_vec(&name)?);
                anyhow::Ok(Reference {
                    document,
                    digest,
                    uses,
                    scopes,
                    cached,
                    slot,
                })
            });
        let references = references.collect::<Result<Vec<_>>>()?;
        let slots = references.iter().map(|file| file.slot.clone());
        let receipts = records(store, RECEIPTS, slots).await?;
        // What this application can read in each document, once for all files.
        let mut access = BTreeMap::new();
        for file in &references {
            let digest = &file.digest;
            if completed.contains(digest) {
                continue;
            }
            let is_own = |scopes| sends && file.uses.is_own(reactor, &registry, Some(scopes));
            if file.cached && !is_own(&file.scopes) {
                report.cached += 1;
                continue;
            }
            let now = store.now_ms().await?;
            let receipt = receipts.get(&file.slot).map(|(_, receipt)| receipt);
            if receipt.is_some_and(|last| last["sent"] == true && waits(last, now).is_some()) {
                report.cached += 1;
                completed.insert(digest.clone());
                continue;
            }
            let id = file.document.as_str();
            let key = DocumentKey::main(id);
            let readable = match access.entry(id) {
                Occupied(known) => known.into_mut(),
                Vacant(place) => place.insert(match reactor.stored_type(&key).await? {
                    // A closed group only holds back the documents that name it.
                    Some(_) => unless_closed(view.access(&key).await)?.unwrap_or_default(),
                    None => BTreeSet::new(),
                }),
            };
            let scopes = file.scopes.intersection(readable).cloned().collect();
            if !file.uses.is_in(&registry, Some(&scopes)) {
                continue;
            }
            if file.cached && !is_own(&scopes) {
                report.cached += 1;
                continue;
            }
            let (slot, cached) = (&file.slot, file.cached);
            let record = store.get(RECEIPTS, slot).await?;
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
            if let Some(next) = waits(&last, now) {
                report.pending += 1;
                report.wait_until(next);
                report.failures.extend(known);
                continue;
            }
            if requests >= budget {
                report.pending += 1;
                report.wait_until(now);
                report.failures.extend(known);
                continue;
            }
            requests += 1;
            let result = transport.exchange(id, digest, cached).await;
            let mut attempts = 0;
            let mut sent = false;
            let mut failure = None;
            let next = match result {
                Ok(Outcome::Downloaded) => {
                    report.downloaded += 1;
                    completed.insert(digest.clone());
                    if record.revision > 0 {
                        let mut batch = Commit::default();
                        batch
                            .guard(RECEIPTS, slot, record.revision)
                            .delete(RECEIPTS, slot);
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
                    hash: digest.clone(),
                    upload: cached,
                    reason,
                    attempts,
                    failed_at: now,
                    next_attempt_at: next,
                });
            }
            batch
                .guard(RECEIPTS, slot, record.revision)
                .put(RECEIPTS, slot, receipt);
            if let Err(e) = store.commit(batch).await
                && !e.is_conflict()
            {
                return Err(e.into());
            }
        }
    }
    if let Some((memory, basis, now)) = rest {
        memory.keep(basis, now, &report);
    }
    Ok(report)
}
