//! Permanent erasure is a privileged operation. A signed main/document
//! marker replaces the log on every branch, including on a cold replica.
use crate::{
    ACCOUNTS, ADMISSIONS, Action, Boxed, DocumentKey, Event, HEAD, HELD, INPUT, JOB, Job,
    JobStatus, MAX_TRIES, Operation, PROJECT, PURGED, QUEUE, Reactor, SLUG, VIEW,
    absent::Doomed,
    admission::Input,
    check_signature, conflict,
    copies::PLACES,
    damage::parse,
    execution::{DISPATCH, Dispatch},
    index::Index,
    links::is_child,
    news::{Audience, Told},
    over_limit,
    structure::Looked,
    unnamed::UNNAMED,
};
use anyhow::{Context, Result, ensure};
use ph_store::{Commit, Entry, Share, StoreError};
use ph_wire::Fault;
use ph_wire::{DOCUMENT, validate_name};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, MutexGuard, PoisonError},
};
use uuid::{NoContext, Timestamp, Uuid};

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
            request_id: Uuid::now_v7().to_string(),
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
    /// Not everybody could read the document. Its permissions are gone, so
    /// only a peer that had it hears about the erasure.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hidden: bool,
    /// When this store erased it, in milliseconds since 1970. An earlier version
    /// did not note it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub erased_at: Option<i64>,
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

/// What a channel needs to know about an erased document. The marker itself is
/// in the [`PurgeRecord`].
#[derive(Debug, Clone)]
pub struct Erased {
    /// Its position in the log. Each erasure has its own.
    pub ordinal: u64,
    pub id: Box<str>,
    pub source_peer: Option<Arc<str>>,
    /// Many documents have the same ones.
    pub collections: Arc<BTreeSet<String>>,
    pub hidden: bool,
    /// In milliseconds since 1970.
    pub at: i64,
}
impl From<PurgeRecord> for Erased {
    fn from(record: PurgeRecord) -> Self {
        let signed = || ph_wire::parse_millis(&record.marker.action.timestamp_utc_ms);
        Self {
            ordinal: record.ordinal,
            at: record.erased_at.or_else(|| signed().ok()).unwrap_or(0),
            id: record.document_id().into(),
            source_peer: record.source_peer.map(Into::into),
            collections: Arc::new(record.collections),
            hidden: record.hidden,
        }
    }
}
/// Every erased document of the store, in one list for all readers.
#[derive(Debug, Default)]
pub struct Erasures {
    epoch: u64,
    /// The list has every erasure up to this position of the log.
    through: u64,
    /// In the order of the log.
    documents: Vec<Erased>,
    /// The places in `documents` in the order of the ids.
    by_id: Vec<u32>,
}
impl Erasures {
    fn new(looked: Looked, mut documents: Vec<Erased>) -> Self {
        documents.shrink_to_fit();
        documents.sort_by_key(|erased| erased.ordinal);
        let mut by_id: Vec<_> = (0..documents.len() as u32).collect();
        by_id.sort_unstable_by_key(|at| &documents[*at as usize].id);
        Self {
            epoch: looked.epoch,
            through: looked.through,
            documents,
            by_id,
        }
    }
    fn has(&self, looked: Looked) -> bool {
        self.epoch == looked.epoch && self.through >= looked.erased
    }
    /// The erasures after the first position, up to and with the second one.
    pub fn between(&self, after: u64, through: u64) -> &[Erased] {
        let place = |at: u64| self.documents.partition_point(|one| one.ordinal <= at);
        let (first, end) = (place(after), place(through));
        &self.documents[first..end.max(first)]
    }
    pub fn get(&self, id: &str) -> Option<&Erased> {
        let one = |at: u32| &self.documents[at as usize];
        let place = self.by_id.binary_search_by(|at| (*one(*at).id).cmp(id));
        place.ok().map(|place| one(self.by_id[place]))
    }
}
/// A host with little memory reads a longer list again each time. The list
/// needs about 100 bytes for each document.
const KEPT: usize = 20_000;

#[derive(Default)]
pub(crate) struct Listed {
    /// One task reads the store for all callers.
    reading: ph_rt::Joint<Arc<Erasures>, StoreError>,
    list: std::sync::Mutex<Option<Arc<Erasures>>>,
}
impl Listed {
    fn list(&self) -> MutexGuard<'_, Option<Arc<Erasures>>> {
        self.list.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn get(&self, looked: Looked) -> Option<Arc<Erasures>> {
        self.list().clone().filter(|list| list.has(looked))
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

/// The first one of all equal ones.
fn shared<T: ?Sized + Ord>(known: &mut BTreeSet<Arc<T>>, one: Arc<T>) -> Arc<T> {
    if let Some(known) = known.get(&one) {
        return known.clone();
    }
    known.insert(one.clone());
    one
}

impl Reactor {
    /// Tell `watcher` about each erasure. Only the first one counts.
    pub fn watch_erasures(&self, watcher: Arc<dyn Erasure>) {
        let _ = self.0.erasure.set(watcher);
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
    /// The erased documents at the time of this look or later. The store is read
    /// again only after another erasure, which any server can have made.
    pub async fn erasures(&self, looked: Looked) -> Result<Arc<Erasures>> {
        if let Some(list) = self.0.erasures.get(looked) {
            return Ok(list);
        }
        let read = || {
            let reactor = self.clone();
            Share::needed().hold(async move { reactor.read_erasures(looked).await })
        };
        let covers = |list: &Arc<Erasures>| list.has(looked);
        Ok(self.0.erasures.reading.ask(covers, read).await??)
    }
    async fn read_erasures(&self, looked: Looked) -> Result<Arc<Erasures>, StoreError> {
        let known = &self.0.erasures;
        // The task before can have read it since this caller looked.
        if let Some(list) = known.get(looked) {
            return Ok(list);
        }
        let mut documents = vec![];
        let mut peers = BTreeSet::<Arc<str>>::new();
        let mut collections = BTreeSet::<Arc<BTreeSet<String>>>::new();
        let mut after = Some(String::new());
        while let Some(from) = after {
            let page = self.scan_sound(PURGED, "", Some(&from), 512).await?;
            after = page.next;
            for entry in page.entries {
                let Entry {
                    key,
                    revision,
                    value,
                } = entry;
                // Everybody still refuses the document. Only a peer that did
                // not hear of its erasure does not hear of it now.
                let record: PurgeRecord = match parse(PURGED, &key, revision, value) {
                    Err(StoreError::Damaged(damage)) => {
                        self.leave_out(&damage);
                        continue;
                    }
                    record => record?,
                };
                let mut erased = Erased::from(record);
                erased.source_peer = erased.source_peer.map(|peer| shared(&mut peers, peer));
                erased.collections = shared(&mut collections, erased.collections);
                documents.push(erased);
            }
        }
        let list = Arc::new(Erasures::new(looked, documents));
        let keep = self.access_cache().is_none() || list.documents.len() <= KEPT;
        *known.list() = keep.then(|| list.clone());
        Ok(list)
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
            hidden: false,
            erased_at: None,
        };
        self.erase(id, &PurgeOptions::default(), Some(record)).await
    }
    /// Take a marker from a server that shares `drive` with this client. As in
    /// TypeScript, the server decides who may erase, so any key can have signed
    /// it, unless this host refuses keys without an account. `known` means that
    /// the channel carries the document. Otherwise the document must be or have
    /// been below the drive, or this store does not have it. Then call the same
    /// methods as after [`Reactor::accept_marker`].
    pub async fn follow_marker(
        &self,
        id: &str,
        operation: &Operation,
        channel: &str,
        drive: &str,
        known: bool,
    ) -> Result<PurgeRecord> {
        validate_marker(id, operation)?;
        let action = &operation.action;
        self.check_marker_signer(id, action).await?;
        if !known {
            let branches = self.branches().await?;
            ensure!(
                self.collections(id, &branches).await?.contains(drive)
                    || !self.has_document(id, &branches).await?,
                "UntrustedPurgeAuthorityError: the server does not share this document"
            );
        }
        let signer = action.signer_key().context(Fault::INVALID_SIGNATURE)?;
        let signer = BTreeSet::from([signer.to_owned()]);
        self.accept_marker(id, operation, channel, drive, &signer)
            .await
    }
    /// The documents that this drive has or once had, also the ones that left it.
    pub async fn ever_below(&self, drive: &str) -> Result<BTreeSet<String>> {
        let mut found = BTreeSet::new();
        let branches = self.branches().await?;
        for (_, head) in self.heads(&[&drive.to_owned()], &branches).await? {
            let links = self.outgoing(&head.document.key(), head.links).await?;
            let children = links.into_iter().filter(|(_, link)| is_child(&link.kind));
            found.extend(children.map(|(_, link)| link.target));
        }
        Ok(found)
    }
    /// Take a marker from a store that the operator moves here. The operator
    /// trusts that store, so no authority is pinned. `drives` are the ones that
    /// listed the document, and their peers receive the marker. `hidden` is the
    /// one of the record there.
    pub async fn import_marker(
        &self,
        id: &str,
        operation: &Operation,
        drives: BTreeSet<String>,
        hidden: bool,
    ) -> Result<PurgeRecord> {
        validate_marker(id, operation)?;
        let record = PurgeRecord {
            ordinal: 0,
            marker: operation.clone(),
            source_peer: None,
            collections: drives,
            operations: None,
            hidden,
            erased_at: None,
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
        let result = self.try_to_erase(id, options, peer).await;
        // Only one that was stopped goes on with it.
        self.searches().remove(id);
        result
    }
    fn try_to_erase<'a>(
        &'a self,
        id: &'a str,
        options: &'a PurgeOptions,
        peer: Option<PurgeRecord>,
    ) -> Boxed<'a, PurgeRecord> {
        Box::pin(self.erase_all(id, options, peer))
    }
    async fn erase_all(
        &self,
        id: &str,
        options: &PurgeOptions,
        peer: Option<PurgeRecord>,
    ) -> Result<PurgeRecord> {
        for _ in 0..MAX_TRIES {
            if let Some(stored) = self.marker(id).await? {
                // The caller of the erasure can have gone right after its commit.
                self.tell_erased(id).await;
                return Ok(stored);
            }
            match self.erase_once(id, options, peer.clone()).await {
                Err(e) if conflict(&e) => {}
                Err(e) => return Err(e),
                Ok((record, applied_deletion, audience)) => {
                    self.0.states.forget(id);
                    self.erased_held(id).await?;
                    // What somebody added during the erasure.
                    let mut batch = Commit::default();
                    self.forget_files(id, &mut batch).await?;
                    if !batch.changes.is_empty() {
                        self.store().commit(batch).await?;
                    }
                    if let Some(watcher) = self.0.erasure.get() {
                        watcher.erased();
                    }
                    self.emit(Event::Purged {
                        id: id.to_owned(),
                        document_type: record.document_type().to_owned(),
                        applied_deletion,
                        audience,
                    });
                    self.tell_erased(id).await;
                    self.refresh_later().await;
                    return Ok(record);
                }
            }
        }
        Err(over_limit())
    }
    /// The store has nothing more about the document. An error leaves its
    /// permissions in the memory of this process until its next start, or until
    /// somebody asks for the same erasure again.
    async fn tell_erased(&self, id: &str) {
        let guardians = self.guardians().clone();
        for guardian in guardians {
            if let Err(error) = guardian.erased(id).await {
                tracing::warn!(
                    document = id,
                    "the permissions of an erased document stay in memory: {error:#}"
                );
            }
        }
    }
    async fn erase_once(
        &self,
        id: &str,
        options: &PurgeOptions,
        from_peer: Option<PurgeRecord>,
    ) -> Result<(PurgeRecord, bool, Option<Audience>)> {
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
        self.settle_held().await?;
        let branches = self.branches().await?;
        let doomed = self.doomed(id, &branches).await?;
        let Search {
            mut found,
            mut open,
            ..
        } = loop {
            if let Some(search) = self.search_page(id, admission.revision).await? {
                break search;
            }
        };
        found.extend(doomed.jobs.iter().cloned());
        self.ended(id, &mut found, &mut open).await?;
        self.check_waiting(id, &found, &doomed).await?;
        // What ended during the check was not among them.
        if self.ended(id, &mut found, &mut open).await? {
            self.check_waiting(id, &found, &doomed).await?;
        }
        let (mut receipts, last) = self.receipts(&found, &doomed).await?;
        let local = from_peer.is_none();
        let mut kind = None;
        let mut count = 0u64;
        // Nobody can delete a closed group, because it takes no operation.
        let closed = local && self.is_closed_group(id).await?;
        let mut index = Index::new(self);
        let mut kept = vec![];
        doomed.leave_queues(&mut batch);
        for (revision, head) in self.heads(&[&id.to_owned()], &branches).await? {
            let doc = &head.document;
            let slot = doc.key().storage_key();
            ensure!(
                !local || doc.deleted() || closed,
                Fault::DOCUMENT_NOT_DELETED.because("delete all branches before purge")
            );
            applied_deletion |= doc.ready() && !doc.deleted();
            kind = Some(doc.header.document_type.clone());
            head.index_references(&mut batch, true);
            self.purge_keyframes(&doc.key(), &mut batch).await?;
            for (name, _) in self.outgoing(&doc.key(), head.links).await? {
                self.purge_incoming(&name, &mut batch);
            }
            self.purge_links(doc, &mut batch).await?;
            self.0.contents.forget(&slot);
            index.purge(doc, &mut batch).await?;
            kept.push(doc.header.branch.clone());
            count += doc.revisions.values().map(|n| u64::from(*n)).sum::<u64>();
            // A queue that the doomed writes leave has its guard.
            if doomed
                .queues
                .get(&slot)
                .is_none_or(|(_, q)| !q.jobs.is_empty())
            {
                let q = self.store().get(QUEUE, &slot).await?;
                ensure!(
                    q.value.is_none(),
                    Fault::PURGE_BUSY.because("pending writes")
                );
                batch.guard(QUEUE, &slot, q.revision);
            }
            batch
                .guard(HEAD, &slot, revision)
                .delete(HEAD, &slot)
                .delete(ACCOUNTS, &slot)
                .delete(UNNAMED, &slot)
                .delete(VIEW, &slot);
            let slug = DocumentKey::new(&doc.header.slug, &doc.header.branch).storage_key();
            let (rev, bound) = self.record::<String>(SLUG, &slug).await?;
            if bound.as_deref() == Some(id) {
                batch.guard(SLUG, &slug, rev).delete(SLUG, &slug);
            }
            if doc.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE {
                self.purge_members(id, &mut batch).await?;
                if self.copies_groups() {
                    batch.delete(PLACES, id);
                }
            }
        }
        index.finish(&mut batch).await?;
        if local {
            let others = match closed {
                true => Default::default(),
                false => self.referencers(id, true).await?,
            };
            if let Some(other) = others.first() {
                return Err(Fault::GROUP_IN_USE.because(other).into());
            }
            ensure!(
                count <= options.max_operations || options.allow_large,
                "PurgeTooLargeError: {count} operations"
            );
            let mut inventory = self.inventory();
            inventory.read([&id.to_owned()]).await?;
            let children = inventory.get(id).map(|found| &found.children);
            if let Some(child) = children.and_then(BTreeSet::first) {
                let first = format!("erase exclusive child {child} first");
                return Err(Fault::DOCUMENT_NOT_DELETED.because(first).into());
            }
        }
        let collections = self.collections(id, &branches).await?;
        let mut after = Some(String::new());
        while let Some(page) = self.next_entries(DISPATCH, &mut after).await? {
            for entry in page {
                let dispatch: Dispatch = serde_json::from_value(entry.value)?;
                if dispatch.key.document_id == id {
                    batch.delete(DISPATCH, &entry.key);
                }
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
                hidden: false,
                erased_at: None,
            }
        };
        record.operations = Some(count);
        record.erased_at = Some(ph_wire::parse_millis(&ph_wire::timestamp())?);
        let guardians = self.guardians().clone();
        for guardian in guardians {
            guardian.erase(id, &mut batch).await?;
        }
        if self.shares() {
            // Another process can have protected the document a moment ago. A
            // later change conflicts with this commit.
            self.renew().await?;
        }
        let audience = self.audience(id);
        record.hidden |= audience.is_some();
        // A group has no files, and a closed one has no readable history.
        if let Some(watcher) = self.0.erasure.get().filter(|_| !closed) {
            watcher.erase(id, &kept, &mut batch).await?;
        }
        // Nothing refuses the erasure any more. The receipts of a document can
        // be too many for one commit, and nobody needs them without it.
        while receipts.len() > RECEIPTS_AT_ONCE {
            let some = receipts.split_off(receipts.len() - RECEIPTS_AT_ONCE);
            let mut batch = Commit::default();
            self.forget_receipts(some, &mut batch).await?;
            self.store().commit(batch).await?;
        }
        receipts.extend(last);
        self.forget_receipts(receipts, &mut batch).await?;
        self.forget_files(id, &mut batch).await?;
        let head = self.store().head().await?;
        record.ordinal = head.checked_add(1).context("ordinal overflow")?;
        batch
            .marker_after(head)
            .purge(id)
            .put(PURGED, id, json!(record))
            .delete(ADMISSIONS, id);
        let kind = record.document_type().to_owned();
        let told = Told::Purged(id.to_owned(), kind, applied_deletion, record.hidden);
        self.commit_heads(batch, &[told]).await?;
        // The next writes to the other documents can run.
        for (name, (_, queue)) in &doomed.queues {
            if !queue.jobs.is_empty() {
                self.start(DocumentKey::from_storage_key(name)?);
            }
        }
        Ok((record, applied_deletion, audience))
    }

    fn searches(&self) -> MutexGuard<'_, BTreeMap<String, Search>> {
        let searches = self.0.searches.lock();
        searches.unwrap_or_else(PoisonError::into_inner)
    }
    /// Look at the next receipts for those of a document. An erasure does this
    /// too, so this is for a host whose passes are short. False if none are left.
    pub async fn search_receipts(&self, id: &str) -> Result<bool> {
        if self.store().is_purged(id).await? {
            self.searches().remove(id);
            return Ok(false);
        }
        let admission = self.store().get(ADMISSIONS, id).await?.revision;
        Ok(self.search_page(id, admission).await?.is_none())
    }
    /// The complete search, or nothing if a page is left. Two erasures of one
    /// document can share a search, and each page counts once.
    async fn search_page(&self, id: &str, admission: u64) -> Result<Option<Search>> {
        let from = {
            let mut searches = self.searches();
            let search = searches
                .entry(id.to_owned())
                .or_insert_with(|| Search::new(admission));
            search.follow(admission);
            match &search.after {
                Some(from) => from.clone(),
                None => return Ok(Some(search.clone())),
            }
        };
        let page = self.store().scan(JOB, "", Some(&from), RECEIPTS);
        let page = page.await?;
        let last = page.last().map(|row| row.key.clone());
        let next = last.clone().filter(|_| page.len() == RECEIPTS as usize);
        let mut searches = self.searches();
        if let Some(search) = searches.get_mut(id)
            && search.after.as_ref() == Some(&from)
        {
            for row in page {
                if concerns(&row.value, id) {
                    search.found.insert(row.key);
                } else if !finished(&row.value) {
                    search.open.insert(row.key);
                }
            }
            search.last = last.unwrap_or(from);
            search.after = next;
        }
        Ok(None)
    }
    /// A job names the other documents that it wrote to only at its end. Look
    /// again at those that were not finished. True if one was for the document.
    async fn ended(
        &self,
        id: &str,
        found: &mut BTreeSet<String>,
        open: &mut BTreeSet<String>,
    ) -> Result<bool> {
        let before = found.len();
        let ids: Vec<_> = open.iter().cloned().collect();
        for ids in ids.chunks(RECEIPTS as usize) {
            let ids: Vec<_> = ids.iter().map(String::as_str).collect();
            for row in self.store().lookup(JOB, &ids).await? {
                if finished(&row.value) {
                    open.remove(&row.key);
                    if concerns(&row.value, id) {
                        found.insert(row.key);
                    }
                }
            }
        }
        Ok(found.len() > before)
    }
    /// Refuse an erasure while a write waits that needs the document or one of
    /// these jobs.
    async fn check_waiting(
        &self,
        id: &str,
        jobs: &BTreeSet<String>,
        doomed: &Doomed,
    ) -> Result<()> {
        let mut after: Option<String> = None;
        loop {
            let page = self.store().scan(INPUT, "", after.as_deref(), 64).await?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = Some(last.key.clone());
            for row in page {
                if doomed.jobs.contains(&row.key) {
                    continue;
                }
                let input: Input = serde_json::from_value(row.value)?;
                ensure!(
                    !input.queues().iter().any(|key| key.document_id == id),
                    Fault::PURGE_BUSY.because("pending writes")
                );
                ensure!(
                    !input.parents.iter().any(|parent| jobs.contains(parent)),
                    Fault::PURGE_BUSY.because("pending dependents")
                );
            }
        }
    }
    /// The receipts that nobody needs any more, and those that must go together
    /// with the document: of a doomed job, and of a write that is not visible yet.
    async fn receipts(
        &self,
        jobs: &BTreeSet<String>,
        doomed: &Doomed,
    ) -> Result<(Vec<Receipt>, Vec<Receipt>)> {
        let (mut done, mut last) = (vec![], vec![]);
        let ids: Vec<_> = jobs.iter().map(String::as_str).collect();
        for ids in ids.chunks(RECEIPTS as usize) {
            for row in self.store().lookup(JOB, ids).await? {
                let job: Job = serde_json::from_value(row.value)?;
                let ends = doomed.jobs.contains(&row.key);
                ensure!(
                    job.status.finished() || ends,
                    Fault::PURGE_BUSY.because("pending writes")
                );
                let shared = job.meta.batch_job_ids.is_empty();
                let settled = matches!(job.status, JobStatus::ReadReady | JobStatus::Failed);
                let receipts = if settled && !ends {
                    &mut done
                } else {
                    &mut last
                };
                receipts.push(Receipt {
                    held: doomed.held.contains(&row.key),
                    id: row.key,
                    revision: row.revision,
                    batch: shared.then_some(job.meta.batch_id),
                });
            }
        }
        Ok((done, last))
    }
    async fn forget_receipts(&self, receipts: Vec<Receipt>, batch: &mut Commit) -> Result<()> {
        let mut releases = BTreeMap::<String, usize>::new();
        for Receipt {
            id,
            revision,
            batch: shared,
            held,
        } in receipts
        {
            if let Some(shared) = shared {
                *releases.entry(shared).or_default() += 1;
            }
            batch
                .guard(JOB, &id, revision)
                .forget(JOB, &id)
                .forget(INPUT, &id)
                .forget(PROJECT, &id);
            if held {
                batch.delete(HELD, &id);
            }
        }
        self.release_batches(releases, batch).await
    }
}

/// How many receipts one read returns, and one commit removes.
const RECEIPTS: u32 = 256;
const RECEIPTS_AT_ONCE: usize = 1024;

/// A job of the document that an erasure removes.
struct Receipt {
    id: String,
    revision: u64,
    /// The batch whose list it counts for.
    batch: Option<String>,
    held: bool,
}

/// Whether a job wrote to this document. This reads the stored value, because a
/// server can have millions of them.
fn concerns(job: &Value, id: &str) -> bool {
    let places = job["consistencyToken"]["coordinates"].as_array();
    let mut places = places.into_iter().flatten();
    job["documentId"] == id || places.any(|place| place["documentId"] == id)
}

fn finished(job: &Value) -> bool {
    JobStatus::deserialize(&job["status"]).is_ok_and(JobStatus::finished)
}

/// How far an erasure looked for the receipts of its document. Nothing names
/// them by document, because each edit would pay for that with one more row. So
/// the erasure looks at all of them and keeps only the IDs of its own.
#[derive(Clone)]
pub(crate) struct Search {
    /// The revision of the document's record in `ADMISSIONS`, which each new job
    /// changes. Zero means that it never had a job.
    admission: u64,
    /// `None` at the end.
    after: Option<String>,
    last: String,
    found: BTreeSet<String>,
    /// The jobs of other documents that were not finished.
    open: BTreeSet<String>,
}
impl Search {
    fn new(admission: u64) -> Self {
        Self {
            admission,
            after: (admission > 0).then(String::new),
            last: String::new(),
            found: BTreeSet::new(),
            open: BTreeSet::new(),
        }
    }
    /// The document had a new job since. Job IDs sort by admission, so look
    /// again only at the last hour, in case that the clocks differ.
    fn follow(&mut self, admission: u64) {
        // Another erasure of the document can know of a later one.
        if self.admission >= admission {
            return;
        }
        self.admission = admission;
        let last = Uuid::parse_str(&self.last).ok();
        let time = last
            .and_then(|id| id.get_timestamp())
            .map(|at| at.to_unix());
        let from = time
            .map(|(seconds, _)| Timestamp::from_unix(NoContext, seconds.saturating_sub(3600), 0));
        let from = from
            .map(Uuid::new_v7)
            .map(|id| id.to_string()[..13].to_owned());
        self.after = Some(from.unwrap_or_default());
    }
}
