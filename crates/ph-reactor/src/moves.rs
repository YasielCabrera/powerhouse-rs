//! A document moves to another server of the same installation. Its operations
//! go there as they are in the log, with every index, hash and refusal, so that
//! nobody can tell the two apart. Everything else about the document follows
//! from them, and the other server confirms that it got the same result.
use crate::{
    ACCOUNTS, ADMISSIONS, DocumentKey, HEAD, HELD, MAX_TRIES, QUEUE, Reactor, SLUG,
    SubjectBindings, VIEW, conflict,
    damage::parse,
    execution::Head,
    files,
    index::{CARD, Index, is_drive as is_drive_type},
    links::{Linked, Published, difference, is_child},
    maintenance::Publication,
    over_limit,
    unnamed::UNNAMED,
};
use anyhow::{Context, Result, ensure};
use ph_history::Link;
use ph_policy::GROUP_DOCUMENT_TYPE;
use ph_store::{Append, Commit};
use ph_wire::{Fault, Weight};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

/// The operations of one part, and its bytes if it has more than one.
const PART: u32 = 1000;
const PART_BYTES: usize = 4 * 1024 * 1024;

/// The documents that take no write in this process, and the writes that are on
/// their way into a queue.
#[derive(Default)]
pub(crate) struct Doors {
    state: Mutex<State>,
    entered: tokio::sync::Notify,
}
#[derive(Default)]
struct State {
    closed: BTreeSet<String>,
    entering: BTreeMap<String, usize>,
}
impl Doors {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
/// A write that is on its way. While it lives, nobody can count on a closed
/// door.
pub struct Entering(Arc<Doors>, BTreeSet<String>);
impl Drop for Entering {
    fn drop(&mut self) {
        let mut state = self.0.state();
        for id in &self.1 {
            if let Some(count) = state.entering.get_mut(id) {
                *count -= 1;
                if *count == 0 {
                    state.entering.remove(id);
                }
            }
        }
        self.0.entered.notify_waiters();
    }
}

/// Some operations of a document, in the order of the log.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Part {
    pub key: DocumentKey,
    /// The number of its operations before these.
    pub from: usize,
    events: Vec<ph_store::Event>,
    /// Only with the last operation.
    end: Option<End>,
}
impl Part {
    /// Whether the document has no more operations.
    pub fn is_last(&self) -> bool {
        self.end.is_some()
    }
    /// About so many are in it.
    pub fn bytes(&self) -> Result<usize> {
        let bytes = self
            .events
            .iter()
            .map(|event| Weight::measure(event).map(|w| w.bytes()));
        Ok(bytes.sum::<Result<usize, _>>()?)
    }
}
/// What a server has after the last operation of a document.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct End {
    /// Verified accounts that are not in the log.
    accounts: SubjectBindings,
    groups: BTreeSet<String>,
    /// Of the document and its links.
    digest: String,
    /// When that server got the last operation. A move changes the place of the
    /// document in no list. An earlier version does not send it.
    #[serde(default)]
    changed: Option<i64>,
}
/// How much of a document a server has.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Taken {
    /// So many operations.
    Some(usize),
    /// The document is complete.
    All,
}
/// A place in the history of a document.
#[derive(Clone, Copy, Debug, Default)]
pub struct Sent {
    pub operations: usize,
    after: u64,
}

fn digest(head: &Head, links: &[Link]) -> Result<String> {
    let text = serde_json_canonicalizer::to_vec(&json!([head.document, links]))?;
    Ok(format!("{:x}", Sha256::digest(text)))
}
/// The answer to a write in a document that moves.
pub fn moving() -> Fault {
    Fault::DRIVE_MOVING.because(
        "The drive of this document moves to another object of this server. Nothing was stored. Send the same request again in a few seconds.",
    )
}
fn refused(reason: impl Into<String>) -> Fault {
    Fault::BAD_USER_INPUT.because(reason.into())
}

impl Reactor {
    /// Before something writes about these documents, apart from the operations
    /// in the queues. The result has to live until the commit is done. It fails
    /// while the documents move, see [`Self::close_documents`].
    pub fn enter(&self, documents: impl IntoIterator<Item = String>) -> Result<Option<Entering>> {
        // Alone, no document can move.
        if self.0.reserve.get().is_none() {
            return Ok(None);
        }
        let doors = &self.0.doors;
        let documents: BTreeSet<_> = documents.into_iter().collect();
        let mut state = doors.state();
        ensure!(state.closed.is_disjoint(&documents), moving());
        for id in &documents {
            *state.entering.entry(id.clone()).or_default() += 1;
        }
        drop(state);
        Ok(Some(Entering(doors.clone(), documents)))
    }
    /// Refuse every new write in these documents. Afterwards no write is on its
    /// way into a queue, but the queues can still have some.
    pub async fn close_documents(&self, ids: &BTreeSet<String>) {
        let doors = &self.0.doors;
        doors.state().closed.extend(ids.iter().cloned());
        loop {
            let entered = doors.entered.notified();
            if ids
                .iter()
                .all(|id| !doors.state().entering.contains_key(id))
            {
                return;
            }
            entered.await;
        }
    }
    pub fn open_documents(&self, ids: &BTreeSet<String>) {
        self.0.doors.state().closed.retain(|id| !ids.contains(id));
    }
    /// Whether some documents take no writes, because their drive moves.
    pub fn refuses_writes(&self) -> bool {
        !self.0.doors.state().closed.is_empty()
    }
    /// Whether a job for one of these documents has not ended yet.
    pub async fn has_jobs(&self, ids: &BTreeSet<String>) -> Result<bool> {
        for entry in self.entries(HELD).await? {
            let jobs = self.inputs([entry.key].into_iter()).await?;
            let mut keys = jobs.values().flat_map(crate::admission::Input::queues);
            ensure!(
                !keys.any(|key| ids.contains(&key.document_id)),
                refused(
                    "A write in this drive waits for a model that this server does not have. Install the package with this model first."
                )
            );
        }
        for entry in self.entries(QUEUE).await? {
            if ids.contains(&DocumentKey::from_storage_key(&entry.key)?.document_id) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Everything that has to move with a drive, the drive itself last. `also`
    /// are documents that a peer of the drive made and did not list yet. This
    /// fails if the move would take something away from another drive.
    pub async fn documents_of_drive(
        &self,
        drive: &str,
        also: &BTreeSet<String>,
    ) -> Result<Vec<DocumentKey>> {
        let mut keys = BTreeMap::<String, Vec<DocumentKey>>::new();
        let (mut live, mut groups) = (BTreeSet::new(), BTreeSet::new());
        let mut is_drive = false;
        let mut after = Some(String::new());
        while let Some(page) = self.next_entries(HEAD, &mut after).await? {
            for row in page {
                let head: Head = parse(HEAD, &row.key, row.revision, row.value)?;
                let (key, header) = (head.document.key(), &head.document.header);
                if header.document_type == GROUP_DOCUMENT_TYPE {
                    groups.insert(header.id.clone());
                }
                is_drive |= header.id == drive && is_drive_type(&header.document_type);
                if !head.document.deleted() {
                    live.insert(key.clone());
                }
                keys.entry(header.id.clone()).or_default().push(key);
            }
        }
        ensure!(keys.contains_key(drive), Fault::DOCUMENT_NOT_FOUND);
        ensure!(
            is_drive,
            refused("Only a drive can move, with all its documents.")
        );
        // The children of each parent, and whether they still are.
        let mut children = BTreeMap::<String, BTreeMap<String, bool>>::new();
        let mut parents = BTreeMap::<String, BTreeSet<String>>::new();
        for (_, link) in self.all_incoming().await? {
            if !is_child(&link.kind) || !keys.contains_key(&link.target) {
                continue;
            }
            let present = link.edge.is_some() && live.contains(&link.source);
            let parent = link.source.document_id;
            if present {
                let parents = parents.entry(link.target.clone()).or_default();
                parents.insert(parent.clone());
            }
            let children = children.entry(parent).or_default();
            *children.entry(link.target).or_default() |= present;
        }
        let mut found = BTreeSet::from([drive.to_owned()]);
        let mut todo = vec![drive.to_owned()];
        while let Some(parent) = todo.pop() {
            for (child, present) in children.get(&parent).into_iter().flatten() {
                if *present && found.insert(child.clone()) {
                    todo.push(child.clone());
                }
            }
        }
        for id in &found {
            ensure!(
                !groups.contains(id),
                refused(format!(
                    "The drive has the group {id}. A group stays in the first object. Take it out of the drive first."
                ))
            );
            let mut apart = parents.get(id).into_iter().flatten();
            if let Some(other) = apart.find(|parent| !found.contains(*parent)) {
                let what = if id == drive { "drive" } else { "document" };
                return Err(refused(format!(
                    "The {what} {id} is also in {other}, which would stay. Take it out of one of them first."
                ))
                .into());
            }
        }
        // A document that was in the drive before, and is in no other one. A
        // peer that knows it still has to get what happens to it.
        let mut todo: Vec<_> = found.iter().cloned().collect();
        let free = |id: &String| {
            let mut parents = parents.get(id).into_iter().flatten();
            keys.contains_key(id) && !groups.contains(id) && parents.next().is_none()
        };
        for id in also.iter().filter(|id| free(id)) {
            if found.insert(id.clone()) {
                todo.push(id.clone());
            }
        }
        while let Some(parent) = todo.pop() {
            for (child, present) in children.get(&parent).into_iter().flatten() {
                if (*present || free(child)) && !found.contains(child) {
                    found.insert(child.clone());
                    todo.push(child.clone());
                }
            }
        }
        found.remove(drive);
        let ids = found.iter().map(String::as_str).chain([drive]);
        Ok(ids.flat_map(|id| keys[id].iter().cloned()).collect())
    }

    /// The next operations of a document that takes no writes. `sent` moves
    /// behind them.
    pub async fn part_of(&self, key: &DocumentKey, sent: &mut Sent) -> Result<Part> {
        let store = self.store();
        let (id, branch) = (&key.document_id, &key.branch);
        let from = sent.operations;
        let mut events = store.document(id, branch, sent.after, PART).await?;
        let more = events.len() == PART as usize;
        let (mut bytes, mut fitting) = (0, 0);
        for event in &events {
            bytes += Weight::measure(event)?.bytes();
            if fitting > 0 && bytes > PART_BYTES {
                break;
            }
            fitting += 1;
        }
        let more = more || fitting < events.len();
        events.truncate(fitting);
        sent.operations += events.len();
        sent.after = events.last().map_or(sent.after, |event| event.ordinal);
        let end = if more {
            None
        } else {
            let (_, head) = self.head(key).await?;
            let head = head.context(Fault::DOCUMENT_NOT_FOUND)?;
            let links = self.links_of(key, head.links).await?;
            let (_, view) = self.published(&key.storage_key()).await?;
            Some(End {
                changed: view.map(|view| view.changed),
                accounts: self.earlier_accounts(key, Some(&head)).await?,
                groups: head.groups.clone(),
                digest: digest(&head, &links)?,
            })
        };
        Ok(Part {
            key: key.clone(),
            from,
            events,
            end,
        })
    }
    /// Go to the place behind so many operations.
    pub async fn sent(&self, key: &DocumentKey, operations: usize) -> Result<Sent> {
        let mut sent = Sent::default();
        while sent.operations < operations {
            let limit = (operations - sent.operations).min(1024) as u32;
            let store = self.store();
            let (id, branch) = (&key.document_id, &key.branch);
            let rows = store.document(id, branch, sent.after, limit).await?;
            let last = rows
                .last()
                .context("the other object has more operations")?;
            sent.after = last.ordinal;
            sent.operations += rows.len();
        }
        Ok(sent)
    }
    /// Store the operations that another server sent with [`Self::part_of`].
    /// The host hides the document until the move is over. The answer says how
    /// much is here, so this can be repeated at any time.
    pub async fn take_part(&self, part: Part) -> Result<Taken> {
        let key = &part.key;
        let id = &key.document_id;
        if self.head(key).await?.1.is_some() {
            return Ok(Taken::All);
        }
        ensure!(!self.store().is_purged(id).await?, Fault::purged(id));
        // It was here before, and its operations have not left completely.
        while !self.store().is_purge_done(id).await? {
            ensure!(self.store().purge_rest().await?, moving());
        }
        let have = part.from + part.events.len();
        if !part.events.is_empty() {
            let mut batch = Commit::default();
            for event in part.events {
                let own = event.stream.document_id == *id && event.stream.branch == key.branch;
                ensure!(own, "the part has another document");
                batch.append(Append {
                    stream: event.stream,
                    index: event.index,
                    operation_id: event.operation_id,
                    payload: event.payload,
                    source_peer: event.source_peer,
                });
            }
            match self.store().commit(batch).await {
                Err(error) if error.is_conflict() => {
                    return Ok(Taken::Some(self.count(key).await?));
                }
                result => drop(result?),
            }
        }
        let Some(end) = part.end else {
            return Ok(Taken::Some(have));
        };
        // An index can fit by chance, but not the number of all operations.
        let stored = self.count(key).await?;
        if stored != have {
            return Ok(Taken::Some(stored));
        }
        self.place(key, end).await?;
        Ok(Taken::All)
    }
    async fn count(&self, key: &DocumentKey) -> Result<usize> {
        let (mut count, mut after) = (0, 0);
        loop {
            let store = self.store();
            let (id, branch) = (&key.document_id, &key.branch);
            let rows = store.document(id, branch, after, 1024).await?;
            count += rows.len();
            match rows.last() {
                Some(last) if rows.len() == 1024 => after = last.ordinal,
                _ => return Ok(count),
            }
        }
    }
    /// Derive a document from the operations that are here.
    async fn place(&self, key: &DocumentKey, end: End) -> Result<()> {
        let slot = key.storage_key();
        self.confirm_groups(end.groups).await?;
        for _ in 0..MAX_TRIES {
            let (revision, head) = self.head(key).await?;
            if head.is_some() {
                return Ok(());
            }
            let mut log = self.log(key, None).await?;
            log.accounts.extend(end.accounts.clone());
            let mut batch = Commit::default();
            let (projection, mut head) = self.derive(key, log, &mut batch).await?;
            ensure!(
                digest(&head, &projection.links)? == end.digest,
                refused(format!(
                    "The document {} does not have the same state in the other object. A model or a rule changed since its last edit. Run the maintenance \"rebuild\" in both objects first.",
                    key.document_id
                ))
            );
            self.settle_slug(key, None, &head, false, &mut batch)
                .await?;
            head.index_references(&mut batch, false);
            if !end.accounts.is_empty() {
                batch.put(ACCOUNTS, &slot, json!(end.accounts));
            }
            let links = projection.links.clone();
            let before = Linked::default();
            self.repair_links(before, &mut head, links.clone(), &mut batch)
                .await?;
            let view = self.store().get(VIEW, &slot).await?.revision;
            batch
                .guard(HEAD, &slot, revision)
                .guard(VIEW, &slot, view)
                .put(HEAD, &slot, json!(head));
            Self::index_access(None, &head, &mut batch);
            let mut view = Published::after(None, head.document, head.links, &self.0.clock, None);
            view.changed = end.changed.unwrap_or(view.changed);
            batch.put(VIEW, &slot, view.value()?);
            let mut index = Index::new(self);
            index.publish(None, &view, Some(&links), &mut batch).await?;
            index.finish(&mut batch).await?;
            // Nobody sees the document yet, but a later write follows it.
            let change = Publication {
                previous: None,
                edges: difference(&[], &projection.document.relationships),
                document: view.document,
            };
            let told = change.told();
            match self.commit_heads(batch, &told).await {
                Err(error) if error.is_conflict() => continue,
                result => drop(result?),
            }
            self.0.states.forget(&key.document_id);
            for event in told {
                self.emit(event.into());
            }
            return Ok(());
        }
        Err(over_limit())
    }

    /// Remove a document that lives in another server now. No mark stays, and
    /// no peer and no processor hears about it. `keys` are all its branches.
    /// Continue with [`ph_store::Store::purge_rest`] until
    /// [`ph_store::Store::is_purge_done`].
    pub async fn forget_document(&self, id: &str, keys: &[DocumentKey]) -> Result<()> {
        for _ in 0..MAX_TRIES {
            let mut batch = Commit::default();
            // Nobody may add files of the document after they were read here.
            for key in [files::FEED, files::TURN] {
                let place = self.store().get(files::POSITION, key).await?;
                batch.guard(files::POSITION, key, place.revision);
            }
            let mut index = Index::new(self);
            for key in keys.iter().filter(|key| key.document_id == id) {
                let slot = key.storage_key();
                let (revision, head) = self.head(key).await?;
                let Some(head) = head else {
                    continue;
                };
                let document = &head.document;
                head.index_references(&mut batch, true);
                self.purge_keyframes(key, &mut batch).await?;
                for (name, _) in self.outgoing(key, head.links).await? {
                    self.purge_incoming(&name, &mut batch);
                }
                self.purge_links(document, &mut batch).await?;
                self.0.contents.forget(&slot);
                index.purge(document, &mut batch).await?;
                batch
                    .guard(HEAD, &slot, revision)
                    .delete(HEAD, &slot)
                    .delete(ACCOUNTS, &slot)
                    .delete(UNNAMED, &slot)
                    .delete(VIEW, &slot);
                let slug = DocumentKey::new(&document.header.slug, &key.branch).storage_key();
                let (revision, bound) = self.record::<String>(SLUG, &slug).await?;
                if bound.as_deref() == Some(id) {
                    batch.guard(SLUG, &slug, revision).delete(SLUG, &slug);
                }
            }
            index.finish(&mut batch).await?;
            for key in keys.iter().filter(|key| key.document_id == id) {
                batch.delete(CARD, key.storage_key());
            }
            self.forget_files(id, &mut batch).await?;
            batch
                .remove(id)
                .delete(ADMISSIONS, id)
                .delete(crate::CREATED, id)
                // Who read the operations before cannot add their files now.
                .put(files::POSITION, files::TURN, json!({}));
            match self.commit_heads(batch, &[]).await {
                Err(error) if conflict(&anyhow::Error::from(error.clone())) => continue,
                result => drop(result?),
            }
            self.0.states.forget(id);
            return Ok(());
        }
        Err(over_limit())
    }
}
