//! The nodes of a document-drive. They are entries of its links, so a head, a
//! read view and a keyframe stay small. A row of the drive needs all of them,
//! because they decide about names and the hash covers them. So the reactor
//! keeps the nodes of the drives that changed last, and a write reads only the
//! entries after them.
use crate::{
    Document, Reactor, conflict,
    damage::parse,
    execution::Head,
    index::{DRIVE, Drive},
    links::{LINKS, Linked, Published, Slot, TYPES, slot, type_hash},
    protocol::SETTINGS,
};
use anyhow::{Context, Result};
use ph_drive::document_drive;
use ph_history::{Contents, Link, runs_apart};
use ph_store::Commit;
use ph_wire::GLOBAL;
use serde_json::json;
use std::{
    collections::VecDeque,
    sync::{Mutex, MutexGuard, PoisonError},
};

/// How far the drives of an earlier version have their nodes apart.
const PREPARED: &str = "nodes";
/// About how much memory all kept nodes need. A drive with 100,000 files needs
/// about 30 MiB. The nodes of a larger one are read for each write.
const MOST_BYTES: usize = if cfg!(target_arch = "wasm32") {
    8 << 20
} else {
    32 << 20
};

struct Kept {
    drive: String,
    at: Linked,
    /// The hash of the global state. It covers the present nodes, so it also
    /// tells whether a commit really happened.
    hash: String,
    contents: Contents,
}
/// The drives that changed last, the newest first. Two results of one drive
/// can be here, because the commit of the newer one can fail.
#[derive(Default)]
pub(crate) struct Recent(Mutex<VecDeque<Kept>>);
impl Recent {
    fn all(&self) -> MutexGuard<'_, VecDeque<Kept>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn exact(&self, drive: &str, at: Linked, hash: &str) -> Option<Contents> {
        let mut all = self.all();
        let kept = all.iter_mut().find(|kept| {
            kept.drive == drive && kept.at.generation == at.generation && kept.hash == hash
        })?;
        // The entries between both changed no node.
        kept.at.count = kept.at.count.max(at.count);
        Some(kept.contents.clone())
    }
    /// The nodes that these entries continue, if they were ever stored.
    fn before(&self, drive: &str, at: Linked) -> Vec<(usize, Contents)> {
        let all = self.all();
        let known = all.iter().filter(|kept| {
            kept.drive == drive && kept.at.generation == at.generation && kept.at.count <= at.count
        });
        known
            .map(|kept| (kept.at.count as usize, kept.contents.clone()))
            .collect()
    }
    pub fn keep(&self, document: &Document, at: Linked) {
        let Some(contents) = document.contents() else {
            return;
        };
        let drive = document.key().storage_key();
        let mut all = self.all();
        let mut others = 0;
        all.retain(|kept| {
            let same = kept.drive == drive;
            others += usize::from(same);
            !same || (others == 1 && kept.at != at)
        });
        all.push_front(Kept {
            drive,
            at,
            hash: document.hash(GLOBAL).to_owned(),
            contents: contents.clone(),
        });
        let mut bytes = 0;
        all.retain(|kept| {
            bytes += kept.contents.bytes();
            bytes <= MOST_BYTES
        });
    }
    pub fn forget(&self, drive: &str) {
        self.all().retain(|kept| kept.drive != drive);
    }
}

impl Reactor {
    /// Give a stored document its nodes, without its relationships. False if
    /// its entries changed since, or do not give the state of the document.
    pub(crate) async fn fill(&self, document: &mut Document, at: Linked) -> Result<bool> {
        if !document.lacks_nodes() {
            return Ok(true);
        }
        let drive = document.key().storage_key();
        let hash = document.hash(GLOBAL).to_owned();
        let recent = &self.0.contents;
        if let Some(contents) = recent.exact(&drive, at, &hash) {
            document.set_contents(contents);
            return Ok(true);
        }
        let known = recent.before(&drive, at);
        for (first, mut contents) in known.into_iter().chain([(0, Contents::default())]) {
            let Some(slots) = self.slots_from(&drive, at, first).await? else {
                return Ok(false);
            };
            for change in slots.iter().filter_map(|slot| slot.link.nodes.as_ref()) {
                contents.follow(change);
            }
            document.set_contents(contents);
            if document.scope_hash(GLOBAL)? == hash {
                recent.keep(document, at);
                return Ok(true);
            }
        }
        *document = document.without_links();
        Ok(false)
    }

    /// The document-drives of an earlier version have their nodes in the state,
    /// and the names in a reactor-drive do not say how they got their numbers.
    pub(crate) fn begin_nodes(&self, batch: &mut Commit) {
        batch.put(SETTINGS, PREPARED, json!(""));
    }
    /// Give both types of drive their new entries. Each commit is small. A
    /// start after a stop continues, and other processes can do the same work.
    pub(crate) async fn separate_nodes(&self) -> Result<()> {
        let (_, after) = self.record::<String>(SETTINGS, PREPARED).await?;
        let Some(mut after) = after else {
            return Ok(());
        };
        let kind = |id: &str| format!(":{}:", type_hash(id));
        let (declares, links) = (kind(document_drive::ID), kind(ph_drive::DRIVE));
        loop {
            let start = (!after.is_empty()).then_some(after.as_str());
            let page = self.store().scan(TYPES, "", start, 512).await?;
            let Some(last) = page.last() else { break };
            let next = last.key.clone();
            for row in page {
                let declares = row.key.contains(&declares);
                if !declares && !row.key.contains(&links) {
                    continue;
                }
                let Some(name) = row.value.as_str() else {
                    continue;
                };
                let mut last = None;
                loop {
                    let result = match declares {
                        true => self.separate(name).await.map(|()| true),
                        false => self.add_turns(name, &mut last).await,
                    };
                    match self.readable(result).await? {
                        Ok(true) => break,
                        Ok(false) => {}
                        Err(e) if conflict(&e) => continue,
                        Err(error) => {
                            // It stays as it is, also for its readers.
                            tracing::error!("cannot prepare the drive {name}: {error:#}");
                            break;
                        }
                    }
                }
            }
            after = next;
            let mut batch = Commit::default();
            batch.put(SETTINGS, PREPARED, json!(after));
            self.store().commit(batch).await?;
        }
        let mut batch = Commit::default();
        batch.delete(SETTINGS, PREPARED);
        self.store().commit(batch).await?;
        Ok(())
    }
    /// Until the last commit no reader knows of the new entries, because they
    /// come after the ones that belong to the document.
    async fn separate(&self, name: &str) -> Result<()> {
        let record = self.store().get(crate::HEAD, name).await?;
        let Some(value) = record.value else {
            return Ok(());
        };
        let mut head: Head = parse(crate::HEAD, name, record.revision, value)?;
        let kind = &head.document.header.document_type;
        if head.document.is_apart() || !runs_apart(&self.registry(), kind) {
            return Ok(());
        }
        let view = self.store().get(crate::VIEW, name).await?;
        let read = |value| Published::read(name, view.revision, value);
        let published = view.value.map(read).transpose()?;
        let mut document = head.document.clone();
        document.split(&self.registry())?;
        // Only the hash tells a later reader that it has all nodes. A state
        // without its hash stays as it is until a write replays the drive.
        if !document.is_apart() || document.scope_hash(GLOBAL)? != document.hash(GLOBAL) {
            return Ok(());
        }
        let links = document.listed_nodes(false);
        document = document.without_links();
        let (before, mut at) = (head.links, head.links);
        let prefix = format!("{name}:");
        // The entry of 32 nodes needs about 6 KB.
        for links in links.chunks(16) {
            let first = at.count as usize;
            let previous = first.checked_sub(1).map(|n| slot(name, n));
            let limit = links.len() as u32;
            let stored = self
                .store()
                .scan(LINKS, &prefix, previous.as_deref(), limit);
            let stored = stored.await?;
            let mut batch = Commit::default();
            batch.guard(crate::HEAD, name, record.revision);
            for (position, link) in (first..).zip(links) {
                let (key, value) = (
                    slot(name, position),
                    json!(Slot {
                        generation: at.generation,
                        link: link.clone(),
                    }),
                );
                // A start before this one can have written it.
                if !stored
                    .iter()
                    .any(|row| row.key == key && row.value == value)
                {
                    batch.put(LINKS, key, value);
                }
            }
            at.count = at.count.checked_add(limit).context("too many links")?;
            if !batch.changes.is_empty() {
                self.store().commit(batch).await?;
            }
        }
        let mut batch = Commit::default();
        if let Some(checkpoint) = &mut head.checkpoint {
            checkpoint.keep_links_apart(&head.document, &document, &head.targets)?;
        }
        // The view of a job that waits is another one. Its publication follows
        // from this head.
        if let Some(published) = published
            && published.links == before
            && published.document == head.document
        {
            let next = Published {
                document: document.clone(),
                links: at,
                ..published
            };
            batch
                .guard(crate::VIEW, name, view.revision)
                .put(crate::VIEW, name, next.value()?);
            let (revision, drive) = self.record::<Drive>(DRIVE, name).await?;
            if let Some(drive) = drive.and_then(|drive| drive.with_apart(before, at)) {
                batch
                    .guard(DRIVE, name, revision)
                    .put(DRIVE, name, json!(drive));
            }
        }
        head.document = document;
        head.links = at;
        batch
            .guard(crate::HEAD, name, record.revision)
            .put(crate::HEAD, name, json!(head));
        self.store().commit(batch).await?;
        Ok(())
    }
}

/// Without what the caller may not see.
pub(crate) fn visible(mut link: Link, document: &Document) -> Link {
    if document.state.get(GLOBAL).is_none() {
        link.nodes = None;
    }
    if document.state.get(ph_wire::DOCUMENT).is_none() {
        link.edge = None;
        link.row = None;
    }
    link
}
