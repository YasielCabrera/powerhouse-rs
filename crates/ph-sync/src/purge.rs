use crate::{
    Channel, DeadLetter, Hold, Role, SyncManager,
    queue::Pointer,
    received::{pack, unpack},
};
use anyhow::{Result, ensure};
use ph_reactor::{DocumentKey, Erased, Erasures, Looked};
use ph_wire::{DOCUMENT, HoldReason, Refusal};
use std::{collections::BTreeSet, sync::Arc};

/// A peer that did not confirm the deletion or the erasure of a document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unconfirmed {
    /// The key of the channel in the store.
    pub channel: String,
    pub id: String,
    pub name: String,
    /// The state of the connection, or `held` if this peer cannot take the
    /// change.
    pub state: &'static str,
    /// In milliseconds since 1970.
    pub last_exchange_at: Option<i64>,
    /// It refused the marker of the erasure.
    pub refused: bool,
}

impl Channel {
    /// Whether the peer can have this erased document.
    fn had(&self, id: &str) -> bool {
        self.owed.contains(id)
            || self.visible.contains_key(id)
            || self.created.contains(id)
            || self.rejected.contains_key(id)
            || self.refused.contains(id)
            || self.holds.contains_key(id)
            || self.marker_refusals.contains(id)
            || self.outbox.iter().any(|p| p.marker && p.id == id)
    }
}

impl SyncManager {
    fn unconfirmed(&self, ch: &Channel, id: &str) -> Unconfirmed {
        let health = self.health(&ch.id);
        let exchanged = ch.last_exchange_at.is_some();
        Unconfirmed {
            channel: ch.storage_key(),
            id: ch.id.clone(),
            name: ch.name.clone(),
            state: match ch.holds.contains_key(id) {
                true => "held",
                false => crate::connection(ch.role, exchanged, health.as_ref()),
            },
            last_exchange_at: ch.last_exchange_at,
            refused: ch.marker_refusals.contains(id),
        }
    }
    /// Accept network erasure only under an explicit app-key trust policy.
    /// A normal app key or authenticated API request alone is insufficient.
    pub fn with_purge_authorities(
        mut self,
        keys: impl IntoIterator<Item = String>,
    ) -> Result<Self> {
        let keys: BTreeSet<_> = keys.into_iter().collect();
        for key in &keys {
            ph_wire::validate_name(key)?;
            ensure!(
                key.starts_with("did:key:z") && key.len() > 16,
                "invalid purge authority"
            );
        }
        let enabled = !keys.is_empty();
        let mut manifest = (*self.manifest).clone();
        if enabled != manifest.supports("document-purge", 1) {
            if enabled {
                manifest.protocols.insert("document-purge".into(), vec![1]);
                manifest.features.insert("marker-refusal".into(), vec![1]);
            } else {
                manifest.protocols.remove("document-purge");
                manifest.features.remove("marker-refusal");
            }
            manifest.sequence = manifest
                .sequence
                .checked_add(1)
                .ok_or_else(|| anyhow::anyhow!("manifest overflow"))?;
            manifest.refresh();
            manifest.check()?;
        }
        self.manifest = Arc::new(manifest);
        self.purge_authorities = Arc::new(keys);
        Ok(self)
    }

    fn relevant(&self, ch: &Channel, record: &Erased) -> bool {
        let id = &*record.id;
        ch.filter.branch == "main"
            && record.source_peer.as_deref() != Some(&ch.storage_key())
            && (ch.filter.document_id.is_empty() || ch.filter.document_id.iter().any(|d| d == id))
            && (ch.had(id)
                || record.collections.contains(&ch.drive)
                    && (ch.role != Role::Serve
                        || !record.hidden && self.access.read(&ch.owner, id)))
    }

    /// Used by the erasure scheduler to retain the channel until each eligible
    /// peer confirms, or a host grace period ends.
    pub async fn marker_pending(&self, id: &str) -> Result<Vec<Unconfirmed>> {
        let Some(record) = self.reactor.marker(id).await? else {
            anyhow::bail!("PurgeMarkerNotFoundError")
        };
        let record = Erased::from(record);
        let mut channels = self.channels().await?;
        self.recall_created(&mut channels, &[id]).await?;
        Ok(channels
            .iter()
            .filter(|ch| self.relevant(ch, &record) && !ch.marker_acks.contains_key(id))
            .map(|ch| self.unconfirmed(ch, id))
            .collect())
    }

    /// Whether the peer did not confirm an erasure after this time, as in
    /// `marker_pending`. `rows` gets the number of the records that this read.
    pub(crate) async fn awaits_marker(
        &self,
        ch: &mut Channel,
        since: i64,
        rows: &mut usize,
    ) -> Result<bool> {
        let looked = self.reactor.structure().await?;
        let erasures = self.reactor.erasures(looked).await?;
        *rows += self.owe_created(ch, &erasures, looked).await?;
        Ok(erasures.documents.iter().any(|record| {
            record.at > since
                && !ch.marker_acks.contains_key(&*record.id)
                && self.relevant(ch, record)
        }))
    }
    /// Whether the peer has one of these documents and did not confirm its
    /// erasure. `rows` gets the number of the records that this read.
    pub(crate) async fn awaits_erasure(
        &self,
        ch: &mut Channel,
        ids: &BTreeSet<String>,
        rows: &mut usize,
    ) -> Result<bool> {
        let open = ids.iter().map(String::as_str);
        let open: Vec<_> = open
            .filter(|id| !ch.marker_acks.contains_key(*id))
            .collect();
        if open.iter().any(|id| ch.drive == *id || ch.had(id)) {
            return Ok(true);
        }
        *rows += open.len();
        let known = std::mem::take(&mut ch.created);
        let found = self.recall_created(std::slice::from_mut(ch), &open).await;
        let made = !std::mem::replace(&mut ch.created, known).is_empty();
        found.map(|()| made)
    }
    /// Whether the peer did not hear of the deletion of a document that it has.
    /// `rows` gets the number of the heads and operations that this read.
    pub(crate) async fn awaits_deletion(&self, ch: &Channel, rows: &mut usize) -> Result<bool> {
        let ids = ch.visible.keys().chain([&ch.drive]);
        let ids: BTreeSet<_> = ids
            .chain(ch.holds.keys())
            .chain(ch.rejected.keys())
            .collect();
        let ids = ids
            .into_iter()
            .map(|id| DocumentKey::new(id, &ch.filter.branch));
        let ids: Vec<_> = ids.collect();
        let view = self.reactor.local().unrestricted();
        for ids in ids.chunks(64) {
            *rows += ids.len();
            for (key, doc) in view.replication_bases(ids).await? {
                // Nobody can tell the state of a closed group.
                if (doc.deleted || doc.closed)
                    && self.deletion_waits(ch, &key.document_id, rows).await?
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
    /// Find the erased documents that the peer made and maybe cannot read now.
    /// Returns the number of records that this looked for.
    async fn owe_created(
        &self,
        ch: &mut Channel,
        erasures: &Erasures,
        looked: Looked,
    ) -> Result<usize> {
        let list = Some((looked.epoch, looked.erased));
        if ch.memo.made == list {
            return Ok(0);
        }
        let ids = erasures.documents.iter().map(|record| &*record.id);
        let ids: Vec<_> = ids
            .filter(|id| !ch.marker_acks.contains_key(*id) && !ch.had(id))
            .collect();
        let known = std::mem::take(&mut ch.created);
        let found = self.recall_created(std::slice::from_mut(ch), &ids).await;
        ch.owed.extend(std::mem::replace(&mut ch.created, known));
        found?;
        ch.memo.made = list;
        Ok(ids.len())
    }
    pub(crate) async fn queue_markers(&self, ch: &mut Channel, looked: Looked) -> Result<()> {
        let erasures = self.reactor.erasures(looked).await?;
        // Marker pointers are separate from the purged event stream. A peer
        // created after erasure needs the marker even with no new log event.
        let mut allowed = BTreeSet::new();
        self.owe_created(ch, &erasures, looked).await?;
        let had = std::mem::take(&mut ch.owed);
        for record in &erasures.documents {
            let id = &*record.id;
            // The permissions of the document are gone, so this channel
            // remembers that its peer needs the marker.
            if !ch.marker_acks.contains_key(id) && (had.contains(id) || ch.had(id)) {
                ch.owed.insert(id.to_owned());
            }
            ch.dead_letters
                .retain(|d| d.document_id != id || d.error_type == "MARKER_REFUSED");
            ch.catch_up.remove(id);
            ch.refused.remove(id);
            ch.rejected.remove(id);
            ch.unconfirmed.forget(id);
            if ch.quarantined.remove(id).is_some() {
                self.discard(ch, id).await?;
            }
            if ch.marker_acks.contains_key(id) || !self.relevant(ch, record) {
                continue;
            }
            let supports = ch
                .peer
                .as_ref()
                .and_then(|m| m.protocols.get("document-purge"))
                .cloned()
                .unwrap_or_default();
            if !supports.contains(&1) || ch.marker_refusals.contains(id) {
                ch.holds.insert(
                    id.into(),
                    Hold {
                        remote_name: ch.name.clone(),
                        document_id: id.into(),
                        branch: "main".into(),
                        reason: HoldReason {
                            protocol: "document-purge".into(),
                            version: 1,
                            peer_supports: supports,
                        },
                        held_at_utc_ms: ph_wire::timestamp(),
                    },
                );
                continue;
            }
            ch.holds.remove(id);
            allowed.insert(id.to_owned());
        }
        ch.outbox.retain(|p| !p.marker || allowed.contains(&p.id));
        let queued: BTreeSet<_> = ch
            .outbox
            .iter()
            .filter(|p| p.marker)
            .map(|p| p.id.clone())
            .collect();
        for id in allowed.difference(&queued) {
            if ch.outbox.len() >= self.max_buffered {
                break;
            }
            let local = self
                .reactor
                .marker(id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("missing marker"))?;
            let ordinal = (ch.progress.allocated + 1).max(local.ordinal);
            ensure!(ordinal <= i32::MAX as u64, "ChannelOrdinalOverflowError");
            ch.progress.allocated = ordinal;
            ch.outbox.push_back(Pointer {
                marker: true,
                source: 0,
                ordinal,
                id: id.to_owned(),
                scope: DOCUMENT.into(),
                sent: false,
                taken: false,
                late: false,
            });
        }
        Ok(())
    }
    pub(crate) fn refuse_marker(&self, ch: &mut Channel, id: &str, op: &str) {
        ch.dead_letters.retain(|d| d.document_id != id);
        ch.dead_letters.push(DeadLetter {
            document_id: id.to_owned(),
            branch: "main".into(),
            job_id: op.into(),
            error_type: "MARKER_REFUSED".into(),
            error: "Marker refused by receiver".into(),
            operation_count: 1,
            scopes: vec![DOCUMENT.into()],
        });
        if ch.peer.as_ref().is_some_and(|m| {
            m.features
                .get("marker-refusal")
                .is_some_and(|s| s.contains(&1))
        }) {
            ch.refuse(Refusal {
                document_id: id.into(),
                branch: "main".into(),
                kind: Some("marker".into()),
            });
        }
    }
}

impl Channel {
    /// Tell the server at the next poll what this side does not take.
    pub(crate) fn refuse(&mut self, refusal: Refusal) {
        if self.role == Role::Request && !self.refusals.contains(&refusal) {
            self.refusals.push(refusal);
        }
    }
}

impl SyncManager {
    /// Has every previously-bound peer had a chance to consume this delete?
    /// Never substitute the feed high-water mark for the peer's own ack.
    pub async fn delete_pending(&self, id: &str) -> Result<Vec<Unconfirmed>> {
        let mut pending = Vec::new();
        let mut channels = self.channels().await?;
        self.recall_created(&mut channels, &[id]).await?;
        for ch in channels {
            if ch.drive != id
                && !ch.visible.contains_key(id)
                && !ch.created.contains(id)
                && !ch.holds.contains_key(id)
                && !ch.rejected.contains_key(id)
            {
                continue;
            }
            if self.deletion_waits(&ch, id, &mut 0).await? {
                pending.push(self.unconfirmed(&ch, id));
            }
        }
        Ok(pending)
    }
    async fn deletion_waits(&self, ch: &Channel, id: &str, rows: &mut usize) -> Result<bool> {
        if ch.outbox.iter().any(|p| p.id == id)
            || ch.holds.contains_key(id)
            || ch.rejected.contains_key(id)
            || ch.catch_up.contains_key(id)
            || ch.unconfirmed.holds(id)
        {
            return Ok(true);
        }
        let mut after = 0;
        let mut last = 0;
        loop {
            let events = self
                .reactor
                .store()
                .document(id, &ch.filter.branch, after, 256)
                .await?;
            *rows += events.len();
            let done = events.len() < 256;
            for event in events {
                after = event.ordinal;
                if event.payload["operation"]["action"]["type"] == "DELETE_DOCUMENT"
                    && event.source_peer.as_ref() != Some(&ch.storage_key())
                {
                    last = after;
                }
            }
            if done {
                break;
            }
        }
        // Without a scope it waits until a group opens again.
        Ok(last > ch.progress.scanned
            || last > 0 && ch.visible.get(id).is_some_and(BTreeSet::is_empty))
    }
    /// Scrub a staged page without losing unrelated work, its dependency
    /// edges or the recorded high-water mark. Safe to repeat after a crash.
    pub async fn scrub_purged(&self, id: &str) -> Result<()> {
        ensure!(
            self.reactor.store().is_purged(id).await?,
            "erasure fence missing"
        );
        for ch in self.channels().await? {
            let key = ch.storage_key();
            let _guard = self.lock(&key).await;
            let Some(mut current) = self.maybe(ch.role, &ch.id).await?.1 else {
                continue;
            };
            let pending = self.reactor.store().get(crate::INBOX, &key).await?;
            let mut commit = ph_store::Commit::default();
            if let Some(raw) = pending.value {
                let mut stored: Vec<crate::Envelope> = serde_json::from_value(raw)?;
                scrub(&mut stored, id);
                current.staged = stored.iter().filter(|e| !e.rows().is_empty()).count();
                commit.guard(crate::INBOX, &key, pending.revision).put(
                    crate::INBOX,
                    &key,
                    serde_json::to_value(stored)?,
                );
            }
            let mut after = None;
            loop {
                let prefix = current.inbox_prefix();
                let store = self.reactor.store();
                let parts = store
                    .scan(crate::INBOX, &prefix, after.as_deref(), 8)
                    .await?;
                let Some(last) = parts.last() else { break };
                after = Some(last.key.clone());
                for part in parts {
                    self.scrub_part(part, id).await?;
                }
            }
            current.outbox.retain(|p| p.id != id || p.marker);
            current
                .dead_letters
                .retain(|d| d.document_id != id || d.error_type == "MARKER_REFUSED");
            current.catch_up.remove(id);
            current.quarantined.remove(id);
            current.rejected.remove(id);
            current.unconfirmed.forget(id);
            self.discard(&current, id).await?;
            self.save(&mut current, commit).await?;
        }
        Ok(())
    }
    /// Another server can process the part at the same time, and removes it.
    async fn scrub_part(&self, part: ph_store::Entry, id: &str) -> Result<()> {
        let store = self.reactor.store();
        let (key, mut revision, mut value) = (part.key, part.revision, Some(part.value));
        while let Some(found) = value {
            let mut stored: crate::inbox::Part = unpack(found)?;
            if !scrub(&mut stored.envelopes, id) {
                break;
            }
            let mut batch = ph_store::Commit::default();
            batch.guard(crate::INBOX, &key, revision);
            batch.put(crate::INBOX, &key, pack(&stored)?);
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => {}
                result => return result.map(drop).map_err(Into::into),
            }
            let record = store.get(crate::INBOX, &key).await?;
            (revision, value) = (record.revision, record.value);
        }
        Ok(())
    }
}

/// Remove the rows of a document. Tells whether there were any.
fn scrub(envelopes: &mut [crate::Envelope], id: &str) -> bool {
    let mut found = false;
    for envelope in envelopes {
        if let Some(rows) = &mut envelope.operations {
            let before = rows.len();
            rows.retain(|row| row.context.document_id != id);
            found |= rows.len() < before;
            if rows.is_empty() {
                envelope.kind = crate::EnvelopeType::Ack;
            }
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use crate::{Access, Remote, SyncManager};
    use anyhow::Result;
    use ph_reactor::{Reactor, Subject};
    use ph_sdk::{Client, Propagation};
    use std::{
        collections::BTreeSet,
        sync::{Arc, RwLock},
        time::Duration,
    };

    /// The documents whose permissions are gone.
    #[derive(Default)]
    struct Gone(RwLock<BTreeSet<String>>);
    impl Access for Gone {
        fn read(&self, _: &Subject, id: &str) -> bool {
            !self.0.read().is_ok_and(|ids| ids.contains(id))
        }
        fn write(&self, actor: &Subject, id: &str, _: &str) -> bool {
            self.read(actor, id)
        }
    }

    /// The queue has room for few markers, and the peer learns later to take
    /// them. By then nothing else says that it had the documents.
    #[tokio::test]
    async fn a_channel_remembers_the_erased_documents_of_its_peer() -> Result<()> {
        let node = || anyhow::Ok(SyncManager::new(Reactor::memory(ph_examples::registry()?)?));
        let gone = Arc::new(Gone::default());
        let mut hub = node()?.with_access(gone.clone());
        hub.max_buffered = 2;
        let (source, client) = (
            hub.peer(Subject::default()),
            Client::new(hub.reactor.clone()),
        );
        let drive = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let mut files = vec![];
        for name in ["a", "b", "c", "d", "e"] {
            let file = client.drive(&drive);
            let file = file.create(ph_examples::SPRINT, name, None).await?;
            files.push(file.key());
        }
        let peer = node()?;
        let remote = Remote::drive("laptop", &drive.document_id);
        let time = Duration::from_secs(20);
        peer.sync(&remote, &source, time).await?;
        for file in &files {
            assert!(peer.reactor.local().get(file).await?.is_some());
            client.delete(file, Propagation::Orphan).await?;
        }
        peer.sync(&remote, &source, time).await?;
        for file in &files {
            let id = &file.document_id;
            hub.reactor.purge(id).await?;
            gone.0.write().expect("a set").insert(id.clone());
        }
        peer.sync(&remote, &source, time).await?;
        for file in &files {
            let waiting = hub.marker_pending(&file.document_id).await?;
            assert_eq!(waiting[0].state, "held");
        }

        let peer = peer.with_purge_authorities([hub.reactor.identity().did().into()])?;
        let is_purged = async |id: &str| peer.reactor.store().is_purged(id).await;
        for file in &files {
            while !is_purged(&file.document_id).await? {
                peer.sync(&remote, &source, time).await?;
            }
        }
        peer.sync(&remote, &source, time).await?;
        for file in &files {
            assert!(hub.marker_pending(&file.document_id).await?.is_empty());
        }
        Ok(())
    }
}
