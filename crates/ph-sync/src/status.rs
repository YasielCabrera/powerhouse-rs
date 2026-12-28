//! What a user sees about each document that this side replicates.
use crate::{Channel, Envelope, INBOX, Role, SyncManager, inbox::Part, received::unpack};
use anyhow::Result;
use ph_reactor::DocumentKey;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

/// The names and the order of precedence are those of TypeScript.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SyncStatus {
    Synced,
    Outgoing,
    Incoming,
    OutgoingAndIncoming,
    Error,
}

#[derive(Default)]
struct Mail {
    outgoing: BTreeSet<String>,
    incoming: BTreeSet<String>,
    failed: BTreeSet<String>,
}

impl SyncManager {
    /// The status of each document of these requested channels together. An
    /// edit counts as outgoing until each peer confirmed it, also when no
    /// exchange has seen the edit yet. A document that a peer cannot receive
    /// is outgoing too. This only reads, so it can run during an exchange.
    pub async fn statuses(&self, ids: &[String]) -> Result<BTreeMap<String, SyncStatus>> {
        self.read_statuses(ids, None).await
    }
    /// The same for these documents alone, which the caller knows to be in the
    /// collection of the channels. The work does not grow with the collection.
    /// So a document that left it, or that the peer cannot get anymore, keeps
    /// its status until the next exchange.
    pub async fn statuses_of(
        &self,
        ids: &[String],
        documents: &BTreeSet<String>,
    ) -> Result<BTreeMap<String, SyncStatus>> {
        let mut all = self.read_statuses(ids, Some(documents)).await?;
        all.retain(|id, _| documents.contains(id));
        Ok(all)
    }
    async fn read_statuses(
        &self,
        ids: &[String],
        documents: Option<&BTreeSet<String>>,
    ) -> Result<BTreeMap<String, SyncStatus>> {
        let mut known = BTreeSet::new();
        let mut mail = Mail::default();
        for id in ids {
            if let (_, Some(channel)) = self.maybe(Role::Request, id).await? {
                self.collect(channel, documents, &mut known, &mut mail)
                    .await?;
            }
        }
        let Mail {
            outgoing,
            incoming,
            failed,
        } = mail;
        known.extend(outgoing.iter().chain(&incoming).chain(&failed).cloned());
        let status = |id: &String| match (outgoing.contains(id), incoming.contains(id)) {
            _ if failed.contains(id) => SyncStatus::Error,
            (true, true) => SyncStatus::OutgoingAndIncoming,
            (true, false) => SyncStatus::Outgoing,
            (false, true) => SyncStatus::Incoming,
            (false, false) => SyncStatus::Synced,
        };
        Ok(known
            .into_iter()
            .map(|id| {
                let status = status(&id);
                (id, status)
            })
            .collect())
    }
    async fn collect(
        &self,
        mut ch: Channel,
        documents: Option<&BTreeSet<String>>,
        known: &mut BTreeSet<String>,
        mail: &mut Mail,
    ) -> Result<()> {
        // Taken out, because the next step deletes the rows of a purged one.
        mail.failed
            .extend(std::mem::take(&mut ch.quarantined).into_keys());
        if ch.staged > 0 {
            self.staged(&ch, &mut mail.incoming).await?;
        }
        let mut behind = true;
        if documents.is_none() {
            // Nothing saves this copy, so the channel stays as it is.
            let head = self.derive_pending(&mut ch).await?;
            // With room in the queue, this found every operation.
            behind = ch.progress.scanned < head;
        }
        let letters = ch.dead_letters.iter().map(|d| &d.document_id);
        // Only a limited number of dead letters is kept.
        mail.failed
            .extend(letters.chain(ch.rejected.keys()).cloned());
        let queued = ch.outbox.iter().map(|p| &p.id);
        let queued = queued.chain(ch.unconfirmed.documents());
        mail.outgoing.extend(queued.cloned());
        let holds = self.holds_of(&ch).await?;
        mail.outgoing
            .extend(holds.into_iter().map(|hold| hold.document_id));
        let (mut ids, visible) = (vec![], ch.visible.clone());
        match documents {
            None => ids.extend(visible.keys()),
            Some(documents) => {
                let (old, new) = documents.iter().partition(|id| visible.contains_key(*id));
                ids = old;
                let new = self.unseen(&ch, new).await?;
                known.extend(new.iter().cloned());
                mail.outgoing.extend(new);
            }
        }
        for id in ids {
            known.insert(id.clone());
            let open = behind || ch.catch_up.contains_key(id);
            if open && !mail.outgoing.contains(id) && self.unsent(&ch, id).await? {
                mail.outgoing.insert(id.clone());
            }
        }
        Ok(())
    }
    /// The documents that the next exchange adds to the channel.
    async fn unseen(&self, ch: &Channel, ids: Vec<&String>) -> Result<Vec<String>> {
        let selected = &ch.filter.document_id;
        let ids = ids.into_iter().filter(|id| {
            (selected.is_empty() || selected.contains(id)) && !ch.rejected.contains_key(*id)
        });
        let keys: Vec<_> = ids
            .map(|id| DocumentKey::new(id, &ch.filter.branch))
            .collect();
        let view = self.reactor.view(ch.owner.clone());
        let found = view.replication_bases(&keys).await?;
        let found = found.into_iter().filter(|(_, basis)| basis.transferable);
        Ok(found.map(|(key, _)| key.document_id).collect())
    }
    /// Whether a document has operations that this process did not queue yet.
    async fn unsent(&self, ch: &Channel, id: &str) -> Result<bool> {
        const PAGE: u32 = 64;
        let scanned = ch.progress.scanned;
        let mut after = ch.catch_up.get(id).copied().unwrap_or(scanned);
        loop {
            let store = self.reactor.store();
            let events = store.document(id, &ch.filter.branch, after, PAGE).await?;
            for event in &events {
                if ch.sends(event)? {
                    return Ok(true);
                }
                after = event.ordinal;
            }
            if events.len() < PAGE as usize {
                return Ok(false);
            }
        }
    }
    /// The documents of a received page that is not processed yet.
    async fn staged(&self, ch: &Channel, ids: &mut BTreeSet<String>) -> Result<()> {
        let mut add = |envelopes: Vec<Envelope>| {
            let rows = envelopes.iter().flat_map(Envelope::rows);
            ids.extend(rows.map(|row| row.context.document_id.clone()));
        };
        let store = self.reactor.store();
        let prefix = ch.inbox_prefix();
        if let Some(page) = store.get(INBOX, &ch.storage_key()).await?.value {
            add(serde_json::from_value(page).unwrap_or_default());
        }
        if ch.parts == 0 {
            return Ok(());
        }
        if let Some(keys) = ch.inbox_keys() {
            for key in keys {
                let part = store.get(INBOX, &key).await?.value;
                if let Some(Ok(part)) = part.map(unpack::<Part>) {
                    add(part.envelopes);
                }
            }
            return Ok(());
        }
        let mut after = None;
        while let Some(part) = store.scan(INBOX, &prefix, after.as_deref(), 1).await?.pop() {
            if let Ok(part) = unpack::<Part>(part.value) {
                add(part.envelopes);
            }
            after = Some(part.key);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Poll, Remote, Transport};
    use ph_reactor::{Reactor, Subject};
    use std::time::Duration;

    fn app() -> Result<(ph_sdk::Client, SyncManager)> {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        Ok((reactor.clone().into(), SyncManager::new(reactor)))
    }

    #[tokio::test]
    async fn edits_that_do_not_fit_in_the_queue_are_outgoing() -> Result<()> {
        let (_, server) = app()?;
        let peer = server.peer(Subject::default());
        let (client, mut sync) = app()?;
        let drive = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let hub = client.drive(&drive);
        let mut sprints = vec![];
        for name in ["Busy", "Behind", "Idle"] {
            sprints.push(hub.create(ph_examples::SPRINT, name, None).await?.key());
        }
        let remote = Remote::drive("laptop", &drive.document_id);
        sync.sync(&remote, &peer, Duration::from_secs(10)).await?;
        sync.max_buffered = 4;
        for n in 0..80 {
            client.rename(&sprints[0], &format!("Name {n}")).await?;
        }
        client.rename(&sprints[1], "Behind them").await?;
        let all = sync.statuses(&["laptop".into()]).await?;
        let status = |n: usize| all[&sprints[n].document_id];
        assert_eq!(status(0), SyncStatus::Outgoing);
        assert_eq!(status(1), SyncStatus::Outgoing);
        assert_eq!(status(2), SyncStatus::Synced);
        let two = [0, 2].map(|n| sprints[n].document_id.clone()).into();
        let some = sync.statuses_of(&["laptop".into()], &two).await?;
        assert_eq!(some.len(), 2);
        assert!(some.iter().all(|(id, status)| all[id] == *status));
        Ok(())
    }

    #[tokio::test]
    async fn a_received_page_is_incoming_until_it_is_processed() -> Result<()> {
        let ((host, server), (client, sync)) = (app()?, app()?);
        let peer = server.peer(Subject::default());
        let drive = host.create_named(ph_examples::DRIVE, "Hub").await?.key();
        let remote = Remote::drive("laptop", &drive.document_id);
        sync.sync(&remote, &peer, Duration::from_secs(10)).await?;
        host.rename(&drive, "Renamed").await?;

        let mut channel = sync.load(Role::Request, "laptop").await?;
        let poll = Poll {
            channel_id: "laptop".into(),
            outbox_ack: channel.progress.processed,
            outbox_latest: channel.progress.seen,
            manifest_revision: Some(sync.manifest().revision.clone()),
            refusals: None,
        };
        let page = peer.poll(poll).await?;
        sync.stage(&mut channel, &page.envelopes).await?;
        let status = async || {
            let all = sync.statuses(&["laptop".into()]).await?;
            anyhow::Ok(all[&drive.document_id])
        };
        assert_eq!(status().await?, SyncStatus::Incoming);
        client.rename(&drive, "Both").await?;
        assert_eq!(status().await?, SyncStatus::OutgoingAndIncoming);
        sync.sync(&remote, &peer, Duration::from_secs(10)).await?;
        assert_eq!(status().await?, SyncStatus::Synced);
        Ok(())
    }
}
