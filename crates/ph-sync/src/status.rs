//! What a user sees about each document that this side replicates.
use crate::{Channel, Envelope, INBOX, Role, SyncManager, inbox::Part};
use anyhow::Result;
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
        let mut known = BTreeSet::new();
        let mut mail = Mail::default();
        for id in ids {
            if let (_, Some(channel)) = self.maybe(Role::Request, id).await? {
                self.collect(channel, &mut known, &mut mail).await?;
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
        known: &mut BTreeSet<String>,
        mail: &mut Mail,
    ) -> Result<()> {
        // Taken out, because the next step deletes the rows of a purged one.
        mail.failed
            .extend(std::mem::take(&mut ch.quarantined).into_keys());
        if ch.staged > 0 {
            self.staged(&ch, &mut mail.incoming).await?;
        }
        // Nothing saves this copy, so the channel stays as it is.
        self.derive_pending(&mut ch).await?;
        let letters = ch.dead_letters.iter().map(|d| &d.document_id);
        // Only a limited number of dead letters is kept.
        mail.failed
            .extend(letters.chain(ch.rejected.keys()).cloned());
        let queued = ch.outbox.iter().map(|p| &p.id);
        let queued = queued.chain(ch.unconfirmed.documents());
        mail.outgoing.extend(queued.chain(ch.holds.keys()).cloned());
        for id in ch.visible.keys() {
            known.insert(id.clone());
            if !mail.outgoing.contains(id) && self.unsent(&ch, id).await? {
                mail.outgoing.insert(id.clone());
            }
        }
        Ok(())
    }
    /// Whether a document has operations that did not fit in the queue.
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
        let mut after = None;
        while let Some(part) = store.scan(INBOX, &prefix, after.as_deref(), 1).await?.pop() {
            if let Ok(part) = serde_json::from_value::<Part>(part.value) {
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
