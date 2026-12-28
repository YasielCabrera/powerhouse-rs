//! Which erasures this side takes from a peer.
use crate::{Channel, Role, Row, SyncManager};
use anyhow::Result;
use ph_reactor::PurgeRecord;
use ph_wire::Action;
use std::sync::Arc;

impl SyncManager {
    /// For an app of a person: take the erasures of each server that it
    /// connects to, for the documents that this server shares. A server names
    /// the keys that it trusts instead, see `with_purge_authorities`.
    pub fn follow_erasures(mut self) -> Self {
        self.follows = true;
        let mut manifest = (*self.manifest).clone();
        manifest.protocols.insert("document-purge".into(), vec![1]);
        manifest.features.insert("marker-refusal".into(), vec![1]);
        manifest.refresh();
        self.manifest = Arc::new(manifest);
        self
    }
    /// Whether the other side of this channel is a server whose erasures count.
    pub(crate) fn follows(&self, ch: &Channel) -> bool {
        self.follows && ch.role == Role::Request
    }
    pub(crate) fn is_authority(&self, action: &Action) -> bool {
        let signer = action.signer_key();
        signer.is_some_and(|key| self.purge_authorities.contains(key))
    }
    /// `already` means that this store erased the document before.
    pub(crate) async fn accept_marker(
        &self,
        ch: &mut Channel,
        marker: &Row,
        already: bool,
    ) -> Result<PurgeRecord> {
        let id = &marker.context.document_id;
        let (operation, channel) = (&marker.operation, ch.storage_key());
        let reactor = &self.reactor;
        let follows = self.follows(ch) && !self.is_authority(&operation.action);
        let is_drive = follows && *id == ch.drive;
        // The links of the drive go with it, and the erasures of its documents
        // can come later.
        let below = match is_drive {
            true => reactor.ever_below(id).await?,
            false => Default::default(),
        };
        let record = if already {
            // This erases nothing more, so any signer will do.
            let signer = operation.action.signer_key();
            let signer = signer.map(str::to_owned).into_iter().collect();
            reactor
                .accept_marker(id, operation, &channel, &ch.drive, &signer)
                .await?
        } else if follows {
            self.recall_created(std::slice::from_mut(ch), &[id.as_str()])
                .await?;
            let known = ch.visible.contains_key(id) || ch.created.contains(id);
            reactor
                .follow_marker(id, operation, &channel, &ch.drive, known)
                .await?
        } else {
            let trusted = &self.purge_authorities;
            reactor
                .accept_marker(id, operation, &channel, &ch.drive, trusted)
                .await?
        };
        if is_drive {
            ch.created.extend(ch.visible.keys().cloned());
            ch.created.extend(below);
        }
        Ok(record)
    }
}
