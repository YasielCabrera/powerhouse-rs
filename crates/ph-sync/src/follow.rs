//! Which erasures this side takes from a peer.
use crate::{Channel, Role, Row, SyncManager};
use anyhow::Result;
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
    pub(crate) async fn accept_marker(&self, ch: &mut Channel, marker: &Row) -> Result<()> {
        let id = &marker.context.document_id;
        let (operation, channel) = (&marker.operation, ch.storage_key());
        if !self.follows(ch) || self.is_authority(&operation.action) {
            let trusted = &self.purge_authorities;
            let accepted = self
                .reactor
                .accept_marker(id, operation, &channel, &ch.drive, trusted);
            return accepted.await.map(drop);
        }
        self.recall_created(std::slice::from_mut(ch), &[id.as_str()])
            .await?;
        let known = ch.visible.contains_key(id) || ch.created.contains(id);
        // The links of the drive go with it, and the erasures of its documents
        // can come later.
        let below = match *id == ch.drive {
            true => self.reactor.ever_below(id).await?,
            false => Default::default(),
        };
        let accepted = self
            .reactor
            .follow_marker(id, operation, &channel, &ch.drive, known);
        accepted.await?;
        if *id == ch.drive {
            ch.created.extend(ch.visible.keys().cloned());
            ch.created.extend(below);
        }
        Ok(())
    }
}
