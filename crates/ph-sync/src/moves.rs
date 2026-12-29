//! A drive moves to another object of its server. Its peers register there
//! again and compare their operations, so no channel moves.
use crate::{CREATED, Role, SyncManager, unchecked::Unchecked};
use anyhow::{Result, ensure};
use ph_wire::Fault;
use std::collections::BTreeSet;

/// The name of the door of [`ph_reactor::Reactor::enter`] for the operations
/// that peers send to this drive. No document has it.
pub fn door(drive: &str) -> String {
    format!("sync\u{1}{drive}")
}
/// What the channels of a drive tell before it moves.
#[derive(Debug, Default)]
pub struct Peers {
    /// Received operations are not in the documents yet.
    pub busy: bool,
    /// Documents that a peer made for the drive.
    pub created: BTreeSet<String>,
}
impl SyncManager {
    /// This fails if something in a channel would get lost.
    pub async fn peers_of_drive(&self, drive: &str) -> Result<Peers> {
        let mut peers = Peers::default();
        for channel in self.every_state(|ch| ch.drive == drive).await? {
            ensure!(
                channel.role == Role::Serve,
                Fault::BAD_USER_INPUT.because(format!(
                    "This object gets the drive from another server, over {}. Such a drive cannot move. Remove it there or from the settings first.",
                    channel.name
                ))
            );
            let mut waiting = channel.quarantined.values();
            ensure!(
                !waiting.any(|entry| entry.unchecked.as_ref().is_some_and(Unchecked::asks)),
                Fault::BAD_USER_INPUT.because(format!(
                    "The server cannot check now who signed some operations of the sync peer {}. They wait here and go on by themselves when the sign-in service answers. Move the drive after that.",
                    channel.name
                ))
            );
            ensure!(
                channel.quarantined.is_empty(),
                Fault::BAD_USER_INPUT.because(format!(
                    "Received operations of the sync peer {} wait for a repair. Use syncRequeueDeadLetter or syncClearDeadLetter for them first.",
                    channel.name
                ))
            );
            peers.busy |= channel.staged > 0 || channel.parts > 0;
            let prefix = channel.created_key("");
            peers.created.extend(channel.created);
            let mut after = None;
            loop {
                let store = self.reactor.store();
                let page = store.scan(CREATED, &prefix, after.as_deref(), 512).await?;
                let Some(last) = page.last() else { break };
                after = Some(last.key.clone());
                let ids = page
                    .iter()
                    .filter_map(|entry| entry.key.strip_prefix(&prefix));
                peers.created.extend(ids.map(str::to_owned));
            }
        }
        Ok(peers)
    }
    /// Remove the channels of a drive that is in another object now.
    pub async fn forget_drive(&self, drive: &str) -> Result<()> {
        for channel in self.every_state(|ch| ch.drive == drive).await? {
            self.remove(channel.role, &channel.id).await?;
        }
        Ok(())
    }
}
