//! The channels of each drive, for a question about one drive. A server keeps
//! the channels of many clients, and most have another drive.
use crate::{Channel, STATE, SyncManager};
use anyhow::Result;
use ph_store::{Commit, lookup_around};
use serde_json::json;
use std::sync::atomic::Ordering::Relaxed;

/// One record for each channel, by its drive.
pub(crate) const DRIVES: &str = "sync.drive";
const PAGE: u32 = 256;

impl Channel {
    pub(crate) fn drive_key(&self) -> String {
        format!("{}\n{}", self.drive, self.storage_key())
    }
}
impl SyncManager {
    /// Whether each channel has its record. Only the pass of this start can tell
    /// it. An earlier version can have run before, and it adds channels without
    /// a record.
    pub(crate) fn drives_are_complete(&self, complete: bool) {
        self.drives.store(complete, Relaxed);
    }
    /// Add the channels of an earlier version.
    pub(crate) async fn list_drives(&self, channels: &[Channel]) -> Result<()> {
        let mut batch = Commit::default();
        for channel in channels.iter().filter(|ch| !ch.listed) {
            batch.put(DRIVES, channel.drive_key(), json!(true));
        }
        if !batch.changes.is_empty() {
            self.reactor.store().commit(batch).await?;
        }
        Ok(())
    }
    /// Whether a channel of this drive is like that.
    pub(crate) async fn any_of_drive(
        &self,
        drive: &str,
        is: impl Fn(&Channel) -> bool,
    ) -> Result<bool> {
        let mut any = false;
        let look = |channel: Channel| {
            any = is(&channel);
            !any
        };
        self.each_of_drive(drive, look).await?;
        Ok(any)
    }
    /// The states of the channels for this collection, without a look at those
    /// of other drives.
    pub async fn states_in(&self, collection: &str) -> Result<Vec<Channel>> {
        let (drive, _) = ph_drive::parse_collection(collection)?;
        let mut found = vec![];
        let look = |channel: Channel| {
            if channel.collection_id == collection {
                found.push(channel);
            }
            true
        };
        self.each_of_drive(drive, look).await?;
        self.recall_polls(&mut found);
        Ok(found)
    }
    /// Look at the channels of this drive until one gives false.
    async fn each_of_drive(
        &self,
        drive: &str,
        mut look: impl FnMut(Channel) -> bool,
    ) -> Result<()> {
        if !self.drives.load(Relaxed) {
            // This start did not see all channels yet.
            let all = self.states_where(|channel| channel.drive == drive).await?;
            all.into_iter().all(look);
            return Ok(());
        }
        let store = self.reactor.store();
        let prefix = format!("{drive}\n");
        let mut after: Option<String> = None;
        loop {
            let page = store.scan(DRIVES, &prefix, after.as_deref(), PAGE).await?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = Some(last.key.clone());
            let keys: Vec<_> = page
                .iter()
                .filter_map(|entry| entry.key.strip_prefix(&prefix))
                .collect();
            let (states, damaged) = lookup_around(store.as_ref(), STATE, &keys).await?;
            for channel in self.sound_states(states, damaged) {
                if channel.drive == drive && !look(channel) {
                    return Ok(());
                }
            }
        }
    }
}
