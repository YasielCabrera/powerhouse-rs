//! The channels of each drive, for a question about one drive. A server keeps
//! the channels of many clients, and most have another drive.
use crate::{Channel, STATE, SyncManager};
use anyhow::Result;
use ph_store::Commit;
use serde_json::json;
use std::sync::atomic::Ordering::Relaxed;

/// One record for each channel, by its drive.
pub(crate) const DRIVES: &str = "sync.drive";
/// Tells that every channel has its record. No drive has this key.
const COMPLETE: &str = "complete";
const PAGE: u32 = 256;

impl Channel {
    pub(crate) fn drive_key(&self) -> String {
        format!("{}\n{}", self.drive, self.storage_key())
    }
}
impl SyncManager {
    async fn drives_are_complete(&self) -> Result<bool> {
        if !self.drives.load(Relaxed) {
            let record = self.reactor.store().get(DRIVES, COMPLETE).await?;
            self.drives.store(record.value.is_some(), Relaxed);
        }
        Ok(self.drives.load(Relaxed))
    }
    /// Add the channels of an earlier version, page by page. `None` comes after
    /// the last page.
    pub(crate) async fn list_drives(&self, page: Option<&[Channel]>) -> Result<()> {
        let mut batch = Commit::default();
        match page {
            // An earlier version can have been here again after the last page.
            // It drops the field.
            Some(channels) => {
                for channel in channels.iter().filter(|ch| !ch.listed) {
                    batch.put(DRIVES, channel.drive_key(), json!(true));
                }
            }
            None if self.drives_are_complete().await? => {}
            None => {
                batch.put(DRIVES, COMPLETE, json!(true));
            }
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
        self.recall_exchanges(&mut found);
        Ok(found)
    }
    /// Look at the channels of this drive until one gives false.
    async fn each_of_drive(
        &self,
        drive: &str,
        mut look: impl FnMut(Channel) -> bool,
    ) -> Result<()> {
        if !self.drives_are_complete().await? {
            // A start did not see all channels yet.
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
            for entry in store.lookup(STATE, &keys).await? {
                let channel = Channel::stored(entry)?;
                if channel.drive == drive && !look(channel) {
                    return Ok(());
                }
            }
        }
    }
}
