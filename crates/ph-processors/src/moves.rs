//! A drive moves to another object of its server. Its processors there go on
//! behind the last operation that they got here, so that none comes twice.
use crate::{
    Commit, Result, Runner, Value,
    drives::lock,
    json,
    records::{DRIVES, Drive, new_run, prefix, put_drive},
};
use anyhow::ensure;
use ph_wire::Fault;
use serde::{Deserialize, Serialize};

/// Behind every operation, until the documents of the drive are there.
const LATER: u64 = i64::MAX as u64;

/// What the processors of a factory know about a drive.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DrivePlace {
    pub factory: String,
    drive: Value,
}
/// Where the processors of a drive that arrives go on.
#[derive(Clone, Copy, Debug)]
pub enum Arrival {
    /// They get nothing yet.
    Waits,
    /// The operations of the drive are in the log after `from` and up to
    /// `through`. The processors had all of them.
    Complete { from: u64, through: u64 },
}

impl Runner {
    /// The place of a drive whose processors got everything up to `through`.
    /// `Err` with a reason if they cannot, and `Ok(None)` if they are not there
    /// yet.
    pub async fn place_of_drive(
        &self,
        drive: &str,
        through: u64,
    ) -> Result<Option<Option<DrivePlace>>> {
        if self.processor.factory()?.is_none() {
            return Ok(Some(None));
        }
        let checkpoint = self.checkpoint().await?;
        let mut drives = self.drives(&checkpoint).await?.drives;
        let found = drives.remove(drive);
        if let Some(found) = &found {
            let mut errors = found.records.values().map(|record| &record.error);
            let failure = found.failure.as_ref();
            let failure = failure.or_else(|| errors.find_map(Option::as_ref));
            if let Some(failure) = failure {
                return Err(Fault::BAD_USER_INPUT
                    .because(format!(
                        "The processor {} of this drive failed: {}. Repair it and use inspectionRetryProcessor first.",
                        self.name(),
                        failure.message
                    ))
                    .into());
            }
        }
        let rests = |drive: &Drive| {
            drive.joined.is_none()
                && drive.removal.is_none()
                && drive.owed.is_empty()
                && drive.records.values().all(|record| {
                    record.owed.is_empty() && record.ordinal(checkpoint.ordinal) >= through
                })
        };
        if checkpoint.ordinal < through || !found.as_ref().is_none_or(rests) {
            self.wake();
            return Ok(None);
        }
        Ok(Some(found.map(|found| DrivePlace {
            factory: self.name().to_owned(),
            drive: json!(found),
        })))
    }
    /// Whether this factory has processors for the drive.
    pub async fn serves_drive(&self, drive: &str) -> Result<bool> {
        let records = self.records().await?;
        Ok(records.iter().any(|record| record.drive_id == drive))
    }
    /// Take the place of a drive from another object. This can be repeated.
    pub async fn take_drive(&self, place: &DrivePlace, arrival: Arrival) -> Result<()> {
        ensure!(
            place.factory == self.name(),
            "the place has another factory"
        );
        let mut drive: Drive = serde_json::from_value(place.drive.clone())?;
        let (first, cursor) = match arrival {
            Arrival::Waits => (0, LATER),
            Arrival::Complete { from, through } => (from, through),
        };
        // Every number of the log is another one here.
        drive.created = first + 1;
        drive.before = None;
        drive.earlier = false;
        for record in drive.records.values_mut() {
            record.floor = if record.floor == 0 { 0 } else { first };
            record.run_from = record.floor;
            record.before = None;
            record.cursor = Some(cursor);
            record.born = cursor;
            record.run = new_run();
        }
        let key = drive.id.clone();
        self.change_drive(&key, Some(drive)).await
    }
    /// The drive is in another object now. Its processors here just end.
    pub async fn forget_drive(&self, drive: &str) -> Result<()> {
        let stored = async || -> Result<bool> {
            let key = format!("{}{drive}", prefix(self.name()));
            let row = self.reactor.store().get(DRIVES, &key).await?;
            Ok(row.value.is_some())
        };
        if self.processor.factory()?.is_none() || !stored().await? {
            return Ok(());
        }
        self.change_drive(drive, None).await
    }
    async fn change_drive(&self, key: &str, drive: Option<Drive>) -> Result<()> {
        let _exclusive = self.exclusive.lock().await;
        let mut lease = self.acquire().await?;
        let changed = async {
            let (mut revision, mut cp, _) = self.enter(&mut lease).await?;
            let old = self.converted_drives(&mut lease, &mut revision, &mut cp);
            let old = old.await?.remove(key);
            let mut batch = Commit::default();
            let prefix = prefix(self.name());
            match drive {
                Some(mut drive) => put_drive(&mut batch, &prefix, key, &mut drive),
                None => {
                    batch.delete(DRIVES, format!("{prefix}{key}"));
                }
            }
            for (slot, _) in old.iter().flat_map(|old| &old.records) {
                let id = old.as_ref().map(|old| old.processor_id(self.name(), slot));
                self.forget_timing(&id.unwrap_or_default());
            }
            self.persist(&mut lease, &mut revision, &cp, batch).await
        }
        .await;
        let release = self.reactor.store().release_lease(&lease).await;
        changed?;
        release?;
        let mut sessions = lock(&self.sessions);
        sessions.reopen(key);
        drop(sessions);
        self.wake();
        Ok(())
    }
}
