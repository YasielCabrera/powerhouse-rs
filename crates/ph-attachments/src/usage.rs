//! Limits for the bytes of one account, of all callers without one, and of the
//! whole store. A file counts for the account that stored it first. The sums
//! change in the same commit as the metadata, so servers that share a store
//! cannot exceed a limit together.
use crate::{Error, HEADER, Header, OWNERS, Room as Of, Service, Status, claims::account};
use anyhow::{Context, Result};
use ph_sdk::Subject;
use ph_store::Commit;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};

const USAGE: &str = "attachments.usage";
const TOTAL: &str = "total";
/// The record that says what the sums cover.
const COVER: &str = "cover";

/// The files that a server counts, by its limits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Files {
    #[default]
    None,
    /// Those of the callers without an account.
    Anonymous,
    All,
}
/// The sums have each of these files, whoever stored it. A server that leaves
/// one out notes this in the same commit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Cover {
    files: Files,
    /// Not yet, because a server still counts them.
    #[serde(default)]
    counting: bool,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Sum {
    bytes: u64,
}
#[derive(Serialize, Deserialize)]
struct Owner {
    account: String,
}
/// The bytes that uploads to this process have written so far.
pub(crate) type Uploading = Arc<Mutex<HashMap<String, u64>>>;

/// The room that one upload may use. The other uploads to this process count
/// from their first byte, so that they cannot fill a disk together.
pub(crate) struct Room {
    uploading: Uploading,
    limits: Vec<(String, u64, u64)>,
    taken: u64,
}
impl Room {
    pub fn take(&mut self, bytes: u64) -> Result<()> {
        if self.limits.is_empty() {
            return Ok(());
        }
        let mut uploading = self.uploading.lock().unwrap_or_else(|e| e.into_inner());
        self.taken += bytes;
        for (key, _, _) in &self.limits {
            *uploading.entry(key.clone()).or_default() += bytes;
        }
        for (key, limit, used) in &self.limits {
            if used.saturating_add(uploading[key]) > *limit {
                return Err(full(key, *limit));
            }
        }
        Ok(())
    }
}
impl Drop for Room {
    fn drop(&mut self) {
        let mut uploading = self.uploading.lock().unwrap_or_else(|e| e.into_inner());
        for (key, _, _) in &self.limits {
            if let Some(bytes) = uploading.get_mut(key) {
                *bytes -= self.taken;
                if *bytes == 0 {
                    uploading.remove(key);
                }
            }
        }
    }
}
fn full(key: &str, limit: u64) -> anyhow::Error {
    let of = if key == TOTAL {
        Of::Server
    } else if key == self::key(&nobody()) {
        Of::Anonymous
    } else {
        Of::Account
    };
    Error::StorageFull { of, limit }.into()
}
/// The account of everybody who has none.
fn nobody() -> String {
    account(&Subject::default())
}
fn key(account: &str) -> String {
    format!("account/{account}")
}

impl Service {
    /// Whether a limit needs the bytes of this account. The one for callers
    /// without an account is on by default, and leaves the other files alone.
    pub(crate) fn counts_bytes(&self, account: Option<&str>) -> bool {
        self.max_account_bytes > 0
            || self.max_total_bytes > 0
            || self.max_anonymous_bytes > 0 && account == Some(&*nobody())
    }
    /// The files that this server counts.
    fn counted_files(&self) -> Files {
        if self.counts_bytes(None) {
            Files::All
        } else if self.max_anonymous_bytes > 0 {
            Files::Anonymous
        } else {
            Files::None
        }
    }
    /// The limits that apply to an account. The server's own account stores
    /// the files that peers sent, so only the total limits it.
    fn byte_limits(&self, user: &Subject) -> Vec<(String, u64)> {
        let mut limits = vec![];
        let account = account(user);
        let limit = match account == nobody() {
            true => self.max_anonymous_bytes,
            false => self.max_account_bytes,
        };
        if limit > 0 && *user != self.reactor.subject() {
            limits.push((key(&account), limit));
        }
        if self.max_total_bytes > 0 {
            limits.push((TOTAL.into(), self.max_total_bytes));
        }
        limits
    }
    pub(crate) async fn room(&self, user: &Subject) -> Result<Room> {
        let mut limits = vec![];
        for (key, limit) in self.byte_limits(user) {
            self.count_earlier().await?;
            let used = self.sum(&key).await?.1.bytes;
            if used >= limit {
                return Err(full(&key, limit));
            }
            limits.push((key, limit, used));
        }
        Ok(Room {
            uploading: self.uploading.clone(),
            limits,
            taken: 0,
        })
    }
    /// The bytes that an account can still store, next to others that are on
    /// their way for it and for the server. They must be enough for `wanted`.
    pub(crate) async fn rest(
        &self,
        user: &Subject,
        wanted: u64,
        (own, all): (u64, u64),
    ) -> Result<u64> {
        self.count_earlier().await?;
        let mut rest = u64::MAX;
        for (key, limit) in self.byte_limits(user) {
            let others = if key == TOTAL { all } else { own };
            let used = self.sum(&key).await?.1.bytes.saturating_add(others);
            let free = limit.saturating_sub(used);
            if free == 0 || wanted > free {
                return Err(full(&key, limit));
            }
            rest = rest.min(free);
        }
        Ok(rest)
    }
    async fn sum(&self, key: &str) -> Result<(u64, Sum)> {
        let record = self.reactor.store().get(USAGE, key).await?;
        let sum = record.value.map(serde_json::from_value).transpose()?;
        Ok((record.revision, sum.unwrap_or_default()))
    }
    /// Count a file that becomes available for its account.
    pub(crate) async fn count(
        &self,
        batch: &mut Commit,
        user: &Subject,
        header: &Header,
    ) -> Result<()> {
        let account = account(user);
        batch.put(OWNERS, &header.hash, json!({"account":account}));
        let limits: BTreeMap<_, _> = self.byte_limits(user).into_iter().collect();
        let bytes = header.size_bytes;
        for (key, sum) in self
            .add(batch, Some(&account), |sum| sum.saturating_add(bytes))
            .await?
        {
            if let Some(limit) = limits.get(&key).filter(|limit| sum > **limit) {
                return Err(full(&key, *limit));
            }
        }
        Ok(())
    }
    /// Count a file for its earlier account, also above a limit.
    pub(crate) async fn recover(&self, batch: &mut Commit, header: &Header) -> Result<()> {
        self.change(batch, header, |sum| sum.saturating_add(header.size_bytes))
            .await
    }
    /// Take a file that is no longer available out of the sums.
    pub(crate) async fn discount(&self, batch: &mut Commit, header: &Header) -> Result<()> {
        self.change(batch, header, |sum| sum.saturating_sub(header.size_bytes))
            .await
    }
    async fn change(
        &self,
        batch: &mut Commit,
        header: &Header,
        change: impl Fn(u64) -> u64,
    ) -> Result<()> {
        let owner = self.reactor.store().get(OWNERS, &header.hash).await?.value;
        let owner: Option<Owner> = owner.map(serde_json::from_value).transpose()?;
        let account = owner.as_ref().map(|owner| owner.account.as_str());
        self.add(batch, account, change).await?;
        Ok(())
    }
    /// Change the sums for a file of this account. Returns them, or nothing if
    /// no limit of this server needs them.
    pub(crate) async fn add(
        &self,
        batch: &mut Commit,
        account: Option<&str>,
        change: impl Fn(u64) -> u64,
    ) -> Result<Vec<(String, u64)>> {
        if !self.counts_bytes(account) {
            self.leave_out(batch, account).await?;
            return Ok(vec![]);
        }
        self.count_earlier().await?;
        let mut sums = vec![];
        for key in account.map(key).into_iter().chain([TOTAL.to_owned()]) {
            let (revision, sum) = self.sum(&key).await?;
            let bytes = change(sum.bytes);
            batch
                .guard(USAGE, &key, revision)
                .put(USAGE, &key, json!(Sum { bytes }));
            sums.push((key, bytes));
        }
        Ok(sums)
    }
    async fn cover(&self) -> Result<(u64, Cover)> {
        let record = self.reactor.store().get(USAGE, COVER).await?;
        let cover = record.value.map(serde_json::from_value).transpose()?;
        Ok((record.revision, cover.unwrap_or_default()))
    }
    /// The sums do not get this change. The guard also stops it if another
    /// server began to count after this look.
    async fn leave_out(&self, batch: &mut Commit, account: Option<&str>) -> Result<()> {
        let (revision, cover) = self.cover().await?;
        batch.guard(USAGE, COVER, revision);
        let rest = match account == Some(&*nobody()) {
            true => Files::None,
            false => Files::Anonymous,
        };
        if cover.files > rest {
            let left = Cover {
                files: rest,
                ..cover
            };
            batch.put(USAGE, COVER, json!(left));
        }
        Ok(())
    }
    /// Count all files if the store does not have the sums that this process
    /// needs. Earlier versions, imports and servers without these limits do not
    /// keep them.
    async fn count_earlier(&self) -> Result<()> {
        let count = async {
            for _ in 0..16 {
                if self.recount().await? {
                    return Ok(());
                }
            }
            anyhow::bail!("attachment store busy")
        };
        self.counted.get_or_try_init(|| count).await?;
        Ok(())
    }
    /// False if a file was stored or removed meanwhile.
    async fn recount(&self) -> Result<bool> {
        let store = self.reactor.store();
        let (mut mark, cover) = self.cover().await?;
        let files = self.counted_files();
        let is_enough = cover.files >= files;
        if is_enough && !cover.counting {
            return Ok(true);
        }
        // Others can count at the same time, and the first one is enough.
        let files = if is_enough { cover.files } else { files };
        let note = Cover {
            files,
            counting: true,
        };
        if cover != note {
            // First of all, so that no server leaves a file out unseen.
            let mut batch = Commit::default();
            batch
                .guard(USAGE, COVER, mark)
                .put(USAGE, COVER, json!(note));
            mark = match store.commit(batch).await {
                Err(error) if error.is_conflict() => return Ok(false),
                receipt => receipt?.revisions.first().copied().context("no revision")?,
            };
        }
        let revision = store.get(USAGE, TOTAL).await?.revision;
        let mut before = BTreeMap::new();
        let mut after = None::<String>;
        loop {
            let page = store.scan(USAGE, "account/", after.as_deref(), 512).await?;
            after = page.last().map(|row| row.key.clone());
            let done = page.len() < 512;
            before.extend(page.into_iter().map(|row| (row.key, row.revision)));
            if done {
                break;
            }
        }
        let mut sums = BTreeMap::<String, Sum>::new();
        let mut after = None::<String>;
        loop {
            let page = store.scan(HEADER, "", after.as_deref(), 512).await?;
            let hashes: Vec<_> = page.iter().map(|row| row.key.as_str()).collect();
            let owners = store.lookup(OWNERS, &hashes).await?;
            let mut owners: BTreeMap<_, _> =
                owners.into_iter().map(|row| (row.key, row.value)).collect();
            for row in &page {
                let header: Header = serde_json::from_value(row.value.clone())?;
                if header.status != Status::Available {
                    continue;
                }
                sums.entry(TOTAL.into()).or_default().bytes += header.size_bytes;
                if let Some(owner) = owners.remove(&row.key) {
                    let owner: Owner = serde_json::from_value(owner)?;
                    sums.entry(key(&owner.account)).or_default().bytes += header.size_bytes;
                }
            }
            if page.len() < 512 {
                break;
            }
            after = page.last().map(|row| row.key.clone());
        }
        let mut batch = Commit::default();
        let total = sums.remove(TOTAL).unwrap_or_default();
        batch
            .guard(USAGE, TOTAL, revision)
            .put(USAGE, TOTAL, json!(total));
        let counting = false;
        batch
            .guard(USAGE, COVER, mark)
            .put(USAGE, COVER, json!(Cover { files, counting }));
        for (key, revision) in before {
            batch.guard(USAGE, &key, revision);
            if !sums.contains_key(&key) {
                batch.delete(USAGE, &key);
            }
        }
        for (key, sum) in sums {
            batch.put(USAGE, key, json!(sum));
        }
        match store.commit(batch).await {
            Err(error) if error.is_conflict() => Ok(false),
            result => {
                result.context("could not count the attachments")?;
                Ok(true)
            }
        }
    }
}
