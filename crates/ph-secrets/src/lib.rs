//! Locally managed credentials for workflow execution and host settings.
//! Only SecretStat metadata should leave an authorized server.
#[cfg(not(target_arch = "wasm32"))]
mod files;
mod key;
mod rotation;
#[cfg(not(target_arch = "wasm32"))]
pub use files::HostKeys;
pub use key::{MasterKey, Value};
pub use rotation::Rotation;

use anyhow::{Context, Result, bail, ensure};
use chrono::{SecondsFormat, Utc};
use ph_store::{Commit, Store, StoreError};
use serde::{Deserialize, Serialize};
use serde_json::{from_value, json, to_value};
use std::sync::{Arc, PoisonError, RwLock};

/// The variable with the master key, as 64 hex characters.
pub const MASTER_ENV: &str = "PH_WORKFLOWS_SECRETS_MASTER_KEY";
/// The variable with the next key, during a change of the key.
pub const NEW_MASTER_ENV: &str = "PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY";
const RECORDS: &str = "host.secrets.v1.rows";
const SETTINGS: &str = "host.secrets.v1.settings";
const CHECK: &str = "host.secrets.v1.check";
/// The records of an OAuth connection and of a sign-in that is not finished.
pub const OAUTH_GRANTS: &str = "workflow.oauth.grant.v1";
pub const OAUTH_ATTEMPTS: &str = "workflow.oauth.attempt.v1";
/// What an unfinished workflow run still needs, but its history must not show.
pub const RUN_VALUES: &str = "workflow.run.values.v1";
/// The calls of a piece webhook that wait for their trigger.
pub const CALL_VALUES: &str = "workflow.call.values.v1";
/// Every namespace that `seal_record` accepts. A record holds the encrypted
/// text as `sealed`, so that a new master key can encrypt it again.
const SEALED: [&str; 4] = [OAUTH_GRANTS, OAUTH_ATTEMPTS, RUN_VALUES, CALL_VALUES];
const PREFIX: &str = "secret://v1:";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Status {
    Active,
    Deleted,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SecretStat {
    #[serde(rename = "ref")]
    pub reference: String,
    pub label: Option<String>,
    pub owner_id: Option<String>,
    pub created_by: Option<String>,
    pub version: u64,
    pub status: Status,
    pub created_at: String,
    pub updated_at: String,
}
impl SecretStat {
    pub fn owned_by(&self, owner: Option<&str>) -> bool {
        self.owner_id.as_deref() == owner
    }
    pub fn can_change(&self, actor: Option<&str>) -> bool {
        self.created_by == actor.map(str::to_lowercase)
    }
    fn new(owner: Option<&str>, label: Option<&str>, actor: Option<&str>) -> Result<Self> {
        ensure!(
            owner.is_none_or(|s| !s.is_empty()),
            "a secret needs an owning document"
        );
        let now = now();
        Ok(Self {
            reference: format!("{PREFIX}{}", key::random_id()),
            label: label.map(str::to_owned),
            owner_id: owner.map(str::to_owned),
            created_by: actor.map(str::to_lowercase),
            version: 1,
            status: Status::Active,
            created_at: now.clone(),
            updated_at: now,
        })
    }
    fn replace(&mut self, owner: Option<&str>, value: Option<&str>) -> Result<()> {
        ensure!(self.owned_by(owner), "secret owner mismatch");
        self.updated_at = now();
        if value.is_some() {
            ensure!(self.status == Status::Active, "secret was deleted");
            self.version = self
                .version
                .checked_add(1)
                .context("secret version overflow")?;
        } else {
            self.status = Status::Deleted;
        }
        Ok(())
    }
}

fn now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}
pub fn parse_ref(reference: &str) -> Result<&str> {
    let id = reference
        .strip_prefix(PREFIX)
        .context("invalid secret reference")?;
    ensure!(
        id.len() == 32
            && id
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "invalid secret reference"
    );
    Ok(id)
}

#[derive(Serialize, Deserialize)]
struct Row {
    stat: SecretStat,
    enc: Option<String>,
}
impl Row {
    fn read(record: serde_json::Value, id: &str) -> Result<Self> {
        let row: Self = from_value(record)?;
        ensure!(
            parse_ref(&row.stat.reference)? == id,
            "invalid secret binding"
        );
        Ok(row)
    }
    fn open(&self, keys: &Keys, owner: Option<&str>) -> Result<Value> {
        ensure!(self.stat.owned_by(owner), "secret owner mismatch");
        ensure!(self.stat.status == Status::Active, "secret was deleted");
        keys.open(
            self.enc.as_deref().context("missing encrypted value")?,
            &serde_json::to_vec(&self.stat)?,
        )
    }
}

fn record_context(namespace: &str, key: &str) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&("host-record/1", namespace, key))?)
}

/// The keys of this process. One of them belongs to the store.
#[derive(Clone)]
struct Keys {
    current: Arc<MasterKey>,
    /// The other one, during a change of the key. It opens what was encrypted
    /// before the change.
    other: Option<Arc<MasterKey>>,
    /// The current one is the new one.
    changed: bool,
}
impl Keys {
    fn open(&self, encoded: &str, context: &[u8]) -> Result<Value> {
        self.current.open(encoded, context).or_else(|error| {
            let other = self.other.as_ref();
            other.map_or(Err(error), |key| key.open(encoded, context))
        })
    }
}

/// Server-only. The store sees metadata and ciphertext only. No secret is
/// placed in a Reactor operation, event, package catalog or sync payload.
#[derive(Clone)]
pub struct Vault {
    store: Arc<dyn Store>,
    /// All clones change together.
    keys: Arc<RwLock<Keys>>,
    /// The store was closed at the start, so it does not know the key. The
    /// first secret after that tells it.
    unknown: bool,
}
impl Vault {
    fn keys(&self) -> Keys {
        let keys = self.keys.read();
        keys.unwrap_or_else(PoisonError::into_inner).clone()
    }
    /// Protect a private host record that must be committed atomically with
    /// another mutation. Distinct namespaces and keys bind the ciphertext
    /// to the intended row. This is disjoint from owner-facing secret refs.
    pub fn seal_record(&self, namespace: &str, key: &str, text: &str) -> Result<String> {
        ensure!(
            SEALED.contains(&namespace) && !key.is_empty(),
            "unknown secret record identity"
        );
        let context = record_context(namespace, key)?;
        self.keys().current.seal(text, &context)
    }
    pub fn open_record(&self, namespace: &str, key: &str, encoded: &str) -> Result<Value> {
        self.keys().open(encoded, &record_context(namespace, key)?)
    }
    pub async fn open(store: Arc<dyn Store>, key: MasterKey) -> Result<Self> {
        Self::open_with(store, key, None).await
    }
    /// Open with the one of both keys that belongs to the store. `next` is the
    /// one of [`Self::begin_rotation`].
    pub async fn open_with(
        store: Arc<dyn Store>,
        key: MasterKey,
        next: Option<MasterKey>,
    ) -> Result<Self> {
        let mut first = None;
        let check = store.get(CHECK, "master").await?;
        if check.value.is_none() {
            ensure!(
                check.revision == 0
                    && (store.scan(RECORDS, "", None, 1).await?.is_empty()
                        || store.get(CHECK, "master").await?.value.is_some()),
                "workflow master key check missing"
            );
            let mut init = Commit::default();
            init.guard(CHECK, "master", 0)
                .put(CHECK, "master", json!(key.check()));
            match store.commit(init).await {
                Err(StoreError::Conflict(_)) | Ok(_) => {}
                // It only reads, and it has no secret.
                Err(StoreError::Moved(_)) => first = Some(json!(key.check())),
                Err(e) => return Err(e.into()),
            }
        }
        let unknown = first.is_some();
        let check = store.get(CHECK, "master").await?.value.or(first);
        let check = check.context("workflow key missing")?;
        let check = check.as_str().context("invalid workflow key metadata")?;
        let changed = next.as_ref().is_some_and(|key| key.verify(check).is_ok());
        let (current, other) = match next {
            Some(next) if changed => (next, Some(key)),
            next => {
                key.verify(check)?;
                (key, next)
            }
        };
        rotation::unfinished(store.as_ref(), other.as_ref()).await?;
        let keys = Keys {
            current: Arc::new(current),
            other: other.map(Arc::new),
            changed,
        };
        Ok(Self {
            store,
            keys: Arc::new(keys.into()),
            unknown,
        })
    }
    fn stage(
        &self,
        changes: &mut Commit,
        stat: &SecretStat,
        revision: u64,
        value: Option<&str>,
    ) -> Result<()> {
        let id = parse_ref(&stat.reference)?;
        let context = serde_json::to_vec(stat)?;
        let enc = value
            .map(|text| self.keys().current.seal(text, &context))
            .transpose()?;
        if self.unknown {
            changes.put(CHECK, "master", json!(self.keys().current.check()));
        }
        changes.guard(RECORDS, id, revision).put(
            RECORDS,
            id,
            to_value(Row {
                stat: stat.clone(),
                enc,
            })?,
        );
        Ok(())
    }
    async fn row(&self, reference: &str) -> Result<(Row, u64)> {
        let id = parse_ref(reference)?;
        let record = self.store.get(RECORDS, id).await?;
        Ok((
            Row::read(record.value.context("secret not found")?, id)?,
            record.revision,
        ))
    }
    pub async fn create(
        &self,
        owner: Option<&str>,
        label: Option<&str>,
        actor: Option<&str>,
        value: &str,
    ) -> Result<SecretStat> {
        let stat = SecretStat::new(owner, label, actor)?;
        let mut changes = Commit::default();
        self.stage(&mut changes, &stat, 0, Some(value))?;
        self.store.commit(changes).await?;
        Ok(stat)
    }
    /// Rotate or delete only at the expected revision. This makes a stale
    /// settings form fail in preference to overwriting someone else's key.
    pub async fn update(
        &self,
        reference: &str,
        owner: Option<&str>,
        version: u64,
        value: Option<&str>,
    ) -> Result<SecretStat> {
        self.update_with(reference, owner, version, value, Commit::default())
            .await
    }
    /// The same, together with other changes of the host.
    pub async fn update_with(
        &self,
        reference: &str,
        owner: Option<&str>,
        version: u64,
        value: Option<&str>,
        mut changes: Commit,
    ) -> Result<SecretStat> {
        let (row, revision) = self.row(reference).await?;
        let mut stat = row.stat;
        if stat.owner_id.is_none()
            && let Some(label) = &stat.label
        {
            ensure!(
                self.pointer(label).await?.0.as_deref() != Some(reference),
                "use set() to change named host settings"
            );
        }
        ensure!(stat.version == version, "secret changed since it was read");
        stat.replace(owner, value)?;
        self.stage(&mut changes, &stat, revision, value)?;
        self.store.commit(changes).await?;
        Ok(stat)
    }
    pub async fn stat(&self, reference: &str) -> Result<SecretStat> {
        Ok(self.row(reference).await?.0.stat)
    }
    pub async fn get(&self, reference: &str, owner: Option<&str>) -> Result<Value> {
        self.row(reference).await?.0.open(&self.keys(), owner)
    }
    /// Use an exact owner. Host settings stay outside every document list.
    pub async fn list(&self, owner: Option<&str>) -> Result<Vec<SecretStat>> {
        self.metadata(|stat| stat.owned_by(owner)).await
    }
    /// Host rows are excluded even for callers with broad document access.
    pub async fn for_documents(&self, allowed: impl Fn(&str) -> bool) -> Result<Vec<SecretStat>> {
        self.metadata(|stat| stat.owner_id.as_deref().is_some_and(&allowed))
            .await
    }
    async fn metadata(&self, keep: impl Fn(&SecretStat) -> bool) -> Result<Vec<SecretStat>> {
        let mut rows = vec![];
        let mut after = None;
        loop {
            let page = self.store.scan(RECORDS, "", after.as_deref(), 256).await?;
            let done = page.len() < 256;
            for entry in page {
                let stat = Row::read(entry.value, &entry.key)?.stat;
                if keep(&stat) && stat.status == Status::Active {
                    rows.push(stat);
                }
                after = Some(entry.key);
            }
            if done {
                break;
            }
        }
        rows.sort_by(|a, b| (&b.created_at, &b.reference).cmp(&(&a.created_at, &a.reference)));
        Ok(rows)
    }
    async fn pointer(&self, label: &str) -> Result<(Option<String>, u64)> {
        let r = self.store.get(SETTINGS, label).await?;
        Ok((r.value.map(from_value).transpose()?, r.revision))
    }
    pub async fn setting(&self, label: &str) -> Result<Option<(SecretStat, Value)>> {
        let Some(reference) = self.pointer(label).await?.0 else {
            return Ok(None);
        };
        let (row, _) = self.row(&reference).await?;
        ensure!(
            row.stat.label.as_deref() == Some(label),
            "setting label mismatch"
        );
        if row.stat.status == Status::Deleted {
            return Ok(None);
        }
        let value = row.open(&self.keys(), None)?;
        Ok(Some((row.stat, value)))
    }
    /// Replace one host setting at a time. Create the index and its row in
    /// the same transaction. Concurrent writers never create orphan keys.
    pub async fn set(
        &self,
        label: &str,
        value: Option<&str>,
        actor: Option<&str>,
    ) -> Result<Option<SecretStat>> {
        for _ in 0..16 {
            let (reference, version) = self.pointer(label).await?;
            let (stat, revision) = if let Some(reference) = reference {
                let (row, revision) = self.row(&reference).await?;
                let mut stat = row.stat;
                ensure!(
                    stat.label.as_deref() == Some(label),
                    "setting label mismatch"
                );
                if stat.status == Status::Deleted {
                    continue;
                }
                stat.replace(None, value)?;
                (stat, revision)
            } else if value.is_some() {
                (SecretStat::new(None, Some(label), actor)?, 0)
            } else {
                return Ok(None);
            };
            let mut changes = Commit::default();
            changes.guard(SETTINGS, label, version);
            if value.is_some() {
                changes.put(SETTINGS, label, json!(stat.reference));
            } else {
                changes.delete(SETTINGS, label);
            }
            self.stage(&mut changes, &stat, revision, value)?;
            match self.store.commit(changes).await {
                Ok(_) => return Ok(value.map(|_| stat)),
                Err(StoreError::Conflict(_)) => continue,
                Err(e) => return Err(e.into()),
            }
        }
        bail!("concurrent host setting changes")
    }
}
