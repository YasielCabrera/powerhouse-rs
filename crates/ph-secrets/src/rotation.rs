//! Replace the master key. One commit encrypts every value again and changes
//! the key check, so the store always belongs to exactly one key. A server that
//! runs has both keys meanwhile, because a part of it can still store a value
//! that it encrypted before that commit.
use crate::{
    CHECK, Keys, MASTER_ENV, MasterKey, NEW_MASTER_ENV, RECORDS, Row, SEALED, Vault,
    record_context,
};
use anyhow::{Context, Result, bail, ensure};
use ph_store::{Commit, Store, StoreError};
use serde::Serialize;
use serde_json::json;
use std::sync::{Arc, PoisonError};

/// The check of the earlier key. It is there until no value needs that key.
const PREVIOUS: &str = "previous";
/// How often a change of another part of the server may be in the way.
const TRIES: usize = 16;

/// The result of a finished rotation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rotation {
    /// Values that this call encrypted again.
    pub values: usize,
    /// An earlier call had already encrypted the values.
    pub resumed: bool,
}
const SAME: &str = "the new workflow master key is the current one";
const BUSY: &str = "other changes were in the way each time. Try again";
pub(crate) const RESUMED: Rotation = Rotation {
    values: 0,
    resumed: true,
};

pub(crate) async fn check(store: &dyn Store) -> Result<(Option<String>, u64)> {
    let row = store.get(CHECK, "master").await?;
    let check = row.value.map(serde_json::from_value).transpose()?;
    Ok((check, row.revision))
}

/// Refuse a start that could not read every value.
pub(crate) async fn unfinished(store: &dyn Store, other: Option<&MasterKey>) -> Result<()> {
    let Some(previous) = store.get(CHECK, PREVIOUS).await?.value else {
        return Ok(());
    };
    let previous = previous.as_str().context("invalid workflow key metadata")?;
    ensure!(
        other.is_some_and(|key| key.verify(previous).is_ok()),
        "the change of the workflow master key is not at its end. Keep the earlier key in {MASTER_ENV} and the new one in {NEW_MASTER_ENV} until then"
    );
    Ok(())
}

impl Vault {
    /// Replace the key in the store only. Repeating a finished call is safe.
    pub async fn rotate_to(
        store: Arc<dyn Store>,
        current: MasterKey,
        next: &MasterKey,
    ) -> Result<Rotation> {
        ensure!(current.check() != next.check(), SAME);
        if let (Some(check), _) = check(store.as_ref()).await?
            && next.verify(&check).is_ok()
        {
            if store.get(CHECK, PREVIOUS).await?.value.is_none() {
                return Ok(RESUMED);
            }
            let next = next.duplicate();
            let vault = Self::open_with(store, current, Some(next)).await?;
            let values = vault.end_rotation().await?;
            return Ok(Rotation { values, ..RESUMED });
        }
        let vault = Self::open(store, current).await?;
        let (values, changes) = vault.reseal_all(next).await?;
        vault.store.commit(changes).await?;
        Ok(Rotation {
            values,
            resumed: false,
        })
    }
    async fn reseal_all(&self, next: &MasterKey) -> Result<(usize, Commit)> {
        let (_, revision) = check(self.store.as_ref()).await?;
        let mut changes = Commit::default();
        changes
            .guard(CHECK, "master", revision)
            .put(CHECK, "master", json!(next.check()));
        let mut values = 0;
        for namespace in [RECORDS].into_iter().chain(SEALED) {
            values += self.reseal(namespace, next, false, &mut changes).await?;
        }
        Ok((values, changes))
    }

    /// Change to the other key of [`Self::open_with`] while the server runs. All
    /// clones of this vault use the new key at once. Call [`Self::end_rotation`]
    /// when no other part of the server can hold a value of the earlier key.
    pub async fn begin_rotation(&self) -> Result<Rotation> {
        ensure!(
            self.store.shared().is_none(),
            "several servers can use this store, and each one has its own copy of the key. Stop them, and run `ph-rs workflow secrets rotate` without `--url`"
        );
        let keys = self.keys();
        if keys.changed {
            return Ok(RESUMED);
        }
        let next = keys.other.with_context(|| {
            format!("the server has no new workflow master key. Set {NEW_MASTER_ENV} to it, and start the server again")
        })?;
        ensure!(keys.current.check() != next.check(), SAME);
        for _ in 0..TRIES {
            let (values, mut changes) = self.reseal_all(&next).await?;
            changes.put(CHECK, PREVIOUS, json!(keys.current.check()));
            match self.store.commit(changes).await {
                Err(StoreError::Conflict(_)) => continue,
                result => result?,
            };
            *self.keys.write().unwrap_or_else(PoisonError::into_inner) = Keys {
                current: next,
                other: Some(keys.current),
                changed: true,
            };
            return Ok(Rotation {
                values,
                resumed: false,
            });
        }
        bail!(BUSY)
    }
    /// Encrypt again what came after [`Self::begin_rotation`] with the earlier
    /// key. Then the server no longer needs that key.
    pub async fn end_rotation(&self) -> Result<usize> {
        let keys = self.keys();
        ensure!(keys.changed, "the workflow master key did not change");
        for _ in 0..TRIES {
            let mut changes = Commit::default();
            let mut values = 0;
            for namespace in [RECORDS].into_iter().chain(SEALED) {
                values += self
                    .reseal(namespace, &keys.current, true, &mut changes)
                    .await?;
            }
            let previous = self.store.get(CHECK, PREVIOUS).await?;
            if previous.value.is_some() {
                changes
                    .guard(CHECK, PREVIOUS, previous.revision)
                    .delete(CHECK, PREVIOUS);
            } else if values == 0 {
                return Ok(0);
            }
            match self.store.commit(changes).await {
                Err(StoreError::Conflict(_)) => continue,
                result => result?,
            };
            return Ok(values);
        }
        bail!(BUSY)
    }

    /// `late` leaves out the values that this key opens already.
    async fn reseal(
        &self,
        space: &str,
        next: &MasterKey,
        late: bool,
        changes: &mut Commit,
    ) -> Result<usize> {
        let keys = self.keys();
        let mut after = None;
        let mut count = 0;
        loop {
            let page = self.store.scan(space, "", after.as_deref(), 256).await?;
            let Some(last) = page.last() else {
                return Ok(count);
            };
            after = Some(last.key.clone());
            for mut entry in page {
                let (field, context) = if space == RECORDS {
                    let row = Row::read(entry.value.clone(), &entry.key)?;
                    ("enc", serde_json::to_vec(&row.stat)?)
                } else {
                    ("sealed", record_context(space, &entry.key)?)
                };
                let name = format!("{space}/{}", entry.key);
                let text = match &entry.value[field] {
                    // A deleted secret keeps only its metadata.
                    serde_json::Value::Null if space == RECORDS => continue,
                    text => text.as_str().with_context(|| format!("invalid {name}"))?,
                };
                if late && next.open(text, &context).is_ok() {
                    continue;
                }
                let value = keys.open(text, &context).context(name)?;
                entry.value[field] = json!(next.seal(value.expose(), &context)?);
                changes.guard(space, &entry.key, entry.revision).put(
                    space,
                    &entry.key,
                    entry.value,
                );
                count += 1;
            }
        }
    }
}
