//! Replace the master key of a store that no server uses. One commit encrypts
//! every value again and changes the key check, so the store always belongs to
//! exactly one key.
use crate::{CHECK, MasterKey, RECORDS, Row, SEALED, Vault, record_context};
use anyhow::{Context, Result, ensure};
use ph_store::{Commit, Store};
use serde::Serialize;
use serde_json::json;
use std::sync::Arc;

/// The result of a finished rotation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rotation {
    /// Values that this call encrypted again.
    pub values: usize,
    /// An earlier call had already encrypted the values.
    pub resumed: bool,
}
pub(crate) const RESUMED: Rotation = Rotation {
    values: 0,
    resumed: true,
};

pub(crate) async fn check(store: &dyn Store) -> Result<(Option<String>, u64)> {
    let row = store.get(CHECK, "master").await?;
    let check = row.value.map(serde_json::from_value).transpose()?;
    Ok((check, row.revision))
}

impl Vault {
    /// Replace the key in the store only. Repeating a finished call is safe.
    pub async fn rotate_to(
        store: Arc<dyn Store>,
        current: MasterKey,
        next: &MasterKey,
    ) -> Result<Rotation> {
        ensure!(
            current.check() != next.check(),
            "the new workflow master key is the current one"
        );
        if let (Some(check), _) = check(store.as_ref()).await?
            && next.verify(&check).is_ok()
        {
            return Ok(RESUMED);
        }
        let vault = Self::open(store, current).await?;
        let (_, revision) = check(vault.store.as_ref()).await?;
        let mut changes = Commit::default();
        changes
            .guard(CHECK, "master", revision)
            .put(CHECK, "master", json!(next.check()));
        let mut values = 0;
        for namespace in [RECORDS].into_iter().chain(SEALED) {
            values += vault.reseal(namespace, next, &mut changes).await?;
        }
        vault.store.commit(changes).await?;
        Ok(Rotation {
            values,
            resumed: false,
        })
    }

    async fn reseal(&self, space: &str, next: &MasterKey, changes: &mut Commit) -> Result<usize> {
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
                let value = self.key.open(text, &context).context(name)?;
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
