//! Replace the master key of a store that no server uses. One commit encrypts
//! every value again and changes the key check, so the store always belongs to
//! exactly one key. A new key file waits beside the current one until then.
use crate::{
    CHECK, MASTER_ENV, MasterKey, RECORDS, Row, SEALED, Vault,
    key::{FILE, Value},
    record_context,
};
use anyhow::{Context, Result, bail, ensure};
use ph_identity::LockedFile;
use ph_store::{Commit, Store};
use serde::Serialize;
use serde_json::json;
use std::{path::Path, sync::Arc};

/// The next key of a host that gets its current key from `MASTER_ENV`.
pub const NEW_MASTER_ENV: &str = "PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY";
const NEXT: &str = "secrets.key.next";

/// The result of a finished rotation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rotation {
    /// Values that this call encrypted again.
    pub values: usize,
    /// An earlier call had already encrypted the values.
    pub resumed: bool,
}
const RESUMED: Rotation = Rotation {
    values: 0,
    resumed: true,
};

async fn check(store: &dyn Store) -> Result<(Option<String>, u64)> {
    let row = store.get(CHECK, "master").await?;
    let check = row.value.map(serde_json::from_value).transpose()?;
    Ok((check, row.revision))
}

/// Select the key file that belongs to the store. Returns true if an earlier
/// rotation had changed the store.
async fn recover(store: &dyn Store, folder: &Path) -> Result<bool> {
    let (current, next) = (folder.join(FILE), folder.join(NEXT));
    if !next.exists() {
        return Ok(false);
    }
    let current = LockedFile::acquire(&current)?;
    let next = LockedFile::acquire(&next)?;
    let (Some(key), Some(check)) = (MasterKey::read(&next)?, check(store).await?.0) else {
        return Ok(false);
    };
    if key.verify(&check).is_ok() {
        key.write(&current)?;
        next.remove()?;
        return Ok(true);
    }
    // Without a match, one of them can be the only key of another store.
    let old = MasterKey::read(&current)?;
    ensure!(
        old.is_some_and(|key| key.verify(&check).is_ok()),
        "neither {FILE} nor {NEXT} in {} is the workflow master key of this store",
        folder.display()
    );
    next.remove()?;
    Ok(false)
}

fn variable(name: &str) -> Result<Option<Value>> {
    match std::env::var(name) {
        Ok(text) => Ok(Some(Value::new(text))),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(e) => Err(e).with_context(|| format!("read {name}")),
    }
}

impl Vault {
    /// Open with the key of this host, and finish an interrupted rotation.
    pub async fn load(store: Arc<dyn Store>, local: Option<&Path>, memory: bool) -> Result<Self> {
        if let Some(folder) = local.filter(|_| !memory)
            && variable(MASTER_ENV)?.is_none()
        {
            recover(store.as_ref(), folder).await?;
        }
        Self::open(store, MasterKey::load(local, memory)?).await
    }

    /// Replace the key of this host. The caller keeps every server away.
    /// `local` is the folder of the key file, as in `MasterKey::load`.
    pub async fn rotate(store: Arc<dyn Store>, local: Option<&Path>) -> Result<Rotation> {
        if let Some(current) = variable(MASTER_ENV)? {
            let next = variable(NEW_MASTER_ENV)?.with_context(|| {
                format!("{MASTER_ENV} holds the current key. Set {NEW_MASTER_ENV} to the new one")
            })?;
            return Self::rotate_to(
                store,
                MasterKey::from_hex(current.expose())?,
                &MasterKey::from_hex(next.expose()).context(NEW_MASTER_ENV)?,
            )
            .await;
        }
        let Some(folder) = local else {
            bail!("set {MASTER_ENV} to the current key and {NEW_MASTER_ENV} to the new one");
        };
        if recover(store.as_ref(), folder).await? {
            return Ok(RESUMED);
        }
        let path = folder.join(FILE);
        ensure!(
            path.is_file(),
            "there is no workflow master key at {}",
            path.display()
        );
        let current = MasterKey::file(&path)?;
        let next = MasterKey::generate();
        next.write(&LockedFile::acquire(&folder.join(NEXT))?)?;
        let result = Self::rotate_to(store.clone(), current, &next).await?;
        ensure!(
            recover(store.as_ref(), folder).await?,
            "the workflow master key did not change"
        );
        Ok(result)
    }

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OAUTH_ATTEMPTS, OAUTH_GRANTS};
    use ph_store::MemoryStore;

    /// More rows than one page, a named setting, a deleted secret and OAuth.
    async fn filled(folder: &Path) -> Result<(Arc<dyn Store>, Vec<String>)> {
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let vault = Vault::open(store.clone(), MasterKey::file(folder.join(FILE))?).await?;
        let mut references = vec![];
        for i in 0..300 {
            let value = format!("value {i}");
            let secret = vault.create(Some("doc"), None, None, &value).await?;
            references.push(secret.reference);
        }
        let gone = vault.create(Some("doc"), None, None, "gone").await?;
        vault.update(&gone.reference, Some("doc"), 1, None).await?;
        vault.set("setting", Some("named"), None).await?;
        let mut changes = Commit::default();
        for space in [OAUTH_GRANTS, OAUTH_ATTEMPTS] {
            let sealed = vault.seal_record(space, "row", space)?;
            changes.put(space, "row", json!({"sealed": sealed, "expires": 7}));
        }
        store.commit(changes).await?;
        Ok((store, references))
    }
    async fn readable(vault: &Vault, references: &[String]) -> Result<()> {
        for (i, reference) in references.iter().enumerate() {
            let value = vault.get(reference, Some("doc")).await?;
            assert_eq!(value.expose(), format!("value {i}"));
        }
        assert_eq!(vault.setting("setting").await?.unwrap().1.expose(), "named");
        for space in [OAUTH_GRANTS, OAUTH_ATTEMPTS] {
            let row = vault.store.get(space, "row").await?.value.unwrap();
            assert_eq!(row["expires"], 7);
            let text = vault.open_record(space, "row", row["sealed"].as_str().unwrap())?;
            assert_eq!(text.expose(), space);
        }
        Ok(())
    }
    /// Every encrypted text, by its place in the store.
    async fn encrypted(store: &dyn Store) -> Result<Vec<String>> {
        let mut found = vec![];
        for (space, field) in [
            (RECORDS, "enc"),
            (OAUTH_GRANTS, "sealed"),
            (OAUTH_ATTEMPTS, "sealed"),
        ] {
            for entry in store.scan(space, "", None, 1000).await? {
                found.extend(entry.value[field].as_str().map(str::to_owned));
            }
        }
        Ok(found)
    }

    #[tokio::test]
    async fn every_value_moves_to_the_new_key() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let (store, references) = filled(folder.path()).await?;
        let path = folder.path().join(FILE);
        let old = std::fs::read_to_string(&path)?;
        let before = encrypted(store.as_ref()).await?;
        let result = Vault::rotate(store.clone(), Some(folder.path())).await?;
        assert_eq!((result.values, result.resumed), (303, false));
        assert_ne!(old, std::fs::read_to_string(&path)?);
        assert!(!folder.path().join(NEXT).exists());
        let after = encrypted(store.as_ref()).await?;
        assert_eq!((before.len(), after.len()), (303, 303));
        assert!(after.iter().all(|text| !before.contains(text)));

        let vault = Vault::load(store.clone(), Some(folder.path()), false).await?;
        readable(&vault, &references).await?;
        let error = Vault::open(store, MasterKey::from_hex(old.trim())?).await;
        assert!(error.err().unwrap().to_string().contains("does not match"));
        Ok(())
    }

    #[tokio::test]
    async fn a_crash_leaves_one_key_for_all_values() -> Result<()> {
        for committed in [false, true] {
            let folder = tempfile::tempdir()?;
            let (store, references) = filled(folder.path()).await?;
            let (path, waiting) = (folder.path().join(FILE), folder.path().join(NEXT));
            let old = std::fs::read_to_string(&path)?;
            // The command stops before or after its commit.
            let next = MasterKey::file(&waiting)?;
            let new = std::fs::read_to_string(&waiting)?;
            if committed {
                Vault::rotate_to(store.clone(), MasterKey::file(&path)?, &next).await?;
            }
            let vault = Vault::load(store.clone(), Some(folder.path()), false).await?;
            readable(&vault, &references).await?;
            let expected = if committed { &new } else { &old };
            assert_eq!(&std::fs::read_to_string(&path)?, expected);
            assert!(!waiting.exists());
        }
        Ok(())
    }

    #[tokio::test]
    async fn repeating_an_interrupted_command_finishes_it() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let (store, _) = filled(folder.path()).await?;
        let next = MasterKey::file(folder.path().join(NEXT))?;
        let current = MasterKey::file(folder.path().join(FILE))?;
        Vault::rotate_to(store.clone(), current, &next).await?;
        assert_eq!(
            Vault::rotate(store.clone(), Some(folder.path())).await?,
            RESUMED
        );
        let current = MasterKey::file(folder.path().join(FILE))?;
        assert_eq!(current.check(), next.check());
        // The same for keys from the environment.
        assert_eq!(
            Vault::rotate_to(store, MasterKey::generate(), &next).await?,
            RESUMED
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_value_that_does_not_open_or_a_foreign_store_changes_nothing() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let (store, _) = filled(folder.path()).await?;
        let path = folder.path().join(FILE);
        let old = std::fs::read_to_string(&path)?;
        let mut broken = Commit::default();
        broken.put(OAUTH_GRANTS, "row", json!({"sealed": "AAAA"}));
        store.commit(broken).await?;
        let before = encrypted(store.as_ref()).await?;
        let result = Vault::rotate(store.clone(), Some(folder.path())).await;
        let error = format!("{:#}", result.unwrap_err());
        assert!(error.contains("workflow.oauth.grant.v1/row"), "{error}");
        assert_eq!(before, encrypted(store.as_ref()).await?);
        Vault::load(store.clone(), Some(folder.path()), false).await?;
        assert_eq!(old, std::fs::read_to_string(&path)?);

        // Neither file belongs to this store, so both stay.
        MasterKey::file(folder.path().join(NEXT))?;
        std::fs::remove_file(&path)?;
        MasterKey::file(&path)?;
        let result = Vault::load(store, Some(folder.path()), false).await;
        assert!(result.err().unwrap().to_string().contains("neither"));
        assert!(path.exists() && folder.path().join(NEXT).exists());
        Ok(())
    }

    #[test]
    fn a_record_outside_the_known_namespaces_is_refused() {
        let vault = Vault {
            store: Arc::new(MemoryStore::default()),
            key: Arc::new(MasterKey::generate()),
        };
        assert!(vault.seal_record("workflow.new", "row", "text").is_err());
    }
}
