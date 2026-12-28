//! The master key of a host with an operating system: in a variable, or in a
//! file. During a change of the key, a new file waits beside the current one.
use crate::{
    MASTER_ENV, MasterKey, NEW_MASTER_ENV, Rotation, Vault,
    key::Value,
    rotation::{RESUMED, check},
};
use anyhow::{Context, Result, bail, ensure};
use ph_identity::LockedFile;
use ph_store::Store;
use std::{
    env::{VarError, var_os},
    ffi::OsString,
    path::Path,
    sync::Arc,
};

const FILE: &str = "secrets.key";
const NEXT: &str = "secrets.key.next";

/// The keys in the variables of a host, which win over its key file. The
/// default has none.
#[derive(Default)]
pub struct HostKeys {
    current: Option<Value>,
    next: Option<Value>,
}
impl HostKeys {
    /// `read` gives a variable of the host.
    pub fn read(read: impl Fn(&str) -> Option<OsString>) -> Result<Self> {
        let value = |name: &str| -> Result<Option<Value>> {
            let text = read(name).map(|text| text.into_string().map_err(VarError::NotUnicode));
            let text = text.transpose().with_context(|| format!("read {name}"))?;
            Ok(text.map(Value::new))
        };
        let current = value(MASTER_ENV)?;
        // Nothing uses the next key without the current one.
        let next = match current {
            Some(_) => value(NEW_MASTER_ENV)?,
            None => None,
        };
        Ok(Self { current, next })
    }
    /// Those in the environment of this program.
    pub fn environment() -> Result<Self> {
        Self::read(|name| var_os(name))
    }
}

impl MasterKey {
    pub fn file(path: impl AsRef<Path>) -> Result<Self> {
        let file = LockedFile::acquire(path.as_ref())?;
        if let Some(key) = Self::read(&file)? {
            return Ok(key);
        }
        let key = Self::generate();
        key.write(&file)?;
        Ok(key)
    }
    pub(crate) fn read(file: &LockedFile) -> Result<Option<Self>> {
        let Some(bytes) = file.read(128)? else {
            return Ok(None);
        };
        Self::from_hex(std::str::from_utf8(&bytes)?.trim()).map(Some)
    }
    pub(crate) fn write(&self, file: &LockedFile) -> Result<()> {
        let mut text = self.to_hex();
        text.push('\n');
        Ok(file.write(text.as_bytes())?)
    }
    /// A database shared between hosts requires an explicit key. A local
    /// profile uses the same owner-only hex key file as the TS host.
    pub fn load(local: Option<&Path>, memory: bool, keys: &HostKeys) -> Result<Self> {
        match (&keys.current, local) {
            (Some(key), _) => Self::from_hex(key.expose()),
            (None, _) if memory => Ok(Self::generate()),
            (None, Some(folder)) => Self::file(folder.join(FILE)),
            (None, None) => {
                bail!("set {MASTER_ENV} for durable workflow secrets on this host")
            }
        }
    }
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

impl Vault {
    /// Open with the key of this host, and finish an interrupted rotation.
    pub async fn load(
        store: Arc<dyn Store>,
        local: Option<&Path>,
        memory: bool,
        keys: HostKeys,
    ) -> Result<Self> {
        if keys.current.is_none()
            && let Some(folder) = local.filter(|_| !memory)
        {
            recover(store.as_ref(), folder).await?;
        }
        // A template of a container can set it to nothing.
        let next = keys.next.as_ref().filter(|key| !key.expose().is_empty());
        let next = next.map(|key| MasterKey::from_hex(key.expose()).context(NEW_MASTER_ENV));
        let current = MasterKey::load(local, memory, &keys)?;
        Self::open_with(store, current, next.transpose()?).await
    }

    /// Replace the key of this host. The caller keeps every server away.
    /// `local` is the folder of the key file, as in `MasterKey::load`.
    pub async fn rotate(
        store: Arc<dyn Store>,
        local: Option<&Path>,
        keys: HostKeys,
    ) -> Result<Rotation> {
        if let Some(current) = keys.current {
            let next = keys.next.with_context(|| {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CALL_VALUES, OAUTH_ATTEMPTS, OAUTH_GRANTS, RECORDS, RUN_VALUES, SEALED};
    use ph_store::{Commit, MemoryStore};
    use serde_json::json;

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
        for space in SEALED {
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
        for space in SEALED {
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
            (RUN_VALUES, "sealed"),
            (CALL_VALUES, "sealed"),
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
        let result = Vault::rotate(store.clone(), Some(folder.path()), HostKeys::default()).await?;
        assert_eq!((result.values, result.resumed), (301 + SEALED.len(), false));
        assert_ne!(old, std::fs::read_to_string(&path)?);
        assert!(!folder.path().join(NEXT).exists());
        let after = encrypted(store.as_ref()).await?;
        assert_eq!(
            (before.len(), after.len()),
            (301 + SEALED.len(), 301 + SEALED.len())
        );
        assert!(after.iter().all(|text| !before.contains(text)));

        let vault = Vault::load(
            store.clone(),
            Some(folder.path()),
            false,
            HostKeys::default(),
        )
        .await?;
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
            let vault = Vault::load(
                store.clone(),
                Some(folder.path()),
                false,
                HostKeys::default(),
            )
            .await?;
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
            Vault::rotate(store.clone(), Some(folder.path()), HostKeys::default()).await?,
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
        let result = Vault::rotate(store.clone(), Some(folder.path()), HostKeys::default()).await;
        let error = format!("{:#}", result.unwrap_err());
        assert!(error.contains("workflow.oauth.grant.v1/row"), "{error}");
        assert_eq!(before, encrypted(store.as_ref()).await?);
        Vault::load(
            store.clone(),
            Some(folder.path()),
            false,
            HostKeys::default(),
        )
        .await?;
        assert_eq!(old, std::fs::read_to_string(&path)?);

        // Neither file belongs to this store, so both stay.
        MasterKey::file(folder.path().join(NEXT))?;
        std::fs::remove_file(&path)?;
        MasterKey::file(&path)?;
        let result = Vault::load(store, Some(folder.path()), false, HostKeys::default()).await;
        assert!(result.err().unwrap().to_string().contains("neither"));
        assert!(path.exists() && folder.path().join(NEXT).exists());
        Ok(())
    }

    #[test]
    fn a_record_outside_the_known_namespaces_is_refused() {
        let keys = crate::Keys {
            current: Arc::new(MasterKey::generate()),
            other: None,
            changed: false,
        };
        let vault = Vault {
            unknown: false,
            store: Arc::new(MemoryStore::default()),
            keys: Arc::new(keys.into()),
        };
        assert!(vault.seal_record("workflow.new", "row", "text").is_err());
    }

    #[tokio::test]
    async fn a_running_server_changes_its_key_and_loses_no_value() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let (store, references) = filled(folder.path()).await?;
        let old = MasterKey::file(folder.path().join(FILE))?;
        let new = MasterKey::generate();
        let open = |key: &MasterKey, next: Option<&MasterKey>| {
            Vault::open_with(
                store.clone(),
                key.duplicate(),
                next.map(MasterKey::duplicate),
            )
        };
        let error = open(&old, None).await?.begin_rotation().await;
        assert!(error.unwrap_err().to_string().contains(NEW_MASTER_ENV));

        let vault = open(&old, Some(&new)).await?;
        let other = vault.clone();
        // Another part of the server encrypts a value now and stores it later.
        let late = vault.seal_record(RUN_VALUES, "late", "late")?;
        assert_eq!(vault.begin_rotation().await?.values, 301 + SEALED.len());
        let mut changes = Commit::default();
        changes.put(RUN_VALUES, "late", json!({"sealed": late}));
        store.commit(changes).await?;
        readable(&other, &references).await?;
        assert_eq!(
            other.open_record(RUN_VALUES, "late", &late)?.expose(),
            "late"
        );

        // Until the end, a start needs both keys, in any order.
        for (key, next) in [
            (&new, None),
            (&old, None),
            (&MasterKey::generate(), Some(&new)),
        ] {
            assert!(open(key, next).await.is_err());
        }
        let started = open(&old, Some(&new)).await?;
        readable(&started, &references).await?;
        assert_eq!(started.begin_rotation().await?, RESUMED);
        assert_eq!(started.end_rotation().await?, 1);
        assert_eq!(started.end_rotation().await?, 0);

        // Then the new one is enough.
        let vault = open(&new, None).await?;
        readable(&vault, &references).await?;
        let row = store.get(RUN_VALUES, "late").await?.value.unwrap();
        let text = row["sealed"].as_str().unwrap();
        assert_eq!(
            vault.open_record(RUN_VALUES, "late", text)?.expose(),
            "late"
        );
        assert!(open(&old, None).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn the_command_on_a_stopped_server_ends_an_online_change() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let (store, _) = filled(folder.path()).await?;
        let old = MasterKey::file(folder.path().join(FILE))?;
        let new = MasterKey::generate();
        let vault = Vault::open_with(store.clone(), old.duplicate(), Some(new.duplicate())).await?;
        let late = vault.seal_record(RUN_VALUES, "late", "late")?;
        vault.begin_rotation().await?;
        let mut changes = Commit::default();
        changes.put(RUN_VALUES, "late", json!({"sealed": late}));
        store.commit(changes).await?;
        let ended = Vault::rotate_to(store.clone(), old, &new).await?;
        assert_eq!((ended.values, ended.resumed), (1, true));
        Vault::open(store, new).await?;
        Ok(())
    }
}
