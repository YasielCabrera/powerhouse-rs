//! Replace the signing key of a stopped server. The rename of the key file
//! decides which identity the next start has. A journal beside it tells that
//! start to remove what still belongs to the earlier key.
use super::{AppKey, Config, Store, identity::KEY_ENV, owner};
use anyhow::{Context, Result, ensure};
use ph_identity::LockedFile;
use serde::{Deserialize, Serialize};
use std::{path::PathBuf, sync::Arc};

/// The store of a server that does not run. No server can start before
/// `close`, or before the lease ends.
pub struct StoppedStore {
    owner: owner::Owner,
    /// Which store this is, for the operator.
    pub name: String,
}
impl StoppedStore {
    pub fn store(&self) -> Arc<dyn Store> {
        self.owner.store()
    }
    pub async fn close(self) -> Result<()> {
        Ok(self.owner.close().await?)
    }
}

#[derive(Serialize, Deserialize)]
struct Journal {
    from: String,
    to: String,
}

/// The result of a finished rotation.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rotation {
    /// Revoke this key on every other server.
    pub previous_app_key: String,
    pub app_key: String,
    /// The wallet credential of the earlier key. It proves who signed the
    /// earlier operations, and it no longer signs in.
    pub previous_credential: Option<PathBuf>,
    /// Bindings of the earlier key that this server accepted itself.
    pub revoked_bindings: usize,
    /// Protected documents that nobody can manage any more.
    pub abandoned_documents: Vec<String>,
    /// An earlier call stopped in the middle. This one only finished it.
    pub resumed: bool,
}

impl Config {
    /// Open the store without its models, and keep every server away from it.
    pub async fn stopped_store(&self) -> Result<StoppedStore> {
        ensure!(!self.memory, "a store in memory has no stopped server");
        self.validate()?;
        self.check_storage().await?;
        self.existing_store()?;
        self.writable_store().await
    }
    /// The same, but an empty folder or database gets a new store.
    pub(crate) async fn writable_store(&self) -> Result<StoppedStore> {
        let (store, place) = (self.database().await?, self.place());
        let name = place.name.clone();
        let (wait, sharing) = (Default::default(), owner::Sharing::One);
        let owner = owner::Owner::acquire(store, place, self.lease_ms, 0, wait, sharing)
            .await
            .context("stop the server first")?;
        Ok(StoppedStore { owner, name })
    }
    pub(super) fn key_path(&self) -> PathBuf {
        self.data_dir.join("app-key.der")
    }
    fn journal_path(&self) -> PathBuf {
        self.data_dir.join("app-key.rotation.json")
    }
    /// The credential that was active under an earlier app key.
    fn previous_credential(&self, app_did: &str) -> PathBuf {
        let end = &app_did[app_did.len().saturating_sub(16)..];
        self.data_dir.join(format!("member.{end}.json"))
    }

    /// Replace the signing key and revoke the earlier one on this server.
    /// After a crash, the server starts with the earlier key and everything
    /// that belongs to it, or with the new key and nothing of the earlier one.
    ///
    /// The creator of a protected document never changes. So this refuses while
    /// documents exist that only the earlier key can manage, unless the caller
    /// chooses to `abandon` them.
    pub async fn rotate_identity(&self, abandon: bool) -> Result<Rotation> {
        self.owns_key()?;
        self.frees_account()?;
        ensure!(
            !self.memory && self.key_path().is_file(),
            "there is no signing key at {}",
            self.key_path().display()
        );
        self.replace_identity(AppKey::generate(), abandon).await
    }
    fn owns_key(&self) -> Result<()> {
        ensure!(
            !self.stores_identity(),
            "the identity of this server is in its store, so this command cannot replace its key. Put the new key into {KEY_ENV}. Read \"Replace a leaked key\" in docs/operations.md"
        );
        ensure!(
            self.own_keys || std::env::var_os(KEY_ENV).is_none_or(|v| v.is_empty()),
            "{KEY_ENV} holds the signing key, so this command cannot replace it. Read \"Replace a leaked key\" in docs/operations.md"
        );
        Ok(())
    }
    /// Sign with an existing key from now on. A directory that already has
    /// another key changes only if the caller chose to `replace` it, in the
    /// same way as [`Self::rotate_identity`].
    pub async fn import_identity(
        &self,
        key: AppKey,
        replace: bool,
        abandon: bool,
    ) -> Result<Option<Rotation>> {
        self.owns_key()?;
        ensure!(!self.memory, "a key needs a persistent data directory");
        self.directory()?;
        self.recover_rotation()?;
        let current = key.install(self.key_path())?;
        if current.did() == key.did() {
            return Ok(None);
        }
        ensure!(
            replace,
            "this data directory already signs as {}. To give up that key and use {} instead, stop the server and add --replace",
            current.did(),
            key.did()
        );
        self.frees_account()?;
        if self.existing_store().is_ok() {
            return self.replace_identity(key, abandon).await.map(Some);
        }
        ensure!(
            abandon,
            "{} does not exist, so this command cannot tell which documents need the current key. Name the storage of the server, or add --abandon-documents if there is none",
            self.store_name()
        );
        let journal = self.journal_path();
        self.write_key(&LockedFile::acquire(&journal)?, &current, &key)
            .map(Some)
    }
    async fn replace_identity(&self, new: AppKey, abandon: bool) -> Result<Rotation> {
        let stopped = self.stopped_store().await?;
        let store = stopped.store();
        let result = self.replace_key(store.as_ref(), &new, abandon).await;
        let closed = stopped.close().await;
        let rotation = result?;
        closed?;
        Ok(rotation)
    }
    async fn replace_key(
        &self,
        store: &dyn Store,
        new: &AppKey,
        abandon: bool,
    ) -> Result<Rotation> {
        let path = self.journal_path();
        let journal = LockedFile::acquire(&path)?;
        if let Some(rotation) = self.finish(&journal)? {
            return Ok(rotation);
        }
        let old = AppKey::open_or_create(self.key_path())?;
        let abandoned =
            ph_reactor::managed_only_by(store, old.did(), &ph_identity::device_address(old.did()))
                .await?;
        ensure!(
            abandon || abandoned.is_empty(),
            "{} protected documents would be lost, because only the current key can manage them: {}. First give an account full access to each one. Read \"Replace a leaked key\" in docs/operations.md",
            abandoned.len(),
            abandoned.join(", ")
        );
        let rotation = self.write_key(&journal, &old, new)?;
        Ok(Rotation {
            abandoned_documents: abandoned,
            ..rotation
        })
    }
    fn write_key(&self, journal: &LockedFile, old: &AppKey, new: &AppKey) -> Result<Rotation> {
        let plan = Journal {
            from: old.did().into(),
            to: new.did().into(),
        };
        journal.write(&serde_json::to_vec(&plan)?)?;
        new.replace(self.key_path())?;
        let rotation = self.finish(journal)?.context("the key did not change")?;
        Ok(Rotation {
            resumed: false,
            ..rotation
        })
    }
    /// Complete a rotation that a crash interrupted after its decision.
    pub(super) fn recover_rotation(&self) -> Result<()> {
        let path = self.journal_path();
        // Without this file there was no crash. Do not create a lock for it.
        if !path.exists() {
            return Ok(());
        }
        if let Some(rotation) = self.finish(&LockedFile::acquire(&path)?)? {
            tracing::warn!(
                previous = rotation.previous_app_key,
                current = rotation.app_key,
                "finished an interrupted replacement of the signing key. Revoke the previous key on the other servers"
            );
        }
        Ok(())
    }
    /// Every step can run again. The journal goes last.
    fn finish(&self, journal: &LockedFile) -> Result<Option<Rotation>> {
        let Some(bytes) = journal.read(4096)? else {
            return Ok(None);
        };
        let Journal { from, to } =
            serde_json::from_slice(&bytes).context("invalid app-key.rotation.json")?;
        let current = AppKey::open_or_create(self.key_path())?;
        if current.did() != to {
            // The crash came before the decision, so nothing changed.
            journal.remove()?;
            return Ok(None);
        }
        let kept = self.previous_credential(&from);
        self.profile().retire(&from, &kept)?;
        let revoked = self.credentials_file()?.invalidate_key(&from)?;
        journal.remove()?;
        Ok(Some(Rotation {
            previous_app_key: from,
            app_key: to,
            previous_credential: kept.is_file().then_some(kept),
            revoked_bindings: revoked,
            abandoned_documents: vec![],
            resumed: true,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_identity::Wallet;

    /// A server that is signed in with a wallet and trusts its own key.
    fn server() -> Result<(tempfile::TempDir, Config, AppKey)> {
        let folder = tempfile::tempdir()?;
        let config = Config::at(folder.path().join("data"));
        let (key, _) = config.identity()?;
        let wallet = Wallet::create(config.wallet_path(), "a password")?;
        config.activate(&key, &config.delegate(&key, &wallet, 30)?)?;
        let (_, account) = config.identity()?;
        config.credentials()?.grant(&account, None)?;
        Ok((folder, config, key))
    }
    fn journal(config: &Config, from: &AppKey, to: &AppKey) -> Result<()> {
        let plan = Journal {
            from: from.did().into(),
            to: to.did().into(),
        };
        let path = config.journal_path();
        Ok(LockedFile::acquire(&path)?.write(&serde_json::to_vec(&plan)?)?)
    }

    #[test]
    fn a_crash_before_the_decision_keeps_the_whole_old_identity() -> Result<()> {
        let (_folder, config, old) = server()?;
        let (_, before) = config.identity()?;
        journal(&config, &old, &AppKey::generate())?;
        let (key, account) = config.identity()?;
        assert_eq!((key.did(), &account), (old.did(), &before));
        assert!(
            config
                .credentials()?
                .is_authorized(&account, crate::now())?
        );
        assert!(!config.journal_path().exists());
        Ok(())
    }

    #[test]
    fn a_crash_after_the_decision_leaves_nothing_of_the_old_identity() -> Result<()> {
        let (_folder, config, old) = server()?;
        let (_, before) = config.identity()?;
        let proof = config.profile().read()?;
        // Stop after each step of the rest.
        for step in 0..3 {
            let new = AppKey::generate();
            journal(&config, &old, &new)?;
            new.replace(config.key_path())?;
            if step > 0 {
                let kept = config.previous_credential(old.did());
                config.profile().retire(old.did(), kept)?;
            }
            if step > 1 {
                config.credentials()?.invalidate_key(old.did())?;
            }
            let (key, account) = config.identity()?;
            assert_eq!(key.did(), new.did());
            assert_eq!(account.app_key, new.did());
            assert_ne!(account.address, before.address);
            assert!(!config.credentials()?.is_authorized(&before, crate::now())?);
            assert!(!config.journal_path().exists());
            let kept = std::fs::read(config.previous_credential(old.did()))?;
            assert_eq!(proof, serde_json::from_slice(&kept)?);

            // Back to the start for the next step.
            old.replace(config.key_path())?;
            config.activate(&old, proof.as_ref().unwrap())?;
            config.credentials()?.grant(&before, None)?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_server_that_waited_for_the_rotation_does_not_start_with_the_old_key() -> Result<()> {
        let (_folder, config, _) = server()?;
        crate::Runtime::open(config.clone()).await?.close().await?;
        let stopped = config.stopped_store().await?;
        let (waits, waiting) = tokio::sync::oneshot::channel();
        let start = crate::Builder::new(config.clone()).wait_for_store(
            std::time::Duration::from_secs(60),
            move || {
                let _ = waits.send(());
            },
        );
        let start = tokio::spawn(Box::pin(start.open()));
        waiting.await?;
        config
            .replace_key(stopped.store().as_ref(), &AppKey::generate(), false)
            .await?;
        stopped.close().await?;
        let error = start.await?.err().context("started with the old key")?;
        assert!(
            error.to_string().contains("the signing key changed"),
            "{error:#}"
        );
        crate::Runtime::open(config).await?.close().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_running_server_keeps_its_key() -> Result<()> {
        let (_folder, config, old) = server()?;
        let runtime = crate::Runtime::open(config.clone()).await?;
        let error = config.rotate_identity(false).await.unwrap_err();
        assert!(
            format!("{error:#}").contains("stop the server"),
            "{error:#}"
        );
        assert_eq!(config.identity()?.0.did(), old.did());
        runtime.close().await?;
        let rotation = config.rotate_identity(false).await?;
        assert_eq!(rotation.previous_app_key, old.did());
        assert!(!rotation.resumed && rotation.revoked_bindings == 1);
        Ok(())
    }
}
