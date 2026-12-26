//! Who a server is and whom it accepts: its key, its account and its
//! credentials. The key is a secret of the platform or a file. The rest is in
//! files or in the store.
use crate::{
    ACCOUNT_ENV, AppKey, Claims, Config, Credentials, KEY_ENV, Store, device_address, now,
};
use anyhow::{Context, Result, ensure};
use ph_identity::{
    has_identity, store_account, stored_account, take_over, verify_issued_credential,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

/// Where a server keeps its account, its owner and the credentials that it
/// accepts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IdentityStore {
    /// Private files in `data_dir`.
    #[default]
    File,
    /// The store of the documents. A server without a disk needs it.
    Store,
}
impl IdentityStore {
    pub(crate) fn is_default(&self) -> bool {
        *self == Self::File
    }
}
impl std::str::FromStr for IdentityStore {
    type Err = anyhow::Error;
    fn from_str(name: &str) -> Result<Self> {
        match name {
            "file" => Ok(Self::File),
            "store" => Ok(Self::Store),
            _ => anyhow::bail!("expected file or store"),
        }
    }
}

const IN_STORE: &str = "the identity of this server is in its store. Set node.identityStore or PH_IDENTITY_STORE to \"store\", or see \"Keep the identity in the store\" in docs/operations.md for the way back to files";

fn variable(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}
/// The credential in the variable. An error never repeats its text.
fn given_account() -> Result<Option<Value>> {
    let Some(text) = variable(ACCOUNT_ENV) else {
        return Ok(None);
    };
    let read = || format!("{ACCOUNT_ENV} must hold a signed credential as JSON");
    let proof: Value = serde_json::from_str(&text).ok().with_context(read)?;
    verify_issued_credential(&proof).with_context(read)?;
    Ok(Some(proof))
}

impl Config {
    /// Whether the account, the owner and the credentials are in the store. A
    /// server in memory keeps none of them.
    pub fn stores_identity(&self) -> bool {
        self.identity_store == IdentityStore::Store && !self.memory
    }
    pub(crate) fn in_files(&self) -> Result<()> {
        ensure!(
            !self.stores_identity(),
            "the identity of this server is in its store (node.identityStore), and this needs it in files"
        );
        Ok(())
    }
    /// Without the setting, this server would start as another one that knows no
    /// account, or accept credentials from an old copy.
    fn not_moved(&self) -> Result<()> {
        let file = self.data_dir.join("credentials.json");
        let moved = file.with_extension("json.moved").exists() && !file.exists();
        ensure!(self.memory || self.stores_identity() || !moved, IN_STORE);
        Ok(())
    }
    /// Whether this folder has an account or credentials.
    pub(crate) fn has_identity_files(&self) -> bool {
        self.profile_path().exists() || self.data_dir.join("credentials.json").exists()
    }
    /// The same for a folder that never had the files. `store` is the store of
    /// this server.
    pub(crate) async fn not_in(&self, store: &dyn Store) -> Result<()> {
        ensure!(self.memory || !has_identity(store).await?, IN_STORE);
        Ok(())
    }
    /// An identity for a trial on a copy of the store. It accepts nobody, and
    /// it reads and moves no file.
    pub(crate) fn trial_identity(&self, key: &AppKey) -> Result<(Claims, Credentials)> {
        let credentials = self.with_policy(Credentials::default())?;
        Ok((self.local_account(key), credentials))
    }
    /// The key that signs for this server.
    pub fn signing_key(&self) -> Result<AppKey> {
        self.validate()?;
        self.directory()?;
        if let Some(json) = variable(KEY_ENV) {
            return AppKey::from_key_pair(&json)
                .with_context(|| format!("{KEY_ENV} must hold a P-256 key pair as JSON"));
        }
        if self.memory {
            return Ok(AppKey::generate());
        }
        self.not_moved()?;
        // A folder without a disk would lose a new key at the next start.
        ensure!(
            !self.stores_identity() || self.key_path().is_file(),
            "this server has no signing key. With node.identityStore \"store\", put a P-256 key pair into {KEY_ENV}. \"Keep the identity in the store\" in docs/operations.md tells how to create one"
        );
        self.recover_rotation()?;
        Ok(AppKey::open_or_create(self.key_path())?)
    }
    /// The key and the account of this server, if they are in files. See
    /// [`Self::current_identity`] for both forms.
    pub fn identity(&self) -> Result<(AppKey, Claims)> {
        self.in_files()?;
        let key = self.signing_key()?;
        let claims = self.account(&key)?;
        Ok((key, claims))
    }
    /// The account in the variable or in the file.
    pub(crate) fn account(&self, key: &AppKey) -> Result<Claims> {
        let proof = match given_account()? {
            None if !self.memory => self.profile().read()?,
            given => given,
        };
        self.account_of(key, proof.as_ref())
    }
    fn account_of(&self, key: &AppKey, proof: Option<&Value>) -> Result<Claims> {
        let Some(proof) = proof else {
            return Ok(self.local_account(key));
        };
        let claims = verify_issued_credential(proof)?;
        self.check_binding(key, &claims)?;
        Ok(claims)
    }
    pub(crate) fn local_account(&self, key: &AppKey) -> Claims {
        // A private local account label, not an assertion of wallet ownership.
        // No peer accepts its address without separate credential evidence.
        let address = self.actor.clone().unwrap_or_else(|| device_address(key));
        Claims {
            address,
            app_key: key.did().into(),
            network_id: self.network_id.clone(),
            chain_id: self.chain_id.into(),
            expires_at: None,
        }
    }
    fn with_policy(&self, credentials: Credentials) -> Result<Credentials> {
        Ok(match &self.renown_directory {
            Some(policy) => credentials.with_directory(policy.clone())?,
            None => credentials,
        })
    }
    /// The accepted credentials, if they are in a file. See
    /// [`Self::change_credentials`] for both forms.
    pub fn credentials(&self) -> Result<Credentials> {
        self.in_files()?;
        self.not_moved()?;
        self.directory()?;
        self.with_policy(if self.memory {
            Credentials::default()
        } else {
            self.credentials_file()?
        })
    }
    pub(crate) fn credentials_file(&self) -> Result<Credentials> {
        let path = self.data_dir.join("credentials.json");
        Ok(Credentials::open_or_create(path)?)
    }

    /// The account and the credentials in this store. This process must be its
    /// only writer, because the first call moves the files of an earlier
    /// version there.
    pub(crate) async fn stored_identity(
        &self,
        key: &AppKey,
        store: Arc<dyn Store>,
    ) -> Result<(Claims, Credentials)> {
        let credentials = self.stored_credentials(store.clone()).await?;
        let proof = match given_account()? {
            None => stored_account(store.as_ref()).await?,
            given => given,
        };
        let account = self.account_of(key, proof.as_ref())?;
        Ok((account, credentials))
    }
    async fn stored_credentials(&self, store: Arc<dyn Store>) -> Result<Credentials> {
        let moved = take_over(&self.data_dir, store.as_ref()).await?;
        if !moved.is_empty() {
            tracing::warn!(
                folder = %self.data_dir.display(),
                "moved {} into the store. The files have the ending .moved now, and nothing reads them",
                moved.join(", ")
            );
        }
        self.with_policy(Credentials::in_store(store).await?)
    }

    /// The signed credential of the account, wherever it is. It works beside a
    /// running server.
    pub async fn account_proof(&self) -> Result<Option<Value>> {
        if let Some(given) = given_account()? {
            return Ok(Some(given));
        }
        if self.profile_path().is_file() {
            // With the store, the next start moves this file there.
            return Ok(self.profile().read()?);
        }
        if !self.stores_identity() || self.existing_store().is_err() {
            return Ok(None);
        }
        let store = self.database().await?;
        let proof = stored_account(store.as_ref()).await;
        store.close().await?;
        Ok(proof?)
    }
    /// The key and the account, wherever they are. It works beside a running
    /// server.
    pub async fn current_identity(&self) -> Result<(AppKey, Claims)> {
        let key = self.signing_key()?;
        let proof = match self.memory {
            true => given_account()?,
            false => self.account_proof().await?,
        };
        let account = self.account_of(&key, proof.as_ref())?;
        Ok((key, account))
    }
    /// Sign in with this credential, or out without one. An identity in the
    /// store needs a stopped server.
    pub async fn change_account(&self, key: &AppKey, proof: Option<&Value>) -> Result<()> {
        if !self.stores_identity() {
            match proof {
                Some(proof) => drop(self.activate(key, proof)?),
                None => self.deactivate()?,
            }
            return Ok(());
        }
        self.owns_account()?;
        if let Some(proof) = proof {
            self.check_binding(key, &verify_issued_credential(proof)?)?;
        }
        let stopped = self.writable_store().await?;
        let changed = async {
            let store = stopped.store();
            // Take the files over first, because they never replace anything.
            self.stored_credentials(store.clone()).await?;
            store_account(store.as_ref(), proof, key.did(), now()).await?;
            anyhow::Ok(())
        }
        .await;
        let closed = stopped.close().await;
        changed.and(closed)
    }
    /// The accepted credentials, wherever they are. It works beside a running
    /// server.
    pub async fn accepted_credentials(&self) -> Result<Vec<Claims>> {
        let file = self.data_dir.join("credentials.json");
        if !self.stores_identity() {
            return Ok(self.credentials()?.grants()?);
        }
        if file.is_file() {
            // The next start moves this file into the store.
            let grants = self.credentials_file()?.grants()?;
            // An empty one can come from a command without the setting.
            if !grants.is_empty() || self.existing_store().is_err() {
                return Ok(grants);
            }
        }
        self.existing_store()?;
        let store = self.database().await?;
        let credentials = Credentials::in_store(store.clone()).await;
        store.close().await?;
        Ok(credentials?.grants()?)
    }
    /// Change the accepted credentials, wherever they are. A file can change
    /// while the server runs. The store needs a stopped server, because a
    /// running one is its only writer. Ask that one with the graph
    /// `identity-admin`.
    pub async fn change_credentials<T>(
        &self,
        edit: impl Fn(&Credentials) -> ph_identity::Result<T>,
    ) -> Result<T> {
        if !self.stores_identity() {
            return Ok(edit(&self.credentials()?)?);
        }
        let stopped = self.writable_store().await?;
        let changed = async {
            let credentials = self.stored_credentials(stopped.store()).await?;
            anyhow::Ok(credentials.change(edit).await?)
        }
        .await;
        let closed = stopped.close().await;
        let result = changed?;
        closed?;
        Ok(result)
    }
    /// The variable replaces the stored account, so a change would do nothing.
    pub(crate) fn owns_account(&self) -> Result<()> {
        ensure!(
            variable(ACCOUNT_ENV).is_none(),
            "{ACCOUNT_ENV} holds the account of this server, so this cannot change it. Change the variable and start again"
        );
        Ok(())
    }
    /// Whether [`Self::change_account`] can work now. Ask before a person signs
    /// in, or before a command creates a wallet.
    pub async fn can_change_account(&self) -> Result<()> {
        self.owns_account()?;
        if self.stores_identity() {
            self.writable_store().await?.close().await?;
        }
        Ok(())
    }
    /// A credential is only valid with its key, so a new key would leave a
    /// server that cannot start.
    pub(crate) fn frees_account(&self) -> Result<()> {
        ensure!(
            variable(ACCOUNT_ENV).is_none(),
            "{ACCOUNT_ENV} holds a credential for the current key. Remove the variable before you replace the key"
        );
        Ok(())
    }
    pub(crate) fn watches_account(&self) -> bool {
        !self.memory && !self.stores_identity() && variable(ACCOUNT_ENV).is_none()
    }
}
