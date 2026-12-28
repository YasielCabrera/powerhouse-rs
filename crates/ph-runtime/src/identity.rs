//! Who a server is and whom it accepts: its key, its account and its
//! credentials. The key is a secret of the platform or a file. The rest is in
//! files or in the store.
use crate::{AppKey, Claims, Config, Credentials, Store, handover};
use anyhow::Result;
use ph_identity::{device_address, stored_account, verify_issued_credential};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

#[cfg(feature = "native")]
mod native;
#[cfg(feature = "native")]
pub(crate) use native::KEY_ENV;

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

impl Config {
    /// Whether the account, the owner and the credentials are in the store. A
    /// server in memory keeps none of them.
    pub fn stores_identity(&self) -> bool {
        self.identity_store == IdentityStore::Store && !self.memory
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
        let address = self
            .actor
            .clone()
            .unwrap_or_else(|| device_address(key.did()));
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
    /// Who the server of this store is, and whom it accepts. `given` replaces
    /// the credential of the account in the store.
    pub(crate) async fn identity_in(
        &self,
        key: &AppKey,
        store: Arc<dyn Store>,
        given: Option<Value>,
    ) -> Result<(Claims, Credentials)> {
        let credentials = self.with_policy(Credentials::in_store(store.clone()).await?)?;
        let proof = match given {
            None => stored_account(store.as_ref()).await?,
            given => given,
        };
        // A change of the key ends the account of the earlier one. The proof
        // stays for the operations that it signed.
        let proof = match proof {
            Some(proof)
                if handover::is_earlier(
                    store.as_ref(),
                    key,
                    &verify_issued_credential(&proof)?,
                )
                .await? =>
            {
                tracing::warn!(
                    "the credential of this server belongs to its earlier signing key, so the server signs as a device. Sign it in again, or replace PH_ACCOUNT_CREDENTIAL"
                );
                None
            }
            proof => proof,
        };
        handover::revoke(store.as_ref(), key, &credentials).await?;
        let account = self.account_of(key, proof.as_ref())?;
        Ok((account, credentials))
    }
}
