//! Credentials that the authority confirmed, for the time when it does not
//! answer. The file holds signed public proofs and no secret.
use crate::{
    Claims, IdentityError, Result, credentials::Binding, key::store::LockedFile, verify_credential,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard, PoisonError},
};

const MAX_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    /// Another authority can have revoked what this one confirmed.
    authority: String,
    credentials: BTreeMap<String, Value>,
}

/// Memory decides, and the file only serves the next start.
pub(crate) struct Keep {
    path: PathBuf,
    authority: String,
    state: Mutex<State>,
}
struct State {
    credentials: BTreeMap<String, Value>,
    /// The file does not have the last change yet.
    behind: bool,
}

fn name(binding: &Binding) -> String {
    format!(
        "{}|{}|{}|{}",
        binding.address, binding.network_id, binding.chain_id, binding.app_key
    )
}

impl Keep {
    pub fn open(path: &Path, authority: String) -> Result<Self> {
        let mut credentials = BTreeMap::new();
        if let Some(bytes) = LockedFile::acquire(path)?.read(MAX_BYTES)? {
            let record: Record =
                serde_json::from_slice(&bytes).map_err(|_| IdentityError::Unavailable)?;
            if record.version != 1 {
                return Err(IdentityError::Unavailable);
            }
            if record.authority == authority {
                credentials = record.credentials;
            }
        }
        Ok(Self {
            path: path.to_owned(),
            authority,
            state: Mutex::new(State {
                credentials,
                behind: false,
            }),
        })
    }
    /// No holder of this lock leaves a change half done.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn write(&self, credentials: &BTreeMap<String, Value>) -> Result<()> {
        let record = Record {
            version: 1,
            authority: self.authority.clone(),
            credentials: credentials.clone(),
        };
        let bytes = serde_json::to_vec(&record).map_err(|_| IdentityError::Unavailable)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(IdentityError::Unavailable);
        }
        LockedFile::acquire(&self.path)?.write(&bytes)
    }
    fn change(&self, edit: impl FnOnce(&mut BTreeMap<String, Value>) -> bool) {
        let mut state = self.state();
        if !edit(&mut state.credentials) && !state.behind {
            return;
        }
        let Err(error) = self.write(&state.credentials) else {
            state.behind = false;
            return;
        };
        // The old file can hold a credential that was revoked now. Without a
        // file, the next start accepts nothing during an outage.
        let path = self.path.display();
        match std::fs::remove_file(&self.path) {
            Err(kept) if kept.kind() != ErrorKind::NotFound => tracing::error!(
                "{path} cannot be written ({error}) or deleted ({kept}). It can hold a revoked credential, so delete it before the server starts again"
            ),
            _ if state.behind => {}
            _ => tracing::error!(
                "{path} cannot be written ({error}), so it was deleted. After a restart, the server accepts no kept credential until it writes the file again"
            ),
        }
        state.behind = true;
    }

    /// The authority confirmed this credential now.
    pub fn store(&self, binding: &Binding, credential: &Value, now: i64) {
        self.change(|kept| {
            if kept.get(&name(binding)) == Some(credential) {
                return false;
            }
            kept.retain(|_, old| verify_credential(old, now).is_ok());
            kept.insert(name(binding), credential.clone());
            true
        });
    }
    /// The authority no longer stands behind this binding.
    pub fn remove(&self, binding: &Binding) {
        self.change(|kept| kept.remove(&name(binding)).is_some());
    }
    /// Remove every binding of an account, or only those of a chain or an app.
    pub fn invalidate(&self, address: &str, chain_id: Option<u64>, app: Option<&str>) {
        let chain_id = chain_id.map(|id| id.to_string());
        self.change(|kept| {
            let before = kept.len();
            kept.retain(|name, _| {
                let mut parts = name.split('|');
                let (account, _, chain, key) =
                    (parts.next(), parts.next(), parts.next(), parts.next());
                !(account.is_some_and(|own| own.eq_ignore_ascii_case(address))
                    && chain_id.as_deref().is_none_or(|id| chain == Some(id))
                    && app.is_none_or(|did| key == Some(did)))
            });
            kept.len() != before
        });
    }
    /// The kept credential of a binding, if its proof and its dates hold now.
    pub fn find(&self, binding: &Binding, now: i64) -> Option<Claims> {
        let credential = self.state().credentials.get(&name(binding))?.clone();
        let claims = verify_credential(&credential, now).ok()?;
        (Binding::from(&claims) == *binding).then_some(claims)
    }
}
