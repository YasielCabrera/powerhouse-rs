//! Credentials that the authority confirmed, for the time when it does not
//! answer. They are signed public proofs and no secret.
use crate::{
    Claims, IdentityError, Records, Result,
    credentials::Binding,
    key::store::LockedFile,
    stored::{all, failed},
    verify_credential,
};
use ph_store::{Commit, Entry, Store};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

pub(crate) const FILE: &str = "offline-credentials.json";
/// One record for each kept credential.
pub(crate) const KEPT: &str = "identity.offline";

const MAX_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    /// Another authority can have revoked what this one confirmed.
    authority: String,
    credentials: BTreeMap<String, Value>,
}

/// Memory decides, and the file or the store only serves the next start.
pub(crate) struct Keep {
    place: Place,
    authority: String,
    state: Mutex<State>,
}
enum Place {
    File(PathBuf),
    /// The lock lets one task at a time write.
    Store(Arc<dyn Store>, tokio::sync::Mutex<()>),
}
struct State {
    credentials: BTreeMap<String, Value>,
    /// The file does not have the last change yet.
    behind: bool,
    /// The names whose records in the store do not have the last change yet.
    waiting: BTreeSet<String>,
}

/// One kept credential in the store.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Row {
    authority: String,
    binding: String,
    credential: Value,
}
fn key_of(name: &str) -> String {
    hex::encode(Sha256::digest(name))
}

/// Add the content of a file to a commit.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn add(bytes: &[u8], commit: &mut Commit) -> Result<()> {
    let record: Record = serde_json::from_slice(bytes).map_err(|_| IdentityError::Unavailable)?;
    for (binding, credential) in record.credentials {
        let key = key_of(&binding);
        let authority = record.authority.clone();
        let row = Row {
            authority,
            binding,
            credential,
        };
        commit.put(KEPT, key, json!(row));
    }
    Ok(())
}

/// Delete what an earlier start kept, because this one will not notice
/// revocations for it any more.
pub(crate) async fn forget(records: &Records) -> Result<()> {
    match records {
        Records::Folder(folder) => {
            let path = folder.join(FILE);
            if path.exists() {
                LockedFile::acquire(&path)?.remove()?;
            }
        }
        Records::Store(store) => {
            let mut commit = Commit::default();
            let mut each = |_, entry: Entry| {
                commit.delete(KEPT, entry.key);
            };
            let found = store.visit(&[all(KEPT)], &mut each).await;
            found.map_err(failed)?;
            if !commit.changes.is_empty() {
                store.commit(commit).await.map_err(failed)?;
            }
        }
    }
    Ok(())
}

fn name(binding: &Binding) -> String {
    format!(
        "{}|{}|{}|{}",
        binding.address, binding.network_id, binding.chain_id, binding.app_key
    )
}

/// Remove what matches, and return the names.
fn remove(
    kept: &mut BTreeMap<String, Value>,
    matches: impl Fn(&str, &Value) -> bool,
) -> Vec<String> {
    let removed = kept.extract_if(.., |name, value| matches(name, value));
    removed.map(|(name, _)| name).collect()
}

impl Keep {
    pub async fn open(records: &Records, authority: String) -> Result<Self> {
        match records {
            Records::Folder(folder) => Self::in_file(folder.join(FILE), authority),
            Records::Store(store) => Self::in_store(store.clone(), authority).await,
        }
    }
    async fn in_store(store: Arc<dyn Store>, authority: String) -> Result<Self> {
        let mut credentials = BTreeMap::new();
        let mut old = Commit::default();
        let mut damaged = false;
        let mut each = |_, entry: Entry| match serde_json::from_value::<Row>(entry.value) {
            Ok(row) if row.authority == authority => {
                credentials.insert(row.binding, row.credential);
            }
            Ok(_) => {
                old.delete(KEPT, entry.key);
            }
            Err(_) => damaged = true,
        };
        let found = store.visit(&[all(KEPT)], &mut each).await;
        found.map_err(failed)?;
        if damaged {
            return Err(IdentityError::Unavailable);
        }
        if !old.changes.is_empty() {
            store.commit(old).await.map_err(failed)?;
        }
        let place = Place::Store(store, Default::default());
        Ok(Self::new(place, authority, credentials))
    }
    fn new(place: Place, authority: String, credentials: BTreeMap<String, Value>) -> Self {
        let state = State {
            credentials,
            behind: false,
            waiting: BTreeSet::new(),
        };
        Self {
            place,
            authority,
            state: Mutex::new(state),
        }
    }
    fn in_file(path: PathBuf, authority: String) -> Result<Self> {
        let mut credentials = BTreeMap::new();
        if let Some(bytes) = LockedFile::acquire(&path)?.read(MAX_BYTES)? {
            let record: Record =
                serde_json::from_slice(&bytes).map_err(|_| IdentityError::Unavailable)?;
            if record.version != 1 {
                return Err(IdentityError::Unavailable);
            }
            if record.authority == authority {
                credentials = record.credentials;
            }
        }
        Ok(Self::new(Place::File(path), authority, credentials))
    }
    /// No holder of this lock leaves a change half done.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn write(&self, path: &Path, credentials: &BTreeMap<String, Value>) -> Result<()> {
        let record = Record {
            version: 1,
            authority: self.authority.clone(),
            credentials: credentials.clone(),
        };
        let bytes = serde_json::to_vec(&record).map_err(|_| IdentityError::Unavailable)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(IdentityError::Unavailable);
        }
        LockedFile::acquire(path)?.write(&bytes)
    }
    /// `edit` returns the names that it changed. In a store, `save` makes the
    /// change last.
    fn change(&self, edit: impl FnOnce(&mut BTreeMap<String, Value>) -> Vec<String>) {
        let mut state = self.state();
        let changed = edit(&mut state.credentials);
        let Place::File(path) = &self.place else {
            state.waiting.extend(changed);
            return;
        };
        if changed.is_empty() && !state.behind {
            return;
        }
        let Err(error) = self.write(path, &state.credentials) else {
            state.behind = false;
            return;
        };
        // The old file can hold a credential that was revoked now. Without a
        // file, the next start accepts nothing during an outage.
        let file = path.display();
        match std::fs::remove_file(path) {
            Err(kept) if kept.kind() != ErrorKind::NotFound => tracing::error!(
                "{file} cannot be written ({error}) or deleted ({kept}). It can hold a revoked credential, so delete it before the server starts again"
            ),
            _ if state.behind => {}
            _ => tracing::error!(
                "{file} cannot be written ({error}), so it was deleted. After a restart, the server accepts no kept credential until it writes the file again"
            ),
        }
        state.behind = true;
    }
    /// Write the changes to the store. After a failure they wait for the next
    /// call, because memory still decides correctly. True if the store has
    /// everything.
    pub async fn save(&self) -> bool {
        let Place::Store(store, turn) = &self.place else {
            return true;
        };
        if self.state().waiting.is_empty() {
            return true;
        }
        let _turn = turn.lock().await;
        let mut commit = Commit::default();
        let names = self.state().waiting.clone();
        for name in &names {
            let credential = self.state().credentials.get(name).cloned();
            let row = credential.map(|credential| {
                json!(Row {
                    authority: self.authority.clone(),
                    binding: name.clone(),
                    credential,
                })
            });
            commit.changes.push((KEPT.into(), key_of(name), row));
        }
        if names.is_empty() {
            return true;
        }
        let saved = store.commit(commit.clone()).await;
        let mut state = self.state();
        match saved {
            Ok(_) => {
                state.behind = false;
                for ((_, _, row), name) in commit.changes.iter().zip(names) {
                    // It can have changed again meanwhile.
                    let current = state.credentials.get(&name);
                    if row.as_ref().map(|row| &row["credential"]) == current {
                        state.waiting.remove(&name);
                    }
                }
            }
            Err(error) => {
                if !std::mem::replace(&mut state.behind, true) {
                    tracing::error!(
                        "the store does not have the last change of the kept credentials ({error}). It can hold a revoked credential until this server writes to it again"
                    );
                }
            }
        }
        state.waiting.is_empty()
    }

    /// The authority confirmed this credential now.
    pub fn store(&self, binding: &Binding, credential: &Value, now: i64) {
        self.change(|kept| {
            let own = name(binding);
            if kept.get(&own) == Some(credential) {
                return vec![];
            }
            let mut changed = remove(kept, |_, old| verify_credential(old, now).is_err());
            kept.insert(own.clone(), credential.clone());
            changed.push(own);
            changed
        });
    }
    /// The authority no longer stands behind this binding.
    pub fn remove(&self, binding: &Binding) {
        self.change(|kept| {
            let own = name(binding);
            kept.remove(&own).map(|_| own).into_iter().collect()
        });
    }
    /// Remove every binding of an account, or only those of a chain or an app.
    pub fn invalidate(&self, address: &str, chain_id: Option<u64>, app: Option<&str>) {
        let chain_id = chain_id.map(|id| id.to_string());
        self.change(|kept| {
            remove(kept, |name, _| {
                let mut parts = name.split('|');
                let (account, _, chain, key) =
                    (parts.next(), parts.next(), parts.next(), parts.next());
                account.is_some_and(|own| own.eq_ignore_ascii_case(address))
                    && chain_id.as_deref().is_none_or(|id| chain == Some(id))
                    && app.is_none_or(|did| key == Some(did))
            })
        });
    }
    /// The kept credential of a binding, if its proof and its dates hold now.
    pub fn find(&self, binding: &Binding, now: i64) -> Option<Claims> {
        let credential = self.state().credentials.get(&name(binding))?.clone();
        let claims = verify_credential(&credential, now).ok()?;
        (Binding::from(&claims) == *binding).then_some(claims)
    }
}
