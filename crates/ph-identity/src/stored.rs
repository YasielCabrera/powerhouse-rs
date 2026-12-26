//! The credentials of a server in its store. Every record of the identity is in
//! a namespace that starts with `identity.`. None of them is a secret: the
//! signing key and the master key never get into a store.
use crate::{
    Claims, IdentityError, RenownRecord, Result, UserProfile,
    credentials::{Binding, Registry},
};
use ph_store::{Commit, Entry, Keys, Store, StoreError};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, PoisonError, RwLock},
};
use tokio::sync::Mutex;

/// One record for each account and app key that this server trusts.
pub(crate) const GRANTS: &str = "identity.credentials";
/// The credentials and profiles of the own Renown service.
pub(crate) const ISSUED: &str = "identity.issued";
pub(crate) const USERS: &str = "identity.users";
pub(crate) const SIGNED: &str = "identity.signed";
/// Its revision moves with each change of the credentials, in the same commit.
pub(crate) const CHANGES: (&str, &str) = ("runtime.changes", "credentials");

pub(crate) fn failed(error: StoreError) -> IdentityError {
    IdentityError::Store(error)
}
fn damaged<E>(_: E) -> IdentityError {
    IdentityError::Unavailable
}

/// The key of a record. The parts of a binding can have any characters.
pub(crate) fn key_of(binding: &Binding) -> String {
    let Binding {
        address,
        chain_id,
        network_id,
        app_key,
    } = binding;
    let parts = json!([address, network_id, chain_id, app_key]);
    hex::encode(Sha256::digest(parts.to_string()))
}

/// Every key of a namespace.
pub(crate) fn all(namespace: &str) -> Keys<'_> {
    Keys {
        namespace,
        start: String::new(),
        end: char::MAX.to_string(),
    }
}

/// Add what differs between two maps to a commit.
fn compare<K: Ord, V: PartialEq + Serialize>(
    namespace: &str,
    before: &BTreeMap<K, V>,
    after: &BTreeMap<K, V>,
    name: impl Fn(&K) -> String,
    value: impl Fn(&K, &V) -> Result<Value, serde_json::Error>,
    commit: &mut Commit,
) -> Result<()> {
    for (key, next) in after {
        if before.get(key) != Some(next) {
            let value = value(key, next).map_err(damaged)?;
            commit.put(namespace, name(key), value);
        }
    }
    for key in before.keys().filter(|key| !after.contains_key(key)) {
        commit.delete(namespace, name(key));
    }
    Ok(())
}
fn plain<K, V: Serialize>(_: &K, value: &V) -> Result<Value, serde_json::Error> {
    serde_json::to_value(value)
}

impl Registry {
    /// The records that turn `before` into this registry.
    pub(crate) fn changes(&self, before: &Self, commit: &mut Commit) -> Result<()> {
        let grant =
            |binding: &Binding, expiry: &Option<i64>| serde_json::to_value(binding.claims(*expiry));
        compare(GRANTS, &before.grants, &self.grants, key_of, grant, commit)?;
        let (old, new) = (&before.directory, &self.directory);
        compare(
            ISSUED,
            &old.records,
            &new.records,
            String::clone,
            plain,
            commit,
        )?;
        compare(USERS, &old.users, &new.users, String::clone, plain, commit)?;
        compare(
            SIGNED,
            &old.signed,
            &new.signed,
            String::clone,
            plain,
            commit,
        )
    }
    fn add(&mut self, range: usize, entry: Entry) -> Result<()> {
        fn read<T: DeserializeOwned>(value: Value) -> Result<T> {
            serde_json::from_value(value).map_err(damaged)
        }
        let Entry { key, value, .. } = entry;
        match range {
            0 => {
                let claims: Claims = read(value)?;
                claims.validate()?;
                self.grants.insert((&claims).into(), claims.expires_at);
            }
            1 => {
                let record: RenownRecord = read(value)?;
                self.directory.records.insert(key, record);
            }
            2 => {
                let profile: UserProfile = read(value)?;
                self.directory.users.insert(key, profile);
            }
            _ => {
                self.directory.signed.insert(key, read(value)?);
            }
        }
        Ok(())
    }
}

/// A registry that was complete at this revision of [`CHANGES`].
struct Loaded {
    revision: u64,
    registry: Registry,
}

/// A copy of the credentials in memory. Another process can change them, so
/// `refresh` compares one record first.
pub(crate) struct Stored {
    store: Arc<dyn Store>,
    loaded: RwLock<Arc<Loaded>>,
    /// Only one task at a time reads all records or changes them.
    turn: Mutex<()>,
}
impl Stored {
    pub async fn open(store: Arc<dyn Store>) -> Result<Self> {
        let loaded = read_all(store.as_ref()).await?;
        Ok(Self {
            store,
            loaded: RwLock::new(Arc::new(loaded)),
            turn: Mutex::default(),
        })
    }
    /// The revision in memory.
    pub fn known(&self) -> u64 {
        self.loaded().revision
    }
    fn loaded(&self) -> Arc<Loaded> {
        let loaded = self.loaded.read();
        loaded.unwrap_or_else(PoisonError::into_inner).clone()
    }
    fn keep(&self, next: Loaded) -> Arc<Loaded> {
        let next = Arc::new(next);
        let mut loaded = self.loaded.write().unwrap_or_else(PoisonError::into_inner);
        loaded.clone_from(&next);
        next
    }
    pub fn registry(&self) -> impl std::ops::Deref<Target = Registry> {
        Shown(self.loaded())
    }
    async fn revision(&self) -> Result<u64> {
        let record = self.store.get(CHANGES.0, CHANGES.1).await;
        Ok(record.map_err(failed)?.revision)
    }
    pub async fn refresh(&self) -> Result<()> {
        if self.loaded().revision != self.revision().await? {
            let _turn = self.turn.lock().await;
            self.current().await?;
        }
        Ok(())
    }
    /// The newest registry. The caller has the turn.
    async fn current(&self) -> Result<Arc<Loaded>> {
        let loaded = self.loaded();
        if loaded.revision == self.revision().await? {
            return Ok(loaded);
        }
        Ok(self.keep(read_all(self.store.as_ref()).await?))
    }
    pub async fn change<T, E: From<IdentityError>>(
        &self,
        edit: impl Fn(Registry) -> Result<(T, Registry), E>,
    ) -> Result<T, E> {
        let _turn = self.turn.lock().await;
        loop {
            let before = self.current().await?;
            let (result, after) = edit(before.registry.clone())?;
            let mut commit = Commit::default();
            after.changes(&before.registry, &mut commit)?;
            if commit.changes.is_empty() {
                return Ok(result);
            }
            let revision = before.revision + 1;
            commit.guard(CHANGES.0, CHANGES.1, before.revision);
            commit.put(CHANGES.0, CHANGES.1, revision.into());
            match self.store.commit(commit).await {
                Ok(_) => {
                    let registry = after;
                    self.keep(Loaded { revision, registry });
                    return Ok(result);
                }
                // Another process changed the credentials first.
                Err(error) if error.is_conflict() => {}
                // Without an answer, the next `refresh` finds out.
                Err(error) => return Err(failed(error).into()),
            }
        }
    }
}
struct Shown(Arc<Loaded>);
impl std::ops::Deref for Shown {
    type Target = Registry;
    fn deref(&self) -> &Registry {
        &self.0.registry
    }
}

async fn read_all(store: &dyn Store) -> Result<Loaded> {
    let ranges = [
        all(GRANTS),
        all(ISSUED),
        all(USERS),
        all(SIGNED),
        all(CHANGES.0),
    ];
    let mut loaded = Loaded {
        revision: 0,
        registry: Registry::default(),
    };
    let mut result = Ok(());
    let mut each = |range, entry: Entry| {
        if range < ranges.len() - 1 {
            // One damaged record must not hide behind the others.
            if let Err(error) = loaded.registry.add(range, entry)
                && result.is_ok()
            {
                result = Err(error);
            }
        } else if entry.key == CHANGES.1 {
            loaded.revision = entry.revision;
        }
    };
    let read = store.visit(&ranges, &mut each).await;
    read.map_err(failed)?;
    result.map(|()| loaded)
}
