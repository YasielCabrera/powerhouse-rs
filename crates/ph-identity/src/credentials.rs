use crate::directory::{Directory, Enrollment};
use crate::{
    Claims, IdentityError, Result, TokenRules,
    bearer::Account,
    key::store::{LockedFile, Version},
    stored::Stored,
    verify_bearer, verify_credential,
};
use ph_store::Store;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError, RwLock},
};
use zeroize::Zeroizing;

pub(crate) const MAX_REGISTRY_BYTES: u64 = 16 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Binding {
    pub(crate) address: String,
    pub(crate) chain_id: u64,
    pub(crate) network_id: String,
    pub(crate) app_key: String,
}

fn normalized_address(address: &str) -> String {
    if address.starts_with("did:key:") {
        address.to_owned()
    } else {
        address.to_ascii_lowercase()
    }
}

impl Binding {
    pub(crate) fn claims(&self, expires_at: Option<i64>) -> Claims {
        Claims {
            address: self.address.clone(),
            chain_id: self.chain_id,
            network_id: self.network_id.clone(),
            app_key: self.app_key.clone(),
            expires_at,
        }
    }
}

impl From<&Claims> for Binding {
    fn from(claims: &Claims) -> Self {
        Self {
            address: normalized_address(&claims.address),
            chain_id: claims.chain_id,
            network_id: claims.network_id.clone(),
            app_key: claims.app_key.clone(),
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Registry {
    pub(crate) grants: BTreeMap<Binding, Option<i64>>,
    pub(crate) directory: Directory,
}

impl Registry {
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn is_empty(&self) -> bool {
        self.grants.is_empty() && self.directory.empty()
    }
    /// The bytes that the issued credentials can use if this registry is in a
    /// file. A new grant removes none of them, so a part stays free for grants.
    pub(crate) fn space(&mut self) -> Result<usize> {
        const FOR_GRANTS: usize = 64 * 1024;
        let records = std::mem::take(&mut self.directory.records);
        let others = serde_json::to_vec(&Snapshot::from_registry(self));
        self.directory.records = records;
        let others = others.map_err(|_| IdentityError::Unavailable)?.len();
        Ok((MAX_REGISTRY_BYTES as usize).saturating_sub(others + FOR_GRANTS))
    }
    /// Read the content of a registry file.
    pub(crate) fn parse(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice::<Snapshot>(bytes)
            .map_err(|_| IdentityError::Unavailable)?
            .into_registry()
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    version: u8,
    grants: Vec<Claims>,
    #[serde(default, skip_serializing_if = "Directory::empty")]
    directory: Directory,
}

impl Snapshot {
    fn from_registry(registry: &Registry) -> Self {
        Self {
            version: if registry.directory.empty() { 1 } else { 2 },
            directory: registry.directory.clone(),
            grants: registry
                .grants
                .iter()
                .map(|(binding, expiry)| binding.claims(*expiry))
                .collect(),
        }
    }

    fn into_registry(self) -> Result<Registry> {
        if !matches!(self.version, 1 | 2) || (self.version == 1 && !self.directory.empty()) {
            return Err(IdentityError::Unavailable);
        }
        let mut registry = Registry {
            directory: self.directory,
            ..Default::default()
        };
        for grant in self.grants {
            grant.validate()?;
            if registry
                .grants
                .insert((&grant).into(), grant.expires_at)
                .is_some()
            {
                return Err(IdentityError::Unavailable);
            }
        }
        Ok(registry)
    }
}

/// A parsed registry with the exact bytes that it was parsed from.
#[derive(Default)]
struct Parsed {
    /// The file that had these bytes, if a look at it can tell a change.
    version: Option<Version>,
    bytes: Zeroizing<Vec<u8>>,
    registry: Registry,
}

enum Storage {
    Memory(Mutex<Registry>),
    Disk(PathBuf, Mutex<Option<Parsed>>),
    Stored(Stored),
}

/// Local authority over which accounts a key may represent. Each disk-backed
/// check sees the current registry, including revocations by another process.
/// It opens the file and reads it only if it is another file than at the last
/// read, or has another size or time. Two changes within a short time can share
/// all of these, so for a moment after a change each check reads the file. It
/// parses the file again only when the bytes differ.
/// Missing or malformed authority data never grants access.
///
/// A registry in a store is read into memory. Call [`Self::refresh`] before the
/// first check of a request, and change it with [`Self::change`].
#[derive(Clone)]
pub struct Credentials(Arc<Storage>, pub(crate) Option<Arc<Enrollment>>);

impl Default for Credentials {
    fn default() -> Self {
        Self::from(Registry::default())
    }
}
impl From<Registry> for Credentials {
    fn from(registry: Registry) -> Self {
        Self(Arc::new(Storage::Memory(Mutex::new(registry))), None)
    }
}

impl Credentials {
    /// Create an empty registry if needed. An existing invalid registry is an error.
    pub fn open_or_create(path: impl AsRef<Path>) -> Result<Self> {
        let storage = Self(
            Arc::new(Storage::Disk(path.as_ref().to_path_buf(), Mutex::default())),
            None,
        );
        storage.edit(|_| ())?;
        Ok(storage)
    }
    /// The registry in this store, with one record for each credential.
    pub async fn in_store(store: Arc<dyn Store>) -> Result<Self> {
        let stored = Stored::open(store).await?;
        Ok(Self(Arc::new(Storage::Stored(stored)), None))
    }

    /// See what other processes changed. The other forms do it in each check.
    /// This reads one record of the store, and the store of the only writer
    /// has that record in memory.
    pub async fn refresh(&self) -> Result<()> {
        match self.0.as_ref() {
            Storage::Stored(stored) => stored.refresh().await,
            Storage::Memory(_) | Storage::Disk(..) => Ok(()),
        }
    }
    /// Moves with each change of credentials that are in a store.
    pub fn revision(&self) -> u64 {
        match self.0.as_ref() {
            Storage::Stored(stored) => stored.known(),
            Storage::Memory(_) | Storage::Disk(..) => 0,
        }
    }
    /// Change the registry, wherever it is. In a store, `edit` gets a copy. All
    /// that it changed there is saved with one commit, and nothing after an
    /// error. If somebody else changed the store meanwhile, `edit` runs again.
    pub async fn change<T, E: From<IdentityError>>(
        &self,
        edit: impl Fn(&Self) -> Result<T, E>,
    ) -> Result<T, E> {
        match self.0.as_ref() {
            Storage::Stored(stored) => {
                let edit = |registry| {
                    let copy = Self(Self::from(registry).0, self.1.clone());
                    let result = edit(&copy)?;
                    Ok((result, copy.read(Registry::clone)?))
                };
                stored.change(edit).await
            }
            Storage::Memory(_) | Storage::Disk(..) => edit(self),
        }
    }
    /// Whether the registry is in a store. Another server can then have a copy.
    pub fn is_stored(&self) -> bool {
        matches!(self.0.as_ref(), Storage::Stored(_))
    }
    /// Everything of the registry, for [`Self::copy`]. It has no secrets.
    pub fn export(&self) -> Result<Value> {
        let snapshot = self.read(Snapshot::from_registry)?;
        serde_json::to_value(snapshot).map_err(|_| IdentityError::Unavailable)
    }
    /// Become the registry that another server exported.
    pub async fn copy(&self, exported: Value) -> Result<()> {
        let snapshot: Snapshot =
            serde_json::from_value(exported).map_err(|_| IdentityError::Unavailable)?;
        let next = snapshot.into_registry()?;
        self.change(|copy| copy.edit(|registry| registry.clone_from(&next)))
            .await
    }
    /// Whether a check can wait for a file.
    pub fn blocks(&self) -> bool {
        matches!(self.0.as_ref(), Storage::Disk(..))
    }

    pub(crate) fn read<T>(&self, f: impl FnOnce(&Registry) -> T) -> Result<T> {
        match self.0.as_ref() {
            Storage::Stored(stored) => Ok(f(&stored.registry())),
            Storage::Memory(_) | Storage::Disk(..) => self.access(false, |registry| f(registry)),
        }
    }
    pub(crate) fn edit<T>(&self, f: impl FnOnce(&mut Registry) -> T) -> Result<T> {
        self.access(true, f)
    }
    fn access<T>(&self, write: bool, f: impl FnOnce(&mut Registry) -> T) -> Result<T> {
        match self.0.as_ref() {
            Storage::Stored(_) => Err(IdentityError::Stored),
            Storage::Memory(registry) => {
                let mut registry = registry.lock().map_err(|_| IdentityError::Unavailable)?;
                Ok(f(&mut registry))
            }
            Storage::Disk(path, parsed) => {
                let file = LockedFile::acquire(path)?;
                // Taken out, so that a failure below leaves nothing behind.
                let last = parsed.lock().unwrap_or_else(PoisonError::into_inner).take();
                let mut current = match (file.find()?, last) {
                    (Some(found), Some(last))
                        if found.version.is_some() && found.version == last.version =>
                    {
                        last
                    }
                    (Some(found), last) => {
                        let version = found.version;
                        let bytes = found.read(MAX_REGISTRY_BYTES)?;
                        match last {
                            Some(last) if last.bytes == bytes => Parsed { version, ..last },
                            _ => Parsed {
                                version,
                                registry: Registry::parse(&bytes)?,
                                bytes,
                            },
                        }
                    }
                    (None, _) if write => Parsed::default(),
                    (None, _) => return Err(IdentityError::Unavailable),
                };
                let result = f(&mut current.registry);
                if write {
                    let bytes = serde_json::to_vec(&Snapshot::from_registry(&current.registry))
                        .map_err(|_| IdentityError::Unavailable)?;
                    if bytes != *current.bytes {
                        if bytes.len() as u64 > MAX_REGISTRY_BYTES {
                            return Err(IdentityError::Unavailable);
                        }
                        file.write(&bytes)?;
                        current.bytes = Zeroizing::new(bytes);
                        current.version = None;
                    }
                }
                *parsed.lock().unwrap_or_else(PoisonError::into_inner) = Some(current);
                Ok(result)
            }
        }
    }

    /// Trusted administration only. The grant lifetime is independent of any
    /// individual bearer. Do not auto-enroll a self-asserted bearer subject.
    pub fn grant(&self, claims: &Claims, expires_at: Option<i64>) -> Result<()> {
        claims.validate()?;
        self.edit(|registry| {
            registry.grants.insert(claims.into(), expires_at);
        })
    }

    /// Import an active wallet proof from a trusted, current Renown response.
    /// The host must independently establish that it has not been revoked.
    pub fn grant_credential(&self, credential: &Value, now_seconds: i64) -> Result<Claims> {
        let claims = verify_credential(credential, now_seconds)?;
        self.grant(&claims, claims.expires_at)?;
        Ok(claims)
    }

    /// Every binding that a grant approves, with its end.
    pub fn grants(&self) -> Result<Vec<Claims>> {
        self.read(|registry| {
            let grants = registry.grants.iter();
            grants.map(|(key, end)| key.claims(*end)).collect()
        })
    }
    pub fn revoke(&self, claims: &Claims) -> Result<bool> {
        self.edit(|registry| {
            let count = registry
                .directory
                .invalidate(|entry| claims.same_binding(entry));
            registry.grants.remove(&claims.into()).is_some() || count > 0
        })
    }

    /// Atomically transfer a trusted binding to a new key. Its deadline is
    /// preserved, including if the old grant was already expired.
    pub fn replace_key(&self, claims: &Claims, new_app_key: &str) -> Result<Claims> {
        let mut next = claims.clone();
        next.app_key = new_app_key.into();
        next.validate()?;
        next.expires_at = self
            .edit(|registry| {
                let deadline = registry.grants.remove(&claims.into())?;
                registry
                    .directory
                    .invalidate(|entry| claims.same_binding(entry));
                registry.grants.insert((&next).into(), deadline);
                Some(deadline)
            })?
            .ok_or(IdentityError::NotAdmitted)?;
        Ok(next)
    }

    /// Revoke every matching binding. Optional filters mirror Renown
    /// invalidation events for a specific chain and app.
    pub fn invalidate(
        &self,
        address: &str,
        chain_id: Option<u64>,
        app_key: Option<&str>,
    ) -> Result<usize> {
        let address = normalized_address(address);
        self.edit(|registry| {
            let before = registry.grants.len();
            registry.grants.retain(|key, _| {
                !(key.address == address
                    && chain_id.is_none_or(|chain| chain == key.chain_id)
                    && app_key.is_none_or(|app| app == key.app_key))
            });
            before - registry.grants.len()
                + registry.directory.invalidate(|entry| {
                    normalized_address(&entry.address) == address
                        && chain_id.is_none_or(|chain| chain == entry.chain_id)
                        && app_key.is_none_or(|app| app == entry.app_key)
                })
        })
    }

    /// Revoke every account binding of an app key, for example after a leak.
    pub fn invalidate_key(&self, app_key: &str) -> Result<usize> {
        self.edit(|registry| {
            let before = registry.grants.len();
            registry.grants.retain(|key, _| key.app_key != app_key);
            before - registry.grants.len()
                + registry
                    .directory
                    .invalidate(|entry| entry.app_key == app_key)
        })
    }

    /// Check both the current account grant and the original carrier expiry
    /// before delivering data to an established subscriber.
    pub fn is_authorized(&self, claims: &Claims, now_seconds: i64) -> Result<bool> {
        if claims
            .expires_at
            .is_some_and(|expiry| expiry <= now_seconds)
        {
            return Ok(false);
        }
        self.read(|registry| {
            registry
                .grants
                .get(&claims.into())
                .is_some_and(|end| end.is_none_or(|t| now_seconds < t))
                || self.1.as_ref().is_some_and(|allowed| {
                    allowed.accepts(claims) && registry.directory.admits(claims, now_seconds)
                })
        })
    }

    pub fn authenticate(
        &self,
        authorization: &str,
        now_seconds: i64,
        rules: &TokenRules,
    ) -> Result<Claims> {
        let claims = verify_bearer(authorization, now_seconds, rules)?;
        self.authorize(claims, now_seconds)
    }

    /// Shared HTTP and WebSocket admission. A missing carrier is anonymous,
    /// while a supplied but invalid carrier is an authentication failure.
    pub fn authenticate_optional(
        &self,
        authorization: Option<&str>,
        now_seconds: i64,
        rules: &TokenRules,
    ) -> Result<Option<Claims>> {
        authorization
            .map(|header| self.authenticate(header, now_seconds, rules))
            .transpose()
    }

    pub fn authenticate_websocket(
        &self,
        params: &Value,
        now_seconds: i64,
        rules: &TokenRules,
    ) -> Result<Option<Claims>> {
        self.authenticate_optional(crate::websocket_authorization(params)?, now_seconds, rules)
    }

    /// Check a previously signature-verified ordinary action against the local
    /// registry. Delegated actions carry their own separate proof.
    pub fn authorize_action(&self, action: &Value, now_seconds: i64) -> Result<Claims> {
        self.authorize(Claims::ordinary(action)?, now_seconds)
    }

    fn authorize(&self, claims: Claims, now_seconds: i64) -> Result<Claims> {
        self.is_authorized(&claims, now_seconds)?
            .then_some(claims)
            .ok_or(IdentityError::NotAdmitted)
    }
}

impl Claims {
    pub(crate) fn from_action(action: &Value) -> Result<Self> {
        let signer = &action["context"]["signer"];
        let account = Account::deserialize(&signer["user"]).map_err(|_| IdentityError::Subject)?;
        let claims = Self {
            address: account.address,
            chain_id: account.chain_id,
            network_id: account.network_id,
            app_key: signer["app"]["key"]
                .as_str()
                .ok_or(IdentityError::Subject)?
                .to_owned(),
            expires_at: None,
        };
        claims.validate()?;
        Ok(claims)
    }

    /// The account and the key that an action without a delegation claims. Its
    /// signature must be verified, and the account still needs a proof.
    pub fn ordinary(action: &Value) -> Result<Self> {
        let key = crate::delegation::ordinary_key(action)?;
        let claims = Self::from_action(action)?;
        (claims.app_key == key)
            .then_some(claims)
            .ok_or(IdentityError::Subject)
    }

    /// Compare an authenticated account and key to an already verified action.
    /// Use this for direct writes, where the caller also signed the action.
    pub fn matches_action(&self, action: &Value) -> bool {
        Self::ordinary(action).is_ok_and(|other| self.same_binding(&other))
    }

    pub fn same_binding(&self, other: &Claims) -> bool {
        Binding::from(self) == Binding::from(other)
    }
}

/// Verified, issued account proofs for replay. This index is intentionally
/// separate from the revocable registry consulted during session admission.
#[derive(Default, Clone)]
pub struct IssuedCredentials(Arc<RwLock<BTreeSet<Binding>>>);

impl IssuedCredentials {
    /// Record only after checking the original wallet signature. Rebuild the
    /// index from issuer-signed proofs on restart.
    pub fn record(&self, credential: &Value) -> Result<Claims> {
        let claims = crate::verify_issued_credential(credential)?;
        self.0
            .write()
            .map_err(|_| IdentityError::Unavailable)?
            .insert((&claims).into());
        Ok(claims)
    }

    /// Resolve the identity of an ordinary action after signature verification.
    /// Use `verify_delegated_action` first for actions carrying a statement.
    pub fn authorize_action(&self, action: &Value) -> Result<Claims> {
        let claims = Claims::ordinary(action)?;
        self.0
            .read()
            .map_err(|_| IdentityError::Unavailable)?
            .contains(&(&claims).into())
            .then_some(claims)
            .ok_or(IdentityError::NotAdmitted)
    }
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use super::*;
    use std::{thread::sleep, time::Duration};

    #[test]
    fn checks_do_not_read_a_file_that_nobody_changed() {
        const NOW: i64 = 1_800_000_000;
        let folder = tempfile::tempdir().unwrap();
        let [server, other] =
            [(); 2].map(|()| Credentials::open_or_create(folder.path().join("a.json")).unwrap());
        let [ada, eve] = ["0x1", "0x2"].map(|address| Claims {
            address: format!("{address:0<42}"),
            chain_id: 1,
            network_id: "eip155".into(),
            app_key: crate::AppKey::generate().did().into(),
            expires_at: None,
        });
        let is_admitted = |claims: &Claims| server.is_authorized(claims, NOW).unwrap();
        server.grant(&ada, None).unwrap();
        let Storage::Disk(_, parsed) = server.0.as_ref() else {
            panic!("the registry must be in a file");
        };
        // Right after a change each check reads the file.
        let knows_the_version = (0..600).any(|_| {
            assert!(is_admitted(&ada));
            let known = parsed.lock().unwrap().as_ref().unwrap().version.is_some();
            if !known {
                sleep(Duration::from_millis(100));
            }
            known
        });
        assert!(
            knows_the_version,
            "the file system of the temporary folder does not tell when a file changed"
        );
        // This account is only in memory, so a read would forget it.
        let mut memory = parsed.lock().unwrap();
        let grants = &mut memory.as_mut().unwrap().registry.grants;
        grants.insert((&eve).into(), None);
        drop(memory);
        for _ in 0..1000 {
            assert!(is_admitted(&eve));
        }
        assert!(other.revoke(&ada).unwrap());
        assert!(!is_admitted(&ada));
        assert!(!is_admitted(&eve));
        // Two changes in the same moment.
        other.grant(&ada, None).unwrap();
        assert!(is_admitted(&ada));
        assert!(other.revoke(&ada).unwrap());
        assert!(!is_admitted(&ada));
    }
}
