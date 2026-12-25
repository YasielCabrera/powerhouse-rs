use crate::directory::{Directory, Enrollment};
use crate::{
    Claims, IdentityError, Result, TokenRules, bearer::Account, key::store::LockedFile,
    verify_bearer, verify_credential,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError, RwLock},
};
use zeroize::Zeroizing;

const MAX_REGISTRY_BYTES: u64 = 16 * 1024 * 1024;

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

#[derive(Default)]
pub(crate) struct Registry {
    pub(crate) grants: BTreeMap<Binding, Option<i64>>,
    pub(crate) directory: Directory,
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
                .map(|(key, expiry)| Claims {
                    address: key.address.clone(),
                    chain_id: key.chain_id,
                    network_id: key.network_id.clone(),
                    app_key: key.app_key.clone(),
                    expires_at: *expiry,
                })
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
struct Parsed(Zeroizing<Vec<u8>>, Registry);

enum Storage {
    Memory(Mutex<Registry>),
    Disk(PathBuf, Mutex<Option<Parsed>>),
}

/// Local authority over which accounts a key may represent. Each disk-backed
/// check rereads the current registry, including revocations by another process.
/// It parses the file again only when the bytes differ from the last read. The
/// time and size of a file cannot tell this: two changes can share both.
/// Missing or malformed authority data never grants access.
#[derive(Clone)]
pub struct Credentials(Arc<Storage>, pub(crate) Option<Arc<Enrollment>>);

impl Default for Credentials {
    fn default() -> Self {
        Self(Arc::new(Storage::Memory(Mutex::default())), None)
    }
}

impl Credentials {
    /// Create an empty registry if needed. An existing invalid registry is an error.
    pub fn open_or_create(path: impl AsRef<Path>) -> Result<Self> {
        let storage = Self(
            Arc::new(Storage::Disk(path.as_ref().to_path_buf(), Mutex::default())),
            None,
        );
        storage.access(true, |_| ())?;
        Ok(storage)
    }

    pub(crate) fn access<T>(&self, write: bool, f: impl FnOnce(&mut Registry) -> T) -> Result<T> {
        match self.0.as_ref() {
            Storage::Memory(registry) => {
                let mut registry = registry.lock().map_err(|_| IdentityError::Unavailable)?;
                Ok(f(&mut registry))
            }
            Storage::Disk(path, parsed) => {
                let file = LockedFile::acquire(path)?;
                // Taken out, so that a failure below leaves nothing behind.
                let last = parsed.lock().unwrap_or_else(PoisonError::into_inner).take();
                let mut current = match (file.read(MAX_REGISTRY_BYTES)?, last) {
                    (Some(bytes), Some(last)) if bytes == last.0 => last,
                    (Some(bytes), _) => {
                        let registry = serde_json::from_slice::<Snapshot>(&bytes)
                            .map_err(|_| IdentityError::Unavailable)?
                            .into_registry()?;
                        Parsed(bytes, registry)
                    }
                    (None, _) if write => Parsed(Zeroizing::default(), Registry::default()),
                    (None, _) => return Err(IdentityError::Unavailable),
                };
                let result = f(&mut current.1);
                if write {
                    let bytes = serde_json::to_vec(&Snapshot::from_registry(&current.1))
                        .map_err(|_| IdentityError::Unavailable)?;
                    if bytes.len() as u64 > MAX_REGISTRY_BYTES {
                        return Err(IdentityError::Unavailable);
                    }
                    file.write(&bytes)?;
                    current.0 = Zeroizing::new(bytes);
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
        self.access(true, |registry| {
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

    pub fn revoke(&self, claims: &Claims) -> Result<bool> {
        self.access(true, |registry| {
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
            .access(true, |registry| {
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
        self.access(true, |registry| {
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
        self.access(true, |registry| {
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
        self.access(false, |registry| {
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
