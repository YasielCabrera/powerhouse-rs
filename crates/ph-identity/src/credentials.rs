use crate::directory::{Directory, Enrollment};
use crate::{
    Claims, IdentityError, Result, TokenRules,
    bearer::{Account, check_bearer},
    key::store::{LockedFile, Version},
    stored::Stored,
    verify_credential,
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

/// A parsed registry with the exact bytes that it was parsed from. It never
/// changes, so many checks can use it at once.
#[derive(Clone, Default)]
struct Parsed {
    /// The file that had these bytes, if a look at it can tell a change.
    version: Option<Version>,
    bytes: Arc<Zeroizing<Vec<u8>>>,
    registry: Arc<Registry>,
}

/// The last registry that was read from a file. Only the owner of the file lock
/// replaces it. The checks go on with it until then.
#[derive(Default)]
struct Last {
    parsed: RwLock<Option<Parsed>>,
    /// How often somebody needed the lock of the file.
    #[cfg(test)]
    locks: std::sync::atomic::AtomicUsize,
}

impl Last {
    fn get(&self) -> Option<Parsed> {
        let last = self.parsed.read().unwrap_or_else(PoisonError::into_inner);
        last.clone()
    }
    fn set(&self, parsed: Option<Parsed>) {
        *self.parsed.write().unwrap_or_else(PoisonError::into_inner) = parsed;
    }
    /// The registry in the file whose lock this is.
    fn load(&self, file: &LockedFile<'_>) -> Result<Option<Parsed>> {
        #[cfg(test)]
        self.locks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let Some(found) = file.find()? else {
            return Ok(None);
        };
        let version = found.version;
        let last = self.get();
        if let Some(last) = &last
            && version.is_some()
            && version == last.version
        {
            return Ok(Some(last.clone()));
        }
        let bytes = found.read(MAX_REGISTRY_BYTES)?;
        let now = match last {
            Some(last) if *last.bytes == bytes => Parsed { version, ..last },
            _ => Parsed {
                version,
                registry: Registry::parse(&bytes)?.into(),
                bytes: bytes.into(),
            },
        };
        self.set(Some(now.clone()));
        Ok(Some(now))
    }
}

enum Storage {
    Memory(Mutex<Registry>),
    Disk(PathBuf, Last),
    Stored(Stored),
}

/// The registry in memory, if the file is still the one that it came from. This
/// takes no lock: a writer replaces the file at once, so it is the old one or the
/// new one. It does not open the file either, because many threads that open the
/// same file wait for each other.
#[cfg(unix)]
fn unchanged(path: &Path, last: &Last) -> Option<Arc<Registry>> {
    let version = crate::key::store::version_at(path)?;
    let last = last.get()?;
    (last.version == Some(version)).then_some(last.registry)
}
/// Only an open file tells its version on Windows, and an open file cannot
/// always be replaced there. A revocation must not fail because of a check, so
/// each check takes the lock.
#[cfg(not(unix))]
fn unchanged(_: &Path, _: &Last) -> Option<Arc<Registry>> {
    None
}

/// Local authority over which accounts a key may represent. Each disk-backed
/// check sees the current registry, including revocations by another process.
/// It asks for the state of the file, and locks and reads it only if it is
/// another one than at the last read, or has another size or time. Two changes
/// within a short time can share all of these, so for a moment after a change
/// each check reads the file. It parses the file again only when the bytes
/// differ. On Windows each check takes the lock. A network file system can tell
/// an old state for a while, so servers on several computers need a store.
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
            Arc::new(Storage::Disk(path.as_ref().to_path_buf(), Last::default())),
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
            Storage::Disk(path, last) => {
                if let Some(registry) = unchanged(path, last) {
                    return Ok(f(&registry));
                }
                let now = last.load(&LockedFile::acquire(path)?)?;
                let now = now.ok_or(IdentityError::Unavailable)?;
                Ok(f(&now.registry))
            }
            Storage::Memory(registry) => {
                let registry = registry.lock().map_err(|_| IdentityError::Unavailable)?;
                Ok(f(&registry))
            }
        }
    }
    pub(crate) fn edit<T>(&self, f: impl FnOnce(&mut Registry) -> T) -> Result<T> {
        self.try_edit(|registry| Ok(f(registry)))
    }
    /// Save what `f` changed. A file stays as it is after an error.
    pub(crate) fn try_edit<T>(&self, f: impl FnOnce(&mut Registry) -> Result<T>) -> Result<T> {
        match self.0.as_ref() {
            Storage::Stored(_) => Err(IdentityError::Stored),
            Storage::Memory(registry) => {
                let mut registry = registry.lock().map_err(|_| IdentityError::Unavailable)?;
                f(&mut registry)
            }
            Storage::Disk(path, last) => {
                let file = LockedFile::acquire(path)?;
                let old = last.load(&file)?.unwrap_or_default();
                let mut registry = Registry::clone(&old.registry);
                let result = f(&mut registry)?;
                let bytes = serde_json::to_vec(&Snapshot::from_registry(&registry))
                    .map_err(|_| IdentityError::Unavailable)?;
                if bytes == **old.bytes {
                    let registry = registry.into();
                    last.set(Some(Parsed { registry, ..old }));
                    return Ok(result);
                }
                if bytes.len() as u64 > MAX_REGISTRY_BYTES {
                    return Err(IdentityError::Unavailable);
                }
                let written = file.write(&bytes);
                last.set(written.is_ok().then(|| Parsed {
                    version: None,
                    bytes: Arc::new(bytes.into()),
                    registry: registry.into(),
                }));
                written.map(|()| result)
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
        let bearer = check_bearer(authorization, now_seconds, rules)?;
        self.is_authorized(&bearer.claims, now_seconds)?
            .then(|| bearer.admitted(now_seconds))
            .ok_or(IdentityError::NotAdmitted)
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
    use std::{
        sync::atomic::{AtomicBool, Ordering::SeqCst},
        thread::sleep,
        time::Duration,
    };

    const NOW: i64 = 1_800_000_000;

    /// The memory of these credentials as soon as it knows the version of the
    /// file. Right after a change each check reads the file.
    fn known(server: &Credentials) -> &Last {
        let Storage::Disk(_, last) = server.0.as_ref() else {
            panic!("the registry must be in a file");
        };
        let knows_the_version = (0..600).any(|_| {
            server.read(|_| ()).unwrap();
            let known = last.get().unwrap().version.is_some();
            if !known {
                sleep(Duration::from_millis(100));
            }
            known
        });
        assert!(
            knows_the_version,
            "the file system of the temporary folder does not tell when a file changed"
        );
        last
    }

    #[test]
    fn checks_do_not_read_a_file_that_nobody_changed() {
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
        let last = known(&server);
        assert!(is_admitted(&ada));
        // This account is only in memory, so a read would forget it.
        let mut memory = last.get().unwrap();
        let grants = &mut Arc::make_mut(&mut memory.registry).grants;
        grants.insert((&eve).into(), None);
        last.set(Some(memory));
        // They do not wait for the lock of the file either.
        let path = folder.path().join("a.json");
        let lock = cfg!(unix).then(|| LockedFile::acquire(&path).unwrap());
        let (done, checks) = std::sync::mpsc::channel();
        let (again, who) = (server.clone(), eve.clone());
        std::thread::spawn(move || {
            let all = (0..1000).all(|_| again.is_authorized(&who, NOW).unwrap());
            done.send(all).unwrap();
        });
        assert!(checks.recv_timeout(Duration::from_secs(30)).unwrap());
        drop(lock);
        assert!(other.revoke(&ada).unwrap());
        assert!(!is_admitted(&ada));
        assert!(!is_admitted(&eve));
        // Two changes in the same moment.
        other.grant(&ada, None).unwrap();
        assert!(is_admitted(&ada));
        assert!(other.revoke(&ada).unwrap());
        assert!(!is_admitted(&ada));
    }

    /// Only a file that changed just now needs its lock for a check.
    #[test]
    #[cfg(unix)]
    fn a_change_and_a_long_edit_do_not_send_the_checks_to_the_lock() {
        const READERS: usize = 8;
        let folder = tempfile::tempdir().unwrap();
        let [server, other] =
            [(); 2].map(|()| Credentials::open_or_create(folder.path().join("a.json")).unwrap());
        std::thread::scope(|scope| {
            // They end with this value, also after a failure.
            let goes_on = Arc::new(());
            for _ in 0..READERS {
                let goes_on = Arc::downgrade(&goes_on);
                let server = &server;
                scope.spawn(move || {
                    while goes_on.strong_count() > 0 {
                        server.read(|_| ()).unwrap();
                        sleep(Duration::from_millis(1));
                    }
                });
            }
            other
                .edit(|registry| registry.directory.signed.insert("a".into(), 1))
                .unwrap();
            let last = known(&server);
            // Each reader can be on its way to the lock now, but only once.
            let locks = last.locks.load(SeqCst);
            for _ in 0..1000 {
                server.read(|_| ()).unwrap();
            }
            assert!(last.locks.load(SeqCst) <= locks + READERS);
        });
        let last = known(&server);
        let locks = last.locks.load(SeqCst);
        // This edit holds the lock and saves nothing.
        let refused = server.try_edit(|registry| {
            registry.directory.signed.clear();
            let (done, checks) = std::sync::mpsc::channel();
            let again = server.clone();
            std::thread::spawn(move || {
                let check = |_| again.read(|registry| registry.directory.signed.len());
                done.send((0..1000).all(|n| check(n).unwrap() == 1))
                    .unwrap();
            });
            assert!(checks.recv_timeout(Duration::from_secs(30)).unwrap());
            Err::<(), _>(IdentityError::NotAdmitted)
        });
        assert!(matches!(refused, Err(IdentityError::NotAdmitted)));
        assert_eq!(
            server
                .read(|registry| registry.directory.signed.len())
                .unwrap(),
            1
        );
        assert_eq!(last.locks.load(SeqCst), locks + 1);
    }

    /// Another process grants an account while others read without a lock. After
    /// a change they need the lock for a moment, so there are many files.
    #[test]
    fn readers_never_see_an_older_file_after_a_newer_one() {
        let folder = tempfile::tempdir().unwrap();
        let key = crate::AppKey::generate();
        let account = |n: usize| Claims {
            address: format!("0x{n:040}"),
            chain_id: 1,
            network_id: "eip155".into(),
            app_key: key.did().into(),
            expires_at: None,
        };
        let files = Vec::from_iter((0..30).map(|n| {
            let path = folder.path().join(n.to_string());
            let [server, other] = [(); 2].map(|()| Credentials::open_or_create(&path).unwrap());
            other.grant(&account(0), None).unwrap();
            (server, other)
        }));
        for (server, _) in &files {
            known(server);
        }
        for (server, other) in &files {
            let is_written = AtomicBool::new(false);
            std::thread::scope(|scope| {
                for _ in 0..4 {
                    scope.spawn(|| {
                        let mut last = 1;
                        while last < 2 {
                            let least = if is_written.load(SeqCst) { 2 } else { last };
                            last = server.read(|registry| registry.grants.len()).unwrap();
                            assert!(last >= least, "{last} after {least}");
                        }
                    });
                }
                other.grant(&account(1), None).unwrap();
                is_written.store(true, SeqCst);
            });
        }
    }
}
