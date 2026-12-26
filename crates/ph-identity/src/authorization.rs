//! Host-level permissions are distinct from document-scope grants. A resolver
//! must pass both checks before exposing a protected scope or mutating it.
use crate::{Claims, IdentityError, Result, key::store::LockedFile};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    net::IpAddr,
    path::Path,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum AuthorizationPolicy {
    Open,
    AdminOnly,
    DocumentPermissions,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PermissionLevel {
    Read,
    Write,
    Admin,
}

/// Kept with the grant so a restart, revocation or document erasure can
/// never detach the audit fields from the permission they describe.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GrantRecord {
    pub granted_by: String,
    pub created_at: String,
    pub updated_at: String,
}

impl GrantRecord {
    fn new(who: &str, at: &str, previous: Option<&Self>) -> Self {
        Self {
            granted_by: who.to_ascii_lowercase(),
            created_at: previous.map_or_else(|| at.to_owned(), |p| p.created_at.clone()),
            updated_at: at.to_owned(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DocumentPermissions {
    pub owner: Option<String>,
    pub protected: Option<bool>,
    pub parents: BTreeSet<String>,
    pub grants: BTreeMap<String, PermissionLevel>,
    pub operations: BTreeMap<String, BTreeSet<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub records: BTreeMap<String, GrantRecord>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub operation_records: BTreeMap<String, BTreeMap<String, GrantRecord>>,
}

/// A serializable snapshot of the Switchboard permission tables and the
/// canonical parent links at the same revision. Only trusted host code may
/// update it. Never hydrate it from a document or a user's request payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Authorization {
    policy: AuthorizationPolicy,
    admins: BTreeSet<String>,
    default_protection: bool,
    documents: BTreeMap<String, DocumentPermissions>,
}

fn address(user: Option<&str>) -> Option<String> {
    user.filter(|s| !s.is_empty()).map(str::to_ascii_lowercase)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Owner {
    pub owner: String,
}
impl Owner {
    pub fn of(verified: &Claims) -> Result<Self> {
        verified.validate()?;
        let owner = verified.address.to_ascii_lowercase();
        Ok(Self { owner })
    }
    pub fn parse(record: Value) -> Result<String> {
        let record: Self =
            serde_json::from_value(record).map_err(|_| IdentityError::Unavailable)?;
        address(Some(&record.owner)).ok_or(IdentityError::Unavailable)
    }
    fn read(file: &LockedFile) -> Result<Option<String>> {
        let Some(bytes) = file.read(4096)? else {
            return Ok(None);
        };
        let record = serde_json::from_slice(&bytes).map_err(|_| IdentityError::Unavailable)?;
        Self::parse(record).map(Some)
    }
    /// The owner in this file. Without one, this account becomes the owner.
    pub fn claim(path: &Path, verified: &Claims) -> Result<String> {
        let record = Self::of(verified)?;
        let file = LockedFile::acquire(path)?;
        if let Some(owner) = Self::read(&file)? {
            return Ok(owner);
        }
        file.write(&serde_json::to_vec(&record).map_err(|_| IdentityError::Unavailable)?)?;
        Ok(record.owner)
    }
}

/// The account that [`Authorization::claim_local_owner`] recorded, if any.
pub fn local_owner(path: impl AsRef<Path>) -> Result<Option<String>> {
    Owner::read(&LockedFile::acquire(path.as_ref())?)
}

impl Authorization {
    pub fn new(
        policy: AuthorizationPolicy,
        admins: impl IntoIterator<Item = String>,
        default_protection: bool,
    ) -> Self {
        Self {
            policy,
            admins: admins
                .into_iter()
                .filter_map(|s| address(Some(&s)))
                .collect(),
            default_protection,
            documents: BTreeMap::new(),
        }
    }

    pub fn policy(&self) -> AuthorizationPolicy {
        self.policy
    }
    pub fn default_protection(&self) -> bool {
        self.default_protection
    }

    pub fn admins(&self) -> &BTreeSet<String> {
        &self.admins
    }

    /// Whether a stored permission makes somebody the administrator of a
    /// document, as its owner or with an ADMIN grant. Other policies than
    /// `DOCUMENT_PERMISSIONS` do not look at these.
    pub fn has_document_administrator(&self) -> bool {
        self.policy == AuthorizationPolicy::DocumentPermissions
            && self.documents.values().any(|row| {
                let mut grants = row.grants.values();
                row.owner.is_some() || grants.any(|level| *level == PermissionLevel::Admin)
            })
    }

    /// Take the policy, the administrators and the default protection from the
    /// host's settings. Owners, grants and per-document protection stay.
    pub fn configure(&mut self, settings: &Self) {
        self.policy = settings.policy;
        self.admins.clone_from(&settings.admins);
        self.default_protection = settings.default_protection;
    }

    /// These settings without the permissions of any document.
    pub fn rules(&self) -> Self {
        Self {
            policy: self.policy,
            admins: self.admins.clone(),
            default_protection: self.default_protection,
            documents: BTreeMap::new(),
        }
    }

    /// Whether `opens` depends on the permissions of the documents.
    pub fn may_open(&self, previous: &Self) -> bool {
        // Then the previous policy hid also the documents that their owners
        // opened, and this one shows them.
        previous.policy == AuthorizationPolicy::AdminOnly && self.policy != previous.policy
    }
    /// Whether these settings give everyone access to a document that
    /// `previous` refused. `previous` holds the stored permissions.
    pub fn opens(&self, previous: &Self) -> bool {
        // Documents with a protection of their own, without one, and those
        // that their owner opened.
        let public = |auth: &Self| match auth.policy {
            AuthorizationPolicy::Open => [true; 3],
            AuthorizationPolicy::DocumentPermissions => [false, !auth.default_protection, true],
            AuthorizationPolicy::AdminOnly => [false; 3],
        };
        let mut rows = previous.documents.values();
        let exists = [true, true, rows.any(|row| row.protected == Some(false))];
        let (now, before) = (public(self), public(previous));
        (0..3).any(|i| exists[i] && now[i] && !before[i])
    }

    /// Only enable this on a private, local host. The caller supplies the real
    /// bound socket IP and an independently authenticated, current account.
    /// An explicitly configured admin list always takes precedence. The file
    /// decides who came first, also between processes, and after a restart
    /// [`local_owner`] reads it again.
    pub fn claim_local_owner(
        &mut self,
        path: impl AsRef<Path>,
        bound_ip: IpAddr,
        verified: &Claims,
    ) -> Result<bool> {
        if !self.can_be_claimed(bound_ip)? {
            return Ok(false);
        }
        Ok(self.accept_owner(Owner::claim(path.as_ref(), verified)?, verified))
    }
    /// Whether the first verified account becomes the administrator. An error
    /// for an address that others can reach.
    pub fn can_be_claimed(&self, bound_ip: IpAddr) -> Result<bool> {
        if !self.admins.is_empty() || self.policy == AuthorizationPolicy::Open {
            return Ok(false);
        }
        if !bound_ip.is_loopback() {
            return Err(IdentityError::NotAdmitted);
        }
        Ok(true)
    }
    /// Make the recorded owner the administrator. Returns whether it is this
    /// account.
    pub fn accept_owner(&mut self, owner: String, verified: &Claims) -> bool {
        let matches = owner.eq_ignore_ascii_case(&verified.address);
        self.admins.insert(owner);
        matches
    }

    pub fn is_supreme_admin(&self, user: Option<&str>) -> bool {
        self.policy == AuthorizationPolicy::Open
            || address(user).is_some_and(|u| self.admins.contains(&u))
    }

    pub fn can_create(&self, user: Option<&str>) -> bool {
        self.is_supreme_admin(user)
            || (self.policy == AuthorizationPolicy::DocumentPermissions
                && user.is_some_and(|s| !s.is_empty()))
    }

    pub fn can_read(&self, id: &str, user: Option<&str>) -> bool {
        self.can_access(id, user, PermissionLevel::Read)
    }

    pub fn can_write(&self, id: &str, user: Option<&str>) -> bool {
        self.can_access(id, user, PermissionLevel::Write)
    }

    /// Ownership and ADMIN rights are local to the document. An inherited
    /// ADMIN permits reads and writes but never grants management rights.
    pub fn can_manage(&self, id: &str, user: Option<&str>) -> bool {
        if self.is_supreme_admin(user) {
            return true;
        }
        if self.policy != AuthorizationPolicy::DocumentPermissions {
            return false;
        }
        let (Some(row), Some(user)) = (self.documents.get(id), address(user)) else {
            return false;
        };
        row.owner.as_ref() == Some(&user) || row.grants.get(&user) == Some(&PermissionLevel::Admin)
    }

    /// An explicit list for an operation overrides ordinary WRITE grants.
    /// Purge always needs local document administration.
    pub fn can_mutate(&self, id: &str, operation: &str, user: Option<&str>) -> bool {
        self.can_mutate_via(id, operation, user, None)
    }
    /// A live host supplies its canonical committed parent graph. Offline
    /// snapshots instead use the links embedded in their permission rows.
    pub fn can_mutate_via(
        &self,
        id: &str,
        operation: &str,
        user: Option<&str>,
        parents: Option<&BTreeMap<String, BTreeSet<String>>>,
    ) -> bool {
        if self.is_supreme_admin(user) {
            return true;
        }
        if self.policy != AuthorizationPolicy::DocumentPermissions {
            return false;
        }
        if operation == "PURGE_DOCUMENT" {
            return self.can_manage(id, user);
        }
        if let Some(entries) = self
            .documents
            .get(id)
            .and_then(|row| row.operations.get(operation))
            && !entries.is_empty()
        {
            return self.can_manage(id, user)
                || address(user).is_some_and(|u| entries.contains(&u));
        }
        self.access_via(id, user, PermissionLevel::Write, parents)
    }

    /// Whether somebody gave the user this right on an ID that is no document,
    /// such as a workflow of the settings. Only a grant for this very ID
    /// counts, not a parent and not the lack of protection. A row with an owner
    /// belongs to a document. Everyone who may create documents can choose
    /// their IDs, so such a row says nothing about anything else.
    pub fn granted(&self, id: &str, user: Option<&str>, needed: PermissionLevel) -> bool {
        self.is_supreme_admin(user)
            || self
                .granted_row(id)
                .zip(address(user))
                .and_then(|(row, user)| row.grants.get(&user))
                .is_some_and(|level| *level >= needed)
    }
    /// Like [`Self::granted`] for one operation. Its own list replaces the
    /// WRITE grants, as in [`Self::can_mutate`].
    pub fn granted_operation(&self, id: &str, operation: &str, user: Option<&str>) -> bool {
        let list = self
            .granted_row(id)
            .and_then(|row| row.operations.get(operation))
            .filter(|list| !list.is_empty());
        match list {
            Some(list) => {
                self.granted(id, user, PermissionLevel::Admin)
                    || address(user).is_some_and(|user| list.contains(&user))
            }
            None => self.granted(id, user, PermissionLevel::Write),
        }
    }
    /// Whether [`Self::granted`] can be true for any ID.
    pub fn granted_anything(&self, user: Option<&str>) -> bool {
        let user = address(user);
        self.is_supreme_admin(user.as_deref())
            || user.is_some_and(|user| {
                self.policy == AuthorizationPolicy::DocumentPermissions
                    && self
                        .documents
                        .values()
                        .any(|row| row.owner.is_none() && row.grants.contains_key(&user))
            })
    }
    fn granted_row(&self, id: &str) -> Option<&DocumentPermissions> {
        self.documents.get(id).filter(|row| {
            self.policy == AuthorizationPolicy::DocumentPermissions && row.owner.is_none()
        })
    }

    fn can_access(&self, id: &str, user: Option<&str>, needed: PermissionLevel) -> bool {
        self.access_via(id, user, needed, None)
    }
    pub fn access_via(
        &self,
        id: &str,
        user: Option<&str>,
        needed: PermissionLevel,
        parents: Option<&BTreeMap<String, BTreeSet<String>>>,
    ) -> bool {
        if self.is_supreme_admin(user) {
            return true;
        }
        if self.policy != AuthorizationPolicy::DocumentPermissions {
            return false;
        }
        let user = address(user);
        let mut protected = false;
        let mut queue = VecDeque::from([id]);
        let mut visited = BTreeSet::new();
        while let Some(next) = queue.pop_front() {
            if !visited.insert(next) {
                continue;
            }
            let row = self.documents.get(next);
            protected |= row
                .and_then(|row| row.protected)
                .unwrap_or(self.default_protection);
            if let Some(row) = row
                && let Some(u) = &user
                && ((next == id && row.owner.as_ref() == Some(u))
                    || row.grants.get(u).is_some_and(|level| *level >= needed))
            {
                return true;
            }
            if let Some(previous) = match parents {
                Some(links) => links.get(next),
                None => row.map(|r| &r.parents),
            } {
                queue.extend(previous.iter().map(String::as_str));
            }
        }
        !protected
    }

    fn row(&mut self, id: &str) -> &mut DocumentPermissions {
        self.documents.entry(id.to_owned()).or_default()
    }

    /// Administrative disclosure and backup. Request paths must authorize
    /// the caller before accessing the full permission snapshot.
    pub fn permission_rows(&self) -> impl Iterator<Item = (&str, &DocumentPermissions)> {
        self.documents.iter().map(|(id, row)| (id.as_str(), row))
    }
    pub fn permissions(&self, id: &str) -> Option<&DocumentPermissions> {
        self.documents.get(id)
    }

    /// Replace all that is stored for one document. Only a host that keeps the
    /// permissions of each document on its own needs this.
    pub fn set_permissions(&mut self, id: &str, row: Option<DocumentPermissions>) {
        match row {
            Some(row) => self.documents.insert(id.to_owned(), row),
            None => self.documents.remove(id),
        };
    }

    pub fn set_parents(&mut self, id: &str, parents: impl IntoIterator<Item = String>) {
        self.row(id).parents = parents.into_iter().collect();
    }
    pub fn replace_parents(&mut self, links: BTreeMap<String, BTreeSet<String>>) {
        for row in self.documents.values_mut() {
            row.parents.clear();
        }
        for (id, parents) in links {
            self.row(&id).parents = parents;
        }
    }

    pub fn set_protected(&mut self, id: &str, protected: bool) {
        self.row(id).protected = Some(protected);
    }

    pub fn protected(&self, id: &str) -> bool {
        self.permissions(id)
            .and_then(|p| p.protected)
            .unwrap_or(self.default_protection)
    }

    pub fn set_owner(&mut self, id: &str, owner: &str) {
        self.row(id).owner = address(Some(owner));
    }

    pub fn initialize(&mut self, id: &str, owner: &str, protected: Option<bool>) {
        let default = protected.unwrap_or(self.default_protection);
        self.row(id).protected.get_or_insert(default);
        self.set_owner(id, owner);
        self.grant_by(
            id,
            owner,
            PermissionLevel::Admin,
            owner,
            &chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        );
    }

    pub fn grant(&mut self, id: &str, user: &str, level: PermissionLevel) {
        self.grant_by(
            id,
            user,
            level,
            "system",
            &chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        );
    }

    pub fn grant_by(&mut self, id: &str, user: &str, level: PermissionLevel, who: &str, at: &str) {
        if let Some(user) = address(Some(user)) {
            let row = self.row(id);
            let record = GrantRecord::new(who, at, row.records.get(&user));
            row.records.insert(user.clone(), record);
            row.grants.insert(user, level);
        }
    }

    pub fn revoke(&mut self, id: &str, user: &str) -> bool {
        let address = user.to_ascii_lowercase();
        self.documents.get_mut(id).is_some_and(|row| {
            row.records.remove(&address);
            row.grants.remove(&address).is_some()
        })
    }

    pub fn grant_operation(&mut self, id: &str, operation: &str, user: &str) {
        self.grant_operation_by(
            id,
            operation,
            user,
            "system",
            &chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        );
    }

    pub fn grant_operation_by(
        &mut self,
        id: &str,
        operation: &str,
        user: &str,
        who: &str,
        at: &str,
    ) {
        if let Some(user) = address(Some(user)) {
            let row = self.row(id);
            let records = row.operation_records.entry(operation.into()).or_default();
            let record = GrantRecord::new(who, at, records.get(&user));
            records.insert(user.clone(), record);
            row.operations
                .entry(operation.into())
                .or_default()
                .insert(user);
        }
    }

    pub fn revoke_operation(&mut self, id: &str, operation: &str, user: &str) -> bool {
        let Some(row) = self.documents.get_mut(id) else {
            return false;
        };
        let Some(grants) = row.operations.get_mut(operation) else {
            return false;
        };
        let removed = grants.remove(&user.to_ascii_lowercase());
        if let Some(records) = row.operation_records.get_mut(operation) {
            records.remove(&user.to_ascii_lowercase());
            if records.is_empty() {
                row.operation_records.remove(operation);
            }
        }
        if grants.is_empty() {
            row.operations.remove(operation);
        }
        removed
    }

    pub fn remove_document(&mut self, id: &str) -> Option<DocumentPermissions> {
        for row in self.documents.values_mut() {
            row.parents.remove(id);
        }
        self.documents.remove(id)
    }
}
