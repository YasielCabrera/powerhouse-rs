//! Optional, self-hosted Renown directory. Wallet issuance, profile changes and
//! revocation share the same locked snapshot as the operator's local grants.
//! Private keys are never accepted here.
use crate::{
    Claims, Credentials, IdentityError, Result,
    proof::{Window, check_message, verify},
};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::OnceLock,
};
use uuid::Uuid;

mod issued;
#[cfg(all(test, feature = "wallet", not(target_arch = "wasm32")))]
mod tests;
use issued::Issued;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Enrollment {
    /// The chain of the accounts.
    pub chain_id: u64,
    /// The addresses that may sign in.
    pub accounts: BTreeSet<String>,
}
impl Enrollment {
    pub fn validate(&self) -> Result<()> {
        if self.chain_id == 0
            || self.chain_id > i32::MAX as u64
            || self.accounts.is_empty()
            || !self.accounts.iter().all(|a| address(a))
        {
            return Err(IdentityError::Subject);
        }
        Ok(())
    }
    pub(crate) fn accepts(&self, claims: &Claims) -> bool {
        claims.network_id == "eip155"
            && claims.chain_id == self.chain_id
            && self.accepts_address(&claims.address)
    }
    fn accepts_address(&self, address: &str) -> bool {
        self.accounts
            .iter()
            .any(|a| a.eq_ignore_ascii_case(address))
    }
}
fn address(value: &str) -> bool {
    value
        .strip_prefix("0x")
        .is_some_and(|hex| hex.len() == 40 && hex.bytes().all(|c| c.is_ascii_hexdigit()))
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RenownRecord {
    pub document_id: String,
    pub credential: Value,
    pub revoked: bool,
    claims: Claims,
    #[serde(skip)]
    checked: Checked,
}
impl RenownRecord {
    /// When the credential is valid. None if its signature is wrong, or if it is
    /// about another account or key. Nothing changes the credential of a record,
    /// so only the first call verifies the signature.
    fn window(&self) -> Option<Window> {
        *self.checked.0.get_or_init(|| {
            let (claims, window) = verify(&self.credential, None).ok()?;
            claims.same_binding(&self.claims).then_some(window)
        })
    }
}
/// What the signature of a record proves, after somebody asked. It follows from
/// the credential, so it makes no difference between two records.
#[derive(Clone, Debug, Default)]
struct Checked(OnceLock<Option<Window>>);
impl PartialEq for Checked {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UserProfile {
    pub document_id: String,
    pub eth_address: String,
    pub username: Option<String>,
    pub user_image: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "camelCase")]
pub struct ProfileUpdate {
    pub username: Option<String>,
    pub user_image: Option<String>,
}

#[derive(Default, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Directory {
    pub(crate) records: Issued,
    pub(crate) users: BTreeMap<String, UserProfile>,
    // Signed profile updates cannot roll a profile back to an older value
    // even while their ten-minute signature window remains open.
    pub(crate) signed: BTreeMap<String, i64>,
}
impl Directory {
    pub(crate) fn empty(&self) -> bool {
        self.records.is_empty() && self.users.is_empty() && self.signed.is_empty()
    }
    pub(crate) fn admits(&self, claims: &Claims, now: i64) -> bool {
        self.records.of(&claims.address).any(|r| {
            !r.revoked
                && r.claims.expires_at.is_none_or(|end| now < end)
                && r.claims.same_binding(claims)
                && r.window().is_some_and(|window| window.contains(now))
        })
    }
    pub(crate) fn invalidate(&mut self, matches: impl Fn(&Claims) -> bool) -> usize {
        self.records.revoke(|_, claims| matches(claims))
    }
}

/// A bearer has already passed HTTP admission. Recheck its binding in the
/// same transaction as the write. Wallet signatures use the SDK message text.
pub enum RenownAuth<'a> {
    Bearer(&'a Claims),
    Personal {
        signature: &'a str,
        timestamp: &'a str,
    },
}
impl RenownAuth<'_> {
    fn verify(
        &self,
        registry: &crate::credentials::Registry,
        policy: &Enrollment,
        account: &str,
        now: i64,
        message: impl FnOnce(&str) -> String,
    ) -> Result<Option<i64>> {
        if !policy.accepts_address(account) {
            return Err(IdentityError::NotAdmitted);
        }
        match self {
            Self::Bearer(c) => {
                let active = registry
                    .grants
                    .get(&(*c).into())
                    .is_some_and(|end| end.is_none_or(|t| now / 1000 < t))
                    || registry.directory.admits(c, now / 1000);
                if !active
                    || c.expires_at.is_some_and(|t| t <= now / 1000)
                    || !c.address.eq_ignore_ascii_case(account)
                    || !policy.accepts(c)
                {
                    return Err(IdentityError::NotAdmitted);
                }
                Ok(None)
            }
            Self::Personal {
                signature,
                timestamp,
            } => {
                let instant = DateTime::parse_from_rfc3339(timestamp)
                    .map_err(|_| IdentityError::Time)?
                    .timestamp_millis();
                if instant.abs_diff(now) > 600_000 {
                    return Err(IdentityError::Time);
                }
                check_message(account, &message(timestamp), signature)?;
                Ok(Some(instant))
            }
        }
    }
}

impl Credentials {
    pub fn with_directory(mut self, policy: Enrollment) -> Result<Self> {
        policy.validate()?;
        self.1 = Some(policy.into());
        Ok(self)
    }
    fn policy(&self) -> Result<&Enrollment> {
        self.1.as_deref().ok_or(IdentityError::NotAdmitted)
    }

    /// A repeated mutation returns its original id. A revocation is terminal
    /// for the credential id, including across server restarts.
    ///
    /// This also removes ended credentials that nobody needs. An account with
    /// too many others gets [`IdentityError::TooManyCredentials`] or
    /// [`IdentityError::TooManyRevoked`], and all of them stay valid. A registry
    /// in a file has a limited size, so it can also be
    /// [`IdentityError::DirectoryFull`].
    pub fn issue(&self, credential: Value, now_seconds: i64) -> Result<String> {
        let policy = self.policy()?;
        if credential.to_string().len() > 16 * 1024 {
            return Err(IdentityError::Proof);
        }
        let (claims, window) = verify(&credential, Some(now_seconds))?;
        if !policy.accepts(&claims) {
            return Err(IdentityError::NotAdmitted);
        }
        let id = credential["id"]
            .as_str()
            .ok_or(IdentityError::Proof)?
            .to_owned();
        if id
            .strip_prefix("urn:uuid:")
            .and_then(|v| Uuid::parse_str(v).ok())
            .is_none()
            || credential["proof"]["created"] != credential["issuanceDate"]
        {
            return Err(IdentityError::Proof);
        }
        let is_file = self.blocks();
        self.try_edit(move |registry| {
            if let Some(r) = registry.directory.records.get(&id) {
                return if r.credential == credential && !r.revoked {
                    Ok(r.document_id.clone())
                } else {
                    Err(IdentityError::NotAdmitted)
                };
            }
            let document_id = Uuid::new_v4().to_string();
            let record = RenownRecord {
                document_id: document_id.clone(),
                credential,
                revoked: false,
                claims,
                checked: Checked(Some(window).into()),
            };
            let space = is_file.then(|| registry.space()).transpose()?;
            let records = &mut registry.directory.records;
            records.issue(id, record, space, now_seconds)?;
            Ok(document_id)
        })
    }
    /// An explicit account and app key are required. There is no public
    /// directory of every account ever used on a server.
    pub fn records(&self, account: &str, key: &str, revoked: bool) -> Result<Vec<RenownRecord>> {
        let policy = self.policy()?;
        if !address(account) || key.is_empty() {
            return Err(IdentityError::Subject);
        }
        self.read(|registry| {
            registry
                .directory
                .records
                .of(account)
                .filter(|r| {
                    r.claims.app_key == key
                        && r.claims.chain_id == policy.chain_id
                        && (revoked || (!r.revoked && policy.accepts(&r.claims)))
                })
                .cloned()
                .collect()
        })
    }
    /// The original wallet proof remains valid evidence for deterministic
    /// replay after a revocation. It can no longer open an HTTP session. The
    /// last credential of a key stays for this after its end, while there is
    /// space for it.
    pub fn issued_action(&self, action: &Value) -> Result<Claims> {
        let c = Claims::ordinary(action)?;
        let policy = self.policy()?;
        let is_proven = self.read(|registry| {
            let mut records = registry.directory.records.of(&c.address);
            records.any(|r| {
                r.claims.chain_id == policy.chain_id
                    && r.claims.same_binding(&c)
                    && r.window().is_some()
            })
        })?;
        is_proven.then_some(c).ok_or(IdentityError::NotAdmitted)
    }
    pub fn revoke_issued(&self, id: &str, auth: RenownAuth<'_>, now_ms: i64) -> Result<bool> {
        let policy = self.policy()?;
        self.try_edit(|registry| {
            let r = registry
                .directory
                .records
                .get(id)
                .ok_or(IdentityError::NotAdmitted)?;
            if !policy.accepts(&r.claims) {
                return Err(IdentityError::NotAdmitted);
            }
            auth.verify(registry, policy, &r.claims.address, now_ms, |t| {
                format!("Revoke Renown credential {id} at {t}")
            })?;
            registry.directory.records.revoke(|other, _| other == id);
            Ok(true)
        })
    }
    pub fn profiles(&self, accounts: &[String]) -> Result<Vec<UserProfile>> {
        let policy = self.policy()?;
        if accounts.is_empty() || accounts.len() > 100 || !accounts.iter().all(|a| address(a)) {
            return Err(IdentityError::Subject);
        }
        self.read(|registry| {
            accounts
                .iter()
                .filter(|a| policy.accepts_address(a))
                .filter_map(|a| registry.directory.users.get(&a.to_lowercase()).cloned())
                .collect()
        })
    }
    pub fn upsert_profile(
        &self,
        account: &str,
        update: ProfileUpdate,
        auth: RenownAuth<'_>,
        now_ms: i64,
    ) -> Result<String> {
        let policy = self.policy()?;
        let account = account.to_ascii_lowercase();
        if !address(&account)
            || (update.username.is_none() && update.user_image.is_none())
            || update
                .username
                .as_ref()
                .is_some_and(|s| s.len() > 256 || s.chars().any(char::is_control))
            || update
                .user_image
                .as_ref()
                .is_some_and(|s| s.len() > 256 * 1024 || s.chars().any(char::is_control))
        {
            return Err(IdentityError::Subject);
        }
        let payload = serde_json::to_vec(&update).map_err(|_| IdentityError::Subject)?;
        let hash = hex::encode(Sha256::digest(&payload));
        let now = DateTime::<Utc>::from_timestamp_millis(now_ms)
            .ok_or(IdentityError::Time)?
            .to_rfc3339_opts(SecondsFormat::Millis, true);
        let is_file = self.blocks();
        self.try_edit(|registry| {
            let at = auth.verify(registry, policy, &account, now_ms, |t| {
                format!("Update Renown profile {account} {hash} at {t}")
            })?;
            let directory = &mut registry.directory;
            let latest = directory.signed.get(&account).copied().unwrap_or(i64::MIN);
            if at.is_some_and(|t| t <= latest) {
                return Err(IdentityError::Time);
            }
            directory
                .signed
                .insert(account.clone(), at.unwrap_or(now_ms).max(latest));
            let profile = directory
                .users
                .entry(account.clone())
                .or_insert_with(|| UserProfile {
                    document_id: Uuid::new_v4().to_string(),
                    created_at: now.clone(),
                    updated_at: now.clone(),
                    eth_address: account,
                    username: None,
                    user_image: None,
                });
            profile.updated_at = now;
            if update.username.is_some() {
                profile.username = update.username
            }
            if update.user_image.is_some() {
                profile.user_image = update.user_image
            }
            let document_id = profile.document_id.clone();
            if is_file {
                // Without enough space, the file refuses the change.
                let space = registry.space()?;
                let records = &mut registry.directory.records;
                records.trim(None, 0, space, now_ms / 1000);
            }
            Ok(document_id)
        })
    }
}
