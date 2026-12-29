//! The issued credentials with an index of their accounts, and what goes when
//! they need too much space.
use super::RenownRecord;
use crate::{Claims, IdentityError, Result};
use serde::{Deserialize, Serialize, Serializer};
use std::{collections::BTreeMap, ops::Deref};

/// The most that the active credentials of one account need. This is enough for
/// about 800 apps that are signed in at the same time. Revoked ones that have
/// not ended can need the same space again.
const ACCOUNT_BYTES: usize = 2 * 1024 * 1024;
/// From here on a store loses the ended credentials of all accounts. It has no
/// limit for the others.
pub(super) const ALL_BYTES: usize = 12 * 1024 * 1024;
/// Servers that share the credentials can have different clocks.
const CLOCKS: i64 = 3600;
/// A clock that is ahead for a while must not forget what is revoked. The
/// original would be valid again when the clock is right.
const REVOKED: i64 = 30 * 24 * 3600;

/// The records by the id of their credential. In a file and in a store this is
/// only the map.
#[derive(Clone, Default, Deserialize)]
#[serde(from = "BTreeMap<String, RenownRecord>")]
pub(crate) struct Issued {
    records: BTreeMap<String, RenownRecord>,
    accounts: BTreeMap<String, Account>,
    /// The sizes of all records together.
    bytes: usize,
}
/// The ids of one account, each with the size of its record.
#[derive(Clone, Default)]
struct Account {
    ids: BTreeMap<String, usize>,
    /// These sizes together, so that a sign-in need not add them up.
    bytes: usize,
}
impl Deref for Issued {
    type Target = BTreeMap<String, RenownRecord>;
    fn deref(&self) -> &Self::Target {
        &self.records
    }
}
impl Serialize for Issued {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.records.serialize(serializer)
    }
}
impl From<BTreeMap<String, RenownRecord>> for Issued {
    fn from(records: BTreeMap<String, RenownRecord>) -> Self {
        let mut issued = Self::default();
        for (id, record) in records {
            issued.insert(id, record);
        }
        issued
    }
}

fn account(address: &str) -> String {
    address.to_ascii_lowercase()
}
/// What the record needs in the file, with the quotes of its id, a colon and a
/// comma.
fn size(id: &str, record: &RenownRecord) -> usize {
    id.len() + 4 + serde_json::to_vec(record).map_or(0, |bytes| bytes.len())
}
fn end(record: &RenownRecord) -> i64 {
    record.claims.expires_at.unwrap_or(i64::MAX)
}
/// Whether nobody can use or issue this credential any more. A revoked one is
/// needed until then, because its id must stay refused.
fn ended(record: &RenownRecord, now: i64) -> bool {
    end(record).saturating_add(CLOCKS) <= now
}
/// Whether it ended a short time ago and is revoked. It goes only if there is
/// no other space.
fn recently_revoked(record: &RenownRecord, now: i64) -> bool {
    record.revoked && end(record).saturating_add(REVOKED) > now
}

impl Issued {
    pub(crate) fn insert(&mut self, id: String, record: RenownRecord) {
        self.remove(&id);
        let size = size(&id, &record);
        let account = self.accounts.entry(account(&record.claims.address));
        let account = account.or_default();
        account.ids.insert(id.clone(), size);
        account.bytes += size;
        self.bytes += size;
        self.records.insert(id, record);
    }
    fn remove(&mut self, id: &str) {
        if let Some(record) = self.records.remove(id)
            && let Some(account) = self.accounts.get_mut(&account(&record.claims.address))
            && let Some(size) = account.ids.remove(id)
        {
            account.bytes -= size;
            self.bytes -= size;
        }
    }
    /// The records of this account.
    pub(super) fn of(&self, address: &str) -> impl Iterator<Item = &RenownRecord> {
        let account = self.accounts.get(&account(address));
        let ids = account.into_iter().flat_map(|account| account.ids.keys());
        ids.filter_map(|id| self.records.get(id))
    }
    /// Revoke the credentials that match and are not revoked. Returns their
    /// number.
    pub(super) fn revoke(&mut self, matches: impl Fn(&str, &Claims) -> bool) -> usize {
        let mut count = 0;
        for (id, record) in &mut self.records {
            if !record.revoked && matches(id, &record.claims) {
                record.revoked = true;
                count += 1;
            }
        }
        count
    }
    /// Add a new credential, and remove ended ones that nobody needs. The last
    /// credential of an app key is the proof for the operations that this key
    /// signed, so it stays while there is space.
    ///
    /// `space` is what all credentials can use together, if there is a limit.
    pub(super) fn issue(
        &mut self,
        id: String,
        record: RenownRecord,
        space: Option<usize>,
        now: i64,
    ) -> Result<()> {
        let claims = &record.claims;
        let name = account(&claims.address);
        let new = size(&id, &record);
        // First decide, so that a refused sign-in changes nothing.
        let left = |record: &RenownRecord| !ended(record, now);
        let own = || new + self.bytes(&name, left);
        let all = self.accounts.get(&name).map_or(0, |account| account.bytes);
        let share = if new + all <= ACCOUNT_BYTES || own() <= ACCOUNT_BYTES {
            ACCOUNT_BYTES
        } else {
            // Revoked ones that have not ended have a share too. If both shares
            // are full, it does not help to revoke one more.
            if own() > 2 * ACCOUNT_BYTES {
                return Err(IdentityError::TooManyRevoked);
            }
            let active = |record: &RenownRecord| left(record) && !record.revoked;
            if new + self.bytes(&name, active) > ACCOUNT_BYTES {
                return Err(IdentityError::TooManyCredentials);
            }
            2 * ACCOUNT_BYTES
        };
        let limit = match space {
            // An account can take at most half of what the others leave, so no
            // single account takes the last space.
            Some(space) => {
                let limit = space.saturating_sub(own());
                let names = self.accounts.keys();
                let all = names.map(|name| self.bytes(name, left)).sum::<usize>();
                if new + all > limit {
                    return Err(IdentityError::DirectoryFull);
                }
                limit
            }
            None => ALL_BYTES,
        };
        self.trim(Some(&name), new, share, now);
        self.trim(None, new, limit, now);
        // The new one is a proof for the same key.
        let old = self.ids(&name).filter(|(id, _)| {
            let old = self.records.get(*id);
            old.is_some_and(|old| {
                ended(old, now) && !recently_revoked(old, now) && old.claims.same_binding(claims)
            })
        });
        for id in old.map(|(id, _)| id.clone()).collect::<Vec<_>>() {
            self.remove(&id);
        }
        self.insert(id, record);
        Ok(())
    }
    /// The ids of this account with the sizes of their records.
    fn ids(&self, name: &str) -> impl Iterator<Item = (&String, &usize)> {
        let account = self.accounts.get(name);
        account.into_iter().flat_map(|account| &account.ids)
    }
    /// What the records of this account that match need.
    fn bytes(&self, name: &str, matches: impl Fn(&RenownRecord) -> bool) -> usize {
        let ids = self.ids(name);
        let ids = ids.filter(|(id, _)| self.records.get(*id).is_some_and(&matches));
        ids.map(|(_, size)| size).sum()
    }
    /// Remove ended records of this account, or of all, until there is space for
    /// `new` more bytes below the limit. All others stay, also if they need more
    /// than the limit.
    pub(super) fn trim(&mut self, account: Option<&str>, new: usize, limit: usize, now: i64) {
        let one = |name| self.accounts.get(name).map_or(0, |account| account.bytes);
        let mut bytes = new + account.map_or(self.bytes, one);
        if bytes <= limit {
            return;
        }
        let accounts = self.accounts.iter();
        let accounts = accounts.filter(|(name, _)| account.is_none_or(|a| a == name.as_str()));
        let (mut last, mut old) = (BTreeMap::new(), vec![]);
        for (name, account) in accounts {
            for (id, size) in &account.ids {
                let Some(record) = self.records.get(id) else {
                    continue;
                };
                let key = (name, record.claims.chain_id, &record.claims.app_key);
                let this = (end(record), id);
                let newest = last.entry(key).or_insert(this);
                *newest = this.max(*newest);
                if ended(record, now) {
                    old.push((recently_revoked(record, now), key, this, *size));
                }
            }
        }
        // First what is no longer the last proof of its key, then the oldest.
        // What somebody revoked a short time ago goes after all others.
        let old = old.into_iter().map(|(revoked, key, this, size)| {
            let proof = last.get(&key) == Some(&this);
            (revoked, proof, this.0, this.1.clone(), size)
        });
        let mut old: Vec<_> = old.collect();
        old.sort_unstable();
        for (revoked, _, _, id, size) in old {
            // A bit more than necessary, so that not each sign-in does this.
            let enough = if revoked { limit } else { limit / 4 * 3 };
            if bytes <= enough {
                break;
            }
            self.remove(&id);
            bytes -= size;
        }
    }
}
