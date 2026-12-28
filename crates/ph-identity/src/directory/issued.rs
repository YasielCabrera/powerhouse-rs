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
const ALL_BYTES: usize = 12 * 1024 * 1024;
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
    /// The ids of each account, with the size of the record.
    accounts: BTreeMap<String, BTreeMap<String, usize>>,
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
        let ids = self.accounts.entry(account(&record.claims.address));
        ids.or_default().insert(id.clone(), size(&id, &record));
        self.records.insert(id, record);
    }
    fn remove(&mut self, id: &str) {
        if let Some(record) = self.records.remove(id)
            && let Some(ids) = self.accounts.get_mut(&account(&record.claims.address))
        {
            ids.remove(id);
        }
    }
    /// The records of this account.
    pub(super) fn of(&self, address: &str) -> impl Iterator<Item = &RenownRecord> {
        let ids = self.accounts.get(&account(address));
        let ids = ids.into_iter().flat_map(BTreeMap::keys);
        ids.filter_map(move |id| self.records.get(id))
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
        if !self.make_room(Some(&name), new, ACCOUNT_BYTES, now) {
            let active = |record: &RenownRecord| !record.revoked && !ended(record, now);
            // The others that have not ended are revoked, and have a share too.
            if new + self.bytes(&name, active) > ACCOUNT_BYTES
                || !self.make_room(Some(&name), new, 2 * ACCOUNT_BYTES, now)
            {
                return Err(IdentityError::TooManyCredentials);
            }
        }
        if let Some(space) = space {
            // An account can take at most half of what the others leave, so no
            // single account takes the last space. About twelve accounts that
            // take all they can fill a file.
            let own = new + self.bytes(&name, |record| !ended(record, now));
            if !self.make_room(None, new, space.saturating_sub(own), now) {
                return Err(IdentityError::DirectoryFull);
            }
        } else {
            self.make_room(None, new, ALL_BYTES, now);
        }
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
        self.accounts.get(name).into_iter().flatten()
    }
    /// What the records of this account that match need.
    fn bytes(&self, name: &str, matches: impl Fn(&RenownRecord) -> bool) -> usize {
        let ids = self.ids(name);
        let ids = ids.filter(|(id, _)| self.records.get(*id).is_some_and(&matches));
        ids.map(|(_, size)| size).sum()
    }
    /// Remove ended records of this account, or of all, if there is no space
    /// for `new` more bytes. Returns whether there is space. If what has not
    /// ended needs too much, this removes nothing.
    pub(super) fn make_room(
        &mut self,
        account: Option<&str>,
        new: usize,
        limit: usize,
        now: i64,
    ) -> bool {
        let accounts = self.accounts.iter();
        let accounts = accounts.filter(|(name, _)| account.is_none_or(|a| a == name.as_str()));
        let mut bytes = new;
        bytes += accounts
            .clone()
            .flat_map(|(_, ids)| ids.values())
            .sum::<usize>();
        if bytes <= limit {
            return true;
        }
        let (mut last, mut old) = (BTreeMap::new(), vec![]);
        let mut needed = new;
        for (name, ids) in accounts {
            for (id, size) in ids {
                let Some(record) = self.records.get(id) else {
                    continue;
                };
                let key = (name, record.claims.chain_id, &record.claims.app_key);
                let this = (end(record), id);
                let newest = last.entry(key).or_insert(this);
                *newest = this.max(*newest);
                if ended(record, now) {
                    old.push((recently_revoked(record, now), key, this, *size));
                } else {
                    needed += size;
                }
            }
        }
        if needed > limit {
            return false;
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
        true
    }
}
