//! Find open reservations without reading all of them. Each one has a key for
//! the hash that it announced and a key for its account. They change in the
//! same commit as the reservation. The reservations keep their own format, so
//! an earlier version of the server can open the store.
use crate::{Error, Header, Pending, RESERVATION, Service, Status, duty::Page, hash};
use anyhow::{Context, Result};
use ph_sdk::Subject;
use ph_store::{Commit, Entry};
use ph_wire::parse_millis;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeSet;

pub(crate) const CLAIMS: &str = "attachments.claims";
/// Moves with each reservation of an account, so that two requests cannot
/// both take the last place.
const ACCOUNTS: &str = "attachments.accounts";
const PAGE: u32 = 512;
/// One lookup asks a bucket about this many uploads at most. The sweep
/// settles the others.
const BUCKET_CHECKS: usize = 16;
const TRIES: usize = 64;

#[derive(Serialize, Deserialize)]
struct Claim {
    expires: String,
    /// The size of an upload that goes directly to the bucket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    direct: Option<u64>,
}

/// Every key of an account belongs to it, so an address counts and a key only
/// without one.
pub(crate) fn account(user: &Subject) -> String {
    let name = match (&user.address, &user.key) {
        (Some(address), _) => address.to_ascii_lowercase(),
        (None, key) => key.clone().unwrap_or_default(),
    };
    hash(name.as_bytes())
}

impl Pending {
    fn claims(&self) -> impl Iterator<Item = String> {
        let id = &self.reservation.reservation_id;
        let hash = self.reservation.options.client_hash.as_ref();
        let by_hash = hash.map(|hash| format!("hash/{hash}/{id}"));
        let by_account = format!("account/{}/{id}", account(&self.owner));
        by_hash.into_iter().chain([by_account])
    }
    pub(crate) fn save(&self, batch: &mut Commit) {
        let id = &self.reservation.reservation_id;
        batch.put(RESERVATION, id, json!(self));
        self.claim(batch);
    }
    fn claim(&self, batch: &mut Commit) {
        let expires = self.reservation.expires_at_utc.clone();
        let direct = self.reservation.options.size_bytes;
        let direct = direct.filter(|_| self.direct);
        let claim = json!(Claim { expires, direct });
        for key in self.claims() {
            batch.put(CLAIMS, key, claim.clone());
        }
    }
    /// Nobody writes these keys again. A guard of another upload or server has
    /// the revision that it read, which is never the 0 of a forgotten record.
    pub(crate) fn remove(&self, batch: &mut Commit) {
        batch.forget(RESERVATION, &self.reservation.reservation_id);
        for key in self.claims() {
            batch.forget(CLAIMS, key);
        }
    }
}

impl Service {
    /// Store a new reservation, if its account has room for another one.
    pub(crate) async fn admit(&self, pending: &Pending, batch: Commit) -> Result<()> {
        let store = self.reactor.store();
        let limit = self.max_open_reservations as usize;
        // The server's own account copies files from peers, one at a time.
        if limit == 0 || pending.owner == self.reactor.subject() {
            store.commit(batch).await?;
            return Ok(());
        }
        self.claim_earlier().await?;
        let account = account(&pending.owner);
        // Requests to this server wait here instead of repeating their commits.
        let slot = usize::from_str_radix(&account[..2], 16)? % self.admission.len();
        let _turn = self.admission[slot].lock().await;
        for _ in 0..TRIES {
            let turn = store.get(ACCOUNTS, &account).await?.revision;
            if self.open_reservations(&account, limit).await? >= limit {
                return Err(Error::TooManyReservations(limit).into());
            }
            let mut batch = batch.clone();
            batch
                .guard(ACCOUNTS, &account, turn)
                .put(ACCOUNTS, &account, json!({}));
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => continue,
                result => result?,
            };
            return Ok(());
        }
        anyhow::bail!("attachment store busy")
    }
    /// Counts up to `limit`.
    async fn open_reservations(&self, account: &str, limit: usize) -> Result<usize> {
        let mut open = 0;
        self.open_claims(account, |_| {
            open += 1;
            open < limit
        })
        .await?;
        Ok(open)
    }
    /// The size of all open uploads of an account that go to the bucket.
    pub(crate) async fn announced_bytes(&self, user: &Subject) -> Result<u64> {
        self.claim_earlier().await?;
        let mut bytes = 0u64;
        self.open_claims(&account(user), |claim| {
            bytes = bytes.saturating_add(claim.direct.unwrap_or(0));
            true
        })
        .await?;
        Ok(bytes)
    }
    /// Reads the open claims of an account until `each` has enough.
    async fn open_claims(&self, account: &str, mut each: impl FnMut(&Claim) -> bool) -> Result<()> {
        let store = self.reactor.store();
        let now = store.now_ms().await? as i64;
        let prefix = format!("account/{account}/");
        let mut after = None::<String>;
        loop {
            let page = store.scan(CLAIMS, &prefix, after.as_deref(), PAGE).await?;
            for row in &page {
                let claim: Claim = serde_json::from_value(row.value.clone())?;
                if parse_millis(&claim.expires)? > now && !each(&claim) {
                    return Ok(());
                }
            }
            if page.len() < PAGE as usize {
                return Ok(());
            }
            after = page.last().map(|row| row.key.clone());
        }
    }
    /// The header of a file that is on its way. A finished direct upload
    /// becomes available here.
    pub(crate) async fn announced(&self, hash: &str) -> Result<Option<Header>> {
        self.claim_earlier().await?;
        let store = self.reactor.store();
        let now = store.now_ms().await? as i64;
        let prefix = format!("hash/{hash}/");
        let (mut found, mut after) = (None, None::<String>);
        let mut checks = 0;
        loop {
            let page = store.scan(CLAIMS, &prefix, after.as_deref(), 64).await?;
            for row in &page {
                let claim: Claim = serde_json::from_value(row.value.clone())?;
                let expired = parse_millis(&claim.expires)? <= now;
                if expired && !self.uses_direct_uploads() {
                    continue;
                }
                let id = &row.key[prefix.len()..];
                let record = store.get(RESERVATION, id).await?;
                let Some(value) = record.value else {
                    continue;
                };
                let pending: Pending = serde_json::from_value(value)?;
                checks += 1;
                #[cfg(feature = "s3")]
                if pending.direct && self.direct.is_some() {
                    let mut header = self.finish_direct(&pending, record.revision).await?;
                    if header.is_none() {
                        header = self.await_check(id, hash).await?;
                    }
                    if header.is_some() {
                        return Ok(header);
                    }
                }
                if !expired && found.is_none() {
                    found = Some(pending.header(hash)?);
                }
                if found.is_some() && (!self.uses_direct_uploads() || checks >= BUCKET_CHECKS) {
                    return Ok(found);
                }
            }
            if page.len() < 64 || checks >= BUCKET_CHECKS {
                return Ok(found);
            }
            after = page.last().map(|row| row.key.clone());
        }
    }
    /// An earlier version wrote reservations without keys. Give them theirs
    /// once in each process. The sweep finds those of an earlier version that
    /// still runs on the same store.
    async fn claim_earlier(&self) -> Result<()> {
        let all = async {
            let mut after = None::<String>;
            loop {
                let store = self.reactor.store();
                let page = store.scan(RESERVATION, "", after.as_deref(), PAGE).await?;
                self.claim_page(&page).await?;
                if page.len() < PAGE as usize {
                    return Ok::<_, anyhow::Error>(());
                }
                after = page.last().map(|row| row.key.clone());
            }
        };
        self.claimed.get_or_try_init(|| all).await?;
        Ok(())
    }
    pub(crate) async fn claim_page(&self, page: &[Entry]) -> Result<()> {
        let store = self.reactor.store();
        let rows = page
            .iter()
            .map(|row| Ok((row, serde_json::from_value(row.value.clone())?)))
            .collect::<Result<Vec<(&Entry, Pending)>>>()?;
        let keys: Vec<_> = rows.iter().flat_map(|(_, p)| p.claims()).collect();
        let names: Vec<_> = keys.iter().map(String::as_str).collect();
        let known: BTreeSet<_> = store
            .lookup(CLAIMS, &names)
            .await?
            .into_iter()
            .map(|claim| claim.key)
            .collect();
        let missing: Vec<_> = rows
            .iter()
            .filter(|(_, pending)| pending.claims().any(|key| !known.contains(&key)))
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let commit = async |rows: &[&(&Entry, Pending)]| {
            let mut batch = Commit::default();
            for (row, pending) in rows {
                batch.guard(RESERVATION, &row.key, row.revision);
                pending.claim(&mut batch);
            }
            store.commit(batch).await
        };
        match commit(&missing).await {
            Err(error) if error.is_conflict() => {}
            result => {
                result?;
                return Ok(());
            }
        }
        for row in missing {
            match commit(&[row]).await {
                // This one was finished, cancelled or prolonged meanwhile.
                Err(error) if error.is_conflict() => {}
                result => {
                    result?;
                }
            }
        }
        Ok(())
    }
    /// An earlier version removes a reservation without its keys.
    pub(crate) async fn sweep_claims(
        &self,
        now: i64,
        after: Option<String>,
        rows: u32,
    ) -> Result<Page> {
        let store = self.reactor.store();
        let page = store.scan(CLAIMS, "", after.as_deref(), rows).await?;
        let mut stale = vec![];
        for row in &page {
            let claim: Claim = serde_json::from_value(row.value.clone())?;
            if parse_millis(&claim.expires)? <= now {
                let id = row.key.rsplit('/').next().context("invalid claim")?;
                stale.push((id, row));
            }
        }
        let ids: Vec<_> = stale.iter().map(|(id, _)| *id).collect();
        let live: BTreeSet<_> = store
            .lookup(RESERVATION, &ids)
            .await?
            .into_iter()
            .map(|row| row.key)
            .collect();
        for (id, row) in stale {
            if live.contains(id) {
                continue;
            }
            let mut batch = Commit::default();
            batch
                .guard(CLAIMS, &row.key, row.revision)
                .forget(CLAIMS, &row.key);
            match store.commit(batch).await {
                Err(error) if error.is_conflict() => {}
                result => {
                    result?;
                }
            }
        }
        Ok(Page::of(&page, rows))
    }
}

impl Pending {
    #[cfg(feature = "s3")]
    pub(crate) fn is_checked(&self, now: i64) -> bool {
        self.checked_until.is_some_and(|until| until > now)
    }
    fn header(&self, hash: &str) -> Result<Header> {
        let r = &self.reservation;
        let options = &r.options;
        Ok(Header {
            hash: hash.into(),
            file_name: options.file_name.clone(),
            mime_type: options.mime_type.clone(),
            extension: options.extension.clone(),
            size_bytes: options.size_bytes.context("invalid reservation")?,
            source: "local".into(),
            status: Status::Pending,
            created_at_utc: r.created_at_utc.clone(),
            last_accessed_at_utc: r.created_at_utc.clone(),
            expires_at_utc: Some(r.expires_at_utc.clone()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Options;
    use ph_sdk::{Reactor, Registry};

    #[tokio::test]
    async fn announced_uploads_to_a_bucket_count_for_their_account() -> Result<()> {
        let mut service = Service::memory(Reactor::memory(Registry::new())?);
        service.max_account_bytes = 10;
        let user = |name: &str| Subject {
            address: Some(name.into()),
            key: None,
        };
        let reserve = async |name: &str, text: &str| {
            let options = Options::new("note.txt", "text/plain");
            let options = options.hash_first(&hash(text.as_bytes()), 6);
            service
                .reserve_inner(&user(name), options, true, true, None)
                .await
        };
        let first = reserve("0xa", "first").await?;
        let refused = reserve("0xa", "second").await.unwrap_err();
        assert!(matches!(
            refused.downcast_ref(),
            Some(Error::StorageFull { .. })
        ));
        reserve("0xb", "second").await?;
        service.cancel(&user("0xa"), &first.reservation_id).await?;
        reserve("0xa", "second").await?;
        Ok(())
    }
}
