//! Verify live and historical Renown bindings independently. Remote cache
//! entries are transient and never become local grants on disk. Only a host
//! that asks for it keeps confirmed credentials for an outage.
use crate::{
    Claims, IdentityError, Records, RenownClient, Result, TokenRules, bearer::check_bearer,
    credentials::Binding, http::Refusal, offline::Keep,
};
use ph_rt::time::{Duration, Instant};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::Mutex as AsyncMutex;

#[derive(Clone)]
pub struct Authority(Arc<Inner>);
struct Inner {
    client: RenownClient,
    ttl: Duration,
    limit: usize,
    entries: Mutex<Cache>,
    keep: OnceLock<Keep>,
    invalidations: AtomicU64,
}

#[derive(Default)]
struct Cache {
    /// Each one with the number of its last use.
    entries: BTreeMap<Binding, (Arc<Slot>, u64)>,
    /// The bindings by these numbers, so that the first one waits longest.
    used: BTreeMap<u64, Binding>,
    uses: u64,
}
#[derive(Default)]
struct Slot {
    version: AtomicU64,
    answer: Mutex<Option<Answer>>,
    live: AsyncMutex<()>,
    issued: AsyncMutex<Issued>,
}
#[derive(Default)]
struct Issued {
    proof: Option<Claims>,
    /// When the last question ended without an answer.
    silent: Option<Instant>,
}
#[derive(Clone)]
struct Answer {
    /// None for an answer of an earlier run of the program, and if there was
    /// none. The next [`RemoteGrant::refresh`] then always asks.
    checked: Option<Instant>,
    expires: Option<i64>,
    standing: Standing,
}
#[derive(Clone, Copy, PartialEq)]
enum Standing {
    Allowed,
    Refused,
    /// The authority gave no answer to the last question.
    Unknown,
}

/// A request can use this proof only with the authority, app DID, account
/// and network that issued it. Invalidations also affect live subscribers.
#[derive(Clone)]
pub struct RemoteGrant {
    issuer: Arc<Inner>,
    binding: Binding,
    slot: Arc<Slot>,
}
impl RemoteGrant {
    pub fn is_current(&self, authority: &Authority, claims: &Claims, now: i64) -> bool {
        self.matches(authority, claims, now)
            && self.slot.answer.lock().is_ok_and(|entry| {
                entry.as_ref().is_some_and(|v| {
                    v.standing == Standing::Allowed && v.expires.is_none_or(|exp| exp > now)
                })
            })
    }
    /// The authority did not answer when somebody asked it last. The
    /// credential can still be valid.
    pub fn is_unknown(&self) -> bool {
        let answer = self.slot.answer.lock();
        answer.is_ok_and(|v| v.as_ref().is_some_and(|v| v.standing == Standing::Unknown))
    }
    fn matches(&self, authority: &Authority, claims: &Claims, now: i64) -> bool {
        Arc::ptr_eq(&self.issuer, &authority.0)
            && self.binding == Binding::from(claims)
            && claims.expires_at.is_none_or(|exp| exp > now)
    }
    pub async fn refresh(&self, authority: &Authority, claims: &Claims, now: i64) -> Result<()> {
        if !self.matches(authority, claims, now) {
            return Err(IdentityError::NotAdmitted);
        }
        let result = self.ask(claims, now).await;
        // Outside of all locks, because the store can be slow.
        self.issuer.save().await;
        result
    }
    async fn ask(&self, claims: &Claims, now: i64) -> Result<()> {
        let arrived = Instant::now();
        let _guard = self.slot.live.lock().await;
        if let Some(v) = self
            .slot
            .answer
            .lock()
            .map_err(|_| IdentityError::Unavailable)?
            .as_ref()
            && let Some(checked) = v.checked
            && v.expires.is_none_or(|exp| exp > now)
        {
            let fresh = checked.elapsed() < self.issuer.ttl;
            match v.standing {
                Standing::Allowed if fresh => return Ok(()),
                Standing::Refused if fresh => return Err(IdentityError::NotAdmitted),
                // The requests that waited for this question share its result.
                // Otherwise each of them would wait for the authority again.
                Standing::Unknown if checked >= arrived => return Err(IdentityError::Unavailable),
                _ => {}
            }
        }
        let mut subject = claims.clone();
        // Different bearer expiries may share one wallet verification.
        subject.expires_at = None;
        let epoch = self.slot.version.load(Ordering::Acquire);
        let checked = self.issuer.client.check(&subject, now).await;
        let mut answer = self
            .slot
            .answer
            .lock()
            .map_err(|_| IdentityError::Unavailable)?;
        // Do not re-admit a revoked key from an older outstanding request.
        if self.slot.version.load(Ordering::Acquire) != epoch {
            return Err(IdentityError::NotAdmitted);
        }
        // Under the lock of the answer, so that an invalidation comes either
        // before this change of the kept credentials or after it.
        let result = self.issuer.settle(&self.binding, checked, now);
        let asked = Some(Instant::now());
        let (standing, checked, expires) = match &result {
            Ok(proof) => (Standing::Allowed, asked, proof.expires_at),
            Err(IdentityError::Unavailable) => (Standing::Unknown, asked, None),
            Err(IdentityError::Missing) => (Standing::Refused, None, None),
            Err(_) => (Standing::Refused, asked, None),
        };
        *answer = Some(Answer {
            checked,
            expires,
            standing,
        });
        result.map(|_| ())
    }
}

impl Inner {
    async fn save(&self) -> bool {
        match self.keep.get() {
            Some(keep) => keep.save().await,
            None => true,
        }
    }
    /// Keep what the authority confirmed and drop what it refused. Only while
    /// it does not answer, a kept credential decides, until its own end.
    fn settle(
        &self,
        binding: &Binding,
        checked: Result<(Claims, Value), Refusal>,
        now: i64,
    ) -> Result<Claims> {
        let keep = self.keep.get();
        match checked {
            Ok((claims, credential)) => {
                if let Some(keep) = keep {
                    keep.store(binding, &credential, now);
                }
                Ok(claims)
            }
            Err(refusal) => {
                if refusal.decided {
                    if let Some(keep) = keep {
                        keep.remove(binding);
                    }
                } else if matches!(refusal.error, IdentityError::Unavailable)
                    && let Some(claims) = keep.and_then(|keep| keep.find(binding, now))
                {
                    tracing::warn!(
                        account = binding.address,
                        "the Renown service does not answer, so a kept credential admits this account"
                    );
                    return Ok(claims);
                }
                Err(refusal.error)
            }
        }
    }
}

impl Authority {
    /// The answers that `new` keeps at most.
    pub const DEFAULT_ENTRIES: usize = 10_000;
    pub fn new(client: RenownClient, ttl: Duration) -> Self {
        Self::bounded(client, ttl, Self::DEFAULT_ENTRIES)
    }
    /// Keep at most this number of answers. An answer that a request or a
    /// subscription uses stays, so the number of those at once is limited too.
    pub fn bounded(client: RenownClient, ttl: Duration, entries: usize) -> Self {
        Self(Arc::new(Inner {
            client,
            ttl,
            limit: entries.max(1),
            entries: Mutex::default(),
            keep: OnceLock::new(),
            invalidations: AtomicU64::new(0),
        }))
    }
    /// Keep confirmed credentials here and accept them while the authority
    /// does not answer. The first call decides. Only for a private host: during
    /// an outage it cannot learn about a revocation.
    pub async fn keep_offline(&self, records: &Records) -> Result<()> {
        let keep = Keep::open(records, self.0.client.endpoint().to_owned()).await?;
        let _ = self.0.keep.set(keep);
        Ok(())
    }
    /// Try once more to write the changes of the kept credentials that the
    /// store does not have yet. A host calls this before it stops, because the
    /// next start could accept a revoked credential during an outage. False if
    /// the store still does not have all of them.
    pub async fn flush(&self) -> bool {
        self.0.save().await
    }
    fn slot(&self, key: &Binding) -> Result<Arc<Slot>> {
        let mut index = self
            .0
            .entries
            .lock()
            .map_err(|_| IdentityError::Unavailable)?;
        let index = &mut *index;
        index.uses += 1;
        if let Some((slot, last)) = index.entries.get_mut(key) {
            if let Some(binding) = index.used.remove(last) {
                index.used.insert(index.uses, binding);
            }
            *last = index.uses;
            return Ok(slot.clone());
        }
        if index.entries.len() >= self.0.limit {
            let mut used = index.used.iter();
            let free = used
                .find(|(_, binding)| Arc::strong_count(&index.entries[*binding].0) == 1)
                .map(|(last, _)| *last)
                .ok_or_else(|| {
                    tracing::warn!(
                        limit = self.0.limit,
                        "no place for the answer of the Renown service about another account; increase node.renown.cacheEntries"
                    );
                    IdentityError::Unavailable
                })?;
            let id = index.used.remove(&free);
            let id = id.ok_or(IdentityError::Unavailable)?;
            index.entries.remove(&id);
        }
        let slot = Arc::new(Slot::default());
        index.used.insert(index.uses, key.clone());
        let entry = (slot.clone(), index.uses);
        index.entries.insert(key.clone(), entry);
        Ok(slot)
    }
    pub async fn authenticate(
        &self,
        header: &str,
        now: i64,
        rules: &TokenRules,
    ) -> Result<(Claims, RemoteGrant)> {
        let bearer = check_bearer(header, now, rules)?;
        let binding = Binding::from(&bearer.claims);
        let grant = RemoteGrant {
            slot: self.slot(&binding)?,
            issuer: self.0.clone(),
            binding,
        };
        grant.refresh(self, &bearer.claims, now).await?;
        Ok((bearer.admitted(now), grant))
    }

    /// The proof for claims that this program accepted before it lost its
    /// memory. It counts until the first [`RemoteGrant::refresh`], which asks the
    /// authority. Do that before the client gets anything.
    pub fn resume(&self, claims: &Claims) -> Result<RemoteGrant> {
        let binding = Binding::from(claims);
        let slot = self.slot(&binding)?;
        let mut answer = slot.answer.lock().map_err(|_| IdentityError::Unavailable)?;
        if answer
            .as_ref()
            .is_none_or(|v| v.standing == Standing::Unknown)
        {
            *answer = Some(Answer {
                checked: None,
                expires: None,
                standing: Standing::Allowed,
            });
        }
        drop(answer);
        Ok(RemoteGrant {
            slot,
            issuer: self.0.clone(),
            binding,
        })
    }
    /// Moves with each call of [`Authority::invalidate`].
    pub fn revision(&self) -> u64 {
        self.0.invalidations.load(Ordering::Relaxed)
    }

    /// Historical proof establishes the app-to-account binding at issuance.
    /// It never grants a live connection. Only verified successes are kept.
    pub async fn issued(&self, action: &Value) -> Result<Claims> {
        let claims = Claims::ordinary(action)?;
        let slot = self.slot(&Binding::from(&claims))?;
        let arrived = Instant::now();
        let mut record = slot.issued.lock().await;
        if let Some(found) = &record.proof {
            return Ok(found.clone());
        }
        // The requests that waited for this question share its result.
        if record.silent.is_some_and(|silent| silent >= arrived) {
            return Err(IdentityError::Unavailable);
        }
        let answer = self.0.client.authorize_issued_action(action).await;
        if matches!(answer, Err(IdentityError::Unavailable)) {
            record.silent = Some(Instant::now());
        }
        let proof = answer?;
        record.proof = Some(proof.clone());
        Ok(proof)
    }

    /// The proof of an earlier answer.
    pub fn known_issued(&self, claims: &Claims) -> Option<Claims> {
        let slot = self.slot(&Binding::from(claims)).ok()?;
        let record = slot.issued.try_lock().ok()?;
        record.proof.clone()
    }

    pub async fn invalidate(
        &self,
        address: &str,
        chain_id: Option<u64>,
        app: Option<&str>,
    ) -> Result<usize> {
        let affected = self.invalidate_now(address, chain_id, app);
        self.0.save().await;
        affected
    }
    fn invalidate_now(
        &self,
        address: &str,
        chain_id: Option<u64>,
        app: Option<&str>,
    ) -> Result<usize> {
        let index = self
            .0
            .entries
            .lock()
            .map_err(|_| IdentityError::Unavailable)?;
        let keep = self.0.keep.get();
        self.0.invalidations.fetch_add(1, Ordering::Relaxed);
        let mut affected = 0;
        for (binding, (slot, _)) in &index.entries {
            if binding.address.eq_ignore_ascii_case(address)
                && chain_id.is_none_or(|id| id == binding.chain_id)
                && app.is_none_or(|did| did == binding.app_key)
            {
                let mut answer = slot.answer.lock().map_err(|_| IdentityError::Unavailable)?;
                slot.version.fetch_add(1, Ordering::AcqRel);
                let known = answer
                    .take()
                    .is_some_and(|v| v.standing != Standing::Unknown);
                affected += usize::from(known);
                // Before a new check of this binding can use it.
                if let Some(keep) = keep {
                    keep.remove(binding);
                }
            }
        }
        // The rest has no slot, and gets none while the index is locked.
        if let Some(keep) = keep {
            keep.invalidate(address, chain_id, app);
        }
        Ok(affected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_cache_drops_the_oldest_answer_that_nobody_uses() {
        let client = RenownClient::rest("http://127.0.0.1:1").unwrap();
        let host = Authority::bounded(client, Duration::ZERO, 2);
        let key = |address: &str| {
            Binding::from(&Claims {
                address: address.into(),
                app_key: "did:key:z".into(),
                chain_id: 1,
                network_id: "eip155".into(),
                expires_at: None,
            })
        };
        let used = host.slot(&key("0x1")).unwrap();
        drop(host.slot(&key("0x2")).unwrap());
        let third = host.slot(&key("0x3")).unwrap();
        let known: Vec<_> = host
            .0
            .entries
            .lock()
            .unwrap()
            .entries
            .keys()
            .cloned()
            .collect();
        assert!(known == [key("0x1"), key("0x3")]);
        // Nobody can take the place of an answer in use.
        assert!(host.slot(&key("0x4")).is_err());
        drop((used, third));
        assert!(host.slot(&key("0x4")).is_ok());
        // An answer that is used between many others stays.
        let kept = host.slot(&key("0x4")).unwrap();
        kept.version.fetch_add(1, Ordering::Relaxed);
        drop(kept);
        for number in 5..100 {
            host.slot(&key(&format!("0x{number}"))).unwrap();
            let kept = host.slot(&key("0x4")).unwrap();
            assert_eq!(kept.version.load(Ordering::Relaxed), 1);
        }
        let cache = host.0.entries.lock().unwrap();
        assert_eq!((cache.entries.len(), cache.used.len()), (2, 2));
    }

    #[tokio::test]
    async fn a_resumed_proof_counts_until_the_first_check() {
        const ADDRESS: &str = "0x0000000000000000000000000000000000000001";
        let client = RenownClient::rest("http://127.0.0.1:1").unwrap();
        let host = Authority::new(client, Duration::from_secs(60));
        let claims = Claims {
            address: ADDRESS.into(),
            app_key: crate::AppKey::generate().did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: Some(100),
        };
        let grant = host.resume(&claims).unwrap();
        assert!(grant.is_current(&host, &claims, 99));
        assert!(!grant.is_current(&host, &claims, 100));
        // Nobody answers at this address.
        assert!(!grant.is_unknown());
        assert!(grant.refresh(&host, &claims, 99).await.is_err());
        assert!(!grant.is_current(&host, &claims, 99) && grant.is_unknown());

        let revision = host.revision();
        host.resume(&claims).unwrap();
        host.invalidate(ADDRESS, None, None).await.unwrap();
        assert!(!grant.is_current(&host, &claims, 99));
        assert!(host.revision() > revision);
    }
}
