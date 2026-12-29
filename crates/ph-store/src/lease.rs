use crate::{
    Commit, Record, Result, Store, StoreError,
    validation::{counter, field, increment},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    sync::{Mutex, PoisonError},
    time::Duration,
};
use web_time::Instant;

pub(crate) const NAMESPACE: &str = "$ph/lease";
/// The [`Length`] of each lease. An earlier version refuses a lease with a
/// field that it does not know, so this is a record of its own.
pub(crate) const LENGTHS: &str = "$ph/lease-length";
/// How far the clocks of the servers of one store can be apart.
const APART_MS: u64 = 5_000;

/// A revocable ownership token. Include `batch.fence(&lease)` on every protected commit.
/// Renewing rotates the fence, even if the owner label does not change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Lease {
    pub name: String,
    pub owner: String,
    pub fence: u64,
    pub expires_at_ms: u64,
}

impl Lease {
    pub(crate) fn active(&self, now: u64) -> Result<()> {
        if self.expires_at_ms <= now {
            return Err(StoreError::LeaseLost(self.name.clone()));
        }
        Ok(())
    }

    pub(crate) fn validate(&self, key: &str, revision: u64) -> Result<()> {
        field(&self.owner, "lease owner", 2048)?;
        counter(self.expires_at_ms)?;
        if self.name != key || self.fence != revision {
            return Err(StoreError::Invalid("invalid lease data".into()));
        }
        Ok(())
    }
}

/// A raw metadata mutation must obey the same rules as the lease helpers.
/// Guards and fences have already been checked against the locked read set.
pub(crate) fn validate_change(
    batch: &Commit,
    name: &str,
    current: &Record,
    value: Option<&Value>,
    now: u64,
) -> Result<()> {
    let held = batch.fences.iter().find(|f| f.name == name);
    let Some(value) = value else {
        return held
            .map(|_| ())
            .ok_or_else(|| StoreError::LeaseLost(name.into()));
    };
    let next: Lease = serde_json::from_value(value.clone())
        .map_err(|_| StoreError::Invalid("invalid lease value".into()))?;
    next.validate(name, increment(current.revision)?)?;
    next.active(now)?;
    if let Some(old) = held {
        if old.owner != next.owner {
            return Err(StoreError::LeaseLost(name.into()));
        }
    } else {
        if !batch
            .guards
            .iter()
            .any(|(ns, k, _)| ns == NAMESPACE && k == name)
        {
            return Err(StoreError::Invalid("unguarded lease acquisition".into()));
        }
        if let Some(value) = &current.value {
            let old: Lease = serde_json::from_value(value.clone())
                .map_err(|_| StoreError::Invalid("invalid persisted lease".into()))?;
            if old.expires_at_ms > now {
                return Err(StoreError::Conflict(format!("active lease {name}")));
            }
        }
    }
    Ok(())
}

/// How long a lease was when somebody took or renewed it. An earlier version
/// does not write this, and then the record is still that of the last owner.
#[derive(Serialize, Deserialize)]
struct Length {
    owner: String,
    ms: u64,
}
impl Commit {
    /// Note how long a lease is that this batch takes or renews.
    pub fn lease_length(&mut self, lease: &Lease, ttl_ms: u64) -> &mut Self {
        let length = Length {
            owner: lease.owner.clone(),
            ms: ttl_ms,
        };
        self.put(LENGTHS, &lease.name, serde_json::json!(length))
    }
}
async fn length<S: Store + ?Sized>(store: &S, lease: &Lease) -> Result<Option<u64>> {
    let stored = store.get(LENGTHS, &lease.name).await?.value;
    let length: Option<Length> = stored.and_then(|value| serde_json::from_value(value).ok());
    let own = length.filter(|length| length.owner == lease.owner);
    Ok(own.map(|length| length.ms))
}

/// The leases that end too late, with their fences and when this process saw
/// them first.
static TOO_LATE: Mutex<Vec<(Lease, Instant)>> = Mutex::new(vec![]);
/// More of them only wait longer.
const MOST_TOO_LATE: usize = 4096;

/// The time until somebody else can have this lease, which was `length_ms` long
/// when its owner took or renewed it.
///
/// That is its end, unless the clock was wrong. No clock can say so much time
/// in advance, except one that somebody set back since. The owner can still
/// live then, and it renews its lease before the length is over. So after this
/// time without a change it has none. This process measures that itself.
pub fn lease_left(lease: &Lease, length_ms: u64, now: u64) -> Duration {
    let left = Duration::from_millis(lease.expires_at_ms.saturating_sub(now));
    let mut known = TOO_LATE.lock().unwrap_or_else(PoisonError::into_inner);
    let same = |old: &Lease| old.name == lease.name && old.owner == lease.owner;
    if left <= Duration::from_millis(length_ms.saturating_add(APART_MS)) {
        known.retain(|(old, _)| !same(old));
        return left;
    }
    let length = Duration::from_millis(length_ms);
    if let Some((_, since)) = known.iter().find(|(old, _)| old == lease) {
        return length.saturating_sub(since.elapsed());
    }
    known.retain(|(old, _)| !same(old));
    if known.len() >= MOST_TOO_LATE {
        known.remove(0);
    }
    known.push((lease.clone(), Instant::now()));
    length
}
/// The same for a lease of [`Store::acquire_lease`], at a time that the store
/// told after the lease.
async fn left_at<S: Store + ?Sized>(store: &S, lease: &Lease, now: u64) -> Result<Duration> {
    // One that ended needs no other look.
    let length = match lease.expires_at_ms > now {
        true => length(store, lease).await?,
        false => None,
    };
    Ok(lease_left(lease, length.unwrap_or(u64::MAX), now))
}
pub(crate) async fn left<S: Store + ?Sized>(store: &S, lease: &Lease) -> Result<Duration> {
    left_at(store, lease, store.now_ms().await?).await
}

fn expires(now: u64, ttl: u64) -> Result<u64> {
    if ttl == 0 {
        return Err(StoreError::Invalid("lease TTL must be positive".into()));
    }
    now.checked_add(ttl)
        .ok_or_else(|| StoreError::Invalid("lease expiry overflow".into()))
}

pub(crate) async fn read<S: Store + ?Sized>(store: &S, name: &str) -> Result<Option<Lease>> {
    let value = store.get(NAMESPACE, name).await?.value;
    value
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| StoreError::Invalid("invalid persisted lease".into()))
}

/// A lease with the revision of its record, which stays after a release.
pub async fn stored(store: &dyn Store, name: &str) -> Result<(u64, Option<Lease>)> {
    let record = store.get(NAMESPACE, name).await?;
    let lease = record.value.map(serde_json::from_value).transpose();
    let lease = lease.map_err(|_| StoreError::Invalid("invalid persisted lease".into()))?;
    Ok((record.revision, lease))
}

pub(crate) async fn scan<S: Store + ?Sized>(store: &S, prefix: &str) -> Result<Vec<Lease>> {
    let mut leases: Vec<Lease> = vec![];
    loop {
        let after = leases.last().map(|lease| lease.name.clone());
        let page = store.scan(NAMESPACE, prefix, after.as_deref(), 256).await?;
        let last = page.len() < 256;
        for entry in page {
            let lease = serde_json::from_value(entry.value);
            leases.push(lease.map_err(|_| StoreError::Invalid("invalid persisted lease".into()))?);
        }
        if last {
            return Ok(leases);
        }
    }
}

/// The default of `Store::acquire_lease`, for a store that adds to it.
pub async fn acquire<S: Store + ?Sized>(
    store: &S,
    name: &str,
    owner: &str,
    ttl: u64,
) -> Result<Lease> {
    let current = store.get(NAMESPACE, name).await?;
    let now = store.now_ms().await?;
    let mut revision = current.revision;
    if let Some(value) = current.value {
        let lease: Lease = serde_json::from_value(value)
            .map_err(|_| StoreError::Invalid("invalid persisted lease".into()))?;
        if !left_at(store, &lease, now).await?.is_zero() {
            return Err(StoreError::Conflict(format!("active lease {name}")));
        }
        if lease.expires_at_ms > now {
            // Its clock was wrong. This fails if somebody renewed it.
            release(store, &lease).await?;
            revision = increment(revision)?;
        }
    }
    let lease = Lease {
        name: name.into(),
        owner: owner.into(),
        fence: increment(revision)?,
        expires_at_ms: expires(now, ttl)?,
    };
    let mut batch = Commit::default();
    batch
        .guard(NAMESPACE, name, revision)
        .put(NAMESPACE, name, serde_json::json!(lease))
        .lease_length(&lease, ttl);
    store.commit(batch).await?;
    Ok(lease)
}

pub(crate) async fn renew<S: Store + ?Sized>(store: &S, lease: &Lease, ttl: u64) -> Result<Lease> {
    let next = Lease {
        fence: increment(lease.fence)?,
        expires_at_ms: expires(store.now_ms().await?, ttl)?,
        ..lease.clone()
    };
    let mut batch = Commit::default();
    batch
        .fence(lease)
        .put(NAMESPACE, &lease.name, serde_json::json!(next))
        .lease_length(lease, ttl);
    store.commit(batch).await?;
    Ok(next)
}

/// Continue a lease of the same owner that has ended. The guard on its fence
/// fails if anybody had the lease since then.
pub(crate) async fn resume<S: Store + ?Sized>(store: &S, lease: &Lease, ttl: u64) -> Result<Lease> {
    let next = Lease {
        fence: increment(lease.fence)?,
        expires_at_ms: expires(store.now_ms().await?, ttl)?,
        ..lease.clone()
    };
    let mut batch = Commit::default();
    batch
        .guard(NAMESPACE, &lease.name, lease.fence)
        .put(NAMESPACE, &lease.name, serde_json::json!(next))
        .lease_length(lease, ttl);
    store.commit(batch).await?;
    Ok(next)
}

pub(crate) async fn release<S: Store + ?Sized>(store: &S, lease: &Lease) -> Result<()> {
    let mut batch = Commit::default();
    batch.release(lease);
    store.commit(batch).await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    const LENGTH: u64 = 200;
    const NOW: u64 = 1_000_000_000;
    fn lease(name: &str, left: u64) -> Lease {
        Lease {
            name: name.into(),
            owner: "a".into(),
            fence: 1,
            expires_at_ms: NOW + left,
        }
    }
    fn left(lease: &Lease) -> Duration {
        lease_left(lease, LENGTH, NOW)
    }

    #[test]
    fn a_lease_that_clocks_can_explain_counts_to_its_end() {
        let most = lease("explained", LENGTH + APART_MS);
        let end = Duration::from_millis(LENGTH + APART_MS);
        assert_eq!(left(&most), end);
        std::thread::sleep(Duration::from_millis(LENGTH));
        assert_eq!(left(&most), end);
        assert_eq!(left(&lease("ended", 0)), Duration::ZERO);
        // An earlier version did not tell the length.
        let day = lease("unknown", 86_400_000);
        assert_eq!(lease_left(&day, u64::MAX, NOW).as_secs(), 86_400);
    }
    #[test]
    fn a_lease_that_no_clock_explains_ends_after_its_length_without_a_renewal() {
        let mut late = lease("late", LENGTH + APART_MS + 1);
        let length = Duration::from_millis(LENGTH);
        assert_eq!(left(&late), length);
        assert!(left(&late) <= length);
        std::thread::sleep(length);
        assert_eq!(left(&late), Duration::ZERO);
        // Its owner lives.
        late.fence += 1;
        assert_eq!(left(&late), length);
    }
}
