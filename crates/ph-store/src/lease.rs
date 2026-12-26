use crate::{
    Commit, Record, Result, Store, StoreError,
    validation::{counter, field, increment},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) const NAMESPACE: &str = "$ph/lease";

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
    if let Some(value) = current.value {
        let lease: Lease = serde_json::from_value(value)
            .map_err(|_| StoreError::Invalid("invalid persisted lease".into()))?;
        if lease.expires_at_ms > now {
            return Err(StoreError::Conflict(format!("active lease {name}")));
        }
    }
    let lease = Lease {
        name: name.into(),
        owner: owner.into(),
        fence: increment(current.revision)?,
        expires_at_ms: expires(now, ttl)?,
    };
    let mut batch = Commit::default();
    batch
        .guard(NAMESPACE, name, current.revision)
        .put(NAMESPACE, name, serde_json::json!(lease));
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
        .put(NAMESPACE, &lease.name, serde_json::json!(next));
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
    batch.guard(NAMESPACE, &lease.name, lease.fence).put(
        NAMESPACE,
        &lease.name,
        serde_json::json!(next),
    );
    store.commit(batch).await?;
    Ok(next)
}

pub(crate) async fn release<S: Store + ?Sized>(store: &S, lease: &Lease) -> Result<()> {
    let mut batch = Commit::default();
    batch.fence(lease).delete(NAMESPACE, &lease.name);
    store.commit(batch).await.map(|_| ())
}
