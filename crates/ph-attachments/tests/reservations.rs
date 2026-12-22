use anyhow::Result;
use ph_attachments::*;
use ph_sdk::{Reactor, Subject};
use ph_store::*;
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// Counts the rows that a lookup reads.
#[derive(Default)]
struct Counting {
    inner: MemoryStore,
    rows: AtomicUsize,
}
impl Counting {
    fn take(&self) -> usize {
        self.rows.swap(0, Ordering::Relaxed)
    }
}
type Stored<T> = ph_store::Result<T>;
#[async_trait::async_trait]
impl Store for Counting {
    async fn get(&self, namespace: &str, key: &str) -> Stored<Record> {
        self.rows.fetch_add(1, Ordering::Relaxed);
        self.inner.get(namespace, key).await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Stored<Vec<Entry>> {
        let rows = self.inner.scan(namespace, prefix, after, limit).await?;
        self.rows.fetch_add(rows.len() + 1, Ordering::Relaxed);
        Ok(rows)
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Stored<Vec<Event>> {
        self.inner.stream(stream, from, limit).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, n: u32) -> Stored<Vec<Event>> {
        self.inner.document(id, branch, after, n).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Stored<Vec<Event>> {
        self.inner.feed(after, limit).await
    }
    async fn head(&self) -> Stored<u64> {
        self.inner.head().await
    }
    async fn is_purged(&self, id: &str) -> Stored<bool> {
        self.inner.is_purged(id).await
    }
    async fn commit(&self, batch: Commit) -> Stored<Receipt> {
        self.inner.commit(batch).await
    }
    async fn export(&self) -> Stored<Snapshot> {
        self.inner.export().await
    }
    async fn restore(&self, snapshot: Snapshot) -> Stored<()> {
        self.inner.restore(snapshot).await
    }
    async fn now_ms(&self) -> Stored<u64> {
        self.inner.now_ms().await
    }
}

fn user(name: &str) -> Subject {
    Subject {
        address: Some(name.into()),
        key: Some("key".into()),
    }
}
fn announce(contents: &str) -> Options {
    Options::new("note.txt", "text/plain")
        .hash_first(&hash(contents.as_bytes()), contents.len() as u64)
}
fn service() -> Result<(Arc<Counting>, Service)> {
    let store = Arc::new(Counting::default());
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    Ok((store, Service::memory(reactor)))
}

#[tokio::test]
async fn a_lookup_does_not_read_the_reservations_of_others() -> Result<()> {
    let (store, mut service) = service()?;
    service.max_open_reservations = 0;
    let unknown = hash(b"unknown");
    assert!(service.stat(&unknown).await.is_err());
    store.take();
    assert!(service.stat(&unknown).await.is_err());
    let expected = store.take();
    for n in 0..10_000 {
        let options = announce(&n.to_string());
        service.reserve(&user("many"), options).await?;
    }
    store.take();
    assert!(service.stat(&unknown).await.is_err());
    assert_eq!(store.take(), expected);
    let known = service.stat(&hash(b"5000")).await?;
    assert_eq!(known.status, Status::Pending);
    assert!(store.take() <= expected + 3);
    Ok(())
}

#[tokio::test]
async fn a_reservation_of_an_earlier_version_is_found_and_counted() -> Result<()> {
    let (store, mut service) = service()?;
    service.max_open_reservations = 1;
    let old = service.reserve(&user("a"), announce("old")).await?;
    let earlier = |id: &str| {
        let mut row = json!(old);
        row["reservationId"] = json!(id);
        json!({"owner":user("a"),"reservation":row})
    };
    let put = async |id: &str, value: Option<Value>| {
        let mut batch = Commit::default();
        batch
            .changes
            .push(("attachments.reservations".into(), id.into(), value));
        store.commit(batch).await
    };
    // The earlier version knows only this one record.
    service.cancel(&user("a"), &old.reservation_id).await?;
    put("first", Some(earlier("first"))).await?;
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let mut service = Service::memory(reactor);
    service.max_open_reservations = 1;
    let digest = hash(b"old");
    assert_eq!(service.stat(&digest).await?.status, Status::Pending);
    let refused = service.reserve(&user("a"), announce("new")).await;
    assert!(refused.unwrap_err().to_string().contains("too many"));
    // It still runs, and removes one reservation and adds another.
    put("first", None).await?;
    assert!(service.stat(&digest).await.is_err());
    put("second", Some(earlier("second"))).await?;
    service.sweep().await?;
    assert_eq!(service.stat(&digest).await?.status, Status::Pending);
    Ok(())
}

#[tokio::test]
async fn an_account_has_a_number_of_open_reservations() -> Result<()> {
    let (_, mut service) = service()?;
    service.max_open_reservations = 3;
    let plain = || Options::new("note.txt", "text/plain");
    // Requests at the same time do not share the last places.
    let first = user("0xA");
    let all = (0..8).map(|_| service.reserve(&first, plain()));
    let all = futures::future::join_all(all).await;
    let open: Vec<_> = all.into_iter().filter_map(Result::ok).collect();
    assert_eq!(open.len(), 3);
    let refused =
        |error: anyhow::Error| matches!(error.downcast_ref(), Some(Error::TooManyReservations(3)));
    // Another key of the account counts with it, another account does not.
    let same = Subject {
        address: Some("0xa".into()),
        key: Some("other".into()),
    };
    assert!(refused(service.reserve(&same, plain()).await.unwrap_err()));
    service.reserve(&user("0xb"), plain()).await?;

    service
        .cancel(&user("0xA"), &open[0].reservation_id)
        .await?;
    let next = service.reserve(&same, plain()).await?;
    assert!(refused(service.reserve(&same, plain()).await.unwrap_err()));
    service.put(&same, &next.reservation_id, "x".into()).await?;
    service.ttl_seconds = 0;
    service.reserve(&same, plain()).await?;
    // The last one expired at once, before any sweep.
    service.ttl_seconds = 3600;
    service.reserve(&same, plain()).await?;
    assert!(refused(service.reserve(&same, plain()).await.unwrap_err()));
    assert_eq!(service.sweep().await?, 1);
    Ok(())
}
