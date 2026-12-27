//! A purge that fails or takes long concerns only its own document.
use crate::watched;
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use ph_api::Host;
use ph_extensions::Task;
use ph_identity::{Authorization, AuthorizationPolicy, Credentials};
use ph_privacy::{ErasureItem, ItemStatus, Options, Privacy, RequestStatus, Secret};
use ph_rt::duty::{Budget, Next};
use ph_sdk::{
    Client, Creation, DocumentKey, GLOBAL, Grant, Principal, Propagation, Reactor,
    system_models::GROUP,
};
use ph_store::{
    Commit, Entry, Event, Lease, MemoryStore, Receipt, Record, Snapshot, Store, StoreError, Stream,
};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};
use watched::Watched;

const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";

/// What happens to the commit that purges the document `slow`.
#[derive(Clone, Copy, Default, PartialEq)]
enum Fate {
    #[default]
    Works,
    Hangs,
    Fails,
    Takes(Duration),
}
#[derive(Default)]
struct Slow {
    inner: MemoryStore,
    slow: Mutex<(String, Fate)>,
    purges: AtomicUsize,
}
impl Slow {
    fn set(&self, key: &DocumentKey, fate: Fate) {
        *self.slow.lock().unwrap() = (key.document_id.clone(), fate);
    }
}
type Answer<T> = ph_store::Result<T>;
#[async_trait]
impl Store for Slow {
    async fn get(&self, namespace: &str, key: &str) -> Answer<Record> {
        self.inner.get(namespace, key).await
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Answer<Vec<Entry>> {
        self.inner.scan(namespace, prefix, after, limit).await
    }
    async fn visit(
        &self,
        ranges: &[ph_store::Keys<'_>],
        each: ph_store::Visitor<'_>,
    ) -> Answer<()> {
        self.inner.visit(ranges, each).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> Answer<Vec<Event>> {
        self.inner.stream(stream, from, limit).await
    }
    async fn document(&self, id: &str, branch: &str, after: u64, limit: u32) -> Answer<Vec<Event>> {
        self.inner.document(id, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> Answer<Vec<Event>> {
        self.inner.feed(after, limit).await
    }
    async fn head(&self) -> Answer<u64> {
        self.inner.head().await
    }
    async fn is_purged(&self, document_id: &str) -> Answer<bool> {
        self.inner.is_purged(document_id).await
    }
    async fn commit(&self, batch: Commit) -> Answer<Receipt> {
        let (id, fate) = self.slow.lock().unwrap().clone();
        if batch.purges.contains(&id) {
            self.purges.fetch_add(1, SeqCst);
            match fate {
                Fate::Works => {}
                Fate::Hangs => std::future::pending().await,
                Fate::Fails => {
                    let text = format!("no rights for {ADMIN} at postgres://a:b@db/main");
                    return Err(StoreError::Backend(text));
                }
                Fate::Takes(time) => tokio::time::sleep(time).await,
            }
        }
        self.inner.commit(batch).await
    }
    async fn export(&self) -> Answer<Snapshot> {
        self.inner.export().await
    }
    async fn restore(&self, snapshot: Snapshot) -> Answer<()> {
        self.inner.restore(snapshot).await
    }
    async fn now_ms(&self) -> Answer<u64> {
        self.inner.now_ms().await
    }
}

struct Bench {
    store: Arc<Slow>,
    host: Host,
    client: Client,
    service: Privacy,
}
impl Bench {
    fn new() -> Result<Self> {
        let store = Arc::new(Slow::default());
        let mut models = ph_examples::registry()?;
        ph_sdk::system_models::register(&mut models)?;
        let reactor = Reactor::builder(models).store(store.clone()).build()?;
        let policy = AuthorizationPolicy::DocumentPermissions;
        let rights = Authorization::new(policy, [ADMIN.to_owned()], true);
        let host = Host::new(reactor.clone(), rights, Credentials::default());
        Ok(Self {
            store,
            service: Self::service(&host)?,
            host,
            client: Client::new(reactor),
        })
    }
    /// Each caller of this is another process for the lease.
    fn service(host: &Host) -> Result<Privacy> {
        let options = Options {
            interval_ms: 20,
            purge_timeout_ms: 30_000,
            ..Options::default()
        };
        Privacy::new(host.clone(), Secret::new([b's'; 32])?, options)
    }
    async fn deleted(&self, name: &str) -> Result<DocumentKey> {
        let doc = self.client.create_named(ph_examples::SPRINT, name).await?;
        self.client.delete(&doc.key(), Propagation::Orphan).await?;
        Ok(doc.key())
    }
    async fn request(&self, keys: &[&DocumentKey]) -> Result<String> {
        let ids = keys.iter().map(|key| key.document_id.clone()).collect();
        let request = self.service.request(ids, ADMIN, None, vec![]).await?;
        Ok(request.request_id)
    }
    async fn item(&self, request: &str, key: &DocumentKey) -> Result<ErasureItem> {
        let mut items = self.service.status(request).await?.items.into_iter();
        Ok(items.find(|i| i.document_id == key.document_id).unwrap())
    }
    /// Run ticks until the request has this status.
    async fn wait(&self, request: &str, status: RequestStatus) -> Result<()> {
        self.until(async || Ok(self.service.status(request).await?.status == status))
            .await
            .with_context(|| format!("the request is not {status:?}"))
    }
    async fn until(&self, done: impl AsyncFn() -> Result<bool>) -> Result<()> {
        let started = Instant::now();
        while !done().await? {
            ensure!(started.elapsed() < Duration::from_secs(30), "timed out");
            self.service.tick().await?;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_purge_that_never_ends_does_not_stop_another_request() -> Result<()> {
    let mut b = Bench::new()?;
    let options = Options {
        interval_ms: 20,
        purge_timeout_ms: 500,
        ..Options::default()
    };
    b.service = Privacy::new(b.host.clone(), Secret::new([b's'; 32])?, options)?;
    let (stuck, other) = (b.deleted("stuck").await?, b.deleted("other").await?);
    b.store.set(&stuck, Fate::Hangs);
    let first = b.request(&[&stuck]).await?;
    let second = b.request(&[&other]).await?;
    b.wait(&second, RequestStatus::Complete).await?;
    let item = b.item(&first, &stuck).await?;
    assert_eq!(item.status, ItemStatus::Purging);
    assert!(item.last_error.unwrap().contains("PurgeTimeoutError"));
    assert!(item.attempts > 0 && item.retry_at.is_some());

    b.store.set(&stuck, Fate::Works);
    b.wait(&first, RequestStatus::Complete).await?;
    let item = b.item(&first, &stuck).await?;
    assert_eq!((item.last_error, item.attempts), (None, 0));
    Ok(())
}

#[tokio::test]
async fn an_unexpected_error_is_stored_without_identities_or_credentials() -> Result<()> {
    let mut b = Bench::new()?;
    b.service = Privacy::new(b.host.clone(), Secret::new([b's'; 32])?, Options::default())?;
    let doc = b.deleted("broken").await?;
    b.store.set(&doc, Fate::Fails);
    let request = b.request(&[&doc]).await?;
    b.service.tick().await?;
    b.service.tick().await?;
    let item = b.item(&request, &doc).await?;
    let error = item.last_error.unwrap();
    assert!(error.contains("no rights for hmac:"), "{error}");
    assert!(error.ends_with("at postgres://db/main"), "{error}");
    // It waits before the next attempt.
    let tried = b.store.purges.load(SeqCst);
    b.service.tick().await?;
    assert_eq!(b.store.purges.load(SeqCst), tried);
    Ok(())
}

#[tokio::test]
async fn a_failed_item_leaves_the_others_and_works_after_its_cause_is_gone() -> Result<()> {
    let b = Bench::new()?;
    let creation = || Creation {
        name: "Readers".into(),
        ..Creation::default()
    };
    let protected = async |kind: &str| -> Result<DocumentKey> {
        let created = b.client.create_protected(kind, creation()).await?;
        Ok(created.document().await?.key())
    };
    let group = protected(GROUP).await?;
    let user = protected(ph_examples::DRIVE).await?;
    let members = Principal::Group(group.document_id.clone());
    b.client
        .sharing(&user)
        .set(Grant::read("readers", members, GLOBAL))
        .await?;
    b.client.delete(&group, Propagation::Orphan).await?;
    let plain = b.deleted("plain").await?;
    let request = b.request(&[&group, &plain]).await?;
    b.wait(&request, RequestStatus::Failed).await?;
    b.until(async || Ok(b.item(&request, &plain).await?.status == ItemStatus::Erased))
        .await?;
    let failed = b.item(&request, &group).await?;
    assert_eq!(failed.status, ItemStatus::Failed);
    assert!(failed.last_error.unwrap().starts_with("GroupInUseError"));
    assert_eq!(
        b.service.status(&request).await?.status,
        RequestStatus::Failed
    );

    b.client.delete(&user, Propagation::Orphan).await?;
    b.host.reactor.purge(&user.document_id).await?;
    b.wait(&request, RequestStatus::Complete).await?;
    let audit = b.service.audit(&request).await?;
    let events = |name: &str| audit.iter().filter(|e| e["event"] == name).count();
    assert_eq!((events("failed"), events("reopened")), (1, 1));
    Ok(())
}

#[tokio::test]
async fn a_second_host_does_not_start_a_purge_that_outlives_the_lease() -> Result<()> {
    let b = Bench::new()?;
    let lease = Duration::from_secs(1);
    let first = b.service.clone().with_lease(lease);
    let second = Bench::service(&b.host)?.with_lease(lease);
    let doc = b.deleted("large").await?;
    b.store.set(&doc, Fate::Takes(3 * lease));
    let request = b.request(&[&doc]).await?;
    first.tick().await?;
    let purge = tokio::spawn(async move { first.tick().await });
    while b.store.purges.load(SeqCst) == 0 && !purge.is_finished() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    while !purge.is_finished() {
        second.tick().await?;
        if !purge.is_finished() {
            assert_eq!(b.store.purges.load(SeqCst), 1);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(purge.await?? > 0);
    assert_eq!(b.store.purges.load(SeqCst), 1);
    b.wait(&request, RequestStatus::Complete).await?;
    let held: Option<Lease> = b.store.lease("privacy.erasure").await?;
    assert!(held.is_none());
    Ok(())
}

/// Each item takes one step in a turn, also if each step has a pass of its own.
#[tokio::test]
async fn passes_of_one_item_erase_the_same_as_the_loop() -> Result<()> {
    let mut found = vec![];
    for small in [false, true] {
        let mut b = Bench::new()?;
        // No turn begins because a slow computer needs long for the last one.
        let options = Options {
            interval_ms: 3_600_000,
            ..Options::default()
        };
        b.service = Privacy::new(b.host.clone(), Secret::new([b's'; 32])?, options)?;
        let names = ["a", "b", "c", "broken"];
        let mut keys = vec![];
        for name in names {
            keys.push(b.deleted(name).await?);
        }
        b.store.set(&keys[3], Fate::Fails);
        let first = b.request(&[&keys[0], &keys[3]]).await?;
        let second = b.request(&[&keys[1], &keys[2]]).await?;
        for turn in 0..200 {
            let purges = b.store.purges.load(SeqCst);
            if small {
                // A new duty does not wait for the interval.
                let duty = b.service.duties().remove(0);
                let mut passes = 1;
                while duty.pass(&Budget::new(1, 1)).await? == Next::Now {
                    passes += 1;
                    ensure!(passes < 50, "it does not end");
                }
                ensure!(turn > 0 || passes > 4, "{passes} passes are no small steps");
            } else {
                b.service.tick().await?;
            }
            assert!(b.store.purges.load(SeqCst) <= purges + 1);
            if b.service.status(&second).await?.status == RequestStatus::Complete
                && b.item(&first, &keys[0]).await?.status == ItemStatus::Erased
            {
                break;
            }
        }
        // Which of two items is first depends on their random names.
        let mut events = vec![];
        for request in [&first, &second] {
            for entry in b.service.audit(request).await? {
                events.push((request == &first, entry["event"].to_string()));
            }
        }
        events.sort();
        let mut ends = vec![];
        for (key, request) in keys.iter().zip([&first, &second, &second, &first]) {
            ends.push(b.item(request, key).await?.status);
        }
        found.push((ends, events));
    }
    let erased = [ItemStatus::Erased; 3];
    assert_eq!(found[0].0[..3], erased);
    assert_eq!(found[0], found[1]);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn without_a_request_nobody_reads_the_store() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    let policy = AuthorizationPolicy::DocumentPermissions;
    let rights = Authorization::new(policy, [ADMIN.to_owned()], true);
    let host = Host::new(reactor.clone(), rights, Credentials::default());
    let client = Client::new(reactor);
    let service = Bench::service(&host)?;
    let doc = client.create_named(ph_examples::SPRINT, "Doc").await?.key();
    let stop = ph_sdk::CancellationToken::new();
    let task = tokio::spawn({
        let (service, stop) = (service.clone(), stop.clone());
        async move { service.run(stop).await }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    store.take_reads();
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!(store.take_reads(), 0);
    // A request wakes it.
    client.delete(&doc, Propagation::Orphan).await?;
    let ids = vec![doc.document_id];
    let request = service.request(ids, ADMIN, None, vec![]).await?;
    let ended = async || -> Result<bool> {
        let status = service.status(&request.request_id).await?.status;
        Ok(status == RequestStatus::Complete)
    };
    for _ in 0..100 {
        if !ended().await? {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    assert!(ended().await?);
    stop.cancel();
    task.await?
}
