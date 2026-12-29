//! The clean-up in passes of one item, each perhaps in a new process.
use crate::store::{self, over_all_forms};
use anyhow::{Context, Result};
use ph_attachments::{Options, Service};
use ph_rt::{
    duty::{Budget, Duty, Next},
    time::{Duration, SystemTime},
};
use ph_sdk::{Reactor, Registry, Subject};
use ph_store::{Commit, Store};
use serde_json::json;
use std::sync::Arc;
use store::{Form, TestStore};

fn user() -> Subject {
    Subject {
        address: Some("0xa".into()),
        key: None,
    }
}
fn service(store: &Arc<TestStore>, form: Form) -> Result<Service> {
    let reactor = Reactor::builder(Registry::new())
        .store(store.clone())
        .build()?;
    Ok(form.open(reactor))
}
fn duty(service: &Service, name: &str) -> Arc<dyn Duty> {
    let mut duties = service.duties().into_iter();
    duties.find(|duty| duty.name() == name).unwrap()
}
async fn passes(duty: &dyn Duty) -> Result<(usize, Next)> {
    let mut count = 0;
    loop {
        count += 1;
        assert!(count < 200, "it does not end");
        let next = duty.pass(&Budget::new(1, 1)).await?;
        if next != Next::Now {
            return Ok((count, next));
        }
    }
}
fn seconds(next: Next) -> u64 {
    let wait = next.at().unwrap().duration_since(SystemTime::now());
    wait.unwrap_or_default().as_secs()
}

async fn rows(store: &TestStore, namespaces: &[&str]) -> Result<Vec<String>> {
    let mut found = vec![];
    for namespace in namespaces {
        let page = store.scan(namespace, "", None, 99).await?;
        found.extend(page.into_iter().map(|row| row.key));
    }
    Ok(found)
}

async fn expired_reservations_end_in_small_passes(form: Form) -> Result<()> {
    const ALL: &[&str] = &["attachments.reservations", "attachments.claims"];
    let store = Arc::new(TestStore::default());
    let mut service = service(&store, form)?;
    let plain = || Options::new("note.txt", "text/plain");
    let kept = service.reserve(&user(), plain()).await?;
    let before = rows(&store, ALL).await?;
    service.ttl_seconds = 0;
    for _ in 0..4 {
        service.reserve(&user(), plain()).await?;
    }
    let sweeper = duty(&service, "powerhouse/attachments");
    let (count, next) = passes(&*sweeper).await?;
    assert!(count > 4, "{count} passes are no small steps");
    assert_eq!(rows(&store, ALL).await?, before);
    // The loop without a budget finds nothing else.
    assert_eq!(service.sweep().await?, 0);
    // The other one ends in an hour, and nothing happens before.
    assert!((3500..=3600).contains(&seconds(next)));

    // A shorter one wakes the sweep.
    service.ttl_seconds = 300;
    service.reserve(&user(), plain()).await?;
    tokio::time::timeout(Duration::from_secs(5), sweeper.woken()).await?;
    let (count, next) = passes(&*sweeper).await?;
    assert_eq!(count, 1);
    assert!((200..=300).contains(&seconds(next)));
    service.cancel(&user(), &kept.reservation_id).await?;
    Ok(())
}

/// The keys of deleted records.
async fn left(store: &TestStore) -> Result<usize> {
    let mut count = 0;
    for name in ["reservations", "claims", "orders", "incoming"] {
        let space = format!("attachments.{name}");
        count += store.deleted(&space, None, 1000).await?.keys.len();
    }
    Ok(count)
}
async fn uploads_leave_no_keys(form: Form) -> Result<()> {
    const EARLIER: usize = 5;
    let store = Arc::new(TestStore::default());
    let mut service = service(&store, form)?;
    // An earlier version kept the keys.
    for n in 0..EARLIER {
        for space in ["attachments.reservations", "attachments.claims"] {
            let mut batch = Commit::default();
            batch.put(space, n.to_string(), json!({}));
            store.commit(batch).await?;
            let mut batch = Commit::default();
            batch.delete(space, n.to_string());
            store.commit(batch).await?;
        }
    }
    for n in 0..3 {
        let contents = format!("file {n}");
        let options = Options::new("note.txt", "text/plain")
            .hash_first(&ph_attachments::hash(contents.as_bytes()), 6);
        let id = service.reserve(&user(), options).await?.reservation_id;
        service.put(&user(), &id, contents.into()).await?;
        // Nobody can use the reservation again.
        let again = service.put(&user(), &id, "again".into()).await;
        assert!(again.is_err());
    }
    let plain = || Options::new("note.txt", "text/plain");
    let id = service.reserve(&user(), plain()).await?.reservation_id;
    service.cancel(&user(), &id).await?;
    service.ttl_seconds = 0;
    service.reserve(&user(), plain()).await?;
    assert_eq!(left(&store).await?, 2 * EARLIER);

    let sweeper = duty(&service, "powerhouse/attachments");
    let (count, _) = passes(&*sweeper).await?;
    assert!(count > 2 * EARLIER, "{count} passes are no small steps");
    assert_eq!(left(&store).await?, 0);
    Ok(())
}

async fn unused_files_go_in_small_passes(form: Form) -> Result<()> {
    let store = Arc::new(TestStore::default());
    let mut service = service(&store, form)?;
    service.unused_days = 1;
    let unused = "powerhouse/attachments/unused";
    let mut hashes = vec![];
    for n in 0..4 {
        let options = Options::new("note.txt", "text/plain");
        let id = service.reserve(&user(), options).await?.reservation_id;
        let upload = service.put(&user(), &id, format!("{n}").into()).await?;
        hashes.push(upload.hash);
    }
    // An import copies the times as they are.
    const HEADER: &str = "attachments.metadata";
    let header = store.get(HEADER, &hashes[0]).await?.value;
    let mut header = header.context("no file")?;
    header["lastAccessedAtUtc"] = json!("yesterday");
    let mut batch = Commit::default();
    batch.put(HEADER, &hashes[0], header);
    store.commit(batch).await?;
    passes(&*duty(&service, unused)).await?;
    store.pass_days(2);
    let first = duty(&service, unused);
    for _ in 0..6 {
        assert_eq!(first.pass(&Budget::new(1, 1)).await?, Next::Now);
    }
    // Nobody else begins now. The end of a server gives the work back.
    assert_eq!(service.remove_unused().await?, None);
    first.close().await?;
    let (count, next) = passes(&*duty(&service, unused)).await?;
    assert!(count > 6, "{count} passes are no small steps");
    assert!(seconds(next) > 3500);
    for hash in &hashes {
        assert!(service.stat(hash).await.is_err());
    }
    assert_eq!(rows(&store, &["attachments.unused"]).await?, [""; 0]);
    assert_eq!(service.remove_unused().await?, Some(0));
    Ok(())
}

over_all_forms!(
    a_damaged_row_stays_and_the_others_go,
    expired_reservations_end_in_small_passes,
    uploads_leave_no_keys,
    unused_files_go_in_small_passes,
);

async fn a_damaged_row_stays_and_the_others_go(form: Form) -> Result<()> {
    let store = Arc::new(TestStore::default());
    let mut service = service(&store, form)?;
    service.ttl_seconds = 0;
    let plain = || Options::new("note.txt", "text/plain");
    let id = service.reserve(&user(), plain()).await?.reservation_id;
    let mut batch = Commit::default();
    batch.put("attachments.reservations", &id, json!("cut"));
    store.commit(batch).await?;
    for _ in 0..3 {
        service.reserve(&user(), plain()).await?;
    }
    assert_eq!(service.sweep().await?, 3);
    let left = store.scan("attachments.reservations", "", None, 10).await?;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].key, id);
    Ok(())
}
