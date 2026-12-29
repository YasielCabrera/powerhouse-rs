use crate::store::{Form, TestStore};
use anyhow::Result;
use ph_attachments::*;
use ph_sdk::{Reactor, Subject};
use ph_store::*;
use serde_json::{Value, json};
use std::sync::Arc;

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
fn service() -> Result<(Arc<TestStore>, Service)> {
    let store = Arc::new(TestStore::default());
    let reactor = Reactor::builder(ph_examples::registry()?)
        .store(store.clone())
        .build()?;
    Ok((store, Form::Contents.open(reactor)))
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
    for n in 0..500 {
        let options = announce(&n.to_string());
        service.reserve(&user("many"), options).await?;
    }
    store.take();
    assert!(service.stat(&unknown).await.is_err());
    assert_eq!(store.take(), expected);
    let known = service.stat(&hash(b"50")).await?;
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
    let mut service = Form::Contents.open(reactor);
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

/// The front of a Worker asks each object for the ID in the address.
#[tokio::test]
async fn no_object_has_a_reservation_that_cannot_exist() -> Result<()> {
    let (_, service) = service()?;
    let options = Options::new("note.txt", "text/plain");
    let reserved = service.reserve(&user("ann"), options).await?;
    assert!(service.has_reservation(&reserved.reservation_id).await?);
    assert!(!service.has_reservation("\0").await?);
    Ok(())
}
