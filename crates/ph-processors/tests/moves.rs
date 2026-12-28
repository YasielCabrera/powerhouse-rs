//! The processors of a drive go on in another store where they were.
use crate::every::{FILE, Log, client, goal, link, received, runner, runner_with};
use ph_processors::{Arrival, Result, json};
use ph_sdk::{Client, DocumentKey, reactor::MemoryStore, system_models::DRIVE};
use std::sync::Arc;

async fn copy(from: &Client, to: &Client, drive: &DocumentKey) -> Result<Vec<DocumentKey>> {
    let from = from.reactor();
    let also = Default::default();
    let keys = from.documents_of_drive(&drive.document_id, &also).await?;
    for key in &keys {
        let part = from.part_of(key, &mut Default::default()).await?;
        to.reactor().take_part(part).await?;
    }
    Ok(keys)
}

#[tokio::test]
async fn a_processor_gets_no_operation_twice_after_its_drive_moved() -> Result<()> {
    let old = client(Arc::new(MemoryStore::default()))?;
    let new = client(Arc::new(MemoryStore::default()))?;
    let (log, other) = (Log::default(), Log::default());
    let drive = old.create_named(DRIVE, "Drive").await?.key();
    let file = old.create_named(FILE, "File").await?.key();
    old.apply(&drive, link("ADD", &drive, &file)).await?;
    old.apply(&file, goal("one")).await?;
    let before = runner("every", old.reactor(), &log)?;
    let after = runner("every", new.reactor(), &other)?;
    after.catch_up().await?;

    let id = &drive.document_id;
    let head = old.reactor().store().head().await?;
    assert!(
        before.place_of_drive(id, head).await?.is_none(),
        "it is behind"
    );
    before.catch_up().await?;
    let place = before.place_of_drive(id, head).await?;
    let place = place.flatten().expect("the place of the drive");

    after.take_drive(&place, Arrival::Waits).await?;
    let from = new.reactor().store().head().await?;
    let keys = copy(&old, &new, &drive).await?;
    after.catch_up().await?;
    let through = new.reactor().store().head().await?;
    // The answer can get lost.
    for _ in 0..2 {
        let done = Arrival::Complete { from, through };
        after.take_drive(&place, done).await?;
    }
    after.catch_up().await?;
    assert!(received(&other, &drive).is_empty());
    new.apply(&file, goal("two")).await?;
    after.catch_up().await?;
    after.catch_up().await?;
    assert_eq!(received(&other, &drive).len(), 1);

    let count = received(&log, &drive).len();
    before.forget_drive(id).await?;
    for key in keys.iter().rev() {
        old.reactor()
            .forget_document(&key.document_id, &keys)
            .await?;
    }
    before.catch_up().await?;
    assert_eq!(received(&log, &drive).len(), count, "no deletion");
    assert!(
        before
            .records()
            .await?
            .iter()
            .all(|record| record.drive_id != *id)
    );
    Ok(())
}

/// A handler that writes into a drive on its way gets an error, and so its
/// failure at that time says nothing about the processor.
#[tokio::test]
async fn a_processor_does_not_stop_while_a_drive_takes_no_writes() -> Result<()> {
    let client = client(Arc::new(MemoryStore::default()))?;
    let drive = client.create_named(DRIVE, "Drive").await?.key();
    let id = &drive.document_id;
    let record = json!({ "failsFor": id });
    let runner = runner_with("every", client.reactor(), &Log::default(), record)?;
    let head = client.reactor().store().head().await?;
    let closed = [id.clone()].into();
    client.reactor().close_documents(&closed).await;
    let error = runner.catch_up().await.expect_err("it has to try again");
    assert!(ph_wire::Fault::DRIVE_MOVING.caused(&error), "{error:#}");
    assert!(runner.place_of_drive(id, head).await?.is_none());
    client.reactor().open_documents(&closed);
    runner.catch_up().await?;
    assert!(runner.place_of_drive(id, head).await.is_err());
    Ok(())
}
