//! A search for a type lists the document that changed last in this store
//! first, whatever time the author of the change wrote.
use anyhow::{Context, Result};
use ph_reactor::{
    Action, Admission, Creation, DocumentKey, Filter, MemoryStore, OperationFilter, Plan, Reactor,
    Store,
};
use ph_store::Snapshot;
use ph_wire::{millis_iso, parse_millis, timestamp};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

const FILE: &str = ph_examples::SPRINT;
const HOUR: i64 = 60 * 60 * 1000;
const VIEW: &str = "reactor.view";
const RECENT: &str = "reactor.recent";

fn open(store: Arc<dyn Store>) -> Result<Reactor> {
    Reactor::builder(ph_examples::registry()?)
        .store(store)
        .build()
}
/// A store that opens again has a new clock.
async fn pause() {
    tokio::time::sleep(Duration::from_millis(3)).await;
}
async fn create(r: &Reactor, count: usize) -> Result<Vec<DocumentKey>> {
    let mut keys = vec![];
    for _ in 0..count {
        pause().await;
        let made = r.create(FILE, Creation::default()).await?;
        keys.push(made.document().await?.key());
    }
    Ok(keys)
}
/// An edit whose author wrote a time that is so many milliseconds away.
async fn edit(r: &Reactor, key: &DocumentKey, away: i64) -> Result<()> {
    pause().await;
    let mut action = Action::new("SET_GOAL", json!({"goal":"changed"}));
    action.timestamp_utc_ms = millis_iso(parse_millis(&timestamp())? + away)?;
    let job = r.submit(key, vec![action]).await?.readable().await?;
    job.ensure_applied()
}
/// The other store gets the operations that it does not have.
async fn sync(from: &Reactor, to: &Reactor, key: &DocumentKey) -> Result<()> {
    pause().await;
    let all = OperationFilter::default();
    let rows = from.local().operations(key, &all).await?;
    to.ingest("peer", &rows).await?.ensure_applied()
}
async fn page(
    r: &Reactor,
    after: Option<&str>,
    limit: usize,
) -> Result<(Vec<DocumentKey>, Option<String>)> {
    let filter = Filter {
        document_type: Some(FILE.into()),
        ..Filter::default()
    };
    let (found, next) = r
        .local()
        .find_after(&filter, after, limit, &|_| true)
        .await?;
    Ok((found.iter().map(|doc| doc.key()).collect(), next))
}
async fn order(r: &Reactor) -> Result<Vec<DocumentKey>> {
    Ok(page(r, None, 100).await?.0)
}
fn pick(keys: &[DocumentKey], places: &[usize]) -> Vec<DocumentKey> {
    places.iter().map(|n| keys[*n].clone()).collect()
}

#[tokio::test]
async fn a_change_counts_from_its_arrival() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let (author, r) = (
        open(Arc::new(MemoryStore::default()))?,
        open(store.clone())?,
    );
    let keys = create(&author, 4).await?;
    // The oldest document arrives last.
    for key in keys.iter().rev() {
        sync(&author, &r, key).await?;
    }
    assert_eq!(order(&author).await?, pick(&keys, &[3, 2, 1, 0]));
    assert_eq!(order(&r).await?, pick(&keys, &[0, 1, 2, 3]));

    // A late one, and one of a computer whose clock is ahead.
    for (n, away) in [(2, -HOUR), (3, HOUR)] {
        edit(&author, &keys[n], away).await?;
        sync(&author, &r, &keys[n]).await?;
    }
    edit(&r, &keys[1], 0).await?;
    let expected = pick(&keys, &[1, 3, 2, 0]);
    assert_eq!(order(&r).await?, expected);
    // A reader still gets the time of the author, and the same document.
    for key in &keys[2..] {
        let written = author.local().require(key).await?;
        assert_eq!(r.local().require(key).await?, written);
    }
    r.check().await?.passed()?;

    // Without a new operation, everything keeps its place.
    pause().await;
    sync(&author, &r, &keys[0]).await?;
    r.rebuild(&keys[2]).await?;
    assert_eq!(order(&r).await?, expected);
    r.check().await?.passed()?;
    // This is also true for a restored backup.
    let copy = MemoryStore::resume(store.export().await?)?;
    assert_eq!(order(&open(Arc::new(copy))?).await?, expected);
    Ok(())
}

#[tokio::test]
async fn a_change_between_two_pages_repeats_no_document() -> Result<()> {
    let (author, r) = (
        open(Arc::new(MemoryStore::default()))?,
        open(Arc::new(MemoryStore::default()))?,
    );
    let keys = create(&author, 6).await?;
    for key in &keys {
        sync(&author, &r, key).await?;
    }
    let (mut found, mut after) = page(&r, None, 2).await?;
    assert_eq!(found, pick(&keys, &[5, 4]));
    // One that the reader has, and one that it does not have. The old time of
    // the second one would put it behind the cursor again.
    for n in [5, 2] {
        edit(&author, &keys[n], -HOUR).await?;
        sync(&author, &r, &keys[n]).await?;
    }
    while let Some(cursor) = after {
        let (next, place) = page(&r, Some(&cursor), 2).await?;
        found.extend(next);
        after = place;
    }
    assert_eq!(found, pick(&keys, &[5, 4, 3, 1, 0]));
    assert_eq!(order(&r).await?, pick(&keys, &[2, 5, 4, 3, 1, 0]));
    Ok(())
}

/// The place that an earlier version calculates for a stored view.
fn earlier_place(view: &Value) -> Result<String> {
    let header = &view["header"];
    let changed = header["lastModifiedAtUtcIso"].as_str().context("no time")?;
    let place = !parse_millis(changed)? as u64 ^ (1 << 63);
    let id = header["id"].as_str().context("no id")?;
    Ok(format!("{place:016x}:{id}"))
}
/// The stored views and the places in the index, by the ID of the document.
fn stored(image: &Snapshot) -> Result<(BTreeMap<String, Value>, Vec<String>)> {
    let (mut views, mut places) = (BTreeMap::new(), vec![]);
    for row in &image.records {
        let Some(value) = &row.value else { continue };
        if row.namespace == VIEW {
            let id = value["header"]["id"].as_str().context("no id")?;
            views.insert(id.to_owned(), value.clone());
        } else if row.namespace == RECENT {
            let place = row.key.splitn(3, ':').nth(2).context("no place")?;
            places.push(place.to_owned());
        }
    }
    places.sort();
    Ok((views, places))
}

/// A server of an earlier version deletes the entry at the place that it
/// calculates, before it adds its own. So both can change one store in turn.
#[tokio::test]
async fn an_earlier_version_finds_the_entry_of_each_document() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let r = open(store.clone())?;
    let keys = create(&r, 3).await?;
    for (key, away) in keys.iter().zip([-HOUR, 0, HOUR]) {
        edit(&r, key, away).await?;
    }
    let mut image = store.export().await?;
    let (views, places) = stored(&image)?;
    let expected = views.values().map(earlier_place);
    let mut expected = expected.collect::<Result<Vec<_>>>()?;
    expected.sort();
    assert_eq!(places, expected);

    // What such a server leaves: the time of the author, also in the index.
    let mut moved = BTreeMap::new();
    for row in &mut image.records {
        if row.namespace == VIEW
            && let Some(view) = &mut row.value
        {
            let before = earlier_place(view)?;
            let fields = view.as_object_mut().context("no view")?;
            if let Some(written) = fields.remove("writtenAtUtcIso") {
                view["header"]["lastModifiedAtUtcIso"] = written;
            }
            moved.insert(before, earlier_place(view)?);
        }
    }
    for row in &mut image.records {
        if row.namespace == RECENT
            && let Some(place) = row.key.splitn(3, ':').nth(2)
        {
            row.key = row.key.replace(place, &moved[place]);
        }
    }
    // Nothing is converted at the start. Each document has its old place until
    // its next change, and then only the new one.
    let store = Arc::new(MemoryStore::resume(image.clone())?);
    let r = open(store.clone())?;
    assert_eq!(order(&r).await?, pick(&keys, &[2, 1, 0]));
    assert_eq!(stored(&store.export().await?)?, stored(&image)?);
    r.check().await?.passed()?;
    edit(&r, &keys[2], 0).await?;
    edit(&r, &keys[0], -HOUR).await?;
    assert_eq!(order(&r).await?, pick(&keys, &[0, 2, 1]));
    assert_eq!(stored(&store.export().await?)?.1.len(), 3);
    r.check().await?.passed()
}

/// The jobs run at the same time, and TypeScript runs one after the other.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_keeps_the_order_of_its_jobs() -> Result<()> {
    let r = open(Arc::new(MemoryStore::default()))?;
    let mut keys = create(&r, 24).await?;
    keys.rotate_left(7);
    let edit = |key: &DocumentKey| Plan {
        key: key.document_id.clone(),
        document_id_or_slug: key.document_id.clone(),
        scope: "global".into(),
        branch: None,
        actions: vec![Action::new("SET_GOAL", json!({"goal":"changed"}))],
        depends_on: vec![],
    };
    let plans = keys.iter().map(edit).collect();
    let batch = r.submit_batch(plans, Admission::Local).await?;
    for (_, job) in batch.wait().await? {
        job.ensure_applied()?;
    }
    keys.reverse();
    assert_eq!(order(&r).await?, keys);
    r.check().await?.passed()
}
