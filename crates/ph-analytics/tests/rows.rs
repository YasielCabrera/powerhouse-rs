//! How the rows of a source are stored. What a call reads and writes must not
//! depend on the number of other rows.
use crate::common;
use anyhow::Result;
use common::{analytics, filter, point, same_answers, watched::Watched};
use ph_analytics::{Dimension, Granularity, Selection, Series};
use ph_store::{
    MemoryStore, StoreError,
    journal::{Delta, Journal, JournalStore, Loaded, VERSION},
};
use ph_store_sqlite::SqliteStore;
use serde_json::json;
use std::sync::{Arc, Mutex};

const ROWS: usize = 100_000;

#[tokio::test]
async fn the_work_does_not_grow_with_the_source() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let analytics = analytics(store.clone())?;
    analytics.add_series_values(&[point("used", 0, 1.)]).await?;
    store.take();
    analytics
        .add_series_values(&[point("events", 0, 1.)])
        .await?;
    let first = store.take();
    // Hourly rows of more than eleven years.
    let rows: Vec<_> = (1..ROWS).map(|n| point("events", n, 1.)).collect();
    for part in rows.chunks(10_000) {
        analytics.add_series_values(part).await?;
    }
    store.take();
    analytics
        .add_series_values(&[point("events", ROWS, 1.)])
        .await?;
    let last = store.take();
    assert_eq!(last.written, first.written);
    assert!(last.read <= first.read + 2, "{last:?} {first:?}");
    assert!(last.bytes < first.bytes + 100, "{last:?} {first:?}");

    // A day at the end needs the balance of all the time before it.
    let day = filter(Some("2035-05-20"), Some("2035-05-21"), Granularity::Daily);
    let periods = analytics.local_series(&day).await?;
    let read = store.take().read;
    assert!(read < ROWS / 7, "one day read {read} records");
    let sums = periods[0].rows.iter().map(|row| (row.value, row.sum));
    let (value, sum) = sums.fold((0., 0.), |all, row| (all.0 + row.0, all.1 + row.1));
    // 2035-05-21 is 4158 days after 2024-01-01.
    assert_eq!((value, sum), (24., 4158. * 24. + 1.));
    // And one at the start needs nothing after it.
    let day = filter(Some("2024-01-02"), Some("2024-01-03"), Granularity::Daily);
    analytics.local_series(&day).await?;
    assert!(store.take().read < 50);
    Ok(())
}

#[tokio::test]
async fn sources_labels_and_unused_paths() -> Result<()> {
    let analytics = analytics(Arc::new(MemoryStore::default()))?;
    let call = async |method: &str, input| analytics.local_call(method, input, true).await;
    let mut rows = vec![];
    for (n, source) in ["a", "a/b", "a/b/c", "ab", "a\u{1}b"].iter().enumerate() {
        rows.push(point(source, 24 * n, 1.));
        rows.push(point(source, 24 * n + 1, f64::from(n as u8)));
    }
    analytics.add_series_values(&rows).await?;
    same_answers(&analytics, &rows).await?;
    assert_eq!(call("clear", json!({"source": "a/b"})).await?, 4);
    assert_eq!(call("clear", json!({"source": "a/b"})).await?, 0);
    rows.retain(|row| !row.source.starts_with("a/b"));
    same_answers(&analytics, &rows).await?;
    assert_eq!(call("clear", json!({"source": "a"})).await?, 2);
    rows.retain(|row| row.source != "a");
    same_answers(&analytics, &rows).await?;

    // The last label counts, for rows from before and after it.
    let mut named = point("later", 1, 1.);
    named.dimensions.insert(
        "team".into(),
        Dimension {
            label: "Mobile".into(),
            ..Dimension::new("dev/mobile")
        },
    );
    analytics.add_series_values(&[named]).await?;
    let mut select = filter(None, Some("2025-01-01"), Granularity::Total);
    select.dimensions = vec![Selection::new("team", "dev/web,mobile", 2)];
    for row in &analytics.local_series(&select).await?[0].rows {
        let team = &row.dimensions[0].dimension;
        let expected = ["", "Mobile"][usize::from(team.path == "dev/mobile")];
        assert_eq!(team.label, expected, "{}", team.path);
    }
    for source in ["ab", "a\u{1}b"] {
        assert_eq!(analytics.clear_source(source).await?, 2);
    }
    // A path stays in the list until somebody removes the unused ones.
    let paths = async || -> Result<usize> {
        let list = call("dimensions", json!(null)).await?;
        Ok(list[0]["values"].as_array().map_or(0, Vec::len))
    };
    assert_eq!(paths().await?, 2);
    assert_eq!(call("clearEmpty", json!(null)).await?, 1);
    assert_eq!(
        (paths().await?, call("clearEmpty", json!(null)).await?),
        (1, json!(0))
    );
    // Both at once count together.
    let clear = json!({"source": "later", "cleanUpDimensions": true});
    assert_eq!(call("clear", clear).await?, 2);
    assert_eq!(paths().await?, 0);
    Ok(())
}

#[tokio::test]
async fn sums_that_are_too_large_stay_an_error() -> Result<()> {
    let analytics = analytics(Arc::new(MemoryStore::default()))?;
    let large = |metric: &str| Series {
        metric: metric.into(),
        ..point("a", 0, f64::MAX)
    };
    let rows = [large("Budget"), large("Budget"), large("Count")];
    analytics.add_series_values(&rows).await?;
    let later = |metric: &str| {
        let mut filter = filter(Some("2024-02-01"), Some("2024-02-02"), Granularity::Daily);
        filter.metrics = vec![metric.into()];
        filter
    };
    assert!(analytics.local_series(&later("Budget")).await.is_err());
    let periods = analytics.local_series(&later("Count")).await?;
    assert_eq!(periods[0].rows[0].sum, f64::MAX);
    Ok(())
}

/// Keeps what the browser would write to its database.
#[derive(Default)]
struct Disk(Mutex<(u64, Delta)>);
#[async_trait::async_trait]
impl Journal for Disk {
    fn groups(&self) -> bool {
        true
    }
    async fn load(&self) -> ph_store::Result<Loaded> {
        let disk = self.0.lock().unwrap();
        let mut data = disk.1.clone();
        if data.head.is_empty() {
            data.head = "0".into();
        }
        Ok(Loaded {
            version: VERSION,
            position: disk.0.to_string(),
            data,
        })
    }
    async fn persist(&self, expected: &str, delta: Delta) -> ph_store::Result<String> {
        let mut disk = self.0.lock().unwrap();
        if disk.0.to_string() != expected {
            return Err(StoreError::Conflict("writer lost".into()));
        }
        let mut records: std::collections::BTreeMap<_, _> = std::mem::take(&mut disk.1.records)
            .into_iter()
            .map(|(namespace, key, body)| ((namespace, key), body))
            .collect();
        for (namespace, key, body) in delta.records {
            records.insert((namespace, key), body);
        }
        for name in &delta.forgotten {
            records.remove(name);
        }
        let records = records.into_iter();
        disk.1.records = records.map(|((ns, key), body)| (ns, key, body)).collect();
        disk.1.head = delta.head;
        disk.0 += 1;
        Ok(disk.0.to_string())
    }
}

#[tokio::test]
async fn converts_an_earlier_store() -> Result<()> {
    let memory = MemoryStore::default();
    common::converts(async || Ok(Arc::new(memory.clone()) as _)).await?;
    let disk = Arc::new(Disk::default());
    common::converts(async || Ok(Arc::new(JournalStore::open(disk.clone()).await?) as _)).await?;
    let folder = tempfile::tempdir()?;
    let file = folder.path().join("store.sqlite");
    common::converts(async || Ok(Arc::new(SqliteStore::open(&file).await?) as _)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_shows_one_state_while_somebody_writes() -> Result<()> {
    common::one_state(Arc::new(MemoryStore::default())).await?;
    common::one_state(Arc::new(
        JournalStore::open(Arc::new(Disk::default())).await?,
    ))
    .await?;
    let folder = tempfile::tempdir()?;
    let store = SqliteStore::open(folder.path().join("store.sqlite")).await?;
    common::one_state(Arc::new(store)).await
}
