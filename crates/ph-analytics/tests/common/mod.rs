//! What every store must do with the rows of a source.
use anyhow::{Result, ensure};
use ph_analytics::{
    Analytics, Calendar, Filter, Function, Granularity, Parameters, Period, Selection, Series,
    query,
};
use ph_sdk::Reactor;
use ph_store::{Commit, Store};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};

pub fn analytics(store: Arc<dyn Store>) -> Result<Analytics> {
    let reactor = Reactor::builder(ph_examples::registry()?);
    Ok(Analytics::new(reactor.store(store).build()?))
}
/// A point of a source, at an hour after the start of 2024.
pub fn point(source: &str, hour: usize, value: f64) -> Series {
    let start = ph_analytics::parse("2024-01-01").unwrap() + chrono::Duration::hours(hour as i64);
    let start = start.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let team = ["dev/web", "dev/mobile", "ops"][hour % 3];
    Series::single(source, start, "Budget", value).dimension("team", team)
}
pub fn filter(start: Option<&str>, end: Option<&str>, granularity: Granularity) -> Filter {
    Filter {
        start: start.map(Into::into),
        end: end.map(Into::into),
        granularity,
        metrics: vec!["Budget".into()],
        dimensions: vec![Selection::new("team", "*", 1)],
        ..Default::default()
    }
}
fn rounded(mut periods: Vec<Period>) -> Vec<Period> {
    for row in periods.iter_mut().flat_map(|p| &mut p.rows) {
        row.value = (row.value * 1e9).round() / 1e9;
        row.sum = (row.sum * 1e9).round() / 1e9;
    }
    periods
}
/// The store answers like the engine over all rows at once.
pub async fn same_answers(analytics: &Analytics, rows: &[Series]) -> Result<()> {
    use Granularity::*;
    // A label belongs to the path, and the last one counts.
    let mut labels = std::collections::BTreeMap::new();
    let mut rows = rows.to_vec();
    for row in &mut rows {
        row.metric = ph_sdk::model::pascal_case(&row.metric);
    }
    for value in rows.iter().flat_map(|row| row.dimensions.values()) {
        if !value.label.is_empty() {
            labels.insert(value.path.clone(), value.clone());
        }
    }
    for value in rows.iter_mut().flat_map(|row| row.dimensions.values_mut()) {
        if let Some(label) = labels.get(&value.path) {
            value.clone_from(label);
        }
    }
    for (start, end, granularity) in [
        (None, None, Monthly),
        (None, Some("2024-03-01"), Total),
        (Some("2024-01-01"), Some("2024-02-01"), Weekly),
        (Some("2024-02-10T07:30:00Z"), Some("2024-02-11"), Hourly),
        (
            Some("2024-02-10T07:30:00Z"),
            Some("2024-02-10T09:00:00Z"),
            Total,
        ),
        (Some("2024-02-20"), None, Daily),
        (Some("2025-06-01"), Some("2025-06-02"), Daily),
        (Some("2024-03-01"), Some("2024-02-01"), Daily),
    ] {
        let filter = filter(start, end, granularity);
        let expected = query(&rows, &filter, Calendar::Powerhouse)?;
        let actual = analytics.local_series(&filter).await?;
        assert_eq!(rounded(actual), rounded(expected), "{filter:?}");
    }
    Ok(())
}

fn sample() -> Vec<Series> {
    let mut rows = Vec::new();
    for hour in 0..2500 {
        rows.push(point("plan/large", hour, (hour % 7) as f64 + 0.1));
    }
    for n in 0..40 {
        // Several equal rows, which all count.
        rows.push(point("plan/other", n / 4 * 100, 2.));
    }
    rows.push(Series {
        end: Some("2024-02-25".into()),
        function: Function::DssVest,
        params: Some(Parameters {
            cliff: Some("2024-01-20".into()),
        }),
        ..point("plan/vest", 30, 90.)
    });
    rows.push(Series {
        end: Some("2024-08-01".into()),
        ..point("plan/vest", 40, 5.)
    });
    // An earlier version kept the name that the package wrote.
    rows.push(Series {
        metric: "budget".into(),
        ..point("plan/other", 60, 3.)
    });
    let mut label = point("odd\0\u{1}/source", 5, 1.).dimension("path", "x/".repeat(900));
    label.dimensions.get_mut("team").unwrap().label = "Operations".into();
    rows.push(label);
    rows
}
/// Write a store as the versions did that kept a source in one value.
async fn earlier(store: &dyn Store, rows: &[Series]) -> Result<()> {
    let mut sources = std::collections::BTreeMap::<_, Vec<_>>::new();
    for row in rows {
        sources.entry(&row.source).or_default().push(row);
    }
    let mut commit = Commit::default();
    for (source, rows) in sources {
        let key = hex::encode(Sha256::digest(source.as_bytes()));
        commit.put("analytics.sources", key, json!(rows));
    }
    commit.put("analytics.snapshot", "sources", json!(true));
    store.commit(commit).await?;
    Ok(())
}
#[path = "../../../ph-store/tests/common/watched.rs"]
pub mod watched;
use watched::Watched;

/// The first use converts the values of an earlier version. It stops after
/// each commit once, as in a crash, and `open` starts the next process.
pub async fn converts(open: impl AsyncFn() -> Result<Arc<dyn Store>>) -> Result<()> {
    let rows = sample();
    earlier(open().await?.as_ref(), &rows).await?;
    let total = filter(None, None, Granularity::Total);
    let mut stops = 0;
    loop {
        let store = Watched::new(open().await?);
        store.commits.store(1, SeqCst);
        // It never answers with a part of the rows.
        match analytics(store.clone())?.local_series(&total).await {
            Ok(_) => break,
            Err(error) => ensure!(format!("{error:#}").contains("stopped"), "{error:#}"),
        }
        stops += 1;
        ensure!(stops < 20, "the conversion starts again after each stop");
    }
    ensure!(stops >= 6, "one commit had too many rows: {stops}");
    let store = open().await?;
    assert!(
        store
            .scan("analytics.sources", "", None, 9)
            .await?
            .is_empty()
    );
    assert!(
        store
            .scan("analytics.converted", "", None, 9)
            .await?
            .is_empty()
    );
    let analytics = analytics(store)?;
    same_answers(&analytics, &rows).await?;
    assert_eq!(analytics.clear_source("plan/large").await?, 2500);
    assert_eq!(analytics.clear_source("plan/other").await?, 41);
    assert_eq!(analytics.clear_source("plan/vest").await?, 2);
    assert_eq!(analytics.clear_source("odd\0\u{1}/source").await?, 1);
    assert!(analytics.local_series(&total).await?.is_empty());
    Ok(())
}

/// Each commit adds an amount in one place and removes it in another one, so
/// every single state has the sum zero.
pub async fn one_state(store: Arc<dyn Store>) -> Result<()> {
    let writer = analytics(store.clone())?;
    let reader = analytics(store)?;
    let count = filter(Some("2024-02-01"), Some("2024-06-01"), Granularity::Total);
    let move_one = async |n: usize| {
        let (early, late) = (3 * n % 600, 1500 + 3 * n % 600);
        let rows = [
            point("a", early, 1. + n as f64),
            point("b", late, -1. - n as f64),
        ];
        writer.add_series_values(&rows).await
    };
    move_one(0).await?;
    let done = AtomicBool::new(false);
    let writes = AtomicUsize::new(0);
    let write = async {
        while !done.load(SeqCst) {
            move_one(writes.load(SeqCst) + 1).await?;
            writes.fetch_add(1, SeqCst);
        }
        Ok(())
    };
    let read = async {
        let result = async {
            let started = std::time::Instant::now();
            let mut reads = 0;
            // With one connection, a commit waits for a query at each of its steps.
            while reads < 30 || writes.load(SeqCst) < 4 {
                reads += 1;
                ensure!(
                    started.elapsed().as_secs() < 120,
                    "nobody wrote during the queries"
                );
                let periods = reader.local_series(&count).await?;
                assert_eq!(periods[0].rows[0].sum, 0.);
                tokio::task::yield_now().await;
            }
            anyhow::Ok(())
        };
        let result = result.await;
        done.store(true, SeqCst);
        result
    };
    tokio::try_join!(write, read)?;
    Ok(())
}
