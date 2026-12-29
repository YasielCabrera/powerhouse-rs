//! A long query lets other requests run in between.
use crate::common;
use anyhow::{Result, ensure};
use ph_api::{
    Api, ApiBuilder, FieldRequest, Host, Identity, Request, RequestContext, Subgraph, Value,
    async_trait, json,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

const ROWS: usize = 40_000;
struct Table;
#[async_trait]
impl Subgraph for Table {
    fn name(&self) -> &str {
        "table"
    }
    fn sdl(&self) -> &str {
        "type Row{id:Int!} type Query{rows:[Row!]! file:String! after:Int!}"
    }
    async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<Value> {
        Ok(match field.field.as_str() {
            "rows" => (0..ROWS).map(|id| json!({ "id": id })).collect(),
            "file" => json!("x".repeat(3_000_000)),
            "after" => json!(1),
            _ => field.parent[&field.field].clone(),
        })
    }
}
/// How often another task runs during a query, while the clock stands still.
async fn turns(api: &Api, query: &str) -> Result<usize> {
    let turns = Arc::new(AtomicUsize::new(0));
    let count = turns.clone();
    // `yield_now` goes on after the runtime looked at its sockets and timers.
    // New requests also wait for that.
    let other = tokio::spawn(async move {
        loop {
            count.fetch_add(1, SeqCst);
            tokio::task::yield_now().await;
        }
    });
    let started = tokio::time::Instant::now();
    let answer = api.execute("table", Identity::default(), Request::new(query));
    let answer = answer.await?;
    ensure!(answer.errors.is_empty(), "{:?}", answer.errors);
    // The clock really stood still.
    assert!(started.elapsed().is_zero());
    other.abort();
    Ok(turns.load(SeqCst))
}

/// In a Worker, only the amount of work can tell that a query runs long.
#[tokio::test(start_paused = true)]
async fn a_stopped_clock_does_not_stop_the_others() -> Result<()> {
    let host = Host::open(common::memory(ph_examples::registry()?)?);
    let api = ApiBuilder::new(host).graph(Table)?.build()?;
    // The first request would also wait for its schema.
    api.schema("table")?;
    let short = turns(&api, "{after}").await?;
    let long = turns(&api, "{rows{id}}").await?;
    ensure!(
        long >= short + 4,
        "{long} turns for {ROWS} rows, {short} for one field"
    );
    let large = turns(&api, "{a:file b:file c:file d:file after}").await?;
    ensure!(
        large >= short + 2,
        "{large} turns for four large values, {short} for one field"
    );
    Ok(())
}
