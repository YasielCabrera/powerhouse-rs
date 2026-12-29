//! What one request leaves for the others: time, and connections to the store.
use crate::common;
use anyhow::{Context, Result, ensure};
use axum::http;
use ph_api::{
    Api, ApiBuilder, FieldRequest, Host, Identity, Request, RequestContext, Subgraph, Value,
    async_trait, json,
};
use ph_store::Share;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering::SeqCst},
};
use tower::ServiceExt;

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

/// It notes for whom each field reads the store.
#[derive(Clone, Default)]
struct Shares(Arc<Mutex<Vec<Share>>>);
#[async_trait]
impl Subgraph for Shares {
    fn name(&self) -> &str {
        "shares"
    }
    fn sdl(&self) -> &str {
        "type Query { find: Int } type Mutation { change: Int }"
    }
    async fn resolve(&self, _: &RequestContext, _: FieldRequest) -> Result<Value> {
        self.0.lock().unwrap().push(Share::now());
        Ok(json!(1))
    }
}

/// The store keeps some connections for edits, so it must know what is one.
#[tokio::test]
async fn only_a_mutation_reads_the_store_as_an_edit() -> Result<()> {
    let shares = Shares::default();
    let host = Host::open(common::memory(ph_examples::registry()?)?);
    let api = ApiBuilder::new(host).graph(shares.clone())?.build()?;
    let router = ph_api::router(api);
    let both = "query A { find } mutation B { change }";
    for (body, edit) in [
        (json!({"query": "{ find }"}), false),
        (json!({"query": "mutation { change }"}), true),
        (json!({"query": both, "operationName": "A"}), false),
        (json!({"query": both, "operationName": "B"}), true),
        (json!({"query": "query { find } # mutation"}), false),
    ] {
        let request = http::Request::post("/graphql/shares")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(body.to_string()))?;
        let answer = router.clone().oneshot(request).await?;
        assert_eq!(answer.status(), 200, "{body}");
        let share = shares.0.lock().unwrap().pop();
        let share = share.context("no field ran")?;
        assert_eq!(share.is_before_reads(), edit, "{body}");
        // It has a name, so the requests of this caller count together.
        assert!(![Share::default(), Share::needed()].contains(&share));
    }
    Ok(())
}
