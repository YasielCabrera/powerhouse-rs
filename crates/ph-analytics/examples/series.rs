//! JSONL adapter for the independent TypeScript analytics comparison. Each
//! line has the calls of the package adapter, and GraphQL queries over the
//! rows that these calls stored. Its answer has one result for each query.
use anyhow::Result;
use ph_analytics::Analytics;
use ph_api::{ApiBuilder, Host, Identity, Request};
use ph_sdk::Reactor;
use serde::Deserialize;
use serde_json::{Value, json};
use std::io::{self, BufRead};

#[derive(Deserialize)]
struct Case {
    calls: Vec<(String, Value)>,
    queries: Vec<Query>,
}
#[derive(Deserialize)]
struct Query {
    query: String,
    #[serde(default)]
    variables: Value,
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    for line in io::stdin().lock().lines() {
        let case: Case = serde_json::from_str(&line?)?;
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let analytics = Analytics::new(reactor.clone());
        for (method, input) in case.calls {
            analytics.local_call(&method, input, true).await?;
        }
        let api = ApiBuilder::new(Host::open(reactor))
            .graph(analytics)?
            .build()?;
        let mut answers = vec![];
        for Query { query, variables } in case.queries {
            let variables = serde_json::from_value(variables)?;
            let request = Request::new(query).variables(variables);
            let answer = api.execute("", Identity::default(), request).await?;
            answers.push(match answer.errors.first() {
                Some(error) => json!({"error": error.message}),
                None => answer.data.into_json()?["analytics"].take(),
            });
        }
        println!("{}", json!(answers));
    }
    Ok(())
}
