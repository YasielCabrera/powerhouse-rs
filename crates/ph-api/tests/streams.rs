use crate::common;
use anyhow::{Context, Result, ensure};
use futures::StreamExt;
use ph_api::{
    Api, ApiBuilder, Events, FieldRequest, Host, Identity, Request, RequestContext, Subgraph,
    Value, async_trait, json,
    sdk::{Action, Client},
};
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

struct Feed(&'static str, i32);
#[async_trait]
impl Subgraph for Feed {
    fn name(&self) -> &str {
        self.0
    }
    fn sdl(&self) -> &str {
        match self.0 {
            "red" => "type Query{redTotal:Int!} type Subscription{redFeed:Int!}",
            "blue" => "type Query{blueTotal:Int!} type Subscription{blueFeed:Int!}",
            _ => "type Query{redTotal:Int!}",
        }
    }
    async fn resolve(&self, _: &RequestContext, _: FieldRequest) -> Result<Value> {
        Ok(json!(self.1))
    }
    async fn subscribe(&self, _: RequestContext, _: FieldRequest) -> Result<Events> {
        Ok(Box::pin(
            futures::stream::iter([Ok(json!(self.1))]).chain(futures::stream::pending()),
        ))
    }
}
fn open() -> Result<Api> {
    ApiBuilder::new(Host::open(common::memory(ph_examples::registry()?)?))
        .graph(Feed("red", 1))?
        .graph(Feed("blue", 2))?
        .build()
}
async fn feed(url: &str, name: &str, n: u8) -> Result<reqwest::Response> {
    let mut response = reqwest::Client::new()
        .post(url)
        .header("accept", "text/event-stream")
        .json(&json!({"query":format!("subscription{{{name}Feed}}")}))
        .send()
        .await?
        .error_for_status()?;
    let data = timeout(Duration::from_secs(2), async {
        let mut bytes = vec![];
        while let Some(chunk) = response.chunk().await? {
            bytes.extend_from_slice(&chunk);
            if bytes.windows(11).any(|v| v == b"event: next") {
                break;
            }
        }
        Ok::<_, anyhow::Error>(String::from_utf8(bytes)?)
    })
    .await??;
    ensure!(data.contains(&format!("\"{name}Feed\":{n}")), "{data}");
    Ok(response)
}
async fn completes(response: reqwest::Response) -> Result<()> {
    let rest = timeout(Duration::from_secs(2), response.text()).await??;
    ensure!(rest.contains("event: complete"), "{rest}");
    Ok(())
}

#[tokio::test]
async fn retired_graph_ends_only_its_own_events_and_shutdown_drains_idle_streams() -> Result<()> {
    let api = open()?;
    assert!(api.replace(Arc::new(Feed("stream", 9))).is_err());
    let server = ph_api::serve(api.clone(), "127.0.0.1:0".parse()?).await?;
    let root = format!("http://{}/graphql", server.address);
    let url = format!("{root}/stream");
    let direct = format!("{root}/red/stream");
    let mut red = feed(&direct, "red", 1).await?;
    let through_gateway = feed(&url, "red", 1).await?;
    let mut blue = feed(&url, "blue", 2).await?;
    assert!(api.replace(Arc::new(Feed("conflict", 42))).is_err());
    assert!(
        timeout(Duration::from_millis(80), red.chunk())
            .await
            .is_err()
    );
    api.replace(Arc::new(Feed("red", 3)))?;
    completes(red).await?;
    completes(through_gateway).await?;
    let latest = feed(&url, "red", 3).await?;
    api.remove("red")?;
    completes(latest).await?;
    assert!(
        timeout(Duration::from_millis(80), blue.chunk())
            .await
            .is_err()
    );
    timeout(Duration::from_secs(3), server.stop()).await??;
    completes(blue).await?;
    Ok(())
}

#[tokio::test]
async fn a_subscription_that_falls_behind_ends_with_a_code() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let client = Client::new(reactor.clone());
    let key = client.create_named("lab/sprint", "Plan").await?.key();
    let edit = async || {
        let edit = Action::new("SET_GOAL", json!({"goal":"Ship"}));
        client.apply(&key, edit).await
    };
    let api = Api::new(Host::open(reactor))?;
    let request = Request::new("subscription{documentChanges{type}}")
        .data(api.host.request(Identity::default()));
    let mut events = api.schema("r")?.execute_stream(request);
    // The subscription starts when something reads it.
    let first = loop {
        tokio::select! {
            event = events.next() => break event.context("the subscription ended")?,
            _ = tokio::time::sleep(Duration::from_millis(10)) => edit().await?,
        };
    };
    ensure!(first.errors.is_empty(), "{:?}", first.errors);
    // More events than the Reactor keeps for a subscriber.
    for _ in 0..1100 {
        edit().await?;
    }
    let last = loop {
        let event = events.next().await.context("no error at the end")?;
        if !event.errors.is_empty() {
            break serde_json::to_value(&event.errors[0])?;
        }
    };
    assert_eq!(last["extensions"]["code"], "SUBSCRIPTION_LAGGED", "{last}");
    assert!(events.next().await.is_none());
    Ok(())
}

/// A client takes the end without the event `complete` for a lost connection,
/// and asks again.
#[tokio::test]
async fn a_stream_ends_after_its_time_without_completing() -> Result<()> {
    let mut host = Host::open(common::memory(ph_examples::registry()?)?);
    host.limits = Arc::new(ph_api::Limits {
        connection_seconds: Some(1),
        ..Default::default()
    });
    let api = ApiBuilder::new(host).graph(Feed("red", 1))?.build()?;
    let server = ph_api::serve(api, "127.0.0.1:0".parse()?).await?;
    let url = format!("http://{}/graphql/stream", server.address);
    let red = feed(&url, "red", 1).await?;
    let rest = timeout(Duration::from_secs(20), red.text()).await??;
    ensure!(!rest.contains("complete"), "{rest}");
    server.stop().await
}
