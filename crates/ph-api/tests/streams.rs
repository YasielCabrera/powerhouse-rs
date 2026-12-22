use anyhow::{Result, ensure};
use futures::StreamExt;
use ph_api::{
    Api, ApiBuilder, Events, FieldRequest, Host, RequestContext, Subgraph, Value, async_trait,
    json, sdk::Reactor,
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
    ApiBuilder::new(Host::open(Reactor::memory(ph_examples::registry()?)?))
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
