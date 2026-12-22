//! Disposable loopback Switchboard for the real Connect request-channel tests.
use anyhow::Result;
use ph_api::{ApiBuilder, Host, ModelGraph, json, serve};
use ph_sdk::{Client, Reactor};
use std::io::{BufRead, Write};

#[tokio::main]
async fn main() -> Result<()> {
    let r = Reactor::memory(ph_examples::registry()?)?;
    let c = Client::new(r.clone());
    let drive = c.create_named(ph_examples::DRIVE, "Team").await?;
    let doc = c.create_named(ph_examples::SPRINT, "Demo").await?;
    c.link(&ph_sdk::Relationship::new(
        &drive.key(),
        &doc.header.id,
        "child",
    ))
    .await?;
    c.apply(
        &doc.key(),
        ph_sdk::Action::new("ADD_TASK", json!({"id":"x","title":"From Rust"})),
    )
    .await?;
    let host = Host::open(r.clone());
    let mut builder = ApiBuilder::new(host);
    for m in r.registry().iter() {
        builder = builder.graph(ModelGraph::new(m)?)?;
    }
    let api = builder.build()?;
    let server = serve(api, "127.0.0.1:0".parse()?).await?;
    println!(
        "{}",
        json!({"drive":drive.header.id,"id":doc.header.id,"url":format!("http://{}/graphql/r",server.address)})
    );
    std::io::stdout().flush()?;
    tokio::task::spawn_blocking(|| std::io::stdin().lock().lines().next()).await?;
    server.stop().await
}
