//! Loopback test node. All credentials and storage disappear on exit.
use anyhow::Result;
use ph_api::{ApiBuilder, Host, ModelGraph, json, serve_router};
use ph_attachments::{DownloadSigner, Routes, Service};
use ph_examples::files;
use ph_identity::{AppKey, Claims};
use ph_sdk::{Client, Reactor, Registry};
use std::{
    io::{BufRead, Write},
    time::{SystemTime, UNIX_EPOCH},
};
#[tokio::main]
async fn main() -> Result<()> {
    let mut registry = Registry::new();
    registry.register(files::model()?)?;
    let reactor = Reactor::memory(registry)?;
    let doc = Client::new(reactor.clone())
        .create_named(files::ID, "Attachments")
        .await?;
    let host = Host::open(reactor.clone());
    let address = "0x0000000000000000000000000000000000000001";
    let key = AppKey::generate();
    let claims = Claims {
        address: address.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    let token = key.bearer(
        address,
        "eip155",
        1,
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64,
        120,
        None,
    )?;
    let api = ApiBuilder::new(host.clone())
        .graph(ModelGraph::new(
            reactor.registry().latest(files::ID).unwrap(),
        )?)?
        .build()?;
    let config = Routes::new(host, Service::memory(reactor)).signed(
        DownloadSigner::new("example-attachment-key-for-test-only")?,
        None,
    )?;
    let router = ph_api::router(api).merge(ph_attachments::router(config));
    let server = serve_router(
        ph_api::Trust::default().protect(router),
        "127.0.0.1:0".parse()?,
    )
    .await?;
    println!(
        "{}",
        json!({"id":doc.header.id,"url":format!("http://{}",server.address),"token":token.trim_start_matches("Bearer ")})
    );
    std::io::stdout().flush()?;
    tokio::task::spawn_blocking(|| std::io::stdin().lock().lines().next()).await?;
    server.stop().await
}
