use anyhow::{Result, ensure};
use ph_api::{ApiBuilder, Host, Identity, json};
use ph_extensions::{NodeGraph, NodeOptions, PackageEntry};
use ph_sdk::Reactor;
use std::path::Path;

#[tokio::main]
async fn main() -> Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let file = root.join("interop/client-cases.mjs");
    let graph = NodeGraph::open(
        PackageEntry::trusted(
            file.to_str().unwrap(),
            "ClientContract",
            "subgraph",
            json!({}),
        ),
        NodeOptions {
            project_root: root,
            output: ph_extensions::Output::Print,
            ..Default::default()
        },
    )
    .await?;
    let reactor = Reactor::memory(ph_examples::registry()?)?;
    let api = ApiBuilder::new(Host::open(reactor))
        .graph(graph.clone())?
        .build()?;
    let result = api
        .execute("client-contract", Identity::default(), "mutation {observe}")
        .await?;
    graph.close().await?;
    ensure!(result.errors.is_empty(), "{:?}", result.errors);
    println!(
        "{}",
        result.data.into_json()?["observe"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("missing observations"))?
    );
    Ok(())
}
