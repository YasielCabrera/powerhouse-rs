//! Used by interop/model-schema.mjs. Exercise the same dynamic schema build
//! and introspection path used by live calls, including the aggregate graph.
use anyhow::{Result, ensure};
use ph_api::{ApiBuilder, Host, ModelGraph, Subgraph, shared_types};
use serde_json::{Map, json};
use std::io::Read;
#[tokio::main]
async fn main() -> Result<()> {
    let mut query = String::new();
    std::io::stdin().read_to_string(&mut query)?;
    let mut models = ph_examples::registry()?;
    ph_system_models::register(&mut models)?;
    models.register_all(ph_sprint_example::board::models()?)?;
    models.register(ph_examples::intake()?)?;
    let mut builder = ApiBuilder::new(Host::open(ph_reactor::Reactor::memory(models.clone())?));
    let mut result = Map::new();
    let mut compared = ph_model::Registry::new();
    let none = shared_types(&compared)?;
    for id in [
        ph_examples::SPRINT,
        "lab/board",
        ph_examples::INTAKE,
        ph_system_models::DRIVE,
        ph_system_models::GROUP,
    ] {
        let model = models.latest(id).expect("example installed");
        compared.register(model.clone())?;
        let graph = ModelGraph::new(model)?;
        result.insert(
            id.into(),
            json!({"route":graph.name(),"specification":model.api_specification()}),
        );
        builder = builder.graph(graph)?;
    }
    let api = builder.build()?;
    for info in result.values_mut() {
        let route = info["route"].as_str().unwrap();
        let source = api.source(route)?;
        let response = api
            .execute(route, Default::default(), query.clone())
            .await?;
        ensure!(response.errors.is_empty(), "{:?}", response.errors);
        info["source"] = json!(source);
        info["service"] = response.data.into_json()?;
    }
    let shared = json!({"none":none,"models":shared_types(&compared)?});
    println!("{}", json!({"models":result,"shared":shared}));
    Ok(())
}
