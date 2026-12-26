//! Subscriptions that cannot begin again after the host slept.
use anyhow::Result;
use ph_api::{
    ApiBuilder, FieldRequest, Host, Request, RequestContext, Subgraph, Value, async_trait,
    sdk::Reactor,
};

struct Package {
    name: &'static str,
    sdl: String,
    holds: bool,
}
#[async_trait]
impl Subgraph for Package {
    fn name(&self) -> &str {
        self.name
    }
    fn sdl(&self) -> &str {
        &self.sdl
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        parent == "Subscription" && field == self.name
    }
    fn holds_state(&self) -> bool {
        self.holds
    }
    async fn resolve(&self, _: &RequestContext, _: FieldRequest) -> Result<Value> {
        Ok(Value::Null)
    }
}

#[tokio::test]
async fn only_the_subscriptions_of_some_graphs_hold_a_state() -> Result<()> {
    let host = Host::open(Reactor::memory(ph_examples::registry()?)?);
    let graph = |name: &'static str, holds| Package {
        name,
        sdl: format!("type Query {{ {name}Now: Int }} type Subscription {{ {name}: Int }}"),
        holds,
    };
    let api = ApiBuilder::new(host)
        .graph(graph("ticks", true))?
        .graph(graph("free", false))?
        .build()?;
    for (query, holds) in [
        ("subscription { ticks }", true),
        ("subscription { free: ticks }", true),
        ("subscription { ... on Subscription { ticks } }", true),
        (
            "subscription { ...F } fragment F on Subscription { ticks }",
            true,
        ),
        ("subscription { ticks: free }", false),
        ("subscription { documentChanges { type } }", false),
        ("subscription {", false),
    ] {
        assert_eq!(api.holds_state(&mut Request::new(query)), holds, "{query}");
    }
    Ok(())
}
