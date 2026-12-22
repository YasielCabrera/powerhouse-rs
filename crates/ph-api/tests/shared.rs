//! The types that a package schema can name without a definition.
use anyhow::Result;
use ph_api::{
    Api, ApiBuilder, FieldRequest, Host, Identity, ModelGraph, RequestContext, Subgraph, Value,
    async_trait, json, shared_types,
};
use ph_reactor::Reactor;

struct Package {
    name: &'static str,
    sdl: &'static str,
    fields: &'static [&'static str],
    answer: Value,
}
#[async_trait]
impl Subgraph for Package {
    fn name(&self) -> &str {
        self.name
    }
    fn sdl(&self) -> &str {
        self.sdl
    }
    fn shared_types(&self) -> bool {
        true
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        self.fields.contains(&format!("{parent}.{field}").as_str())
    }
    async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<Value> {
        Ok(if field.parent_type == "Query" {
            self.answer.clone()
        } else {
            json!("resolved by the package")
        })
    }
}
fn package(sdl: &'static str) -> Package {
    Package {
        name: "team",
        sdl,
        fields: &[],
        answer: json!({}),
    }
}
fn registry() -> Result<ph_model::Registry> {
    let mut registry = ph_examples::registry()?;
    registry.register_all(ph_sprint_example::board::models()?)?;
    Ok(registry)
}
fn serve(models: bool, packages: impl IntoIterator<Item = Package>) -> Result<Api> {
    let registry = registry()?;
    let host = Host::open(Reactor::memory(registry.clone())?);
    let mut api = ApiBuilder::new(host);
    if models {
        api = api.graph(ModelGraph::new(registry.latest("lab/board").unwrap())?)?;
    }
    for package in packages {
        api = api.graph(package)?;
    }
    api.build()
}
fn refusal(package: Package) -> String {
    serve(true, [package])
        .err()
        .map(|e| format!("{e:#}"))
        .unwrap_or_default()
}
async fn ask(api: &Api, route: &str, query: &str) -> Result<Value> {
    let response = api.execute(route, Identity::default(), query).await?;
    anyhow::ensure!(response.errors.is_empty(), "{:?}", response.errors);
    Ok(response.data.into_json()?)
}

#[tokio::test]
async fn a_package_names_scalars_and_state_types_of_the_models() -> Result<()> {
    const SDL: &str =
        "type Query { board: Board_BoardState, any: IDocument, at: DateTime, extra: JSONObject }
        extend type Board_BoardState { notes: String! }";
    let state = json!({
        "title": "Team", "items": [], "at": "2026-01-02T03:04:05.000Z", "extra": {"a": [1]},
        "history": [{"__typename": "ItemAdded", "item": "task-1"}],
    });
    let query = "{ board { title notes history { __typename ... on Board_ItemAdded { item } } } }";
    // The types come from the model graph, or from the installed models only.
    for models in [true, false] {
        let api = serve(
            models,
            [Package {
                fields: &["Board_BoardState.notes"],
                answer: state.clone(),
                ..package(SDL)
            }],
        )?;
        for route in ["team", ""] {
            let data = ask(&api, route, query).await?;
            assert_eq!(
                data["board"],
                json!({"title": "Team", "notes": "resolved by the package",
                    "history": [{"__typename": "Board_ItemAdded", "item": "task-1"}]}),
                "{route} {models}"
            );
        }
        // The published schema of the package is complete.
        let source = api.source("team")?;
        for name in ["scalar DateTime", "union Board_", "type GqlDocument"] {
            assert!(source.contains(name), "{name}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_interface_value_can_be_each_installed_document() -> Result<()> {
    let api = serve(
        false,
        [Package {
            answer: json!({"__typename": "Sprint", "name": "Goal", "state": {"goal": "Ship"}}),
            ..package("type Query { any: IDocument }")
        }],
    )?;
    let query = "{ any { __typename name ... on Sprint { state { goal } } } }";
    for route in ["team", ""] {
        assert_eq!(
            ask(&api, route, query).await?["any"],
            json!({"__typename": "Sprint", "name": "Goal", "state": {"goal": "Ship"}})
        );
    }
    Ok(())
}

#[tokio::test]
async fn only_the_named_types_are_added() -> Result<()> {
    let names = "{ __schema { types { name } } }";
    let without = ask(&serve(true, [])?, "", names).await?;
    let plain = serve(true, [package("type Query { ready: Boolean }")])?;
    let count = |v: &Value| v["__schema"]["types"].as_array().map(Vec::len);
    assert_eq!(count(&without), count(&ask(&plain, "", names).await?));
    assert_eq!(
        plain.source("team")?.trim(),
        "type Query { ready: Boolean }"
    );
    let dated = serve(true, [package("type Query { at: DateTime }")])?;
    let source = dated.source("team")?;
    assert!(source.contains("scalar DateTime") && !source.contains("JSONObject"));
    Ok(())
}

#[test]
fn a_schema_that_cannot_work_is_refused_by_name() -> Result<()> {
    let unknown = refusal(package("type Query { item: Missing_State }"));
    assert!(
        unknown.contains("subgraph team uses the type Missing_State"),
        "{unknown}"
    );
    // A package cannot replace a type that all packages share.
    for sdl in [
        "type Query { a: Signer } type Signer { name: String }",
        "type Query { a: Int } enum Board_BoardState { A }",
    ] {
        let reserved = refusal(package(sdl));
        assert!(
            reserved.contains("reserved by the document-model schema"),
            "{reserved}"
        );
    }
    let resolver = refusal(Package {
        fields: &["Board_BoardState.title"],
        ..package("type Query { board: Board_BoardState }")
    });
    assert!(
        resolver.contains("has a resolver for Board_BoardState.title"),
        "{resolver}"
    );
    // As in TypeScript, a package may repeat a scalar.
    serve(
        true,
        [package("scalar DateTime type Query { at: DateTime }")],
    )?;
    // Two packages can name the same types.
    let second = Package {
        name: "other",
        ..package("type Query { other: Board_BoardState }")
    };
    serve(
        true,
        [second, package("type Query { board: Board_BoardState }")],
    )?;
    Ok(())
}

#[test]
fn a_schema_change_keeps_the_packages_valid() -> Result<()> {
    let api = serve(false, [package("type Query { board: Board_BoardState }")])?;
    let error = api
        .stage_with_models(&[], vec![], &ph_examples::registry()?)
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(
        error.contains("subgraph team uses the type Board_BoardState"),
        "{error}"
    );
    assert!(api.source("team")?.contains("type Board_BoardState"));
    api.stage_with_models(&["team".into()], vec![], &ph_examples::registry()?)?;
    Ok(())
}

#[test]
fn the_catalog_has_the_types_of_each_installed_model() -> Result<()> {
    let sdl = shared_types(&registry()?)?;
    for name in [
        "scalar DateTime",
        "interface IDocument",
        "type Sprint ",
        "type Board_BoardState ",
    ] {
        assert!(sdl.contains(name), "{name}");
    }
    Ok(())
}
