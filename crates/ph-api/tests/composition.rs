//! Packages that define the same type, and packages that do not fit together.
use anyhow::{Context, Result, ensure};
use ph_api::{
    Api, ApiBuilder, FieldRequest, Host, Identity, RequestContext, Subgraph, Value, async_trait,
    json,
};
use ph_reactor::Reactor;
use std::sync::Arc;

/// A subgraph `<name>` of the package `@team/<name>`.
struct Package {
    name: &'static str,
    package: String,
    sdl: String,
}
#[async_trait]
impl Subgraph for Package {
    fn name(&self) -> &str {
        self.name
    }
    fn package(&self) -> Option<&str> {
        Some(&self.package)
    }
    fn sdl(&self) -> &str {
        &self.sdl
    }
    fn shared_types(&self) -> bool {
        true
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        parent == "Money" && matches!(field, "label" | "next")
    }
    /// Each package finds the type of its values in a key of its own.
    fn concrete_type(&self, _: &str, value: &Value) -> Option<String> {
        value[self.name].as_str().map(str::to_owned)
    }
    async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<Value> {
        let parent = &field.parent["amount"];
        Ok(match field.field.as_str() {
            "label" => json!(format!("{} of {}", parent, self.name)),
            "next" => json!({"amount": parent.as_i64().unwrap_or_default() + 1}),
            field if field.ends_with("Any") => {
                json!([{(self.name): "Money", "amount": 1}, {(self.name): "Rate", "percent": 2}])
            }
            _ => json!([{"amount": 1}, {"amount": 5}]),
        })
    }
}
fn package(name: &'static str, sdl: impl Into<String>) -> Package {
    Package {
        name,
        package: format!("@team/{name}"),
        sdl: sdl.into(),
    }
}
/// Serve these packages next to the graphs of the host, and return what the
/// host leaves out.
fn compose(packages: Vec<Package>) -> Result<(Api, Vec<(usize, String)>)> {
    let host = Host::open(Reactor::memory(ph_examples::registry()?)?);
    let packages = packages
        .into_iter()
        .map(|package| Arc::new(package) as Arc<dyn Subgraph>)
        .collect::<Vec<_>>();
    let (api, refused) = ApiBuilder::new(host).build_with(&packages)?;
    let refused = refused.into_iter().map(|(n, e)| (n, format!("{e:#}")));
    Ok((api, refused.collect()))
}
async fn ask(api: &Api, route: &str, query: &str) -> Result<Value> {
    let response = api.execute(route, Identity::default(), query).await?;
    ensure!(response.errors.is_empty(), "{:?}", response.errors);
    Ok(response.data.into_json()?)
}
/// The message of the only refusal, which must be this one.
fn refusal(refused: &[(usize, String)], index: usize, parts: &[&str]) -> Result<()> {
    let [(found, message)] = refused else {
        anyhow::bail!("{refused:?}");
    };
    ensure!(*found == index, "{refused:?}");
    for part in parts {
        ensure!(message.contains(part), "{part}: {message}");
    }
    Ok(())
}

#[tokio::test]
async fn identical_types_load_and_each_package_resolves_its_own_values() -> Result<()> {
    let first = r#"
        "An amount" type Money implements Value { amount: Int!, label(style: Style = LONG): String!, next: Money }
        type Rate implements Value { percent: Int! }
        interface Value { ok: Boolean }
        union Any = Money | Rate
        enum Style { LONG SHORT }
        input Filter { above: Int = 0, style: Style }
        scalar Currency
        type Query { redList(filter: Filter): [Money!]!, redAny: [Any!]! }"#;
    // The same types in another order and with other descriptions.
    let second = r#"
        scalar Currency
        input Filter { style: Style, above: Int = 0 }
        enum Style { SHORT LONG }
        union Any = Rate | Money
        interface Value { ok: Boolean }
        type Rate implements Value { "Of the sum" percent: Int! }
        type Money implements Value { next: Money, label(style: Style = LONG): String!, amount: Int! }
        type Query { blueList(filter: Filter): [Money!]!, blueAny: [Any!]! }"#;
    let add = |sdl: &str| {
        sdl.replace(
            "Rate implements Value {",
            "Rate implements Value { ok: Boolean ",
        )
        .replace(
            "Money implements Value {",
            "Money implements Value { ok: Boolean ",
        )
    };
    let (api, refused) = compose(vec![
        package("red", add(first)),
        package("blue", add(second)),
    ])?;
    ensure!(refused.is_empty(), "{refused:?}");
    for (name, routes) in [("red", ["", "red"]), ("blue", ["", "blue"])] {
        for route in routes {
            let query = format!(
                "{{ list: {name}List {{ amount label next {{ label }} }}
                    any: {name}Any {{ ... on Money {{ label }} ... on Rate {{ percent }} }} }}"
            );
            let label = |amount: i32| format!("{amount} of {name}");
            assert_eq!(
                ask(&api, route, &query).await?,
                json!({
                    "list": [
                        {"amount": 1, "label": label(1), "next": {"label": label(2)}},
                        {"amount": 5, "label": label(5), "next": {"label": label(6)}},
                    ],
                    "any": [{"label": label(1)}, {"percent": 2}],
                }),
                "{route}"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn the_first_of_two_different_definitions_wins() -> Result<()> {
    let sdl = |name: &str, field: &str| {
        format!("type Query {{ {name}: Money }} type Money {{ {field} }}")
    };
    let packages = || {
        [
            package("red", sdl("red", "amount: Int")),
            package("blue", sdl("blue", "amount: String")),
        ]
    };
    let [red, blue] = packages();
    let green = package("green", "type Query { green: Int }");
    let (api, refused) = compose(vec![red, blue, green])?;
    let parts = [
        "subgraph red of @team/red",
        "subgraph blue of @team/blue",
        "different definitions of the GraphQL type Money",
    ];
    refusal(&refused, 1, &parts)?;
    // Nothing of the refused one is left, on no route.
    ensure!(api.schema("blue").is_err() && api.schema("green").is_ok());
    let sdl = api.schema("")?.sdl();
    ensure!(
        sdl.contains("red: Money") && sdl.contains("green: Int"),
        "{sdl}"
    );
    ensure!(
        sdl.contains("amount: Int") && !sdl.contains("blue"),
        "{sdl}"
    );

    let [red, blue] = packages();
    let (api, refused) = compose(vec![blue, red])?;
    refusal(&refused, 1, &parts)?;
    ensure!(api.schema("red").is_err() && api.schema("blue").is_ok());
    Ok(())
}

#[test]
fn a_conflict_names_both_packages() -> Result<()> {
    let red = "type Query { red: Money, both: Int } type Money { amount: Int }";
    for (blue, expected) in [
        (
            "type Query { both: Int }",
            "both define the GraphQL field Query.both",
        ),
        (
            "type Query { blue: Int } enum Money { A }",
            "different definitions of the GraphQL type Money",
        ),
        (
            "type Query { blue: Int } extend type Money { amount: Int }",
            "both define the GraphQL field Money.amount",
        ),
        // The whole type counts, with the extensions of its own package.
        (
            "type Query { blue: Int } type Money { amount: Int } extend type Money { more: Int }",
            "different definitions of the GraphQL type Money",
        ),
        (
            "type Query { blue: Money } type Money { amount(of: Int): Int }",
            "different definitions of the GraphQL type Money",
        ),
    ] {
        let (_, refused) = compose(vec![package("red", red), package("blue", blue)])?;
        let parts = ["red of @team/red", "blue of @team/blue", expected];
        refusal(&refused, 1, &parts).with_context(|| blue.to_owned())?;
    }
    // Problems of one package alone.
    for (sdl, expected) in [
        ("type Query { blue: Missing }", "uses the type Missing"),
        ("type Query { blue: ", "invalid blue schema"),
        (
            "type Query { blue: Bill } type Bill { a: Int } type Bill { a: Int }",
            "defines the GraphQL type Bill twice",
        ),
    ] {
        let (_, refused) = compose(vec![package("red", red), package("blue", sdl)])?;
        refusal(&refused, 1, &[expected])?;
    }
    let taken = Package {
        name: "red",
        ..package("blue", "type Query { blue: Int }")
    };
    let (_, refused) = compose(vec![package("red", red), taken])?;
    refusal(&refused, 1, &["red of @team/blue", "red of @team/red"])?;
    let reserved = package("auth", "type Query { blue: Int }");
    refusal(&compose(vec![reserved])?.1, 0, &["reserved subgraph route"])
}

#[tokio::test]
async fn a_package_extends_a_type_of_a_later_one() -> Result<()> {
    for reverse in [false, true] {
        let mut packages = vec![
            package(
                "blue",
                "type Query { blue: Int } extend type Money { next: Money }",
            ),
            package(
                "red",
                "type Query { red: [Money] } type Money { amount: Int }",
            ),
        ];
        if reverse {
            packages.reverse();
        }
        let (api, refused) = compose(packages)?;
        ensure!(refused.is_empty(), "{refused:?}");
        assert_eq!(
            ask(&api, "", "{ red { amount next { amount } } }").await?["red"][1],
            json!({"amount": 5, "next": {"amount": 6}})
        );
    }
    Ok(())
}
