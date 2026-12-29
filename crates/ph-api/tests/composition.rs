//! Packages that define the same type, and packages that do not fit together.
use crate::{common, watched::Watched};
use anyhow::{Context, Result, ensure};
use ph_api::{
    Api, ApiBuilder, FieldRequest, Host, Identity, RequestContext, Subgraph, Value, async_trait,
    json,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};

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
    let host = Host::open(common::memory(ph_examples::registry()?)?);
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

const MONEY: &str = "type Money { amount: Int! }";
/// The schema of the package `shop`, with this type in the main endpoint.
fn shop(sdl: &str) -> Vec<Arc<dyn Subgraph>> {
    let sdl = format!("{sdl} extend type Query {{ shopMoney: [Money!]! }}");
    vec![Arc::new(package("shop", sdl))]
}
/// Another package, whose definition of `Money` must be the same.
fn bank(sdl: &str) -> Arc<dyn Subgraph> {
    let sdl = format!("{sdl} extend type Query {{ bankMoney: [Money!]! }}");
    Arc::new(package("bank", sdl))
}
/// A start of a server on this store. Returns how many packages it left out.
async fn start(
    reactor: &ph_reactor::Reactor,
    packages: &[Arc<dyn Subgraph>],
) -> Result<(Api, usize)> {
    let host = Host::open(reactor.clone());
    let (api, refused) = ApiBuilder::new(host).build_stored(packages).await?;
    Ok((api, refused.len()))
}
async fn remembered(reactor: &ph_reactor::Reactor) -> Result<Option<Value>> {
    let record = reactor.store().get("runtime.checked", "schemas").await?;
    Ok(record.value)
}

#[tokio::test]
async fn another_version_of_a_package_is_checked_again() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let mut packages = shop(MONEY);
    packages.push(bank(MONEY));
    let (_, refused) = start(&reactor, &packages).await?;
    ensure!(refused == 0, "both packages fit");
    let first = remembered(&reactor).await?;
    ensure!(first.is_some(), "the store has no record of the check");

    // The same start again changes nothing.
    let (api, _) = start(&reactor, &packages).await?;
    ask(&api, "", "{ shopMoney { amount } bankMoney { amount } }").await?;
    ask(&api, "bank", "{ bankMoney { amount } }").await?;
    ensure!(remembered(&reactor).await? == first, "an equal set changed");

    // A new version has a field more in the type that both define.
    let other = "type Money { amount: Int! currency: String }";
    packages[1] = bank(other);
    let (api, refused) = start(&reactor, &packages).await?;
    ensure!(refused == 1, "the packages do not fit together any more");
    ask(&api, "", "{ shopMoney { amount } }").await?;
    ensure!(
        remembered(&reactor).await? == first,
        "a set that does not fit is no good news for the next start"
    );

    // The other package follows. Everybody gets the text of the new version.
    packages = shop(other);
    packages.push(bank(other));
    let (api, refused) = start(&reactor, &packages).await?;
    ensure!(refused == 0, "both new versions fit");
    ask(&api, "", "{ shopMoney { amount currency } }").await?;
    ensure!(api.source("bank")?.contains("currency"), "an old text");
    ensure!(remembered(&reactor).await? != first, "a new set is new");
    Ok(())
}

#[tokio::test]
async fn other_models_or_rules_are_checked_again() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let packages = shop(MONEY);
    start(&reactor, &packages).await?;
    let first = remembered(&reactor).await?;

    let mut registry = ph_model::Registry::new();
    for model in ph_examples::registry()?.iter().skip(1) {
        registry.register(model.clone())?;
    }
    let fewer = common::memory(registry)?;
    start(&fewer, &packages).await?;
    ensure!(remembered(&fewer).await? != first, "the models count");

    // Another program wrote this record for a set that does not fit.
    let mut both = packages.clone();
    both.push(bank("type Money { amount: String }"));
    let (_, refused) = start(&reactor, &both).await?;
    ensure!(refused == 1, "a record of another set was used");
    Ok(())
}

#[tokio::test]
async fn a_schema_is_built_at_its_first_request() -> Result<()> {
    /// Counts the reads of its schema.
    struct Counted(Package, Arc<AtomicUsize>);
    #[async_trait]
    impl Subgraph for Counted {
        fn name(&self) -> &str {
            self.0.name()
        }
        fn sdl(&self) -> &str {
            self.1.fetch_add(1, SeqCst);
            self.0.sdl()
        }
        async fn resolve(&self, ctx: &RequestContext, field: FieldRequest) -> Result<Value> {
            self.0.resolve(ctx, field).await
        }
    }
    let reactor = common::memory(ph_examples::registry()?)?;
    let reads = Arc::new(AtomicUsize::new(0));
    let sdl = format!("{MONEY} type Query {{ shopMoney: [Money!]! }}");
    let graph = Counted(package("shop", sdl), reads.clone());
    let packages: Vec<Arc<dyn Subgraph>> = vec![Arc::new(graph)];
    let count = || reads.swap(0, SeqCst);

    start(&reactor, &packages).await?;
    ensure!(count() == 3, "the digest, its own route and the main one");
    let (api, _) = start(&reactor, &packages).await?;
    ensure!(count() == 1, "the second start only needs the digest");
    ask(&api, "system", "{ __typename }").await?;
    ensure!(count() == 0, "another route does not need it");
    for _ in 0..2 {
        ask(&api, "shop", "{ shopMoney { amount } }").await?;
    }
    ensure!(count() == 1, "its route is built once");

    // A change of the packages checks both routes again, and keeps the one that
    // clients use.
    api.replace(Arc::new(package("bank", "type Query { bankName: String }")))?;
    ensure!(count() > 0, "the check reads it");
    ask(&api, "shop", "{ shopMoney { amount } }").await?;
    ensure!(count() == 0, "the next request finds its schema");
    ask(&api, "", "{ __typename }").await?;
    ensure!(count() == 1, "nobody used the main route before");
    let unknown = api.execute("nowhere", Identity::default(), "{ a }").await;
    ensure!(unknown.is_err(), "a route that nobody has");
    Ok(())
}

/// This runtime has one thread, which must not wait for the schema.
#[tokio::test]
async fn others_go_on_while_a_schema_is_built() -> Result<()> {
    use std::sync::{Mutex, mpsc};
    /// Each read of its schema waits for the gate, if there is one.
    struct Slow(Package, Mutex<Option<mpsc::Receiver<()>>>, AtomicUsize);
    #[async_trait]
    impl Subgraph for Slow {
        fn name(&self) -> &str {
            self.0.name()
        }
        fn sdl(&self) -> &str {
            self.2.fetch_add(1, SeqCst);
            if let Some(gate) = &*self.1.lock().unwrap() {
                let opened = gate.recv_timeout(std::time::Duration::from_secs(20));
                opened.expect("nobody opened the gate");
            }
            self.0.sdl()
        }
        async fn resolve(&self, ctx: &RequestContext, field: FieldRequest) -> Result<Value> {
            self.0.resolve(ctx, field).await
        }
    }
    let reactor = common::memory(ph_examples::registry()?)?;
    let sdl = format!("{MONEY} type Query {{ shopMoney: [Money!]! }}");
    let slow = Slow(package("shop", sdl), Mutex::default(), AtomicUsize::new(0));
    let slow = Arc::new(slow);
    // The first start checks the schema. The second one leaves it to a request.
    let packages: [Arc<dyn Subgraph>; 1] = [slow.clone()];
    start(&reactor, &packages).await?;
    let (api, _) = start(&reactor, &packages).await?;
    ask(&api, "system", "{ __typename }").await?;

    let (open, gate) = mpsc::channel();
    *slow.1.lock().unwrap() = Some(gate);
    slow.2.store(0, SeqCst);
    let first = ask(&api, "shop", "{ shopMoney { amount } }");
    let second = ask(&api, "shop", "{ shopMoney { amount } }");
    let other = async {
        ask(&api, "r", "{ __typename }").await?;
        open.send(())?;
        Ok(())
    };
    tokio::try_join!(first, second, other)?;
    let reads = slow.2.load(SeqCst);
    ensure!(reads == 1, "one build for both requests, not {reads}");
    Ok(())
}

#[tokio::test]
async fn a_damaged_record_of_the_check_does_not_stop_a_start() -> Result<()> {
    let store = Watched::new(Arc::new(ph_store::MemoryStore::default()));
    let reactor = ph_reactor::Reactor::builder(ph_examples::registry()?);
    let reactor = reactor.store(store.clone()).build()?;
    let packages = shop(MONEY);
    start(&reactor, &packages).await?;
    let first = remembered(&reactor).await?;
    store.damage("runtime.checked", "schemas");
    let (api, _) = start(&reactor, &packages).await?;
    ask(&api, "", "{ shopMoney { amount } }").await?;
    ensure!(remembered(&reactor).await? == first, "it is written again");
    Ok(())
}
