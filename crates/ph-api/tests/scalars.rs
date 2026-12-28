//! The scalars that packages export, and `JSONObject`. Their values are checked
//! before a resolver runs, as TypeScript does.
use crate::common;
use anyhow::Result;
use async_graphql::Variables;
use ph_api::{
    Api, ApiBuilder, FieldRequest, Host, Identity, Request, RequestContext, Scalars, Subgraph,
    Value, async_trait, json,
};
use std::sync::{Arc, Mutex};

/// The code of a package: its scalar `Code` is a word in capital letters.
struct Codes {
    name: &'static str,
    sdl: &'static str,
    asked: Arc<Mutex<Vec<usize>>>,
}
#[async_trait]
impl Scalars for Codes {
    async fn parse(&self, values: Vec<(String, Value)>) -> Result<Vec<Result<Value, String>>> {
        self.asked.lock().unwrap().push(values.len());
        let parse = |(name, value): (String, Value)| match value.as_str() {
            // An object without the fields that the scalar does not know.
            None if value["from"].is_u64() => Ok(json!({"from": value["from"]})),
            Some(text) if !text.is_empty() => Ok(json!(text.trim().to_uppercase())),
            _ => Err(format!("{name}: no code")),
        };
        Ok(values.into_iter().map(parse).collect())
    }
}
#[async_trait]
impl Subgraph for Codes {
    fn name(&self) -> &str {
        self.name
    }
    fn sdl(&self) -> &str {
        self.sdl
    }
    fn shared_types(&self) -> bool {
        true
    }
    fn scalars(&self) -> Option<&dyn Scalars> {
        Some(self)
    }
    async fn resolve(&self, _: &RequestContext, _: FieldRequest) -> Result<Value> {
        anyhow::bail!("no fields")
    }
}
/// Another package. Its fields answer their arguments.
struct Shop {
    name: &'static str,
    sdl: &'static str,
    own: bool,
    calls: Arc<Mutex<usize>>,
}
#[async_trait]
impl Subgraph for Shop {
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
        self.own && (parent, field) == ("Code", "parseValue")
    }
    async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<Value> {
        *self.calls.lock().unwrap() += 1;
        Ok(json!(field.arguments.to_string()))
    }
}
const CODE: &str = "\"A short name\" scalar Code";
const SHOP: &str = "input Item { code: Code, codes: [Code!], extra: JSONObject, wallet: EthereumAddress }
    type Query { one(code: Code): String, many(items: [Item!], codes: [Code!]): String, free(at: DateTime, extra: JSONObject): String }
    type Mutation { put(code: Code!): String }";

struct Server {
    api: Api,
    asked: Arc<Mutex<Vec<usize>>>,
    calls: Arc<Mutex<usize>>,
}
impl Server {
    fn open(
        shop: &'static str,
        own: bool,
        scalars: &[(&'static str, &'static str)],
    ) -> Result<Self> {
        let (asked, calls) = (Arc::default(), Arc::default());
        let host = Host::open(common::memory(ph_examples::registry()?)?);
        let mut api = ApiBuilder::new(host);
        for (name, sdl) in scalars {
            let asked = Arc::clone(&asked);
            api = api.graph(Codes { name, sdl, asked })?;
        }
        let shop = Shop {
            name: "shop",
            sdl: shop,
            own,
            calls: Arc::clone(&calls),
        };
        let api = api.graph(shop)?.build()?;
        Ok(Self { api, asked, calls })
    }
    async fn ask(&self, route: &str, query: &str, variables: Value) -> Result<Value> {
        let request = Request::new(query).variables(Variables::from_json(variables));
        let answer = self
            .api
            .execute(route, Identity::default(), request)
            .await?;
        Ok(json!(answer))
    }
    /// The arguments that the resolver received.
    async fn given(&self, query: &str, variables: Value) -> Result<Value> {
        let answer = self.ask("", query, variables).await?;
        let text = answer["data"]
            .as_object()
            .and_then(|data| data.values().next());
        let text = text.and_then(Value::as_str);
        Ok(serde_json::from_str(
            text.unwrap_or_else(|| panic!("{answer}")),
        )?)
    }
    /// The text and the code of the only error. No resolver ran.
    async fn refused(&self, query: &str, variables: Value) -> Result<(String, String)> {
        let before = *self.calls.lock().unwrap();
        let mut found = vec![];
        for route in ["shop", ""] {
            let answer = self.ask(route, query, variables.clone()).await?;
            assert_eq!(answer["data"], Value::Null, "{answer}");
            assert_eq!(
                answer["errors"].as_array().map(Vec::len),
                Some(1),
                "{answer}"
            );
            let error = &answer["errors"][0];
            let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
            found.push((text(&error["message"]), text(&error["extensions"]["code"])));
        }
        assert_eq!(*self.calls.lock().unwrap(), before);
        assert_eq!(found[0], found[1]);
        Ok(found.remove(0))
    }
}

#[tokio::test]
async fn a_scalar_of_a_package_checks_the_arguments_of_another_one() -> Result<()> {
    let server = Server::open(SHOP, false, &[("codes of @team/codes", CODE)])?;
    assert!(!server.api.routes().contains(&"codes of @team/codes".into()));
    // The resolvers receive what the scalar returned.
    let given = server.given("{ one(code: \" ab \") }", json!({})).await?;
    assert_eq!(given, json!({"code": "AB"}));
    let query = "query ($c: Code = \"x\", $i: Item!) {
        many(codes: [\"a\", $c], items: [$i, { code: $c, codes: \"b\" }]) }";
    let item = json!({"i": {"codes": ["c", "a"], "code": null}});
    let given = server.given(query, item).await?;
    assert_eq!(
        given,
        json!({"codes": ["A", "X"], "items": [
            {"codes": ["C", "A"], "code": null}, {"code": "X", "codes": ["B"]}]})
    );
    // One question has all values of a request, and each value once.
    assert_eq!(*server.asked.lock().unwrap(), [1, 4]);

    let validation = |text: &str| (text.to_owned(), "GRAPHQL_VALIDATION_FAILED".to_owned());
    let variable = |text: &str| (text.to_owned(), "BAD_USER_INPUT".to_owned());
    for (query, variables, error) in [
        (
            "{ one(code: 5) }",
            json!({}),
            validation("Expected value of type \"Code\", found 5; Code: no code"),
        ),
        (
            "mutation { first: put(code: \"a\") put(code: \"\") }",
            json!({}),
            validation("Expected value of type \"Code!\", found \"\"; Code: no code"),
        ),
        (
            "{ ...F } fragment F on Query { many(items: [{ codes: [\"a\", 1] }]) }",
            json!({}),
            validation("Expected value of type \"Code!\", found 1; Code: no code"),
        ),
        (
            "query ($c: Code) { one(code: $c) }",
            json!({"c": 5}),
            variable("Variable \"$c\" got invalid value 5; Expected type \"Code\". Code: no code"),
        ),
        (
            "query ($i: [Item!]) { many(items: $i) }",
            json!({"i": [{"codes": ["a", ""]}]}),
            variable(
                "Variable \"$i\" got invalid value \"\" at \"i[0].codes[1]\"; Expected type \"Code\". Code: no code",
            ),
        ),
    ] {
        assert_eq!(server.refused(query, variables).await?, error, "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn a_json_object_is_an_object_and_the_other_shared_scalars_are_not_checked() -> Result<()> {
    let server = Server::open(SHOP, false, &[("codes", CODE)])?;
    let free = "{ free(at: \"no date\", extra: { a: [1.5, null] }) }";
    let given = server.given(free, json!({})).await?;
    assert_eq!(given, json!({"at": "no date", "extra": {"a": [1.5, null]}}));
    let given = server
        .given("{ many(items: [{ wallet: 5 }]) }", json!({}))
        .await?;
    assert_eq!(given, json!({"items": [{"wallet": 5}]}));
    let begin = "Expected value of type \"JSONObject\", found";
    let end = "JSONObject cannot represent";
    for (query, variables, text) in [
        (
            "{ free(extra: 5) }",
            json!({}),
            format!("{begin} 5; {end} non-object value: 5"),
        ),
        (
            "{ many(items: [{ extra: [1] }]) }",
            json!({}),
            format!("{begin} [1]; {end} non-object value: [1]"),
        ),
        (
            "{ free(extra: { a: [NO] }) }",
            json!({}),
            format!("{begin} {{a: [NO]}}; {end} value: NO"),
        ),
        (
            "query ($e: JSONObject) { free(extra: $e) }",
            json!({"e": "x"}),
            format!(
                "Variable \"$e\" got invalid value \"x\"; Expected type \"JSONObject\". {end} non-object value: x"
            ),
        ),
        (
            "query ($e: JSONObject) { free(extra: $e) }",
            json!({"e": ["x", null, 1]}),
            format!(
                "Variable \"$e\" got invalid value [\"x\", null, 1]; Expected type \"JSONObject\". {end} non-object value: x,,1"
            ),
        ),
    ] {
        assert_eq!(server.refused(query, variables).await?.0, text);
    }
    assert!(server.asked.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn one_package_decides_about_the_name_of_a_scalar() -> Result<()> {
    let about = "{ __type(name: \"Code\") { kind description } }";
    // The first package has it, and a repeated definition changes nothing.
    let other = ("b", "scalar Code scalar DateTime");
    let shop = "scalar Code type Query { one(code: Code, at: DateTime): String }";
    let server = Server::open(shop, false, &[other, ("a", CODE)])?;
    for route in ["shop", ""] {
        let answer = server.ask(route, about, json!({})).await?;
        let found = json!({"kind": "SCALAR", "description": "A short name"});
        assert_eq!(answer["data"]["__type"], found, "{route}");
    }
    let given = server
        .given("{ one(code: \"a\", at: 5) }", json!({}))
        .await?;
    assert_eq!(given, json!({"code": "A", "at": 5}));

    // A resolver of the package itself replaces the scalar of the other one.
    let server = Server::open(shop, true, &[("a", CODE)])?;
    let given = server.given("{ one(code: 5) }", json!({})).await?;
    assert_eq!(given, json!({"code": 5}));
    assert!(server.asked.lock().unwrap().is_empty());

    // Without the package, nobody knows the scalar.
    let error = Server::open(SHOP, false, &[])
        .err()
        .map(|e| format!("{e:#}"));
    assert!(error.unwrap_or_default().contains("uses the type Code"));
    Ok(())
}

#[tokio::test]
async fn a_schema_extends_its_own_types_of_every_kind() -> Result<()> {
    let sdl = "extend enum Size { LARGE } enum Size { SMALL }
        input Pick { size: Size } extend input Pick { code: String! = \"x\" }
        type Pen { id: ID } type Cup { id: ID, more: Int }
        union Ware = Pen extend union Ware = Cup
        interface Named { id: ID } extend interface Named { more: Int }
        extend type Cup implements Named
        type Query { pick(pick: Pick, size: Size): String, ware: Ware, named: Named }";
    let server = Server::open(sdl, false, &[])?;
    let given = server
        .given("{ pick(size: LARGE, pick: { size: LARGE }) }", json!({}))
        .await?;
    assert_eq!(
        given,
        json!({"size": "LARGE", "pick": {"size": "LARGE", "code": "x"}})
    );
    let about = "{ ware: __type(name: \"Ware\") { possibleTypes { name } } named: __type(name: \"Named\") { fields { name } } }";
    let answer = server.ask("", about, json!({})).await?;
    assert_eq!(
        answer["data"],
        json!({"ware": {"possibleTypes": [{"name": "Pen"}, {"name": "Cup"}]},
            "named": {"fields": [{"name": "id"}, {"name": "more"}]}})
    );
    for (sdl, reason) in [
        (
            "enum Size { SMALL } extend enum Size { SMALL } type Query { size: Size }",
            "an extension of Size repeats its value SMALL",
        ),
        (
            "extend enum PropagationMode { MORE } type Query { size: Int }",
            "subgraph shop extends the enum PropagationMode of another subgraph",
        ),
    ] {
        let error = Server::open(sdl, false, &[])
            .err()
            .map(|e| format!("{e:#}"));
        let error = error.unwrap_or_default();
        assert!(error.contains(reason), "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn no_value_of_a_scalar_reaches_a_resolver_unread() -> Result<()> {
    let server = Server::open(SHOP, false, &[("codes", CODE)])?;
    // The order of the fields has no meaning.
    let read = json!({"code": {"from": 1}});
    let given = server.given("{ one(code: { x: 9, from: 1, a: 2 }) }", json!({}));
    assert_eq!(given.await?, read);
    let query = "query ($c: Code) { one(code: $c) }";
    let given = server.given(query, json!({"c": {"x": 9, "from": 1, "a": 2}}));
    assert_eq!(given.await?, read);

    // One object stands for a list, and the library does not look into it.
    let calls = *server.calls.lock().unwrap();
    for (ty, field, expected) in [
        ("String", "code", "Code"),
        ("Int", "extra", "JSONObject"),
        ("Code", "codes: [$v], code", ""),
    ] {
        let query = format!("query ($v: {ty}) {{ many(items: {{ {field}: $v }}) }}");
        let (text, code) = server.refused(&query, json!({})).await?;
        let expected = match expected {
            "" => "Code!",
            expected => expected,
        };
        let reason = format!(
            "Variable \"$v\" of type \"{ty}\" used in position expecting type \"{expected}\"."
        );
        assert_eq!((text, &*code), (reason, "GRAPHQL_VALIDATION_FAILED"));
    }
    // The text of an operation that does not run has to be valid too.
    let query = "query A { one } query B($c: Code) { one(code: \"\") two: one(code: { a: $c }) }";
    let request = Request::new(query).operation_name("A");
    let answer = server.api.execute("", Identity::default(), request).await?;
    assert_eq!(answer.errors.len(), 1, "{:?}", answer.errors);
    assert_eq!(*server.calls.lock().unwrap(), calls);
    Ok(())
}

#[tokio::test]
async fn the_code_of_a_subgraph_reads_only_its_own_fields() -> Result<()> {
    let calls = Arc::<Mutex<usize>>::default();
    let shop = |name, sdl, own| Shop {
        name,
        sdl,
        own,
        calls: calls.clone(),
    };
    let codes = Codes {
        name: "codes",
        sdl: CODE,
        asked: Arc::default(),
    };
    let host = Host::open(common::memory(ph_examples::registry()?)?);
    // The package of the scalar comes last, and one subgraph does not fit.
    let graphs: Vec<Arc<dyn Subgraph>> = vec![
        Arc::new(shop(
            "a",
            "scalar Code type Query { a(code: Code): String }",
            true,
        )),
        Arc::new(shop("shop", "type Query { b(code: Code): String }", false)),
        Arc::new(shop("c", "type Query { c: Nowhere }", false)),
        Arc::new(codes),
    ];
    let (api, refused) = ApiBuilder::new(host).build_with(&graphs)?;
    assert_eq!(refused.iter().map(|(i, _)| *i).collect::<Vec<_>>(), [2]);
    // The text of a schema has each type once.
    assert_eq!(api.source("a")?.matches("scalar Code").count(), 1);
    let server = Server {
        api,
        asked: Arc::default(),
        calls,
    };
    let both = "query ($c: Code) { a(code: $c) b(code: $c) }";
    let answer = server.ask("", both, json!({"c": "x"})).await?;
    let given = json!({"a": "{\"code\":\"x\"}", "b": "{\"code\":\"X\"}"});
    assert_eq!(answer["data"], given);
    assert_eq!(
        server.given("{ a(code: 5) }", json!({})).await?,
        json!({"code": 5})
    );
    let own = "query ($c: Code) { a(code: $c) }";
    assert_eq!(
        server.given(own, json!({"c": 5})).await?,
        json!({"code": 5})
    );
    let wrong = server.refused("{ b(code: 5) }", json!({})).await?;
    assert!(wrong.0.ends_with("Code: no code"), "{wrong:?}");
    for (query, c) in [("{ a(code: \"x\") b(code: 5) }", "x"), (both, "")] {
        let answer = server.ask("", query, json!({"c": c})).await?;
        let error = answer["errors"][0]["message"].as_str();
        assert!(
            error.is_some_and(|e| e.ends_with("Code: no code")),
            "{answer}"
        );
    }
    Ok(())
}
