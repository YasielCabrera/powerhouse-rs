//! What the resolvers of a package get, and what they may return.
use crate::outage::{Fate, Outage};
use crate::support::{Place, on_each_host, root};
use anyhow::{Context, Result, ensure};
use async_graphql::Variables;
use futures::StreamExt;
use ph_api::{Api, ApiBuilder, Host, Identity, Request, RequestContext};
use ph_extensions::*;
use ph_sdk::{DocumentKey, Reactor};
use std::sync::Arc;

on_each_host! {
    a_nested_mutation_field_can_write_and_a_query_cannot,
    an_error_of_the_code_names_the_write_that_the_store_took,
    a_failed_call_names_what_an_earlier_call_wrote,
    a_failed_call_names_the_write_of_an_error_that_the_code_caught,
    the_fields_of_one_operation_share_their_context,
    a_result_can_have_promises_methods_and_iterables,
    each_answer_of_a_method_has_its_own_arguments,
    a_failed_value_or_call_does_not_end_the_process,
    many_failed_operations_do_not_make_the_next_request_too_large,
    a_type_resolver_names_the_type_of_a_value,
    the_info_tells_about_the_operation_and_the_field,
    enums_and_scalars_have_the_values_of_the_package,
    a_call_without_await_does_not_lose_the_result,
    an_event_with_an_empty_field_is_null,
}

struct Fixture {
    api: Api,
    graph: NodeGraph,
    store: Arc<Outage>,
}
impl Fixture {
    async fn open(place: Place, file: &str, export: &str) -> Result<Self> {
        Self::with_limit(place, file, export, 16 << 20).await
    }
    async fn with_limit(place: Place, file: &str, export: &str, limit: usize) -> Result<Self> {
        let path = format!("./crates/ph-extensions/tests/fixtures/{file}.ts");
        let entry = place.entry(&path, export, "subgraph", json!({}))?;
        let options = NodeOptions {
            project_root: root(),
            output: ph_extensions::Output::Print,
            max_frame_bytes: limit,
            ..Default::default()
        };
        let graph = NodeGraph::open(entry, options).await?;
        let store = Outage::new();
        let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
        let host = Host::open(reactor.build()?);
        let api = ApiBuilder::new(host).graph(graph.clone())?.build()?;
        Ok(Self { api, graph, store })
    }
    async fn answer(&self, query: &str) -> Result<(Value, Vec<String>)> {
        let answer = self.api.execute("", Identity::default(), query).await?;
        let errors = answer.errors.iter().map(|error| {
            let code = error.extensions.as_ref().and_then(|e| e.get("code"));
            format!("{} {}", json!(code), error.message)
        });
        let errors = errors.collect();
        Ok((answer.data.into_json()?, errors))
    }
    async fn data(&self, query: &str) -> Result<Value> {
        let (data, errors) = self.answer(query).await?;
        ensure!(errors.is_empty(), "{query}: {data} {errors:?}");
        Ok(data)
    }
    async fn error(&self, query: &str) -> Result<String> {
        let (data, mut errors) = self.answer(query).await?;
        ensure!(errors.len() == 1, "{query}: {data} {errors:?}");
        Ok(errors.remove(0))
    }
    fn context(&self) -> RequestContext {
        self.api.host.request(Identity::default())
    }
    async fn events(&self, query: &str) -> Result<Vec<Value>> {
        let request = Request::new(query).data(self.context());
        let events = self.api.schema("")?.execute_stream(request);
        let events: Vec<_> = events.collect().await;
        let events = events.into_iter().map(|event| {
            ensure!(event.errors.is_empty(), "{:?}", event.errors);
            Ok(event.data.into_json()?)
        });
        events.collect()
    }
}

async fn a_nested_mutation_field_can_write_and_a_query_cannot(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    let nested = r#"mutation { notes { operation create(name: "One")
        again { operation create(name: "Two") } } }"#;
    let notes = fixture.data(nested).await?["notes"].take();
    assert_eq!(notes["operation"], "mutation");
    assert_eq!(notes["again"]["operation"], "mutation");
    ensure!(notes["create"].is_string() && notes["again"]["create"].is_string());
    let written = json!({"names":["One","Two"]});
    assert_eq!(fixture.data("{ names }").await?, written);
    let query = r#"{ notes { operation create(name: "Three") } }"#;
    let refused = fixture.error(query).await?;
    assert_eq!(refused, "\"FORBIDDEN\" write client requires a mutation");
    assert_eq!(fixture.data("{ names }").await?, written);
    let query = "{ notes { operation } spread }";
    let expected = json!({"notes":{"operation":"query"},"spread":["read"]});
    assert_eq!(fixture.data(query).await?, expected);
    fixture.graph.close().await
}

/// The code of the package does not catch the error of its client.
async fn an_error_of_the_code_names_the_write_that_the_store_took(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    let query = r#"mutation { notes { create(name: "One") } }"#;
    fixture.store.judge("CREATE_DOCUMENT", Fate::Last);
    let answer = fixture.api.execute("", Identity::default(), query).await?;
    fixture.store.heal();
    let error = answer.errors.first().context("a write without a store")?;
    let error = serde_json::to_value(error)?;
    let extensions = &error["extensions"];
    assert_eq!(extensions["code"], "WRITE_UNCONFIRMED", "{error}");
    let job = extensions["jobId"].as_str().context("no job")?;
    fixture.api.host.reactor.handle(job).await?;
    fixture.graph.close().await
}

/// All calls of a resolver belong to one request of the client: a second write
/// that the store refuses, and a read.
async fn a_failed_call_names_what_an_earlier_call_wrote(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    for (fate, strict) in [(Fate::Refused, true), (Fate::Last, false)] {
        let query = format!(r#"mutation {{ notes {{ replace(name: "One", strict: {strict}) }} }}"#);
        fixture.store.judge("SET_GOAL", fate);
        let answer = fixture.api.execute("", Identity::default(), query.as_str());
        let answer = answer.await?;
        fixture.store.heal();
        let error = answer.errors.first().context("a call without a store")?;
        let error = serde_json::to_value(error)?;
        let extensions = &error["extensions"];
        assert_eq!(extensions["code"], "WRITE_UNCONFIRMED", "{error}");
        let ids = extensions["documentIds"].as_array();
        let [id] = &ids.context("no document")?[..] else {
            anyhow::bail!("{error}")
        };
        let id = id.as_str().context("no ID")?;
        fixture.context().require(&DocumentKey::main(id)).await?;
        // The store took only one of the two other writes.
        assert_eq!(extensions["jobId"].is_string(), !strict, "{error}");
    }
    fixture.graph.close().await
}

/// The store takes a new document, but the call that creates it fails.
async fn a_failed_call_names_the_write_of_an_error_that_the_code_caught(
    place: Place,
) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    let created = r#"mutation { notes { create(name: "Old") } }"#;
    let id = fixture.data(created).await?["notes"]["create"].take();
    let query = format!("mutation {{ notes {{ createAndRead(id: {id}) }} }}");
    fixture.store.judge("CREATE_DOCUMENT", Fate::Last);
    let answer = fixture.api.execute("", Identity::default(), query.as_str());
    let answer = answer.await?;
    fixture.store.heal();
    let error = answer.errors.first().context("a read without a store")?;
    let error = serde_json::to_value(error)?;
    let extensions = &error["extensions"];
    assert_eq!(extensions["code"], "WRITE_UNCONFIRMED", "{error}");
    let job = extensions["jobId"].as_str().context("no job")?;
    fixture.api.host.reactor.handle(job).await?;
    fixture.graph.close().await
}

async fn the_fields_of_one_operation_share_their_context(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    for _ in 0..2 {
        let data = fixture
            .data("{ a: count b: count later { count signal } }")
            .await?;
        let mut seen = [&data["a"], &data["b"], &data["later"]["count"]].map(Value::as_u64);
        seen.sort();
        assert_eq!(seen, [Some(1), Some(2), Some(3)]);
        assert_eq!(data["later"]["signal"], false);
        assert_eq!(data["later"]["count"], 3);
    }
    // All events of a subscription are one operation, as in TypeScript.
    let events = fixture
        .events("subscription { tick { n context } }")
        .await?;
    let expected = [(1, 2), (2, 3)].map(|(n, context)| json!({"tick":{"n":n,"context":context}}));
    assert_eq!(events, expected);
    fixture.graph.close().await
}

async fn a_result_can_have_promises_methods_and_iterables(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    let query = "{
        lazy { promised method short: method(times: 1) three: method(times: 3)
            getter set absent left children { getter children { set } ...Rest } }
        many { left promised }
    }
    fragment Rest on Lazy { promised children { getter } }";
    let expected = json!({
        "lazy": {
            "promised": "kept", "method": "mm", "short": "m", "three": "mmm",
            "getter": "got", "set": [1, 2], "absent": null, "left": "kept",
            "children": [{"getter": "got", "children": [], "promised": "kept"}],
        },
        "many": [{"left": "kept", "promised": "kept"}, {"left": "kept", "promised": "kept"}],
    });
    assert_eq!(fixture.data(query).await?, expected);
    let (data, errors) = fixture.answer("{ failing { promised } count }").await?;
    assert_eq!(data, json!({"failing": null, "count": 1}));
    assert_eq!(errors, ["\"INTERNAL_SERVER_ERROR\" broken"]);
    fixture.graph.close().await
}

async fn each_answer_of_a_method_has_its_own_arguments(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    // Each part of the tree knows its parent, so the whole is no JSON.
    let query = "query ($size: Size!) { tree {
        a: first { name inches(size: SMALL) } b: first { inches(size: $size) }
        ... on Named { name ... on Cat { n: lives } ... on Tree { n: inches(size: LARGE) } }
        ...One ...Two
    } }
    fragment One on Tree { calls children { name } }
    fragment Two on Tree { calls children { calls } }";
    let variables = Variables::from_json(json!({"size": "LARGE"}));
    let request = Request::new(query).variables(variables);
    let answer = fixture.api.execute("", Identity::default(), request);
    let answer = answer.await?;
    ensure!(answer.errors.is_empty(), "{:?}", answer.errors);
    let expected = json!({"tree": {
        "a": {"name": "leaf", "inches": 1}, "b": {"inches": 40},
        "name": "root", "n": 40, "calls": 1, "children": [{"name": "leaf", "calls": 1}],
    }});
    assert_eq!(answer.data.into_json()?, expected);
    fixture.graph.close().await
}

async fn a_failed_value_or_call_does_not_end_the_process(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    assert_eq!(fixture.data("{ calls }").await?, json!({"calls": 1}));
    let broken = fixture.error("{ tree { late broken } }").await?;
    assert_eq!(broken, "\"INTERNAL_SERVER_ERROR\" broken");
    let refused = fixture.data("mutation { refused }").await?;
    assert_eq!(refused, json!({"refused": true}));
    // The rejection of `late` comes after its answer.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    // Another process would count from one again.
    assert_eq!(fixture.data("{ calls }").await?, json!({"calls": 2}));
    fixture.graph.close().await
}

/// A request names the operations that have ended. An error is an answer too, so
/// no later request names them again.
async fn many_failed_operations_do_not_make_the_next_request_too_large(place: Place) -> Result<()> {
    let fixture = Fixture::with_limit(place, "resolvers", "Resolvers", 8 * 1024).await?;
    for _ in 0..2_000 {
        let failed = fixture.error("{ failing { promised } }").await?;
        assert_eq!(failed, "\"INTERNAL_SERVER_ERROR\" broken");
    }
    assert_eq!(fixture.data("{ calls }").await?, json!({"calls": 1}));
    fixture.graph.close().await
}

async fn a_type_resolver_names_the_type_of_a_value(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    let query = r#"{
        pet(name: "Tom") { __typename ... on Cat { lives friend { ... on Dog { name size } } } }
        pets { ... on Named { name } ... on Dog { size(unit: SMALL) } }
        named { __typename name }
    }"#;
    let expected = json!({
        "pet": {"__typename": "Cat", "lives": 9, "friend": {"name": "Rex", "size": "LARGE"}},
        "pets": [{"name": "Tom"}, {"name": "Rex", "size": "SMALL"}],
        "named": [
            {"__typename": "Cat", "name": "Tom"},
            {"__typename": "Dog", "name": "Rex"},
            {"__typename": "Cat", "name": "Kit"},
        ],
    });
    assert_eq!(fixture.data(query).await?, expected);
    let unknown = fixture.error("{ unknown { __typename } }").await?;
    ensure!(unknown.contains("__resolveType of Pet"), "{unknown}");
    fixture.graph.close().await?;

    let classes = Fixture::open(place, "payments", "Payments").await?;
    let card = "... on Card { last4 }";
    let query =
        format!("{{ payment {{ {card} }} payments {{ {card} ... on Transfer {{ reference }} }} }}");
    let expected = json!({
        "payment": {"last4": "4242"},
        "payments": [{"last4": "4242"}, {"reference": "SEPA-1"}],
    });
    assert_eq!(classes.data(&query).await?, expected);
    classes.graph.close().await
}

async fn the_info_tells_about_the_operation_and_the_field(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    let query = r#"query Ask($text: String = "given") { own: info(text: $text) {
        operation path returnType alias argument variables schema } }"#;
    let expected = json!({"own": {
        "operation": "query Ask", "path": ["own"], "returnType": "Info!", "alias": "own",
        "argument": "text=given", "variables": r#"{"text":"given"}"#,
        "schema": "given info.schema is not supported by this host. See the package contract in docs/packages.md",
    }});
    assert_eq!(fixture.data(query).await?, expected);
    fixture.graph.close().await
}

async fn enums_and_scalars_have_the_values_of_the_package(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    let query = r#"{ order(order: {price: "12.5", sizes: [SMALL, LARGE]}) price sizes }"#;
    let expected = json!({
        "order": r#"[1250,[1,{"inches":40}]]"#, "price": "12.50", "sizes": ["SMALL", "LARGE"],
    });
    assert_eq!(fixture.data(query).await?, expected);
    fixture.graph.close().await
}

async fn a_call_without_await_does_not_lose_the_result(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    let write = r#"mutation { forget(name: "Left alone") }"#;
    assert_eq!(fixture.data(write).await?, json!({"forget": true}));
    let written = json!({"names":["Left alone"]});
    assert_eq!(fixture.data("{ names }").await?, written);
    let read = fixture.data("{ unawaited }").await?;
    assert_eq!(read, json!({"unawaited": 1}));
    let after = fixture.data("{ remembered }").await?;
    assert_eq!(after, json!({"remembered": 1}));
    fixture.graph.close().await
}

async fn an_event_with_an_empty_field_is_null(place: Place) -> Result<()> {
    let fixture = Fixture::open(place, "resolvers", "Resolvers").await?;
    let events = fixture.events("subscription { empty }").await?;
    assert_eq!(events, [json!({"empty": null}), json!({"empty": 3})]);
    let plain = fixture.events("subscription { plain { n } }").await?;
    assert_eq!(plain, [json!({"plain": {"n": 7}})]);
    fixture.graph.close().await
}
