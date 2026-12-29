//! A host counts what it answers, and one with little memory counts it together.
use crate::common;
use anyhow::{Context, Result};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
    response::Response,
};
use futures::StreamExt;
use ph_api::{
    ApiBuilder, Bodies, Events, FieldRequest, Host, Large, RequestContext, Room, StoredBody,
    Subgraph, async_trait, router,
};
use ph_sdk::{Action, Client};
use serde_json::{Value, json};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use tower::ServiceExt;

/// Each answer has a text of 3 MiB. It counts the texts that are written.
#[derive(Default)]
struct Texts(Arc<AtomicUsize>);
const SIZE: usize = 3 << 20;
#[async_trait]
impl Subgraph for Texts {
    fn name(&self) -> &str {
        "texts"
    }
    fn sdl(&self) -> &str {
        "type Text { id: String! text: String! next: Text slow: Text }
         type Query { text: Text! many: [Text!]! lists: Many! }
         enum Mark { LONG }
         type Many { numbers: [Int!]! marks: [Mark!]! }
         type Text_Mutations { write(text: String): Text! }
         type Mutation { write: Text! Text: Text_Mutations! }
         type Subscription { texts: Text! }"
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        field == "slow" || parent == "Text_Mutations"
    }
    async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<Value> {
        if field.field == "slow" {
            // All rows wait at the same time.
            tokio::task::yield_now().await;
            return Ok(json!({"id": "3"}));
        }
        if field.field == "lists" {
            return Ok(json!({"numbers": vec![1; 50_000], "marks": vec!["LONG"; 50_000]}));
        }
        if field.field == "Text" {
            return Ok(json!({}));
        }
        if field.field == "write" {
            self.0.fetch_add(1, SeqCst);
        }
        if field.field == "many" {
            return Ok(json!(vec![
                json!({"id": "1", "text": "", "next": {"id": "2"}});
                1_000
            ]));
        }
        Ok(json!({"id": "1", "text": "x".repeat(SIZE)}))
    }
    async fn subscribe(&self, _: RequestContext, _: FieldRequest) -> Result<Events> {
        let text = || Ok(json!({"id": "1", "text": "x".repeat(SIZE)}));
        let events = futures::stream::iter(0..9).map(move |_| text());
        Ok(Box::pin(events.chain(futures::stream::pending())))
    }
}
struct NoBodies;
impl Bodies for NoBodies {
    fn open(&self) -> Result<Box<dyn StoredBody>> {
        anyhow::bail!("nothing here is so large")
    }
}
fn open(small: bool) -> Result<Router> {
    with(small, Texts::default())
}
fn with(small: bool, texts: Texts) -> Result<Router> {
    let mut host = Host::open(common::memory(ph_examples::registry()?)?);
    let room = Room::default();
    if small {
        let mut large = Large::new(Arc::new(NoBodies));
        large.room = room.clone();
        host.large = Some(large);
    }
    let router = router(ApiBuilder::new(host).graph(texts)?.build()?);
    if !small {
        return Ok(router);
    }
    Ok(
        router.layer(axum::middleware::from_fn(move |request, next| {
            let room = room.clone();
            async move { room.answer(request, next).await }
        })),
    )
}
async fn ask(router: &Router, path: &str, query: String) -> Result<Response> {
    let request = Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "text/event-stream, application/json")
        .body(Body::from(json!({ "query": query }).to_string()))?;
    Ok(router.clone().oneshot(request).await?)
}
async fn body(answer: Response) -> Result<Value> {
    let body = to_bytes(answer.into_body(), usize::MAX).await?;
    Ok(serde_json::from_slice(&body)?)
}
fn aliases(kind: &str, field: &str, count: usize) -> String {
    let all: Vec<_> = (0..count).map(|n| format!("a{n}: {field}")).collect();
    format!("{kind} {{ {} }}", all.join(" "))
}
fn code(answer: &Value) -> &Value {
    &answer["errors"][0]["extensions"]["code"]
}

#[tokio::test]
async fn an_answer_can_have_only_so_much() -> Result<()> {
    let small = open(true)?;
    let query = |count| aliases("query", "text { text }", count);
    let answer = body(ask(&small, "/graphql", query(4)).await?).await?;
    assert_eq!(answer["errors"], Value::Null);
    assert_eq!(
        answer["data"]["a3"]["text"].as_str().map(str::len),
        Some(SIZE)
    );

    let answer = ask(&small, "/graphql", query(8)).await?;
    assert!(!answer.headers().contains_key(header::RETRY_AFTER));
    let answer = body(answer).await?;
    assert_eq!(code(&answer), "ANSWER_TOO_LARGE");
    let message = answer["errors"][0]["message"].as_str().context("text")?;
    assert!(
        message.contains(&ph_api::MOST_ANSWER.to_string()),
        "{message}"
    );

    // On a host with much memory, what the resolvers return has more room.
    let answer = body(ask(&open(false)?, "/graphql", query(8)).await?).await?;
    assert_eq!(answer["errors"], Value::Null);
    // But not its copies.
    let copies = aliases("{ text", "text", 9) + " }";
    let answer = body(ask(&open(false)?, "/graphql", copies).await?).await?;
    assert_eq!(code(&answer), "ANSWER_TOO_LARGE");
    Ok(())
}

/// A change is not left out because of the answer to it or to another one.
#[tokio::test]
async fn a_change_always_runs() -> Result<()> {
    for small in [true, false] {
        let texts = Texts::default();
        let done = texts.0.clone();
        let router = with(small, texts)?;
        let copies = aliases("first: write", "text", 9);
        let query = format!("mutation {{ {copies} second: write {{ id }} }}");
        let answer = body(ask(&router, "/graphql", query).await?).await?;
        assert_eq!(code(&answer), "ANSWER_TOO_LARGE");
        assert_eq!(done.load(SeqCst), 2);

        // A model has its changes below the root.
        let copies = aliases("first: write", "text", 9);
        let query = format!("mutation {{ Text {{ {copies} second: write {{ id }} }} }}");
        let answer = body(ask(&router, "/graphql", query).await?).await?;
        assert_eq!(code(&answer), "ANSWER_TOO_LARGE");
        assert_eq!(done.load(SeqCst), 4);
    }
    // The text of a change does not count for its answer.
    let text = "x".repeat(ph_api::MOST_ANSWER + 1);
    let query = format!(r#"mutation {{ Text {{ write(text: "{text}") {{ id }} }} }}"#);
    let answer = body(ask(&open(false)?, "/graphql", query).await?).await?;
    assert_eq!(answer["data"]["Text"]["write"]["id"], "1", "{answer:.300}");
    Ok(())
}

/// The items of a list need memory too, also if they have almost no text.
#[tokio::test]
async fn an_answer_counts_the_items_of_its_lists() -> Result<()> {
    for router in [open(true)?, open(false)?] {
        for field in ["numbers", "marks"] {
            let ask_for = |count| {
                let query = aliases("{ lists", field, count) + " }";
                ask(&router, "/graphql", query)
            };
            let answer = body(ask_for(1).await?).await?;
            assert_eq!(answer["errors"], Value::Null, "{field}");
            let answer = body(ask_for(40).await?).await?;
            assert_eq!(code(&answer), "ANSWER_TOO_LARGE", "{field}");
        }
    }
    Ok(())
}

/// Each row holds all of its fields while one of them waits.
#[tokio::test]
async fn a_field_counts_each_time_that_it_runs() -> Result<()> {
    let rows = |more: String| format!("many {{ slow {{ id }} {more} }}");
    let read = async |router: &Router, path: &str, query: String| -> Result<String> {
        let answer = ask(router, path, query).await?;
        let answer = to_bytes(answer.into_body(), usize::MAX).await?;
        Ok(String::from_utf8_lossy(&answer).into_owned())
    };
    for router in [open(true)?, open(false)?] {
        for path in ["", "/texts", "/stream", "/texts/stream"] {
            let path = format!("/graphql{path}");
            let query = format!("{{ {} }}", rows("id ".repeat(400)));
            let answer = read(&router, &path, query).await?;
            assert!(answer.contains("ANSWER_TOO_LARGE"), "{path} {answer:.300}");
            // The parser gives both lists the same position.
            let many = rows("id ".repeat(400)).replacen("many", "\ra: many", 1);
            let query = format!("{{ {many} \rb: many {{ id }} }}");
            let answer = read(&router, &path, query).await?;
            assert!(answer.contains("ANSWER_TOO_LARGE"), "{path} {answer:.300}");
            let query = format!("{{ {} }}", rows("id text".into()));
            let answer = read(&router, &path, query).await?;
            assert!(!answer.contains("errors"), "{path} {answer:.300}");
        }
        // The same for one event.
        let query = aliases("subscription { texts", "text", 9) + " }";
        let answer = read(&router, "/graphql/stream", query).await?;
        assert!(answer.contains("ANSWER_TOO_LARGE"), "{answer:.300}");
    }
    Ok(())
}

#[tokio::test]
async fn a_change_whose_answer_has_no_place_says_that_it_can_be_done() -> Result<()> {
    let small = open(true)?;
    let write = |field, count| aliases("mutation", field, count);
    let answer = ask(&small, "/graphql", write("write { text }", 8)).await?;
    // Nobody may just send it again.
    assert!(!answer.headers().contains_key(header::RETRY_AFTER));
    let answer = body(answer).await?;
    assert_eq!(code(&answer), "ANSWER_TOO_LARGE");
    let message = answer["errors"][0]["message"].as_str().context("text")?;
    assert!(message.contains("can be done already"), "{message}");
    // Only what the client asked for counts.
    let answer = body(ask(&small, "/graphql", write("write { id }", 8)).await?).await?;
    assert_eq!(answer["errors"], Value::Null);
    Ok(())
}

#[tokio::test]
async fn an_answer_keeps_its_place_until_the_client_has_it() -> Result<()> {
    let small = open(true)?;
    let ask_for = |count| ask(&small, "/graphql", aliases("query", "text { text }", count));
    let mut waiting = vec![];
    let mut busy = None;
    // At the end there is not even room for one text.
    for count in [4, 1] {
        busy = loop {
            let answer = ask_for(count).await?;
            match answer.status() {
                StatusCode::OK => waiting.push(answer),
                _ => break Some(answer),
            }
            assert!(waiting.len() < 20, "nothing counts");
        };
    }
    let busy = busy.context("an answer")?;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(busy.headers().contains_key(header::RETRY_AFTER));
    assert_eq!(code(&body(busy).await?), "SERVER_BUSY");
    let id = || ask(&small, "/graphql", "{ __typename }".into());
    assert_eq!(id().await?.status(), StatusCode::OK);

    // A subscription that misses an event ends, so that its client begins again.
    let events = "subscription { texts { text } }".to_owned();
    let events = ask(&small, "/graphql/stream", events).await?;
    let events = to_bytes(events.into_body(), usize::MAX);
    let events = tokio::time::timeout(Duration::from_secs(20), events).await??;
    let events = String::from_utf8(events.to_vec())?;
    assert!(events.contains("SERVER_BUSY"));
    assert!(events.trim_end().ends_with("event: complete"));

    drop(waiting);
    assert_eq!(ask_for(4).await?.status(), StatusCode::OK);
    Ok(())
}

/// Each event has the whole room, because the client has the one before it.
#[tokio::test]
async fn a_subscription_can_have_more_than_one_answer() -> Result<()> {
    let small = open(true)?;
    let events = "subscription { texts { text } }".to_owned();
    let events = ask(&small, "/graphql/stream", events).await?;
    let mut events = events.into_body().into_data_stream();
    let mut size = 0;
    while size < 9 * SIZE {
        let part = events.next().await.context("the stream ended")??;
        assert!(!String::from_utf8_lossy(&part).contains("ANSWER_TOO_LARGE"));
        size += part.len();
    }
    Ok(())
}

/// A page of large documents ends early, and its cursor leads to the rest.
#[tokio::test]
async fn related_documents_come_in_short_pages() -> Result<()> {
    let config = ph_reactor::Config {
        page_weight: Some(20_000),
        ..common::config()
    };
    let builder = common::builder(ph_examples::registry()?).config(config);
    let client = Client::new(builder.build()?);
    let drive = client.create_named(ph_examples::DRIVE, "Hub").await?.key();
    let hub = client.drive(&drive);
    let mut all = vec![];
    for n in 0..9 {
        let name = format!("Sprint {n}");
        let sprint = hub.create(ph_examples::SPRINT, &name, None).await?.key();
        let goal = Action::new("SET_GOAL", json!({ "goal": "g".repeat(9_000) }));
        client.apply(&sprint, goal).await?;
        all.push(json!(sprint.document_id));
    }
    let router = router(ApiBuilder::new(Host::open(client.reactor().clone())).build()?);
    let (mut found, mut pages, mut cursor) = (vec![], 0, String::new());
    loop {
        let query = format!(
            r#"{{ found: documentOutgoingRelationships(sourceIdOrSlug: "{}",
                relationshipType: "drive/child", paging: {{ limit: 100 {cursor} }}
            ) {{ cursor hasNextPage items {{ id }} }} }}"#,
            drive.document_id
        );
        let answer = body(ask(&router, "/graphql", query).await?).await?;
        let page = &answer["data"]["found"];
        let items = page["items"]
            .as_array()
            .with_context(|| answer.to_string())?;
        assert!((1..=2).contains(&items.len()), "{page}");
        found.extend(items.iter().map(|item| item["id"].clone()));
        pages += 1;
        if page["hasNextPage"] != true {
            break;
        }
        cursor = format!("cursor: {}", page["cursor"]);
    }
    assert!(pages >= 5);
    let sorted = |mut ids: Vec<Value>| {
        ids.sort_by_key(Value::to_string);
        ids
    };
    assert_eq!(sorted(found), sorted(all));
    Ok(())
}

/// Many small fields, long names and the types of the schema count too.
#[tokio::test]
async fn an_answer_counts_all_that_it_has() -> Result<()> {
    let small = open(true)?;
    let types = aliases("__schema { types", "name", 10_000);
    let fields = aliases("many", "id", 1_000);
    let names = format!("many {{ {}: id }}", "n".repeat(50_000));
    for (query, expected) in [
        (types + " }", "ANSWER_TOO_LARGE"),
        (fields, "ANSWER_TOO_LARGE"),
        (names, "ANSWER_TOO_LARGE"),
        (
            "__schema { types { name fields { name } } } many { id }".into(),
            "",
        ),
    ] {
        let answer = ask(&small, "/graphql", format!("{{ {query} }}")).await?;
        let answer = body(answer).await?;
        let found = code(&answer).as_str().unwrap_or_default();
        assert_eq!(
            found,
            expected,
            "{} {query:.60} {answer:.300}",
            answer.to_string().len()
        );
    }
    // Thousands of fields have no place, but not each of them has an error.
    let next = aliases("many", "next { id }", 100);
    let answer = body(ask(&small, "/graphql", format!("{{ {next} }}")).await?).await?;
    assert_eq!(code(&answer), "ANSWER_TOO_LARGE");
    let errors = answer["errors"].as_array().context("errors")?;
    assert!((2..=100).contains(&errors.len()), "{}", errors.len());
    Ok(())
}
