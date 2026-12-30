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
    ApiBuilder, Bodies, Events, FieldRequest, Host, Large, Limits, Peer, Refusal, RequestContext,
    Room, StoredBody, Subgraph, async_trait, router,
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
use tokio::{sync::Notify, task::yield_now};
use tower::ServiceExt;

/// Each answer has a text of 3 MiB. It counts the texts that are written.
#[derive(Default)]
struct Texts(Arc<AtomicUsize>, Arc<Rows>);
/// The rows of `many` that wait. A query pauses after a few milliseconds, so on
/// a slow computer the first rows could be done before the last ones begin. The
/// room can refuse some of them, so nobody knows how many come.
#[derive(Default)]
struct Rows {
    waiting: AtomicUsize,
    all: Notify,
}
impl Rows {
    /// Wait until no other row comes. Only the first one looks for them.
    async fn meet(&self) {
        let all = self.all.notified();
        if self.waiting.fetch_add(1, SeqCst) > 0 {
            return all.await;
        }
        let _first = First(self);
        let (mut known, mut turns) = (0, 0);
        while turns < 100 {
            yield_now().await;
            let waiting = self.waiting.load(SeqCst);
            turns = if waiting == known { turns + 1 } else { 0 };
            known = waiting;
        }
    }
}
/// The other rows go on when the first one ends, also with its request.
struct First<'a>(&'a Rows);
impl Drop for First<'_> {
    fn drop(&mut self) {
        self.0.waiting.store(0, SeqCst);
        self.0.all.notify_waiters();
    }
}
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
         type Text_Mutations { write(text: String): Text! large: Text! }
         type Mutation { write: Text! maybe: Text busy: Text! Text: Text_Mutations! }
         type Subscription { texts: Text! }"
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        field == "slow" || parent == "Text_Mutations"
    }
    async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<Value> {
        if field.field == "slow" {
            self.1.meet().await;
            return Ok(json!({"id": "3"}));
        }
        if field.field == "lists" {
            return Ok(json!({"numbers": vec![1; 50_000], "marks": vec!["LONG"; 50_000]}));
        }
        if field.field == "Text" {
            return Ok(json!({}));
        }
        if field.field == "busy" {
            return Err(Refusal::returned("Not now".into(), "SERVER_BUSY", None).into());
        }
        if ["write", "maybe"].contains(&&*field.field) {
            self.0.fetch_add(1, SeqCst);
        }
        if field.field == "many" {
            return Ok(json!(vec![
                json!({"id": "1", "text": "", "next": {"id": "2"}});
                1_000
            ]));
        }
        let size = if field.field == "large" {
            2 * SIZE
        } else {
            SIZE
        };
        Ok(json!({"id": "1", "text": "x".repeat(size)}))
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

/// A change that failed stops those after it, also if its error has the code of
/// an answer without a place.
#[tokio::test]
async fn a_change_does_not_run_after_a_failed_one() -> Result<()> {
    let texts = Texts::default();
    let done = texts.0.clone();
    let query = "mutation { first: busy { id } second: write { id } }".into();
    let answer = body(ask(&with(false, texts)?, "/graphql", query).await?).await?;
    assert_eq!(code(&answer), "SERVER_BUSY");
    assert_eq!(done.load(SeqCst), 0);
    Ok(())
}

/// What one change is not told says nothing about the next one.
#[tokio::test]
async fn each_change_has_its_own_answer() -> Result<()> {
    for small in [true, false] {
        let router = open(small)?;
        let copies = aliases("first: maybe", "text", 9);
        let query = format!("mutation {{ {copies} second: maybe {{ id }} }}");
        let answer = body(ask(&router, "/graphql", query).await?).await?;
        assert_eq!(code(&answer), "ANSWER_TOO_LARGE");
        assert_eq!(answer["data"]["first"], Value::Null);
        assert_eq!(answer["data"]["second"]["id"], "1", "{answer:.300}");
        // The same without the part that is too large.
        for query in ["maybe { id }", "Text { write { id } }"] {
            let write = aliases("mutation", query, 8);
            let answer = body(ask(&router, "/graphql", write).await?).await?;
            assert_eq!(answer["errors"], Value::Null, "{query}");
        }
    }
    Ok(())
}

/// Only what the client asked for needs a place, also if the result of the
/// change has none.
#[tokio::test]
async fn a_change_below_the_root_counts_as_one_at_the_root() -> Result<()> {
    let copies = aliases("Text", "write { text }", 5);
    let query = format!("mutation {{ {copies} last: Text {{ large {{ id }} }} }}");
    let answer = body(ask(&open(true)?, "/graphql", query).await?).await?;
    let last = &answer["data"]["last"]["large"]["id"];
    assert_eq!(last, "1", "{}", answer["errors"]);
    Ok(())
}

/// Without the ID, a client would not find the document.
#[tokio::test]
async fn an_answer_without_a_place_names_the_new_document() -> Result<()> {
    let host = Host::open(common::memory(ph_examples::registry()?)?);
    let router = router(ApiBuilder::new(host).build()?);
    // Each name needs memory again in each copy.
    let name = "n".repeat(2_000);
    let names: String = (0..16).map(|n| format!("{name}{n}:id ")).collect();
    let mut query = format!("fragment a0 on PHDocument{{{names}}}");
    for n in 1..=10 {
        let below = n - 1;
        query += &format!("fragment a{n} on PHDocument{{...a{below} ...a{below}}}");
    }
    let kind = ph_examples::SPRINT;
    query += &format!(r#"mutation{{createEmptyDocument(documentType:"{kind}"){{...a10}}}}"#);
    let answer = ask(&router, "/graphql", query).await?;
    assert_eq!(answer.status(), StatusCode::OK);
    let answer = body(answer).await?;
    assert_eq!(code(&answer), "ANSWER_TOO_LARGE", "{answer:.300}");
    let error = &answer["errors"][0];
    let id = error["extensions"]["documentIds"][0].as_str();
    let id = id.with_context(|| format!("{error}"))?;
    assert!(error["message"].as_str().context("text")?.contains(id));
    let query = format!(r#"{{document(idOrSlug:"{id}"){{document{{id}}}}}}"#);
    let found = body(ask(&router, "/graphql", query).await?).await?;
    assert_eq!(found["data"]["document"]["document"]["id"], id);
    Ok(())
}

/// The same texts, for code outside of this program. It gets the whole object
/// of a field.
struct Outside(Texts, bool);
#[async_trait]
impl Subgraph for Outside {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn sdl(&self) -> &str {
        self.0.sdl()
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        self.0.custom_field(parent, field)
    }
    fn needs_info(&self) -> bool {
        self.1
    }
    async fn resolve(&self, ctx: &RequestContext, field: FieldRequest) -> Result<Value> {
        match &*field.field {
            "many" => Ok(json!(vec![json!({"text": "x".repeat(SIZE)}); 2])),
            _ => self.0.resolve(ctx, field).await,
        }
    }
}

/// The answers of all callers have one room, and each caller has half of it.
#[tokio::test]
async fn all_answers_together_can_have_only_so_much() -> Result<()> {
    let texts = Texts::default();
    let done = texts.0.clone();
    let with = |outside: bool, texts| -> Result<Router> {
        let mut host = Host::open(common::memory(ph_examples::registry()?)?);
        host.limits = Arc::new(Limits {
            max_parsed_bytes: Some(12 << 20),
            ..Default::default()
        });
        let graph = Outside(texts, outside);
        Ok(router(ApiBuilder::new(host).graph(graph)?.build()?))
    };
    let from = async |router: &Router, caller: u8, query: String| -> Result<Response> {
        let request = Request::post("/graphql")
            .header(header::CONTENT_TYPE, "application/json")
            .extension(Peer([127, 0, 0, caller].into()))
            .body(Body::from(json!({ "query": query }).to_string()))?;
        Ok(router.clone().oneshot(request).await?)
    };
    let read = || aliases("query", "text { text }", 2);
    let router = with(false, texts)?;
    let mut waiting = vec![];
    // Each text has 6 MiB, and 4 of them are free. It needs 3 more for a while.
    for caller in 1..=4 {
        let answer = from(&router, caller, read()).await?;
        assert_eq!(answer.status(), StatusCode::OK, "{caller}");
        waiting.push(answer);
        if caller == 1 {
            let busy = from(&router, 1, read()).await?;
            assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert!(busy.headers().contains_key(header::RETRY_AFTER));
            assert_eq!(code(&body(busy).await?), "SERVER_BUSY");
        }
    }
    let busy = from(&router, 5, read()).await?;
    assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
    // A small one always has a place, and a change always runs.
    let small = from(&router, 5, "{ text { id } }".into()).await?;
    assert_eq!(small.status(), StatusCode::OK);
    let write = aliases("mutation", "write { text }", 3);
    let answer = from(&router, 5, write).await?;
    assert_eq!(answer.status(), StatusCode::OK);
    assert_eq!(code(&body(answer).await?), "ANSWER_TOO_LARGE");
    assert_eq!(done.load(SeqCst), 3);
    drop(waiting);
    assert_eq!(from(&router, 5, read()).await?.status(), StatusCode::OK);

    // Code outside of this program gets a copy of the object, and all rows wait
    // at the same time.
    let rows = "{ many { slow { id } } }";
    for (outside, status) in [
        (false, StatusCode::OK),
        (true, StatusCode::SERVICE_UNAVAILABLE),
    ] {
        let router = with(outside, Texts::default())?;
        let _waiting = from(&router, 1, read()).await?;
        let answer = from(&router, 1, rows.into()).await?;
        assert_eq!(answer.status(), status, "{outside}");
    }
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
