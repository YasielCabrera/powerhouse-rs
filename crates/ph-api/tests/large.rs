//! A host with little memory reads a large push in pieces. Each answer must
//! be the one of a host that holds the whole body.
use crate::common;
use anyhow::{Context, Result};
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use ph_api::{Api, Bodies, Host, Large, Limits, StoredBody, router};
use ph_sdk::{Action, Client, DocumentKey};
use ph_sync::{Envelope, Role, Row};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::SeqCst},
};
use tower::ServiceExt;

const CHANNEL: &str = "11111111-1111-4111-8111-111111111111";
/// What one operation or a body that is not a push can have.
const USUAL: usize = 64 * 1024;
const PUSH: &str =
    "mutation PushSyncEnvelopes($envelopes: [SyncEnvelopeInput!]!, $peerManifestRevision: String) {
  pushSyncEnvelopes(envelopes: $envelopes, peerManifestRevision: $peerManifestRevision)
}";

#[derive(Default, Clone)]
struct Memory {
    open: Arc<AtomicUsize>,
    opened: Arc<AtomicUsize>,
}
struct Stored(Vec<String>, Arc<AtomicUsize>);
impl Bodies for Memory {
    fn open(&self) -> Result<Box<dyn StoredBody>> {
        self.open.fetch_add(1, SeqCst);
        self.opened.fetch_add(1, SeqCst);
        Ok(Box::new(Stored(vec![], self.open.clone())))
    }
}
impl StoredBody for Stored {
    fn append(&mut self, part: &str) -> Result<()> {
        assert!(!part.is_empty() && part.len() <= 1_000_000);
        self.0.push(part.into());
        Ok(())
    }
    fn read(&self, part: usize) -> Result<String> {
        self.0.get(part).cloned().context("no part")
    }
}
impl Drop for Stored {
    fn drop(&mut self) {
        self.1.fetch_sub(1, SeqCst);
    }
}

struct Server {
    host: Host,
    router: Router,
    stored: Memory,
}
impl Server {
    async fn open(drive: &[Row], small: bool) -> Result<Self> {
        Self::with(drive, small.then_some(USUAL)).await
    }
    /// `usual` is the limit of a body that is not a push, on a small host.
    async fn with(drive: &[Row], usual: Option<usize>) -> Result<Self> {
        let reactor = common::memory(ph_examples::registry()?)?;
        for row in drive {
            reactor.ingest("test", std::slice::from_ref(row)).await?;
        }
        let mut host = Host::open(reactor);
        let stored = Memory::default();
        let mut limits = Limits {
            max_push_operations: 1500,
            ..Limits::default()
        };
        if let Some(usual) = usual {
            limits.max_push_bytes = Some(limits.max_body_bytes);
            limits.max_body_bytes = usual;
            host.large = Some(Large::new(Arc::new(stored.clone())));
            host.sync = host.sync.with_steps();
        }
        host.sync = host.sync.with_max_push(limits.max_push_operations);
        host.limits = Arc::new(limits);
        let router = router(Api::new(host.clone())?);
        let router = match host.large.as_ref().map(|large| large.room.clone()) {
            Some(room) => with_room(router, room),
            None => router,
        };
        let server = Self {
            host,
            router,
            stored,
        };
        let drive = &drive[0].context.document_id;
        let touch = json!({"query": "mutation ($input: TouchChannelInput!) { touchChannel(input: $input) { success } }",
            "variables": {"input": {"id": CHANNEL, "name": "peer", "collectionId": format!("drive.main.{drive}"),
                "filter": {"documentId": [], "scope": [], "branch": "main"}, "sinceTimestampUtcMs": "0"}}});
        let (status, answer) = server.ask(touch.to_string().into_bytes()).await?;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["data"]["touchChannel"]["success"], true, "{answer}");
        Ok(server)
    }
    async fn ask(&self, body: Vec<u8>) -> Result<(StatusCode, Value)> {
        // The blocks of a network end in the middle of characters.
        let blocks: Vec<_> = body
            .chunks(70_001)
            .map(|b| Ok::<_, String>(b.to_vec()))
            .collect();
        let request = Request::post("/graphql/r")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from_stream(futures::stream::iter(blocks)))?;
        let answer = self.router.clone().oneshot(request).await?;
        let status = answer.status();
        let retry = answer.headers().contains_key(header::RETRY_AFTER);
        let body = to_bytes(answer.into_body(), usize::MAX).await?;
        // An error about an envelope tells how many operations it does not
        // show, and a piece has fewer.
        let text = String::from_utf8(body.to_vec())?;
        let parts: Vec<_> = text.split(" more items").collect();
        let parts = parts
            .iter()
            .map(|part| part.trim_end_matches(char::is_numeric));
        let body: Value = serde_json::from_str(&parts.collect::<Vec<_>>().concat())?;
        let busy = body["errors"][0]["extensions"]["code"] == "SERVER_BUSY";
        assert_eq!(retry, busy);
        assert_eq!(self.stored.open.load(SeqCst), 0, "a body stayed");
        Ok((status, body))
    }
    /// The documents and the channel after all work is done.
    async fn result(&self, keys: &[DocumentKey]) -> Result<Value> {
        while self.host.sync.apply_step().await?.is_some() {}
        let mut documents = vec![];
        for key in keys {
            let log = self.host.reactor.view(Default::default());
            let log = log.operations(key, &Default::default()).await;
            let log: Vec<_> = log
                .unwrap_or_default()
                .into_iter()
                .map(|r| r.operation)
                .collect();
            documents.push(json!(log));
        }
        let channel = self.host.sync.load(Role::Serve, CHANNEL).await?;
        Ok(json!([documents, channel.progress, channel.dead_letters]))
    }
}

fn with_room(router: Router, room: ph_api::Room) -> Router {
    router.layer(axum::middleware::from_fn(move |request, next| {
        let room = room.clone();
        async move { room.answer(request, next).await }
    }))
}
async fn log(client: &Client, key: &DocumentKey) -> Result<Vec<Row>> {
    client.read().operations(key, &Default::default()).await
}
/// 600 edits of two documents with 1.4 MB, in envelopes of 1 to 300 rows.
async fn edits() -> Result<(Vec<DocumentKey>, Vec<Envelope>)> {
    let client = Client::new(common::memory(ph_examples::registry()?)?);
    let (mut keys, mut envelopes, mut ordinal) = (vec![], vec![], 0);
    for (name, sizes) in [("One", [1, 300].as_slice()), ("Two", &[3, 47, 250])] {
        let key = client.create_named(ph_examples::SPRINT, name).await?.key();
        for part in 0..3 {
            let text = "ж\"\\ ".repeat(200);
            let goal = |n| Action::new("SET_GOAL", json!({"goal":format!("{text}{part}-{n}")}));
            let handle = client.execute(&key, (0..100).map(goal).collect()).await?;
            handle.written().await?;
        }
        let mut rows = log(&client, &key).await?.into_iter();
        for (part, size) in sizes.iter().enumerate() {
            let mut rows: Vec<_> = rows.by_ref().take(*size).collect();
            for row in &mut rows {
                ordinal += 1;
                row.context.ordinal = ordinal;
            }
            let after = part.checked_sub(1).map(|part| format!("{name}/{part}"));
            let after = after.into_iter().collect();
            envelopes.push(Envelope::operations(
                CHANNEL,
                format!("{name}/{part}"),
                after,
                rows,
            ));
        }
        keys.push(key);
    }
    Ok((keys, envelopes))
}

/// Sends the pushes that a server accepts, or the ones that it refuses.
async fn compare(accepted: bool) -> Result<()> {
    let hub = Client::new(common::memory(ph_examples::registry()?)?);
    let drive = hub.create_named(ph_examples::DRIVE, "Hub").await?;
    let drive = log(&hub, &drive.key()).await?;
    let (keys, envelopes) = edits().await?;
    let valid = json!({"query": PUSH, "variables": {"envelopes": envelopes}});

    let change = |edit: fn(&mut Value)| {
        let mut body = valid.clone();
        edit(&mut body);
        body.to_string().into_bytes()
    };
    let text = valid.to_string();
    let mut cases = vec![
        ("valid", text.clone().into_bytes(), true),
        ("spaces", serde_json::to_vec_pretty(&valid)?, true),
        (
            "variables first",
            format!(
                r#"{{"variables":{},"query":{}}}"#,
                valid["variables"],
                json!(PUSH)
            )
            .into(),
            true,
        ),
        (
            "a revision, an alias and a name",
            change(|body| {
                let query =
                    PUSH.replace(") {\n  push", ") { ok: push") + " query Other { a: __typename }";
                body["query"] = json!(query);
                body["operationName"] = json!("PushSyncEnvelopes");
                body["variables"]["peerManifestRevision"] = json!("r1");
            }),
            true,
        ),
        // The last value of a name counts.
        (
            "names twice",
            text.replace(
                r#""operations":["#,
                r#""operations":[{"a":[1,2]},5],"oper\u0061tions":["#,
            )
            .into(),
            true,
        ),
        (
            "an empty list",
            change(|b| b["variables"]["envelopes"] = json!([])),
            true,
        ),
    ];
    // Texts that no parser takes.
    let middle = text.len() / 2 + text[text.len() / 2..].find(r#"},{"context"#).unwrap_or(0) + 1;
    let insert = |at: usize, what: &str| [&text[..at], what, &text[at..]].concat().into_bytes();
    let end = text.rfind("]}}").context("no end")?;
    for (name, body) in [
        ("cut", text.as_bytes()[..text.len() - 1].to_vec()),
        ("cut in the middle", text.as_bytes()[..middle].to_vec()),
        ("two commas", insert(middle, ",")),
        ("a colon", insert(middle + 1, ":")),
        (
            "a colon at the begin",
            text.replacen(r#""envelopes":["#, r#""envelopes":[:"#, 1)
                .into(),
        ),
        (
            "no comma",
            text.replacen("},{\"context", "} {\"context", 700).into(),
        ),
        ("a comma at the end", insert(end, ",")),
        ("another bracket", [&text[..end], "}}}"].concat().into()),
        ("more after it", insert(text.len(), "x")),
        ("a wrong word", insert(middle + 1, "nul,")),
        ("a zero", insert(middle + 1, "\0")),
        ("no text", {
            let mut bytes = text.clone().into_bytes();
            bytes[text.find('ж').unwrap_or(0)] = 0xFF;
            bytes
        }),
        (
            "too deep",
            insert(
                middle + 1,
                &format!("{}{},", "[".repeat(130), "]".repeat(130)),
            ),
        ),
        ("no query", change(|body| body["query"] = json!(""))),
        (
            "variables twice",
            insert(text.len() - 1, r#","variables":{}"#),
        ),
    ] {
        cases.push((name, body, false));
    }
    // Requests that GraphQL refuses, and pushes that the channel refuses.
    for (name, body) in [
        (
            "a type",
            change(|body| {
                body["variables"]["envelopes"][1]["operations"][200]["operation"]["index"] =
                    json!("5");
            }),
        ),
        (
            "types in many places",
            change(|body| {
                body["variables"]["peerManifestRevision"] = json!(5);
                for envelope in [1, 4] {
                    for row in (0..250).step_by(6) {
                        let row = &mut body["variables"]["envelopes"][envelope]["operations"][row];
                        row["context"]["ordinal"] = json!("x");
                    }
                }
            }),
        ),
        (
            "an envelope without a type",
            change(|body| {
                let envelope = &mut body["variables"]["envelopes"][4];
                envelope.as_object_mut().map(|e| e.remove("type"));
                envelope["other"] = json!(1);
            }),
        ),
        (
            "a null",
            change(|body| body["variables"]["envelopes"][2] = Value::Null),
        ),
        (
            "a number",
            change(|body| body["variables"]["envelopes"][2] = json!(7)),
        ),
        (
            "another variable",
            change(|body| {
                body["query"] = json!(PUSH.replace(
                    "$peerManifestRevision: String)",
                    "$peerManifestRevision: String!)"
                ));
            }),
        ),
        (
            "an action",
            change(|body| {
                let rows = &mut body["variables"]["envelopes"][4]["operations"];
                rows[150]["operation"]["action"]["id"] = Value::Null;
                rows[200]["operation"]["action"]["id"] = Value::Null;
            }),
        ),
        (
            "an action, and a type after it",
            change(|body| {
                let rows = &mut body["variables"]["envelopes"][4]["operations"];
                rows[0]["operation"]["action"]["id"] = Value::Null;
                rows[249]["operation"]["index"] = json!(true);
            }),
        ),
        (
            "no operations",
            change(|body| {
                body["variables"]["envelopes"][3]["operations"] = json!([]);
            }),
        ),
        (
            "an unknown channel",
            change(|body| {
                let envelopes = body["variables"]["envelopes"].as_array_mut();
                for envelope in envelopes.into_iter().flatten() {
                    envelope["channelMeta"]["id"] = json!("22222222-2222-4222-8222-222222222222");
                }
            }),
        ),
        (
            "too many operations",
            change(|body| {
                let envelopes = &mut body["variables"]["envelopes"];
                let more = envelopes[1].clone();
                for _ in 0..5 {
                    let all = envelopes.as_array_mut().expect("a list");
                    all.push(more.clone());
                }
            }),
        ),
        (
            "a cycle",
            change(|body| {
                body["variables"]["envelopes"][0]["dependsOn"] = json!(["One/1"]);
            }),
        ),
        (
            "a position",
            change(|body| {
                body["variables"]["envelopes"][4]["operations"][249]["context"]["ordinal"] =
                    json!(0);
            }),
        ),
        (
            "a signature",
            change(|body| {
                let action = &mut body["variables"]["envelopes"][1]["operations"][200]["operation"]
                    ["action"];
                action["context"] = json!({"signer":{"user":{"address":"0xabc","networkId":"eip155","chainId":1},
                "app":{"name":"a","key":"did:key:zDnaeuk5YWWoAcLSEyUeK6jdy5nqM7Ku6kWg8PdwViKSc9KB4"},"signatures":["1, 2, 3, , 0x00"]}});
            }),
        ),
    ] {
        // A wrong signature has a dead letter, and the others arrive.
        cases.push((name, body, name == "a signature"));
    }
    let open = async || -> Result<_> {
        let whole = Server::open(&drive, false).await?;
        Ok((whole, Server::open(&drive, true).await?))
    };
    let (mut whole, mut pieces) = open().await?;
    for (name, body, _) in cases.into_iter().filter(|case| case.2 == accepted) {
        let before = pieces.stored.opened.load(SeqCst);
        let stored = body.len() > USUAL;
        let given = pieces.ask(body.clone()).await?;
        let expected = whole.ask(body).await?;
        let short = |(status, body): &(StatusCode, Value)| {
            let body: String = body.to_string().chars().take(900).collect();
            format!("{status} {body}")
        };
        assert!(
            given == expected,
            "{name}: {}\n{}",
            short(&given),
            short(&expected)
        );
        let data = expected.1.pointer("/data").and_then(Value::as_object);
        let took = data.is_some_and(|data| data.values().any(|value| value == true));
        assert_eq!(took, accepted, "{name}: {}", short(&expected));
        let opened = pieces.stored.opened.load(SeqCst) - before;
        assert_eq!(opened, usize::from(stored), "{name}");
        if took {
            let expected = whole.result(&keys).await?;
            assert!(pieces.result(&keys).await? == expected, "{name}");
            (whole, pieces) = open().await?;
        }
    }
    assert_eq!(pieces.result(&keys).await?, whole.result(&keys).await?);
    Ok(())
}

#[tokio::test]
async fn a_push_in_pieces_stores_what_a_whole_one_does() -> Result<()> {
    compare(true).await
}
#[tokio::test]
async fn a_push_in_pieces_is_refused_as_a_whole_one() -> Result<()> {
    compare(false).await
}

#[tokio::test]
async fn other_large_bodies_have_the_usual_limit() -> Result<()> {
    let hub = Client::new(common::memory(ph_examples::registry()?)?);
    let drive = hub.create_named(ph_examples::DRIVE, "Hub").await?;
    let server = Server::open(&log(&hub, &drive.key()).await?, true).await?;
    let query = |size| {
        let body = json!({"query": "{ __typename }", "variables": {"text": "x".repeat(size)}});
        body.to_string().into_bytes()
    };
    let (status, _) = server.ask(query(USUAL / 2)).await?;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = server.ask(query(USUAL)).await?;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(body["errors"][0]["extensions"]["code"], "PAYLOAD_TOO_LARGE");

    // One operation has to be in the memory at once.
    let row = |size| {
        json!({"operation": {"index": 0, "skip": 0, "hash": "", "id": "a", "timestampUtcMs": "1", "action":
            {"id": "a", "type": "SET_GOAL", "scope": "global", "timestampUtcMs": "1", "input": {"goal": "x".repeat(size)}}},
            "context": {"documentId": "d", "documentType": "lab/sprint", "scope": "global", "branch": "main", "ordinal": 1}})
    };
    let push = |rows: Vec<Value>| {
        let envelopes =
            json!([{"type": "OPERATIONS", "channelMeta": {"id": CHANNEL}, "operations": rows}]);
        let body = json!({"query": PUSH, "variables": {"envelopes": envelopes}});
        body.to_string().into_bytes()
    };
    let (status, body) = server.ask(push(vec![row(USUAL)])).await?;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let text = body["errors"][0]["message"].as_str().unwrap_or_default();
    assert!(
        text.starts_with("One operation of the push has 6"),
        "{text}"
    );
    // So does everything in an envelope around its operations.
    let shells = |count: usize, size: usize| {
        let envelope = json!({"type": "OPERATIONS", "channelMeta": {"id": CHANNEL},
            "dependsOn": ["x".repeat(size)], "operations": [row(1)]});
        let body = json!({"query": PUSH, "variables": {"envelopes": vec![envelope; count]}});
        body.to_string().into_bytes()
    };
    for (body, start) in [
        (shells(1, USUAL), "One envelope of the push has, without"),
        (
            shells(300, 60_000),
            "The envelopes of the push have, without",
        ),
    ] {
        let (status, body) = server.ask(body).await?;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        let text = body["errors"][0]["message"].as_str().unwrap_or_default();
        assert!(text.starts_with(start), "{text}");
    }
    Ok(())
}

/// The storage has a body that looks like a push at first.
#[tokio::test]
async fn a_body_below_the_usual_limit_can_have_lists() -> Result<()> {
    let hub = Client::new(common::memory(ph_examples::registry()?)?);
    let drive = hub.create_named(ph_examples::DRIVE, "Hub").await?;
    let drive = log(&hub, &drive.key()).await?;
    let server = Server::with(&drive, Some(4 << 20)).await?;
    let text = "x".repeat(3 << 20);
    for variables in [
        json!({"text": text, "list": []}),
        json!({"text": text, "list": [1], "other": [2]}),
        json!({"list": [text]}),
    ] {
        let body = json!({"query": "{ __typename }", "variables": variables});
        let (status, answer) = server.ask(body.to_string().into_bytes()).await?;
        assert_eq!(status, StatusCode::OK, "{answer}");
    }
    assert_eq!(server.stored.opened.load(SeqCst), 3);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_client_that_stops_loses_its_place() -> Result<()> {
    let hub = Client::new(common::memory(ph_examples::registry()?)?);
    let drive = hub.create_named(ph_examples::DRIVE, "Hub").await?;
    let server = Server::open(&log(&hub, &drive.key()).await?, true).await?;
    let (_, envelopes) = edits().await?;
    let push = json!({"query": PUSH, "variables": {"envelopes": envelopes}});
    let (_word, go) = tokio::sync::oneshot::channel();
    let request = Request::post("/graphql/r")
        .header(header::CONTENT_TYPE, "application/json")
        .body(slow(push.to_string().into_bytes(), go))?;
    let began = tokio::time::Instant::now();
    let answer = tokio::spawn(server.router.clone().oneshot(request));
    tokio::time::sleep(std::time::Duration::from_secs(61)).await;
    assert_eq!(server.stored.opened.load(SeqCst), 1);
    assert_eq!(server.stored.open.load(SeqCst), 0);
    // A peer keeps its operations after this status.
    assert_eq!(answer.await??.status(), StatusCode::GATEWAY_TIMEOUT);
    assert!(began.elapsed().as_secs() < 95);
    Ok(())
}

/// A body that waits in the middle until the receiver gets a word.
fn slow(body: Vec<u8>, go: tokio::sync::oneshot::Receiver<()>) -> Body {
    let (first, second) = body.split_at(body.len() / 2);
    let (first, second) = (first.to_vec(), second.to_vec());
    let later = async move {
        let _ = go.await;
        Ok::<_, String>(second)
    };
    let first = futures::stream::iter([Ok(first)]);
    Body::from_stream(futures::StreamExt::chain(
        first,
        futures::stream::once(later),
    ))
}
#[tokio::test]
async fn few_large_bodies_are_stored_at_once() -> Result<()> {
    let hub = Client::new(common::memory(ph_examples::registry()?)?);
    let drive = hub.create_named(ph_examples::DRIVE, "Hub").await?;
    let server = Server::open(&log(&hub, &drive.key()).await?, true).await?;
    let (_, envelopes) = edits().await?;
    let push = json!({"query": PUSH, "variables": {"envelopes": envelopes}});
    let push = push.to_string().into_bytes();
    let ask = |caller: u8, body: Body| {
        let request = Request::post("/graphql/r").header(header::CONTENT_TYPE, "application/json");
        let request = request.extension(ph_api::Peer([127, 0, 0, caller].into()));
        let request = request.body(body).expect("a request");
        server.router.clone().oneshot(request)
    };
    let mut waiting = vec![];
    let mut words = vec![];
    // The third place is for somebody with an account.
    for caller in 1..=2 {
        let (word, go) = tokio::sync::oneshot::channel();
        words.push(word);
        waiting.push(tokio::spawn(ask(caller, slow(push.clone(), go))));
    }
    while server.stored.open.load(SeqCst) < 2 {
        tokio::task::yield_now().await;
    }
    // Neither the same caller nor another one gets a place.
    for caller in [1, 4] {
        let answer = ask(caller, Body::from(push.clone())).await?;
        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(answer.headers().contains_key(header::RETRY_AFTER));
    }
    // One client goes away, and the others send the rest.
    waiting.remove(0).abort();
    drop(words);
    for answer in waiting {
        let status = answer.await??.status();
        // The second one may find the channel at work.
        assert!(matches!(status.as_u16(), 200 | 503), "{status}");
    }
    while server.stored.open.load(SeqCst) > 0 {
        tokio::task::yield_now().await;
    }
    Ok(())
}

/// Each value needs much more memory than its text.
#[tokio::test]
async fn a_push_can_have_only_so_many_values_in_one_operation() -> Result<()> {
    let hub = Client::new(common::memory(ph_examples::registry()?)?);
    let drive = hub.create_named(ph_examples::DRIVE, "Hub").await?;
    let server = Server::with(&log(&hub, &drive.key()).await?, Some(4 << 20)).await?;
    let push = |count: usize, goal: usize, values: usize| {
        let input = json!({"goal": "x".repeat(goal), "more": vec![1; values]});
        let time = "2026-01-01T00:00:00.000Z";
        let row = |n: usize| {
            let action = json!({"id": format!("a{n}"), "type": "SET_GOAL", "scope": "global",
                "timestampUtcMs": time, "input": input});
            let action: ph_wire::Action = serde_json::from_value(action).expect("an action");
            let id = action.operation_id(&DocumentKey::new("d", "main"));
            json!({"operation": {"index": n, "skip": 0, "hash": "", "id": id, "timestampUtcMs": time, "action": action},
                "context": {"documentId": "d", "documentType": "lab/sprint", "scope": "global", "branch": "main", "ordinal": n + 1}})
        };
        let rows: Vec<_> = (0..count).map(row).collect();
        let envelopes =
            json!([{"type": "OPERATIONS", "channelMeta": {"id": CHANNEL}, "operations": rows}]);
        let body = json!({"query": PUSH, "variables": {"envelopes": envelopes}});
        body.to_string().into_bytes()
    };
    let (status, body) = server.ask(push(1, 1 << 20, 200_000)).await?;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let text = body["errors"][0]["message"].as_str().unwrap_or_default();
    assert!(text.contains("needs too much memory"), "{text}");
    let (status, body) = server.ask(push(1, 1 << 20, 20_000)).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Many operations can have more values together, also in a push that is
    // small enough to stay in the memory otherwise.
    let stored = server.stored.opened.load(SeqCst);
    for (values, more) in [(100, 0), (1000, 1)] {
        let body = push(400, 10, values);
        assert!(body.len() < 1 << 20);
        let (status, body) = server.ask(body).await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"]["pushSyncEnvelopes"], true, "{body}");
        assert_eq!(server.stored.opened.load(SeqCst), stored + more);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_client_that_sends_nothing_gives_its_room_to_others() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let api = Api::new(Host::open(reactor))?;
    let router = with_room(router(api), ph_api::Room::default());
    let body = json!({"query": "{ __typename }", "variables": {"more": "x".repeat(7 << 19)}});
    let body = body.to_string().into_bytes();
    let ask = |body: Body| {
        let request = Request::post("/graphql").header(header::CONTENT_TYPE, "application/json");
        let request = request.body(body).expect("a request");
        router.clone().oneshot(request)
    };
    let (word, go) = tokio::sync::oneshot::channel();
    let slow = tokio::spawn(ask(slow([body.clone(), vec![b' '; 4 << 20]].concat(), go)));
    let time = std::time::Duration::from_secs;
    tokio::time::sleep(time(9)).await;
    let status = ask(body.clone().into()).await?.status();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    tokio::time::sleep(time(2)).await;
    // Its answer still waits, because it can go on sending.
    assert!(!slow.is_finished());
    let status = ask(body.into()).await?.status();
    assert_eq!(status, StatusCode::OK);
    drop(word);
    // A sync client then tries again.
    assert_eq!(slow.await??.status(), StatusCode::GATEWAY_TIMEOUT);
    Ok(())
}

#[tokio::test]
async fn a_request_that_finds_no_room_can_come_later() -> Result<()> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let id = {
        let client = Client::new(reactor.clone());
        client
            .create_named(ph_examples::SPRINT, "A")
            .await?
            .header
            .id
    };
    let room = ph_api::Room::default();
    let router = with_room(router(Api::new(Host::open(reactor.clone()))?), room);
    let ask = |path: &str, body: Body| {
        let request = Request::post(path)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "text/event-stream, application/json");
        router
            .clone()
            .oneshot(request.body(body).expect("a request"))
    };
    let query = |more: Value| {
        let body = json!({"query": "{ __typename }", "variables": {"more": more}});
        body.to_string().into_bytes()
    };
    let large = || query(json!("x".repeat(3 << 20)));
    let read = async |answer: axum::response::Response| -> Result<(u16, Value)> {
        let status = answer.status().as_u16();
        let body = to_bytes(answer.into_body(), usize::MAX).await?;
        Ok((status, serde_json::from_slice(&body)?))
    };
    let code = |body: &Value| body["errors"][0]["extensions"]["code"].clone();

    // The half of one body and then a whole one do not leave room for a third.
    let (word, go) = tokio::sync::oneshot::channel();
    let mut first = Box::pin(ask("/graphql", slow(large(), go)));
    assert!(futures::poll!(&mut first).is_pending());
    let edit = "mutation ($id: String!, $actions: [JSONObject!]!) { mutateDocument(documentIdentifier: $id, actions: $actions) { id } }";
    let edit = json!({"query": edit, "variables": {"id": id, "more": "x".repeat(3 << 20), "actions": [
        {"type": "RENAME_SPRINT", "scope": "global", "input": {"name": "B"}}]}});
    // Nobody reads this answer yet, so its mutation waits and keeps its place.
    let events = ask("/graphql/stream", Body::from(edit.to_string())).await?;
    assert_eq!(events.status(), StatusCode::OK);
    let answer = ask("/graphql", Body::from(large())).await?;
    assert!(answer.headers().contains_key(header::RETRY_AFTER));
    let (status, body) = read(answer).await?;
    assert_eq!((status, code(&body)), (503, json!("SERVER_BUSY")), "{body}");
    // A small one always has room.
    let (status, _) = read(ask("/graphql", Body::from(query(json!(1)))).await?).await?;
    assert_eq!(status, 200);

    let events = to_bytes(events.into_body(), usize::MAX).await?;
    let events = String::from_utf8(events.to_vec())?;
    assert!(events.contains("event: complete"), "{events}");
    let _ = word.send(());
    let (status, body) = read(first.await?).await?;
    assert_eq!(status, 200, "{body}");
    let (status, _) = read(ask("/graphql", Body::from(large())).await?).await?;
    assert_eq!(status, 200);

    // This one can never have room, so the client must not try again.
    let many = query(json!(vec![1; 300_000]));
    for path in ["/graphql", "/graphql/stream"] {
        let answer = ask(path, Body::from(many.clone())).await?;
        assert!(!answer.headers().contains_key(header::RETRY_AFTER));
        let (status, body) = read(answer).await?;
        assert_eq!((status, code(&body)), (413, json!("PAYLOAD_TOO_LARGE")));
    }
    Ok(())
}
