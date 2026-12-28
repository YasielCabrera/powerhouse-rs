//! The status, code and text of a failed request.
use crate::common;
use anyhow::{Context, Result, ensure};
use futures::{SinkExt, StreamExt};
use ph_api::{
    Api, ApiBuilder, FieldRequest, Host, Identity, ModelGraph, Request, RequestContext, Server,
    Subgraph, Value, async_trait, json,
};
use ph_identity::IdentityError;
use ph_sdk::{Action, Creation, reactor::Config};
use ph_sync_graphql::Graphql;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

/// Resolvers that fail in different ways.
struct Broken;
#[async_trait]
impl Subgraph for Broken {
    fn name(&self) -> &str {
        "broken"
    }
    fn sdl(&self) -> &str {
        "type Query { broken(how: String!): String }"
    }
    async fn resolve(&self, _: &RequestContext, request: FieldRequest) -> Result<Value> {
        match request.arguments["how"].as_str() {
            Some("input") => Err(ph_wire::Fault::BAD_USER_INPUT.because("no").into()),
            Some("own") => anyhow::bail!("FORBIDDEN and DOCUMENT_NOT_FOUND are words"),
            Some("context") => {
                std::fs::read("/secret/place").context("The page is not available")?;
                Ok(Value::Null)
            }
            _ => {
                std::fs::read("/secret/place")?;
                Ok(Value::Null)
            }
        }
    }
}
fn api() -> Result<Api> {
    let mut registry = ph_examples::registry()?;
    let intake = ph_examples::intake()?;
    registry.register(intake.clone())?;
    ApiBuilder::new(Host::open(common::memory(registry)?))
        .graph(ModelGraph::new(&intake)?)?
        .graph(Broken)?
        .build()
}
async fn open() -> Result<(Server, String)> {
    let server = ph_api::serve(api()?, "127.0.0.1:0".parse()?).await?;
    let url = format!("http://{}/graphql", server.address);
    Ok((server, url))
}
fn first(answer: &Value) -> (String, String) {
    let error = &answer["errors"][0];
    let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
    (text(&error["extensions"]["code"]), text(&error["message"]))
}
async fn ask(api: &Api, query: &str) -> Result<(String, String)> {
    let response = api.execute("", Identity::default(), Request::new(query));
    Ok(first(&json!(response.await?)))
}

async fn websocket(url: &str, request: &Value) -> Result<Value> {
    let url = url.replacen("http", "ws", 1) + "/subscriptions";
    let mut upgrade = url.into_client_request()?;
    let protocol = "graphql-transport-ws".parse()?;
    upgrade
        .headers_mut()
        .insert("sec-websocket-protocol", protocol);
    let (mut socket, _) = connect_async(upgrade).await?;
    let start = json!({"id":"1","type":"subscribe","payload":request});
    for frame in [json!({"type":"connection_init"}), start] {
        socket.send(Message::text(frame.to_string())).await?;
    }
    while let Some(frame) = socket.next().await {
        if let Message::Text(text) = frame? {
            let mut frame: Value = serde_json::from_str(&text)?;
            if frame["id"] == "1" {
                return Ok(match frame["payload"].take() {
                    Value::Array(errors) => json!({ "errors": errors }),
                    payload => payload,
                });
            }
        }
    }
    anyhow::bail!("the socket closed")
}

#[tokio::test]
async fn an_invalid_request_has_a_standard_code_on_every_transport() -> Result<()> {
    let (server, url) = open().await?;
    let client = reqwest::Client::new();
    let by_id = "query($id:String!){document(idOrSlug:$id){document{id}}}";
    for (query, variables, code) in [
        ("{document(", json!({}), "GRAPHQL_PARSE_FAILED"),
        ("{nowhere}", json!({}), "GRAPHQL_VALIDATION_FAILED"),
        (by_id, json!({}), "BAD_USER_INPUT"),
        (by_id, json!({"id":["a"]}), "BAD_USER_INPUT"),
    ] {
        let request = json!({"query":query,"variables":variables});
        let parameters = [("query", query), ("variables", &variables.to_string())];
        for request in [
            client.post(&url).json(&request),
            client.get(&url).query(&parameters),
        ] {
            let response = request.send().await?;
            assert_eq!(response.status(), 400, "{query}");
            assert_eq!(first(&response.json().await?).0, code, "{query}");
        }
        let events = client.post(format!("{url}/stream")).json(&request);
        let events = events.header("accept", "text/event-stream").send().await?;
        let events = events.text().await?;
        let data = events.lines().find_map(|line| line.strip_prefix("data: "));
        let event = serde_json::from_str(data.context("no event")?)?;
        assert_eq!(first(&event).0, code, "{query}");
        assert_eq!(first(&websocket(&url, &request).await?).0, code, "{query}");
        // The client of a Rust peer shows the reason as well.
        let refused = Graphql::new(&url)?
            .request::<Value>(query, variables, "document")
            .await;
        let text = refused.unwrap_err().to_string();
        ensure!(
            text.starts_with("GraphQL HTTP 400") && text.contains(code),
            "{text}"
        );
    }
    // The request itself is valid here. Only a resolver refuses it.
    let query = json!({"query":r#"{broken(how:"input")}"#});
    let response = client.post(&url).json(&query).send().await?;
    assert_eq!(response.status(), 200);
    let answer = first(&response.json().await?);
    assert_eq!(answer, ("BAD_USER_INPUT".into(), "no".into()));
    server.stop().await
}

/// An Apollo client sends only the hash first. After this answer it sends the
/// text, and no hash any more.
#[tokio::test]
async fn a_client_learns_on_every_transport_to_send_the_text_of_a_query() -> Result<()> {
    let (server, url) = open().await?;
    let client = reqwest::Client::new();
    let extensions = json!({"persistedQuery":{"version":1,"sha256Hash":"ab".repeat(32)}});
    let request = json!({"variables":{},"extensions":extensions});
    let expected = (
        "PERSISTED_QUERY_NOT_SUPPORTED".to_owned(),
        "PersistedQueryNotSupported".to_owned(),
    );
    let parameters = [("extensions", extensions.to_string())];
    let (get, post) = (client.get(&url).query(&parameters), client.post(&url));
    for asked in [get, post.json(&request)] {
        let response = asked.send().await?;
        assert_eq!(response.status(), 200);
        assert_eq!(first(&response.json().await?), expected);
    }
    let events = format!("{url}/stream");
    let (get, post) = (client.get(&events).query(&parameters), client.post(&events));
    for asked in [get, post.json(&request)] {
        let asked = asked.header("accept", "text/event-stream");
        let text = asked.send().await?.text().await?;
        let data = text.lines().find_map(|line| line.strip_prefix("data: "));
        let event = serde_json::from_str(data.context("no event")?)?;
        assert_eq!(first(&event), expected);
    }
    assert_eq!(first(&websocket(&url, &request).await?), expected);
    // With the text, the hash changes nothing.
    let whole = json!({"query":"{__typename}","extensions":extensions});
    let answer: Value = client.post(&url).json(&whole).send().await?.json().await?;
    assert_eq!(answer["data"]["__typename"], "Query");
    // Without both, it is a mistake as before.
    let response = client.post(&url).json(&json!({})).send().await?;
    assert_eq!(response.status(), 400);
    server.stop().await
}

#[tokio::test]
async fn variables_are_checked_before_a_resolver_runs() -> Result<()> {
    let api = api()?;
    for (parameters, variables, expected) in [
        (
            "$i:Intake_MarkInput!",
            json!({}),
            r#"Variable "$i" of required type "Intake_MarkInput!" was not provided."#,
        ),
        (
            "$i:Intake_MarkInput!",
            json!({"i":null}),
            r#"Variable "$i" of non-null type "Intake_MarkInput!" must not be null."#,
        ),
        (
            "$i:Intake_MarkInput!",
            json!({"i":{"n":1.5}}),
            r#"Variable "$i" got invalid value 1.5 at "i.n"; Int cannot represent non-integer value: 1.5"#,
        ),
        (
            "$i:Intake_MarkInput!",
            json!({"i":{"n":3_000_000_000_u32}}),
            r#"Variable "$i" got invalid value 3000000000 at "i.n"; Int cannot represent non 32-bit signed integer value: 3000000000"#,
        ),
        (
            "$i:Intake_MarkInput!",
            json!({"i":{"other":1}}),
            r#"Variable "$i" got invalid value { other: 1 }; Field "other" is not defined by type "Intake_MarkInput"."#,
        ),
    ] {
        let query = format!(
            r#"mutation({parameters}){{Intake{{mark(documentIdOrSlug:"none",input:$i){{id}}}}}}"#
        );
        let variables = async_graphql::Variables::from_json(variables);
        let request = Request::new(query).variables(variables);
        let response = api.execute("", Identity::default(), request).await?;
        let answer = first(&json!(response));
        assert_eq!(answer, ("BAD_USER_INPUT".into(), expected.into()));
    }
    Ok(())
}

#[tokio::test]
async fn many_errors_about_a_large_value_stay_short() -> Result<()> {
    let mut input = json!({"label": "é".repeat(200_000)});
    for n in 0..60 {
        input[format!("other{n}")] = json!(n);
    }
    let query =
        r#"mutation($i:Intake_MarkInput!){Intake{mark(documentIdOrSlug:"none",input:$i){id}}}"#;
    let variables = async_graphql::Variables::from_json(json!({"i":[input]}));
    let request = Request::new(query).variables(variables);
    let one = api()?.execute("", Identity::default(), request).await?;
    let variables = async_graphql::Variables::from_json(json!({ "i": input }));
    let request = Request::new(query).variables(variables);
    let many = api()?.execute("", Identity::default(), request).await?;
    assert_eq!((one.errors.len(), many.errors.len()), (1, 50));
    assert!(serde_json::to_string(&many)?.len() < 200_000);
    assert!(many.errors[0].message.contains("is not defined by type"));
    Ok(())
}

#[tokio::test]
async fn words_in_a_text_select_no_code_and_internal_text_stays_in_the_log() -> Result<()> {
    let api = api()?;
    let create = r#"mutation{Intake{createDocument(name:"A",slug:"a"){id}}}"#;
    ask(&api, create).await?;
    let add = r#"mutation{Intake{addTask(documentIdOrSlug:"a",input:{id:"1"}){id}}}"#;
    assert_eq!(ask(&api, add).await?, Default::default());
    let internal = "INTERNAL_SERVER_ERROR";
    let missing = "Document not found: none";
    let actions = r#"actions:[{type:"MARK",scope:"global",input:{},timestampUtcMs:"0",id:"1"}]"#;
    for (query, code, text) in [
        (add, "OPERATION_REJECTED", "FORBIDDEN: a second 1"),
        (
            r#"{broken(how:"own")}"#,
            internal,
            "FORBIDDEN and DOCUMENT_NOT_FOUND are words",
        ),
        (
            r#"{broken(how:"context")}"#,
            internal,
            "The page is not available",
        ),
        (r#"{broken(how:"raw")}"#, internal, "Internal server error"),
        (
            r#"{document(idOrSlug:"none"){document{id}}}"#,
            "NOT_FOUND",
            missing,
        ),
        (
            r#"{documentOperations(filter:{documentIdOrSlug:"none"}){items{index}}}"#,
            "NOT_FOUND",
            missing,
        ),
        (
            r#"mutation{renameDocument(documentIdOrSlug:"none",name:"B"){id}}"#,
            "NOT_FOUND",
            missing,
        ),
        (
            r#"mutation{deleteDocument(idOrSlug:"none")}"#,
            "NOT_FOUND",
            missing,
        ),
        (
            r#"mutation{Intake{clear(documentIdOrSlug:"none",input:{}){id}}}"#,
            "NOT_FOUND",
            missing,
        ),
        (
            r#"mutation{deleteDocument(idOrSlug:"a",identifier:"b")}"#,
            "BAD_USER_INPUT",
            "Pass idOrSlug or identifier, not both.",
        ),
        (
            r#"mutation{createEmptyDocument(documentType:"a/b",parentIdOrSlug:"a",parentIdentifier:"b"){id}}"#,
            "BAD_USER_INPUT",
            "Pass parentIdOrSlug or parentIdentifier, not both.",
        ),
        (
            &format!(
                r#"mutation{{executeBatch(jobs:[{{key:"k",documentIdOrSlug:"none",scope:"global",dependsOn:[],{actions}}}]){{jobs{{key}}}}}}"#
            ),
            "NOT_FOUND",
            missing,
        ),
        (
            r#"mutation{createDocument(document:{header:{id:"n",documentType:"a/b"},operations:{global:[{action:{type:5}}]}}){id}}"#,
            "BAD_USER_INPUT",
            "Invalid action: invalid type: integer `5`, expected a string",
        ),
        (
            r#"mutation{deleteDocument}"#,
            "BAD_USER_INPUT",
            "idOrSlug is required.",
        ),
        (
            &format!(r#"mutation{{execute(documentIdOrSlug:"none",{actions}){{id}}}}"#),
            internal,
            "Failed to execute actions: Document not found: none",
        ),
    ] {
        let answer = ask(&api, query).await?;
        assert_eq!(answer, (code.into(), text.into()), "{query}");
    }
    Ok(())
}

/// A sync client only sends an operation again if the status is 503.
#[tokio::test]
async fn a_signer_that_nobody_can_check_now_is_a_temporary_failure() -> Result<()> {
    let down = Arc::new(AtomicBool::new(true));
    let away = down.clone();
    let trust = move |_: &Action| match away.load(Ordering::SeqCst) {
        true => Err(IdentityError::Unavailable.into()),
        false => Ok(None),
    };
    let reactor = common::builder(ph_examples::registry()?)
        .trust(Arc::new(trust))
        .config(Config {
            trust_retry: Duration::from_millis(100),
            ..Config::default()
        })
        .build()?;
    let created = reactor.create(ph_examples::SPRINT, Creation::default());
    let id = created.await?.document().await?.key().document_id;
    let api = ApiBuilder::new(Host::open(reactor)).build()?;
    let server = ph_api::serve(api, "127.0.0.1:0".parse()?).await?;
    let mut action = Action::new("SET_GOAL", json!({"goal":"a"}));
    ph_signing::Identity::ephemeral().sign_for(&id, "main", &mut action, "")?;
    let query = "mutation($id:String!,$actions:[JSONObject!]!){
        execute(documentIdentifier:$id,actions:$actions){id}}";
    let request = json!({"query":query,"variables":{"id":id,"actions":[action]}});
    let url = format!("http://{}/graphql", server.address);
    let send = async || -> Result<(u16, Value)> {
        let request = reqwest::Client::new().post(&url).json(&request);
        let response = request.send().await?;
        Ok((response.status().as_u16(), response.json().await?))
    };
    let (status, body) = send().await?;
    assert_eq!(
        (status, first(&body).0.as_str()),
        (503, "TRUST_UNAVAILABLE")
    );
    assert!(first(&body).1.contains("Try again later"), "{body}");
    down.store(false, Ordering::SeqCst);
    let (status, body) = send().await?;
    assert_eq!((status, &body["errors"]), (200, &Value::Null), "{body}");
    server.stop().await
}
