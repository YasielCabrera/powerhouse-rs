//! Queries that ask for far more work than their size suggests.
use crate::common;
use anyhow::{Result, ensure};
use futures::{SinkExt, StreamExt};
use ph_api::{Api, Host, Server, Value, json};
use std::time::Duration;
use tokio::time::timeout;
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

/// Every level spreads the next one twice, so the last runs 2^levels times.
fn doubling(levels: usize) -> String {
    let mut query = "{...f0}".to_owned();
    for n in 0..levels {
        query += &format!(
            " fragment f{n} on Query{{...f{next} ...f{next}}}",
            next = n + 1
        );
    }
    query + &format!(" fragment f{levels} on Query{{system{{version}}}}")
}
async fn open() -> Result<Server> {
    let api = Api::new(Host::open(common::memory(ph_examples::registry()?)?))?;
    ph_api::serve(api, "127.0.0.1:0".parse()?).await
}
pub async fn websocket(address: &str, query: &str) -> Result<Value> {
    over_socket(address, query, "graphql-transport-ws", "subscribe").await
}
async fn over_socket(address: &str, query: &str, protocol: &str, start: &str) -> Result<Value> {
    let mut request = format!("ws://{address}/graphql/subscriptions").into_client_request()?;
    request
        .headers_mut()
        .insert("sec-websocket-protocol", protocol.parse()?);
    let (mut socket, _) = connect_async(request).await?;
    let start = json!({"id":"1","type":start,"payload":{"query":query}});
    for frame in [json!({"type":"connection_init"}), start] {
        socket.send(Message::text(frame.to_string())).await?;
    }
    while let Some(frame) = socket.next().await {
        if let Message::Text(text) = frame? {
            let frame: Value = serde_json::from_str(&text)?;
            if frame["id"] == "1" {
                return Ok(frame["payload"].clone());
            }
        }
    }
    anyhow::bail!("socket closed")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn nested_fragments_are_refused_at_once_on_every_transport() -> Result<()> {
    let server = open().await?;
    let address = server.address.to_string();
    let url = format!("http://{address}/graphql");
    let client = reqwest::Client::new();
    for (levels, expected) in [(30, "Query is too complex"), (60, "Query is too complex")] {
        let query = doubling(levels);
        for transport in ["post", "get", "sse", "sse-get", "ws"] {
            let answer = async {
                let request = match transport {
                    "post" => client.post(&url).json(&json!({"query":query})),
                    "get" => client.get(&url).query(&[("query", &query)]),
                    "sse" => client
                        .post(format!("{url}/stream"))
                        .json(&json!({"query":query})),
                    "sse-get" => client
                        .get(format!("{url}/stream"))
                        .query(&[("query", &query)]),
                    _ => return Ok(websocket(&address, &query).await?.to_string()),
                };
                let request = if transport.starts_with("sse") {
                    request.header("accept", "text/event-stream")
                } else {
                    request
                };
                Ok::<_, anyhow::Error>(request.send().await?.text().await?)
            };
            let health = async {
                let response = client.get(format!("http://{address}/health")).send();
                Ok(response.await?.status())
            };
            let (answer, health) = timeout(Duration::from_secs(5), async {
                tokio::try_join!(answer, health)
            })
            .await
            .map_err(|_| anyhow::anyhow!("{transport} with {levels} levels blocked"))??;
            ensure!(answer.contains(expected), "{transport}: {answer}");
            assert_eq!(health, 200);
        }
    }
    server.stop().await
}

/// The runtime of the server has threads with a stack of 1 MiB. That is half of
/// a native server, and as much as a WebAssembly module has.
#[test]
fn nested_text_is_refused_on_every_transport() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(1024 * 1024)
        .enable_all()
        .build()?;
    let checks = runtime.spawn(async {
        let server = open().await?;
        let address = server.address.to_string();
        let url = format!("http://{address}/graphql");
        let client = reqwest::Client::new();
        let send = async |transport: &str, query: &str| -> Result<String> {
            let stream = format!("{url}/stream");
            let body = json!({"query":query});
            let request = match transport {
                "post" => client.post(&url).json(&body),
                "get" => client.get(&url).query(&[("query", query)]),
                "sse" => client.post(stream).json(&body),
                "sse-get" => client.get(stream).query(&[("query", query)]),
                "ws" => return Ok(websocket(&address, query).await?.to_string()),
                _ => {
                    let answer = over_socket(&address, query, "graphql-ws", "start").await?;
                    return Ok(answer.to_string());
                }
            };
            let request = request.header("accept", "text/event-stream");
            Ok(request.send().await?.text().await?)
        };
        let nested = |open: &str, close: &str, levels: usize| {
            let (open, close) = (open.repeat(levels), close.repeat(levels));
            format!("{{system(a:{open}1{close}){{version}}}}")
        };
        for transport in ["post", "get", "sse", "sse-get", "ws", "legacy-ws"] {
            // The deepest text that is parsed fits, and is only a wrong query.
            for (open, close) in [("[", "]"), ("{a:", "}")] {
                let answer = send(transport, &nested(open, close, 62)).await?;
                ensure!(answer.contains("Unknown argument"), "{transport}: {answer}");
            }
            // A line of an HTTP request cannot hold the largest one.
            let sizes: &[usize] = match transport.ends_with("get") {
                true => &[65, 200, 2_000],
                false => &[65, 200, 2_000, 1_000_000],
            };
            for levels in sizes {
                for (open, close) in [("[", "]"), ("{a:", "}"), ("(", ")")] {
                    let answer = send(transport, &nested(open, close, *levels)).await?;
                    ensure!(answer.contains("nested levels"), "{transport}: {answer}");
                    ensure!(answer.contains("QUERY_TOO_COMPLEX"), "{transport}");
                }
            }
            let answer = send(transport, "{system{version}}").await?;
            ensure!(answer.contains(r#""version":"#), "{transport}: {answer}");
        }
        // The JSON around a query has its own limit.
        for levels in [200, 2_000, 1_000_000] {
            let (open, close) = ("[".repeat(levels), "]".repeat(levels));
            let query = "query($a:JSONObject){system{version}}";
            let body = format!(r#"{{"query":"{query}","variables":{{"a":{open}{close}}}}}"#);
            let request = client.post(&url).header("content-type", "application/json");
            let answer = request.body(body).send().await?.text().await?;
            ensure!(answer.contains("BAD_REQUEST"), "{answer}");
        }
        server.stop().await?;
        // A call inside the application has the same limit.
        let api = Api::new(Host::open(common::memory(ph_examples::registry()?)?))?;
        let deep = nested("[", "]", 200);
        let caller = ph_api::Identity::default();
        let answer = api.subscribe("", caller, deep.as_str()).await;
        let error = answer.err().map(|error| error.to_string());
        ensure!(error.is_some_and(|error| error.contains("nested levels")));
        Ok(())
    });
    runtime.block_on(checks)?
}

#[tokio::test]
async fn ordinary_fragments_work_and_unbounded_chains_are_refused() -> Result<()> {
    let server = open().await?;
    let url = format!("http://{}/graphql", server.address);
    let client = reqwest::Client::new();
    let run = async |query: String| -> Result<Value> {
        let request = client.post(&url).json(&json!({"query":query}));
        Ok(request.send().await?.json().await?)
    };
    let side = format!(
        "{{{}}} fragment f on Query{{system{{version}}}}",
        "...f ".repeat(100)
    );
    let answer = run(side).await?;
    assert!(answer["data"]["system"]["version"].is_string(), "{answer}");

    // Nesting counts through fragments, whether an operation uses them or not.
    let chain = |start: &str, links: usize| {
        let mut query = start.to_owned();
        for n in 0..links {
            query += &format!(" fragment f{n} on Query{{...f{}}}", n + 1);
        }
        query + &format!(" fragment f{links} on Query{{system{{version}}}}")
    };
    let answer = run(chain("{...f0}", 30)).await?;
    assert!(answer["data"]["system"]["version"].is_string(), "{answer}");
    for query in [
        chain("{...f0}", 5_000),
        chain("{system{version}}", 5_000),
        "{...a} fragment a on Query{...b ...b} fragment b on Query{...a ...a}".into(),
        format!("{{{}}}", "system{version} ".repeat(20_001)),
    ] {
        let answer = run(query).await?;
        assert_eq!(answer["data"], Value::Null);
        assert_eq!(
            answer["errors"][0]["extensions"]["code"], "QUERY_TOO_COMPLEX",
            "{answer}"
        );
    }
    server.stop().await
}

#[tokio::test]
async fn many_listings_are_refused_before_any_runs() -> Result<()> {
    let server = open().await?;
    let url = format!("http://{}/graphql", server.address);
    let client = reqwest::Client::new();
    let run = async |query: String, variables: Value| -> Result<Value> {
        let body = json!({"query":query,"variables":variables});
        Ok(client.post(&url).json(&body).send().await?.json().await?)
    };
    let listings = |count: usize, paging: &str| {
        let fields = (0..count)
            .map(|n| {
                format!("a{n}:findDocuments(search:{{type:\"lab/sprint\"}}{paging}){{items{{id}}}}")
            })
            .collect::<Vec<_>>();
        fields.join(" ")
    };
    let writes = (0..10_000)
        .map(|n| format!("c{n}:createEmptyDocument(documentType:\"lab/sprint\"){{id}} "))
        .collect::<String>();
    let refused = |answer: &Value| {
        assert_eq!(answer["data"], Value::Null);
        assert_eq!(
            answer["errors"][0]["extensions"]["code"], "QUERY_TOO_COMPLEX",
            "{answer}"
        );
    };
    refused(&run(format!("mutation{{{writes}}}"), json!({})).await?);
    refused(&run(format!("{{{}}}", listings(1_000, "")), json!({})).await?);
    // Each one looks at the channels of the peers.
    for field in [
        "syncHolds{documentId}",
        "peerAgreement(collectionId:\"drive.main.none\"){collectionId}",
    ] {
        let fields = |count| {
            (0..count)
                .map(|n| format!("a{n}:{field} "))
                .collect::<String>()
        };
        refused(&run(format!("{{{}}}", fields(1_000)), json!({})).await?);
        let few = run(format!("{{{}}}", fields(10)), json!({})).await?;
        assert_eq!(few["errors"], Value::Null, "{few}");
    }
    // The page size counts, as a literal, a variable or a default value.
    let page = |size: &str| listings(50, &format!(",paging:{size}"));
    refused(&run(format!("{{{}}}", page("{limit:10000}")), json!({})).await?);
    let query = format!("query($p:PagingInput){{{}}}", page("$p"));
    refused(&run(query.clone(), json!({"p":{"limit":10_000}})).await?);
    let query_limit = format!("query($n:Int=10000){{{}}}", page("{limit:$n}"));
    refused(&run(query_limit.clone(), json!({})).await?);

    // No document exists, so none of the refused fields ran.
    for (query, variables) in [
        (query, json!({"p":{"limit":10}})),
        (query_limit, json!({"n":10})),
        (format!("{{{}}}", listings(100, "")), json!({})),
        (
            format!("{{{}}}", listings(1, ",paging:{limit:10000}")),
            json!({}),
        ),
    ] {
        let answer = run(query, variables).await?;
        assert_eq!(answer["errors"], Value::Null);
        assert_eq!(answer["data"]["a0"]["items"], json!([]), "{answer}");
    }
    server.stop().await
}

#[tokio::test]
async fn large_values_may_not_be_repeated_without_end() -> Result<()> {
    let server = open().await?;
    let url = format!("http://{}/graphql", server.address);
    let client = reqwest::Client::new();
    let run = async |query: String, variables: Value| -> Result<Value> {
        let body = json!({"query":query,"variables":variables});
        Ok(client.post(&url).json(&body).send().await?.json().await?)
    };
    let refused = |answer: &Value| {
        assert_eq!(answer["data"], Value::Null);
        assert_eq!(
            answer["errors"][0]["extensions"]["code"], "QUERY_TOO_COMPLEX",
            "{}",
            answer["errors"]
        );
    };
    // Each field gets its own copy of the variable.
    let using = |count: usize| {
        let fields = (0..count)
            .map(|n| format!("a{n}:findDocuments(search:{{type:$t}}){{items{{id}}}} "))
            .collect::<String>();
        format!("query($t:String){{{fields}}}")
    };
    let large = json!({"t":"x".repeat(1_000_000)});
    refused(&run(using(100), large.clone()).await?);
    let answer = run(using(20), large.clone()).await?;
    assert_eq!(answer["data"]["a0"]["items"], json!([]));
    // Checking an operation copies its variables, even if it does not run.
    let operations = (0..100)
        .map(|n| {
            format!("query q{n}($t:String){{findDocuments(search:{{type:$t}}){{items{{id}}}}}} ")
        })
        .collect::<String>();
    refused(&run(operations, large).await?);

    // One long value is one token, many short ones are not.
    let list = format!(
        "{{findDocuments(search:{{type:[{}]}})}}",
        "1 ".repeat(1_000_001)
    );
    refused(&run(list, json!({})).await?);
    let long = format!(
        "{{findDocuments(search:{{type:\"{}\"}}){{items{{id}}}}}}",
        "1 ".repeat(1_000_001)
    );
    let answer = run(long, json!({})).await?;
    assert_eq!(answer["data"]["findDocuments"]["items"], json!([]));
    server.stop().await
}

#[tokio::test]
async fn introspection_costs_no_more_than_plain_fields() -> Result<()> {
    let server = open().await?;
    let nested = (0..9).fold("name".to_owned(), |inner, _| {
        format!("kind name ofType{{{inner}}}")
    });
    let query = format!(
        "{{__schema{{types{{fields(includeDeprecated:true){{name args{{type{{{nested}}}}}
        type{{{nested} fields{{name type{{{nested}}}}}}}}}}}}}}}"
    );
    for route in ["", "/r"] {
        let answer: Value = reqwest::Client::new()
            .post(format!("http://{}/graphql{route}", server.address))
            .json(&json!({"query":query}))
            .send()
            .await?
            .json()
            .await?;
        assert_eq!(answer["errors"], Value::Null);
        ensure!(answer["data"]["__schema"]["types"].is_array(), "{answer}");
    }
    server.stop().await
}

#[tokio::test]
async fn a_connection_has_a_limited_number_of_subscriptions() -> Result<()> {
    let mut host = Host::open(common::memory(ph_examples::registry()?)?);
    host.limits = std::sync::Arc::new(ph_api::Limits {
        max_subscriptions: 2,
        ..Default::default()
    });
    let server = ph_api::serve(Api::new(host)?, "127.0.0.1:0".parse()?).await?;
    let mut request =
        format!("ws://{}/graphql/subscriptions", server.address).into_client_request()?;
    request
        .headers_mut()
        .insert("sec-websocket-protocol", "graphql-transport-ws".parse()?);
    let (mut socket, _) = connect_async(request).await?;
    let subscribe = |id: &str, query: &str| {
        Message::text(json!({"id":id,"type":"subscribe","payload":{"query":query}}).to_string())
    };
    let changes = "subscription{documentChanges{type}}";
    socket
        .send(Message::text(json!({"type":"connection_init"}).to_string()))
        .await?;
    for id in ["1", "2", "3"] {
        socket.send(subscribe(id, changes)).await?;
    }
    let mut next = async |id: &str| -> Result<Value> {
        timeout(Duration::from_secs(2), async {
            loop {
                let frame = socket.next().await;
                let Some(Ok(Message::Text(text))) = frame else {
                    anyhow::bail!("socket closed");
                };
                let frame: Value = serde_json::from_str(&text)?;
                ensure!(frame["id"].is_null() || frame["id"] == id, "{frame}");
                if frame["id"] == id && frame["type"] == "next" {
                    return Ok(frame["payload"].clone());
                }
                if frame["type"] == "complete" {
                    continue;
                }
            }
        })
        .await?
    };
    let refused = next("3").await?;
    assert_eq!(
        refused["errors"][0]["extensions"]["code"],
        "TOO_MANY_SUBSCRIPTIONS"
    );
    drop(next);
    // A finished subscription frees its place.
    let complete = json!({"id":"1","type":"complete"}).to_string();
    socket.send(Message::text(complete)).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    socket.send(subscribe("4", "{system{version}}")).await?;
    loop {
        let Some(Ok(Message::Text(text))) = timeout(Duration::from_secs(2), socket.next()).await?
        else {
            anyhow::bail!("socket closed");
        };
        let frame: Value = serde_json::from_str(&text)?;
        if frame["id"] == "4" {
            assert!(frame["payload"]["data"]["system"]["version"].is_string());
            break;
        }
    }
    let pair = "subscription{a:documentChanges{type} b:documentChanges{type}}";
    let answer = websocket(&server.address.to_string(), pair).await?;
    assert_eq!(
        answer["errors"][0]["message"],
        "Anonymous Subscription must select only one top level field."
    );
    server.stop().await
}
