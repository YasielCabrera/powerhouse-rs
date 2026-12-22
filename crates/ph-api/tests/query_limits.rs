//! Queries that ask for far more work than their size suggests.
use anyhow::{Result, ensure};
use futures::{SinkExt, StreamExt};
use ph_api::{Api, Host, Server, Value, json, sdk::Reactor};
use std::time::{Duration, Instant};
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
    let api = Api::new(Host::open(Reactor::memory(ph_examples::registry()?)?))?;
    ph_api::serve(api, "127.0.0.1:0".parse()?).await
}
async fn websocket(address: &str, query: &str) -> Result<Value> {
    let mut request = format!("ws://{address}/graphql/subscriptions").into_client_request()?;
    request
        .headers_mut()
        .insert("sec-websocket-protocol", "graphql-transport-ws".parse()?);
    let (mut socket, _) = connect_async(request).await?;
    let start = json!({"id":"1","type":"subscribe","payload":{"query":query}});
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
            let started = Instant::now();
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
            let (answer, health) = timeout(Duration::from_secs(1), async {
                tokio::try_join!(answer, health)
            })
            .await
            .map_err(|_| anyhow::anyhow!("{transport} with {levels} levels blocked"))??;
            ensure!(answer.contains(expected), "{transport}: {answer}");
            ensure!(started.elapsed() < Duration::from_secs(1));
            assert_eq!(health, 200);
        }
    }
    server.stop().await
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
