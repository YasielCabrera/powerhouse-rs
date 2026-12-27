//! A server whose store moved to another one.
use crate::limits::memory;
use anyhow::Result;
use ph_switchboard::{Switchboard, moving};
use reqwest::{Client, Method};
use serde_json::{Value, json};

const NEW: &str = "https://new.example";

struct Asked<'a>(&'a Switchboard);
impl Asked<'_> {
    async fn send(&self, method: Method, path: &str, body: Value) -> Result<(u16, Value)> {
        let url = format!("{}{path}", self.0.url());
        let answer = Client::new()
            .request(method, url)
            .json(&body)
            .send()
            .await?;
        let status = answer.status().as_u16();
        Ok((status, answer.json().await.unwrap_or_default()))
    }
    async fn query(&self, path: &str, query: &str) -> Result<(u16, Value)> {
        self.send(Method::POST, path, json!({"query": query})).await
    }
}
const CREATE: &str = r#"mutation { Sprint { createDocument(name: "Release") { id } } }"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moved_server_reads_and_names_the_new_one() -> Result<()> {
    let server = Switchboard::start(memory()).await?;
    let asked = Asked(&server);
    let (status, made) = asked.query("/graphql", CREATE).await?;
    assert_eq!(status, 200);
    let id = &made["data"]["Sprint"]["createDocument"]["id"];
    let reactor = server.app.runtime.reactor();
    moving::close(reactor, NEW, "one", None).await?;
    // The same command runs again, and another one does not take over.
    moving::close(reactor, NEW, "one", None).await?;
    assert!(moving::close(reactor, NEW, "two", None).await.is_err());

    let moved = |(status, body): (u16, Value), expected: u16| {
        let error = &body["errors"][0]["extensions"];
        assert_eq!(status, expected, "{body}");
        assert_eq!(error["code"], "STORE_MOVED", "{body}");
        assert_eq!(error["movedTo"], NEW, "{body}");
    };
    moved(asked.query("/graphql", CREATE).await?, 421);
    let upload = json!({"fileName": "a", "mimeType": "text/plain"});
    let path = "/attachments/reservations";
    moved(asked.send(Method::POST, path, upload).await?, 421);
    // A peer of TypeScript gives its edits up after a status below 500.
    let push = r#"mutation { pushSyncEnvelopes(envelopes: []) }"#;
    moved(asked.query("/graphql/r", push).await?, 503);

    let read = format!("{{ document(identifier: {id}) {{ document {{ name }} }} }}");
    let (status, found) = asked.query("/graphql", &read).await?;
    assert_eq!(status, 200);
    assert_eq!(found["data"]["document"]["document"]["name"], "Release");
    let ready = Client::new().get(format!("{}/ready", server.url())).send();
    assert_eq!(ready.await?.status(), 200);
    // Only an administrator sees or changes the state, also in an open server.
    let order = json!({"id": "one"});
    let (status, _) = asked.send(Method::DELETE, moving::PATH, order).await?;
    assert_eq!(status, 403);

    assert!(moving::reopen(reactor, "two").await.is_err());
    moving::reopen(reactor, "one").await?;
    assert_eq!(asked.query("/graphql", CREATE).await?.0, 200);
    server.stop().await
}

#[test]
fn an_address_for_clients_has_no_secret_and_no_page() {
    for (address, good) in [
        ("https://docs.example.org", true),
        ("http://127.0.0.1:4001/base", true),
        ("https://name:word@docs.example.org", false),
        ("https://docs.example.org/?token=1", false),
        ("https://docs.example.org\nx", false),
        ("javascript:alert(1)", false),
        ("https://", false),
    ] {
        assert_eq!(moving::is_address(address), good, "{address}");
    }
}
