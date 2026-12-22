//! A client gets the message, the code and the other fields of an error that a
//! package throws, on every transport.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
#[path = "support/probe.rs"]
mod probe;
#[path = "support/socket.rs"]
mod socket;
use probe::Probe;
use socket::{Socket, events};

fn error(answer: &Value) -> Result<(String, Value)> {
    let error = &answer["errors"][0];
    let message = error["message"]
        .as_str()
        .with_context(|| answer.to_string())?;
    Ok((message.into(), error["extensions"].clone()))
}
fn query(input: &str) -> String {
    format!(r#"{{teamprobe(action:"raise",input:"{input}")}}"#)
}

#[tokio::test]
async fn an_error_of_a_package_keeps_its_fields_on_every_transport() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    let server = probe.start()?;
    for (input, message, extensions) in [
        (
            "budget",
            "Budget exceeded",
            json!({"code": "BUDGET_EXCEEDED", "limit": 5}),
        ),
        (
            "forbidden",
            "Forbidden: insufficient permissions no access here",
            json!({"code": "FORBIDDEN"}),
        ),
    ] {
        let expected = (message.to_owned(), extensions);
        let query = query(input);
        assert_eq!(error(&server.post(&query, &[]).await?)?, expected);
        let first = format!("subscription{query}");
        let later = first.replace("raise", "raiseLater");
        let mut socket = Socket::open(server.url(), &[]).await?;
        for query in [&query, &first, &later] {
            let sse = events(server.url(), &[], query).await?;
            assert_eq!(error(sse.last().context("event")?)?, expected);
            let id = query.as_str();
            socket.start(id, query).await?;
            let mut frame = socket.next(id).await?;
            if frame["payload"]["data"]["teamprobe"] == r#""first""# {
                frame = socket.next(id).await?;
            }
            // An error before the first event has a frame of its own.
            let payload = match frame["payload"].take() {
                Value::Array(errors) => json!({ "errors": errors }),
                payload => payload,
            };
            assert_eq!(error(&payload)?, expected);
        }
    }
    server.stop()
}

#[tokio::test]
async fn the_code_of_an_error_has_one_source() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    let server = probe.start()?;
    let ask = async |input: &str| error(&server.post(&query(input), &[]).await?);
    let internal = "INTERNAL_SERVER_ERROR";
    // Words in a message decide nothing.
    let (message, extensions) = ask("OWN").await?;
    assert_eq!(message, "FORBIDDEN is a word");
    assert_eq!(
        extensions,
        json!({"code": "OWN", "detail": "of the package"})
    );
    let (message, extensions) = ask("plain").await?;
    assert_eq!(message, "UNAUTHENTICATED and FORBIDDEN are words");
    assert_eq!(extensions, json!({"code": internal}));
    let (message, extensions) = ask("text").await?;
    assert_eq!(message, "only a text");
    assert_eq!(extensions["code"], internal);
    for code in ["FORBIDDEN", "UNAUTHENTICATED", "NOT_FOUND"] {
        assert_eq!(ask(code).await?.1["code"], code);
    }
    // These say something about the server or a sync session.
    for code in ["TIMEOUT", "SUBGRAPH_RETIRED", "MALFORMED_STORED_OPERATION"] {
        let extensions = ask(code).await?.1;
        assert_eq!(
            extensions,
            json!({"code": internal, "detail": "of the package"})
        );
    }
    // The error of a server service keeps the code of the server.
    let (message, extensions) = ask("missing").await?;
    assert_eq!(message, "Document not found: no-such-document");
    assert_eq!(extensions["code"], "NOT_FOUND");
    assert_eq!(ask("write").await?.1["code"], "FORBIDDEN");
    server.stop()
}

#[tokio::test]
async fn the_fields_of_an_error_are_small_and_have_no_secrets() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.package("@team/probe", &[("subgraph", "Probe")])?;
    probe.settings["extensionEnvironment"] = json!({"@team/probe": ["PROBE_SECRET"]});
    probe.env("PROBE_SECRET", "s3cret-of-the-package");
    let server = probe.start()?;
    let process = server.ask("probe", "process", "").await?;
    let ask = async |input: &str| error(&server.post(&query(input), &[]).await?);
    let (message, extensions) = ask("secret").await?;
    assert_eq!(message, "The key [PROBE_SECRET]");
    assert_eq!(
        extensions,
        json!({"code": "OWN", "list": [{"of [PROBE_SECRET]": "[PROBE_SECRET]"}]})
    );
    for input in ["large", "deep", "circular"] {
        assert_eq!(ask(input).await?.1, json!({"code": "OWN"}), "{input}");
    }
    ensure!(server.log().contains("more than 16384 characters"));
    ensure!(server.log().contains("are not JSON"));
    ensure!(
        server
            .log()
            .contains("the extensions of an error are left out")
    );
    ensure!(server.ask("probe", "process", "").await? == process);
    server.stop()
}
