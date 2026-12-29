//! Accounts in a file that another process can change at any time.
use crate::common;
use anyhow::{Context, Result, ensure};
use futures::{SinkExt, StreamExt};
use ph_api::{Api, Host, Identity, Value, json, sdk::Client};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest, http::HeaderValue};

const BOB: &str = "0x000000000000000000000000000000000000bbbb";

fn now() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.unwrap_or_default().as_secs() as i64
}
fn claims(app: &AppKey) -> Claims {
    Claims {
        address: BOB.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    }
}
fn serve(file: &Path) -> Result<Api> {
    let reactor = common::memory(ph_examples::registry()?)?;
    let open = Authorization::new(AuthorizationPolicy::Open, [], false);
    Api::new(Host::new(reactor, open, Credentials::open_or_create(file)?))
}

/// The server checked the account for every document, and each check parsed
/// every account. That took some hundred times as long as this allows.
#[tokio::test]
async fn a_list_takes_as_long_for_an_account_as_for_anyone() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("credentials.json");
    let api = serve(&file)?;
    let app = AppKey::generate();
    api.host.credentials.grant(&claims(&app), None)?;
    let mut stored: Value = serde_json::from_slice(&fs::read(&file)?)?;
    let grants = stored["grants"].as_array_mut().context("no grants")?;
    for n in 1..=2000 {
        let mut grant = grants[0].clone();
        grant["address"] = json!(format!("0x{n:040x}"));
        grants.push(grant);
    }
    fs::write(&file, stored.to_string())?;
    let client = Client::new(api.host.reactor.clone());
    for n in 0..200 {
        let name = format!("File {n}");
        client.create_named(ph_examples::SPRINT, &name).await?;
    }

    let bearer = app.bearer(BOB, "eip155", 1, now(), 600, None)?;
    let account = api.host.authenticate(Some(&bearer))?;
    let query = format!(
        r#"{{findDocuments(search:{{type:"{}"}},paging:{{limit:200}}){{items{{id}}}}}}"#,
        ph_examples::SPRINT
    );
    // The fastest of several rounds, because other tests run meanwhile.
    let mut fastest = [Duration::MAX; 2];
    for _ in 0..8 {
        for (best, who) in fastest
            .iter_mut()
            .zip([Identity::default(), account.clone()])
        {
            let start = Instant::now();
            let found = api.execute("r", who, query.as_str()).await?;
            *best = start.elapsed().min(*best);
            let found = found.data.into_json()?;
            let items = found["findDocuments"]["items"].as_array();
            assert_eq!(items.map(Vec::len), Some(200));
        }
    }
    let [anonymous, signed_in] = fastest;
    assert!(signed_in < anonymous * 10, "{signed_in:?}, {anonymous:?}");
    Ok(())
}

#[tokio::test]
async fn a_lost_account_ends_its_requests_and_its_open_subscription() -> Result<()> {
    type Change = fn(&PathBuf, &Claims) -> Result<()>;
    let changes: [(&str, Change); 5] = [
        // As `ph-rs identity revoke`, which opens the file on its own.
        ("revoked", |file, who| {
            ensure!(Credentials::open_or_create(file)?.revoke(who)?);
            Ok(())
        }),
        ("expired", |file, who| {
            Ok(Credentials::open_or_create(file)?.grant(who, Some(now()))?)
        }),
        ("another key", |file, who| {
            let next = AppKey::generate();
            Credentials::open_or_create(file)?.replace_key(who, next.did())?;
            Ok(())
        }),
        ("missing", |file, _| Ok(fs::remove_file(file)?)),
        ("malformed", |file, _| Ok(fs::write(file, "{")?)),
    ];
    let http = reqwest::Client::new();
    let limit = Duration::from_secs(5);
    for (name, change) in changes {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("credentials.json");
        let api = serve(&file)?;
        let app = AppKey::generate();
        api.host.credentials.grant(&claims(&app), None)?;
        let token = app.bearer(BOB, "eip155", 1, now(), 600, None)?;
        let client = Client::new(api.host.reactor.clone());
        let server = ph_api::serve(api, "127.0.0.1:0".parse()?).await?;
        let url = format!("http://{}/graphql", server.address);
        let send = |path: &str, query: &str| {
            let request = http.post(format!("{url}{path}"));
            let request = request.header("authorization", &token);
            let request = request.header("accept", "text/event-stream, application/json");
            request.json(&json!({ "query": query })).send()
        };
        let list = r#"{findDocuments(search:{type:"lab/sprint"}){items{id}}}"#;
        ensure!(send("/r", list).await?.status().is_success(), "{name}");
        let query = "subscription{documentChanges{type}}";
        let events = send("/stream", query).await?.error_for_status()?;
        let mut events = events.bytes_stream();
        let mut address =
            format!("ws://{}/graphql/subscriptions", server.address).into_client_request()?;
        let protocol = HeaderValue::from_static("graphql-transport-ws");
        let headers = address.headers_mut();
        headers.insert("sec-websocket-protocol", protocol);
        headers.insert("authorization", token.parse()?);
        let (mut socket, _) = tokio_tungstenite::connect_async(address).await?;
        for message in [
            json!({"type": "connection_init"}),
            json!({"id": "1", "type": "subscribe", "payload": {"query": query}}),
            // The answer says that the subscription listens.
            json!({"type": "ping"}),
        ] {
            socket.send(Message::text(message.to_string())).await?;
        }
        let mut hear = async || {
            let next = tokio::time::timeout(limit, socket.next()).await?;
            anyhow::Ok(next.context("no close message")??)
        };
        while !hear().await?.to_string().contains("pong") {}
        client.create_named("lab/sprint", "Before").await?;
        while !hear().await?.to_string().contains("CREATED") {}
        let mut text = String::new();
        while !text.contains("CREATED") {
            let next = tokio::time::timeout(limit, events.next()).await?;
            text += std::str::from_utf8(&next.context("ended too early")??)?;
        }

        if name == "revoked" {
            // The server trusts its memory only when the file is a while old.
            while fs::metadata(&file)?.modified()?.elapsed()? < Duration::from_secs(4) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            ensure!(send("/r", list).await?.status().is_success());
        }
        change(&file, &claims(&app))?;
        let refused = send("/r", list).await?;
        assert!(!refused.status().is_success(), "{name}");
        client.create_named("lab/sprint", "After").await?;
        text.clear();
        while let Some(part) = tokio::time::timeout(limit, events.next()).await? {
            text += std::str::from_utf8(&part?)?;
        }
        assert!(text.contains("UNAUTHENTICATED"), "{name}: {text}");
        assert!(!text.contains("CREATED"), "{name}: {text}");
        // A socket ends without the event too.
        let close = loop {
            match hear().await? {
                Message::Close(close) => break close.context("no reason")?,
                other => assert!(!other.to_string().contains("CREATED"), "{name}"),
            }
        };
        assert_eq!(close.reason.as_str(), "credential-revoked", "{name}");
        server.stop().await?;
    }
    Ok(())
}
