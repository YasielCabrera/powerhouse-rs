//! Accounts in a file that another process can change at any time.
use anyhow::{Context, Result, ensure};
use futures::StreamExt;
use ph_api::{Api, Host, Identity, Value, json, sdk::Client};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_reactor::Reactor;
use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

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
    let reactor = Reactor::memory(ph_examples::registry()?)?;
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
    assert!(signed_in < anonymous * 2, "{signed_in:?}, {anonymous:?}");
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
        let events = "subscription{documentChanges{type}}";
        let events = send("/stream", events).await?.error_for_status()?;
        let mut events = events.bytes_stream();
        client.create_named("lab/sprint", "Before").await?;
        let limit = Duration::from_secs(5);
        let mut text = String::new();
        while !text.contains("CREATED") {
            let next = tokio::time::timeout(limit, events.next()).await?;
            text += std::str::from_utf8(&next.context("ended too early")??)?;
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
        server.stop().await?;
    }
    Ok(())
}
