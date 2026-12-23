//! Which bearer tokens a server accepts from a trusted account.
use anyhow::Result;
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::{Config, Switchboard};
use reqwest::Client;
use serde_json::{Value, json};

const ADMIN: &str = "0x0000000000000000000000000000000000001234";
const DAY: u64 = 24 * 60 * 60;

/// A server that trusts the account and lets nobody else in.
async fn server(key: &AppKey, change: impl FnOnce(&mut Config)) -> Result<Switchboard> {
    let mut config = Config::default();
    config.node.memory = true;
    config.server.port = 0;
    config.authorization.policy = AuthorizationPolicy::AdminOnly;
    config.authorization.admins = vec![ADMIN.into()];
    config.authorization.require_authenticated_caller = true;
    change(&mut config);
    let server = Switchboard::start(config).await?;
    let account = Claims {
        address: ADMIN.into(),
        chain_id: 1,
        network_id: "eip155".into(),
        app_key: key.did().into(),
        expires_at: None,
    };
    server.app.api.host.credentials.grant(&account, None)?;
    Ok(server)
}
fn token(key: &AppKey, seconds: u64, audience: Option<&str>) -> String {
    key.bearer(ADMIN, "eip155", 1, now(), seconds, audience)
        .unwrap()
}
async fn accepts(server: &Switchboard, token: &str) -> Result<bool> {
    let query = json!({"query":"{findDocuments(search:{type:\"none\"}){items{id}}}"});
    let request = Client::new()
        .post(format!("{}/graphql", server.url()))
        .json(&query);
    let response = request.header("authorization", token).send().await?;
    if response.status().is_success() {
        let body: Value = response.json().await?;
        assert!(body["errors"].is_null(), "{body}");
        return Ok(true);
    }
    assert_eq!(response.status(), 401);
    Ok(false)
}

#[tokio::test]
async fn a_token_for_one_server_does_not_open_another() -> Result<()> {
    let key = AppKey::generate();
    let public = |address: &'static str, prefix: &'static str| {
        server(&key, move |config| {
            config.server.public_url = Some(address.into());
            config.server.prefix = prefix.into();
        })
    };
    let a = public("https://a.example.org", "").await?;
    let b = public("https://b.example.org", "").await?;
    let team = public("https://a.example.org", "/team").await?;
    // Connect names the address of the channel in its links to a server.
    for (audience, owner) in [
        ("https://a.example.org/graphql/r", &a),
        ("https://b.example.org/graphql/r", &b),
        ("https://a.example.org/team/graphql/r", &team),
    ] {
        let token = token(&key, 600, Some(audience));
        for server in [&a, &b, &team] {
            let own = server.url() == owner.url();
            assert_eq!(accepts(server, &token).await?, own, "{audience}");
        }
    }
    // Stock clients name no audience for GraphQL and synchronization.
    for server in [&a, &b, &team] {
        assert!(accepts(server, &token(&key, 10, None)).await?);
    }

    let named = |name: &'static str| {
        server(&key, move |config| {
            config.authorization.audience = Some(name.into());
        })
    };
    let [c, d] = [named("server-c").await?, named("server-d").await?];
    let for_c = token(&key, 60, Some("server-c"));
    assert!(accepts(&c, &for_c).await?);
    assert!(!accepts(&d, &for_c).await?);
    assert!(!accepts(&c, &token(&key, 60, None)).await?);
    // A server that does not know its own name cannot be the one it means.
    let unnamed = server(&key, |_| ()).await?;
    assert!(!accepts(&unnamed, &for_c).await?);
    for server in [a, b, team, c, d, unnamed] {
        server.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_token_needs_an_end_within_the_limit() -> Result<()> {
    let key = AppKey::generate();
    let default = server(&key, |_| ()).await?;
    // Connect asks for 10 seconds or 10 minutes, and the TypeScript CLI for a week.
    for seconds in [10, 600, 7 * DAY] {
        assert!(accepts(&default, &token(&key, seconds, None)).await?);
    }
    assert!(!accepts(&default, &token(&key, 8 * DAY, None)).await?);
    // The Renown SDK made this token. It has no end time.
    let fixture: Value =
        serde_json::from_str(include_str!("../../ph-identity/tests/fixtures/renown.json"))?;
    let undated = fixture["undated"].as_str().unwrap();
    let error = default.app.api.host.authenticate(Some(undated)).err();
    assert_eq!(error.unwrap().to_string(), "the token has no end time");
    assert!(!accepts(&default, undated).await?);
    default.stop().await?;

    let long = server(&key, |config| {
        config.authorization.max_token_seconds = (30 * DAY) as u32;
    })
    .await?;
    assert!(accepts(&long, &token(&key, 30 * DAY, None)).await?);
    assert!(!accepts(&long, undated).await?);
    long.stop().await
}
