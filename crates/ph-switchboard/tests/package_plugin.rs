//! A host plugin adds its subgraph to the graph of the server, and decides by
//! the authorization settings of the server.
use anyhow::{Context, Result, ensure};
use ph_runtime::{AppKey, Claims, now};
use ph_switchboard::Config;
use serde_json::{Value, json};
#[path = "support/probe.rs"]
mod probe;
#[path = "support/socket.rs"]
mod socket;
use probe::{Probe, Server};
use socket::Socket;
use std::time::Duration;

const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";

/// A server with the plugin, and the headers of its administrator.
struct Site {
    server: Server,
    admin: [(&'static str, String); 1],
    probe: Probe,
}
impl Site {
    fn start(authorization: Value) -> Result<Self> {
        let mut probe = Probe::new()?;
        probe.package("@team/tunnel", &[("plugin", "tunnel")])?;
        probe.settings["authorization"] = authorization;
        let key = AppKey::generate();
        let claims = Claims {
            address: ADMIN.into(),
            app_key: key.did().into(),
            network_id: "eip155".into(),
            chain_id: 1,
            expires_at: None,
        };
        let mut config = Config::default();
        config.node.data_dir = probe.path("data");
        config.node.credentials()?.grant(&claims, None)?;
        let token = key.bearer(ADMIN, "eip155", 1, now(), 180, None)?;
        Ok(Self {
            server: probe.start()?,
            admin: [("authorization", token)],
            probe,
        })
    }
    async fn ask(&self, admin: bool, query: &str) -> Result<Value> {
        let headers = self.admin.each_ref().map(|(name, value)| (*name, &**value));
        let headers: &[_] = if admin { &headers } else { &[] };
        self.server.post(query, headers).await
    }
    async fn facts(&self, admin: bool) -> Result<Value> {
        let create = r#"mutation {Sprint {createDocument(name:"Plan") {id}}}"#;
        let answer = self.ask(admin, create).await?;
        let id = &answer["data"]["Sprint"]["createDocument"]["id"];
        ensure!(id.is_string(), "{answer}");
        let answer = self.ask(admin, &format!("{{facts(id:{id})}}")).await?;
        let text = answer["data"]["facts"].as_str();
        Ok(serde_json::from_str(
            text.with_context(|| answer.to_string())?,
        )?)
    }
}

#[tokio::test]
async fn an_open_host_serves_the_graph_of_a_plugin() -> Result<()> {
    let site = Site::start(json!({"policy": "OPEN", "protectedByDefault": false}))?;
    let answer = site.ask(false, "{tunnel}").await?;
    assert_eq!(answer, json!({"data": {"tunnel": "up"}}));

    let facts = site.facts(false).await?;
    let mut expected = json!({
        "policy": "OPEN",
        "admins": [],
        "defaultProtection": false,
        "identityResolved": true,
        "requireAuthenticatedCaller": false,
        "ready": false,
    });
    assert_eq!(facts["mounting"], expected);
    assert_eq!(facts["drives"], expected);
    expected["ready"] = true.into();
    assert_eq!(facts["request"], expected);
    assert_eq!(facts["canRead"], true);
    // The project of the server, not the folder of the package.
    let file = site.probe.path("powerhouse.config.json");
    assert_eq!(facts["configFile"], json!(file));

    let refused = facts["refused"].as_array().context("refused")?;
    let messages = [
        r#"The graph "other" is not supported by this host"#,
        "cannot register a core subgraph",
        "before onSubgraphsRegistering ends",
    ];
    ensure!(refused.len() == messages.len(), "{refused:?}");
    for (text, message) in refused.iter().zip(messages) {
        ensure!(
            text.as_str().is_some_and(|t| t.contains(message)),
            "{message}: {text}"
        );
    }
    site.server.stop()
}

#[tokio::test]
async fn a_plugin_reads_the_policy_of_a_protected_host() -> Result<()> {
    let site = Site::start(json!({
        "policy": "ADMIN_ONLY",
        "admins": [ADMIN],
        "protectedByDefault": true,
        "requireAuthenticatedCaller": true,
    }))?;
    // The host refuses a caller without a name before any resolver runs.
    let answer = site.ask(false, "{tunnel}").await?;
    assert_eq!(answer, json!({"error": "Authentication required"}));

    let answer = site.ask(true, "{tunnel}").await?;
    assert_eq!(answer, json!({"data": {"tunnel": "up"}}));
    let facts = site.facts(true).await?;
    let mut expected = json!({
        "policy": "ADMIN_ONLY",
        "admins": [ADMIN],
        "defaultProtection": true,
        "identityResolved": true,
        "requireAuthenticatedCaller": true,
        "ready": false,
    });
    assert_eq!(facts["mounting"], expected);
    expected["ready"] = true.into();
    assert_eq!(facts["request"], expected);
    assert_eq!(facts["canRead"], true);
    assert_eq!(facts["filter"], "all");
    site.server.stop()
}

#[tokio::test]
async fn a_client_that_leaves_does_not_stop_the_plugin() -> Result<()> {
    let site = Site::start(json!({"policy": "OPEN"}))?;
    let mut socket = Socket::open(site.server.url(), &[]).await?;
    socket.start("start", "subscription {tunnelStart}").await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    socket.complete("start").await?;
    // The server ends a process that does not answer for three seconds.
    tokio::time::sleep(Duration::from_millis(3500)).await;
    let answer = site.ask(false, "{tunnel}").await?;
    assert_eq!(answer, json!({"data": {"tunnel": "up"}}));
    site.server.stop()
}
