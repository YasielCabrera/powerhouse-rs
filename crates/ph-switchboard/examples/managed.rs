//! Local disposable test host for authenticated protocol and browser tests.
//! The ephemeral bearer only travels over the test's private stdout pipe.
use anyhow::Result;
use ph_identity::AuthorizationPolicy;
use ph_switchboard::{Config, Switchboard, mcp};
use serde_json::json;
use std::io::{BufRead, Write};
#[tokio::main]
async fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut config = Config::default();
    config.node.examples = true;
    let samples = std::env::args().any(|v| v == "--sample-ops");
    config.analytics = samples.then_some(true);
    if samples {
        config.server.prefix = "/test".into();
    }
    config.server.port = 0;
    config.node.data_dir = dir.path().to_owned();
    config.authorization.policy = AuthorizationPolicy::AdminOnly;
    config.authorization.audience = Some("local-test".into());
    config.mcp = Some(mcp::Options {
        allow_writes: true,
        allow_delete: true,
        ..Default::default()
    });
    let (_, account) = config.node.identity()?;
    config.authorization.admins = vec![account.address.clone()];
    config.node.credentials()?.grant(&account, None)?;
    let guest = if std::env::args().any(|v| v == "--licensed") {
        use ph_runtime::{AppKey, Claims, now};
        config.apply_environment(|key| {
            key.starts_with("VETRA_")
                .then(|| std::env::var(key).ok())
                .flatten()
                .or_else(|| (key == "ACCESS").then(|| "licensed".into()))
        })?;
        let key = AppKey::generate();
        let address = "0x000000000000000000000000000000000000cafe";
        config.node.credentials()?.grant(
            &Claims {
                address: address.into(),
                app_key: key.did().into(),
                chain_id: 1,
                network_id: "eip155".into(),
                expires_at: None,
            },
            None,
        )?;
        Some(key.bearer(address, "eip155", 1, now(), 300, Some("local-test"))?)
    } else {
        None
    };
    let server = Switchboard::start(config).await?;
    let rt = &server.app.runtime;
    if samples {
        use ph_sync::{Filter, Manifest, Poll, Touch};
        let d = rt
            .client
            .create_named(
                ph_switchboard::sdk::system_models::DRIVE,
                "Quarterly planning",
            )
            .await?;
        rt.client
            .drive(&d.key())
            .create(ph_examples::SPRINT, "Plan", None)
            .await?;
        let sync = &server.app.api.host.sync;
        for (id, name, held) in [
            ("desk", "Design team", false),
            ("test-port", "Research laptop", true),
            ("analytics-test", "Reporting node", false),
        ] {
            let mut manifest = Manifest::new(1, None);
            if held {
                manifest.protocols.remove("signature");
                manifest.refresh()
            }
            let user = rt.reactor().subject();
            sync.touch(
                &user,
                Touch {
                    id: id.into(),
                    name: name.into(),
                    collection_id: format!("drive.main.{}", d.header.id),
                    filter: Filter::all("main"),
                    since_timestamp_utc_ms: "0".into(),
                    manifest: Some(manifest.clone()),
                },
            )
            .await?;
            let mut poll = Poll {
                channel_id: id.into(),
                outbox_ack: 0,
                outbox_latest: 0,
                manifest_revision: Some(manifest.revision),
                refusals: None,
            };
            let page = sync.poll(&user, poll.clone()).await?;
            let high = page
                .envelopes
                .iter()
                .flat_map(|e| e.rows())
                .map(|r| r.context.ordinal)
                .max()
                .unwrap_or(0);
            poll.outbox_ack = high;
            poll.outbox_latest = high;
            sync.poll(&user, poll).await?;
        }
    }
    let authorization = rt.bearer(300, Some("local-test"))?;
    println!(
        "{}",
        json!({"url":server.url(),"authorization":authorization,"guest":guest})
    );
    std::io::stdout().flush()?;
    for line in std::io::stdin().lock().lines() {
        match line?.as_str() {
            "revoke" => rt.credentials.revoke(&account)?,
            _ => break,
        };
        println!("ok");
        std::io::stdout().flush()?;
    }
    server.stop().await
}
