//! What an operator reads when the server cannot reach or satisfy a peer.
use crate::probe;
use anyhow::{Context, Result, ensure};
use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Claims, Peer, now};
use ph_sdk::system_models::DRIVE;
use ph_switchboard::{Config, Switchboard};
use probe::{Probe, until};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

const OPERATOR: &str = "0x0000000000000000000000000000000000001234";

fn config(folder: &Path) -> Config {
    let mut config = Config::default();
    config.node.data_dir = folder.into();
    config.node.examples = true;
    config.server.port = 0;
    config
}
/// The inspector's connection of the channel, once it has this state.
async fn connection(url: &str, bearer: &str, state: &str) -> Result<Value> {
    let query = r#"{inspection{remote(remoteName:"office"){connection{
        neverSucceeded stalenessMs snapshot}}}}"#;
    let mut last = Value::Null;
    for _ in 0..300 {
        let answer = reqwest::Client::new()
            .post(format!("{url}/graphql"))
            .header("authorization", bearer)
            .json(&json!({ "query": query }))
            .send()
            .await?;
        last = answer.json().await?;
        let found = &last["data"]["inspection"]["remote"]["connection"];
        if found["snapshot"]["state"] == state {
            return Ok(found.clone());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    anyhow::bail!("the peer is not {state}: {last}")
}

#[tokio::test]
async fn the_inspector_shows_a_failure_after_a_success() -> Result<()> {
    let folders = (tempfile::tempdir()?, tempfile::tempdir()?);
    let office = Switchboard::start(config(folders.0.path())).await?;
    let hub = office
        .app
        .runtime
        .client
        .create_named(DRIVE, "Hub")
        .await?
        .key();

    let mut settings = config(folders.1.path());
    settings.server.inspection_admin = true;
    settings.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    settings.authorization.admins = vec![OPERATOR.into()];
    let mut peer = Peer::new(
        "office",
        &format!("{}/graphql/r", office.url()),
        &hub.document_id,
    );
    peer.interval_ms = 50;
    settings.peers.push(peer);
    let key = AppKey::generate();
    let claims = Claims {
        address: OPERATOR.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    settings.node.credentials()?.grant(&claims, None)?;
    let branch = Switchboard::start(settings).await?;
    let bearer = key.bearer(OPERATOR, "eip155", 1, now(), 120, None)?;

    let healthy = connection(&branch.url(), &bearer, "connected").await?;
    assert_eq!(healthy["snapshot"]["failureCount"], 0);
    assert_eq!(healthy["snapshot"]["lastError"], Value::Null);
    office.stop().await?;

    let broken = connection(&branch.url(), &bearer, "error").await?;
    let snapshot = &broken["snapshot"];
    assert!(snapshot["failureCount"].as_u64() > Some(0), "{broken}");
    let time = |field: &str| snapshot[field].as_i64().context("no time");
    assert!(time("lastSuccessUtcMs")? > 0, "{broken}");
    assert!(
        time("lastFailureUtcMs")? >= time("lastSuccessUtcMs")?,
        "{broken}"
    );
    assert_eq!(broken["neverSucceeded"], false);
    assert_eq!(snapshot["requiresAuth"], false);
    let reason = snapshot["lastError"].as_str().context("no reason")?;
    assert!(!reason.is_empty());
    branch.stop().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_log_has_the_reason_of_a_refusal_without_the_token() -> Result<()> {
    // This peer repeats the credentials of the request in its answer.
    type Seen = Arc<Mutex<Option<String>>>;
    let seen = Seen::default();
    let refuse = |State(seen): State<Seen>, headers: HeaderMap| async move {
        let sent = headers["authorization"].to_str().unwrap_or_default();
        let token = sent.trim_start_matches("Bearer ").to_owned();
        let message = format!("Forbidden: no access with {sent} at http://a:b@c/r?jwt={token}");
        *seen.lock().unwrap() = Some(token);
        Json(json!({"errors":[{"message":message,"extensions":{"code":"FORBIDDEN"}}]}))
    };
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/graphql/r", socket.local_addr()?);
    let app = Router::new()
        .route("/graphql/r", post(refuse))
        .with_state(seen.clone());
    tokio::spawn(async move { axum::serve(socket, app).await });

    let mut probe = Probe::new()?;
    let mut peer = serde_json::to_value(Peer::new("office", &url, "hub"))?;
    peer["authenticated"] = json!(true);
    probe.settings["peers"] = json!([peer]);
    let server = probe.start()?;
    until("no log of the failure", || {
        server.log().contains("no access with")
    })
    .await
    .with_context(|| server.log())?;
    let log = server.log();
    let token = seen.lock().unwrap().clone().context("no request")?;
    ensure!(token.len() > 100, "no token: {token}");
    ensure!(!log.contains(&token), "the log has the token");
    ensure!(
        !log.contains(&token[..20]) && !log.contains("jwt="),
        "{log}"
    );
    ensure!(log.contains("FORBIDDEN: Forbidden: no access"), "{log}");
    server.kill()
}

/// The files below a folder.
fn files(folder: &Path) -> Result<Vec<PathBuf>> {
    let mut found = vec![];
    for entry in std::fs::read_dir(folder)? {
        let path = entry?.path();
        if path.is_dir() {
            found.extend(files(&path)?);
        } else {
            found.push(path);
        }
    }
    Ok(found)
}

#[tokio::test]
async fn the_inspector_shows_a_failed_transfer_until_the_file_arrives() -> Result<()> {
    const CONTENT: &[u8] = b"the private content";
    let folders = (tempfile::tempdir()?, tempfile::tempdir()?);
    let office = Switchboard::start(config(folders.0.path())).await?;
    let host = &office.app.runtime.client;
    let hub = host.create_named(DRIVE, "Hub").await?.key();
    let drive = host.drive(&hub);
    let document = drive.create(ph_examples::files::ID, "Notes", None).await?;
    let service = office.app.attachments.as_ref().context("no attachments")?;
    let user = host.reactor().subject();
    let options = ph_attachments::Options::new("plan.txt", "text/plain");
    let id = service.reserve(&user, options).await?.reservation_id;
    service.put(&user, &id, CONTENT.into()).await?;
    let digest = ph_attachments::hash(CONTENT);
    let input = json!({"name":"Plan","attachment":ph_attachments::reference(&digest)?});
    let add = ph_sdk::Action::new("ADD_FILE", input);
    host.apply(&document.key(), add).await?;
    // The server has the file, but its disk lost a part of it.
    let stored = files(&folders.0.path().join("attachments"))?;
    let stored = stored
        .iter()
        .find(|p| std::fs::read(p).is_ok_and(|b| b == CONTENT));
    let stored = stored.context("no stored file")?;
    std::fs::write(stored, "the")?;

    let mut settings = config(folders.1.path());
    settings.server.inspection_admin = true;
    settings.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    settings.authorization.admins = vec![OPERATOR.into()];
    let url = format!("{}/graphql/r", office.url());
    let mut peer = Peer::new("office", &url, &hub.document_id);
    peer.interval_ms = 50;
    settings.peers.push(peer);
    let key = AppKey::generate();
    let claims = Claims {
        address: OPERATOR.into(),
        app_key: key.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    settings.node.credentials()?.grant(&claims, None)?;
    let branch = Switchboard::start(settings).await?;
    let bearer = key.bearer(OPERATOR, "eip155", 1, now(), 3600, None)?;
    let ask = async |token: Option<&str>| -> Result<Value> {
        let query = "{inspection{failedTransfers{results{id remoteName documentId hash fileName
            direction reason attempts failedAtUtcMs nextAttemptUtcMs} nextCursor}
            attachmentInfo{failed lastError}}}";
        let mut request = reqwest::Client::new()
            .post(format!("{}/graphql", branch.url()))
            .json(&json!({ "query": query }));
        if let Some(token) = token {
            request = request.header("authorization", token);
        }
        Ok(request.send().await?.json().await?)
    };
    let shown = async |count: usize| -> Result<Value> {
        let mut last = Value::Null;
        for _ in 0..1200 {
            last = ask(Some(&bearer)).await?;
            let found = &last["data"]["inspection"];
            let rows = found["failedTransfers"]["results"].as_array();
            if rows.is_some_and(|rows| rows.len() == count) {
                return Ok(found.clone());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        anyhow::bail!("not {count} failed transfers: {last}")
    };
    let failed = shown(1).await?;
    let row = &failed["failedTransfers"]["results"][0];
    assert_eq!(row["remoteName"], "office");
    assert_eq!(row["documentId"], document.header.id);
    assert_eq!(row["hash"], digest);
    assert_eq!(row["direction"], "download");
    assert!(row["attempts"].as_u64() >= Some(1), "{row}");
    assert!(row["nextAttemptUtcMs"].as_f64() > row["failedAtUtcMs"].as_f64());
    let reason = row["reason"].as_str().context("no reason")?;
    assert!(reason.contains("HTTP 500"), "{reason}");
    assert!(!failed.to_string().contains("private content"));
    assert_eq!(failed["attachmentInfo"]["lastError"], row["reason"]);
    let denied = ask(None).await?;
    assert!(denied["errors"].is_array(), "{denied}");
    assert!(!denied.to_string().contains(&digest));

    let operations: Value = reqwest::Client::new()
        .get(format!("{}/operations", branch.url()))
        .header("authorization", &bearer)
        .send()
        .await?
        .json()
        .await?;
    assert_eq!(operations["failedTransfers"], 1);
    assert_eq!(operations["transfers"][0]["hash"], digest);

    // The next attempt of the server succeeds, and the row goes away.
    std::fs::write(stored, CONTENT)?;
    let healthy = shown(0).await?;
    assert_eq!(
        healthy["attachmentInfo"],
        json!({"failed":0,"lastError":null})
    );
    branch.stop().await?;
    office.stop().await
}
