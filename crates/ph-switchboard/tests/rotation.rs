//! A server whose signing key and secrets key leaked, and a server that
//! trusted it. The guide "Replace a leaked key" has the same steps.
use anyhow::{Context, Result};
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Config as Node, Wallet, now};
use ph_switchboard::{
    Config, Switchboard,
    secrets::{HostKeys, Vault},
};
use serde_json::{Value, json};
use std::path::Path;

fn configuration(folder: &Path, admin: &str) -> Config {
    let mut config = Config::default();
    config.node.data_dir = folder.into();
    config.node.examples = true;
    config.server.port = 0;
    config.authorization.policy = AuthorizationPolicy::AdminOnly;
    config.authorization.admins = vec![admin.into()];
    config.authorization.require_authenticated_caller = true;
    config.workflow_runtime = Some(true);
    config
}
fn sign_in(node: &Node, wallet: &Wallet) -> Result<Value> {
    let (key, _) = node.identity()?;
    let proof = node.delegate(&key, wallet, 30)?;
    node.activate(&key, &proof)?;
    Ok(proof)
}
/// Send a GraphQL request as the server that has this key.
async fn send(server: &Switchboard, node: &Node, key: &AppKey, query: &str) -> Result<Value> {
    let address = &node.identity()?.1.address;
    let token = key.bearer(address, "eip155", 1, now(), 60, None)?;
    let request = reqwest::Client::new()
        .post(format!("{}/graphql", server.url()))
        .header("authorization", token)
        .json(&json!({"query":query}));
    let response = request.send().await?;
    if response.status() == 401 {
        return Ok(Value::Null);
    }
    let body: Value = response.error_for_status()?.json().await?;
    assert!(body["errors"].is_null(), "{body}");
    Ok(body["data"].clone())
}

#[tokio::test]
async fn a_leaked_server_gets_new_keys_and_its_old_identity_ends() -> Result<()> {
    let base = tempfile::tempdir()?;
    let wallet = Wallet::create(base.path().join("wallet.json"), "a password")?;
    let admin = wallet.address().to_string();
    let config = configuration(&base.path().join("leaked"), &admin);
    let peer = configuration(&base.path().join("peer"), &admin);
    let node = &config.node;
    let (old, _) = node.identity()?;
    let proof = sign_in(node, &wallet)?;
    node.credentials()?.grant_credential(&proof, now())?;
    peer.node.credentials()?.grant_credential(&proof, now())?;
    let peer_server = Switchboard::start(peer.clone()).await?;

    let server = Switchboard::start(config.clone()).await?;
    let create = "mutation{createEmptyDocument(documentType:\"lab/sprint\"){id}}";
    let ask = "{findDocuments(search:{type:\"lab/sprint\"}){items{id}}}";
    assert!(!send(&peer_server, node, &old, ask).await?.is_null());
    // The commands of the operator refuse a server that still runs.
    let busy = node.rotate_identity(false).await.unwrap_err();
    assert!(format!("{busy:#}").contains("stop the server"), "{busy:#}");
    assert!(node.stopped_store().await.is_err());
    send(&server, node, &old, create).await?;
    server.stop().await?;

    let secrets = node.data_dir.join("secrets.key");
    let leaked_secrets = std::fs::read(&secrets)?;
    let stopped = node.stopped_store().await?;
    let vault = Vault::load(
        stopped.store(),
        node.local_keys(),
        false,
        HostKeys::default(),
    )
    .await?;
    vault.set("provider", Some("private"), None).await?;
    let result = Vault::rotate(stopped.store(), node.local_keys(), HostKeys::default()).await?;
    assert!(!result.resumed && result.values == 1);
    stopped.close().await?;
    let rotation = node.rotate_identity(false).await?;
    assert_eq!(rotation.previous_app_key, old.did());
    assert_eq!(rotation.revoked_bindings, 1);
    assert_ne!(leaked_secrets, std::fs::read(&secrets)?);
    let kept = rotation.previous_credential.context("no old credential")?;
    assert_eq!(
        proof,
        serde_json::from_slice::<Value>(&std::fs::read(kept)?)?
    );

    // The new key needs a new credential, and the peer has to trust it.
    let (new, account) = node.identity()?;
    assert_ne!(account.address.to_lowercase(), admin.to_lowercase());
    let proof = sign_in(node, &wallet)?;
    node.credentials()?.grant_credential(&proof, now())?;
    assert!(send(&peer_server, node, &new, ask).await?.is_null());
    // The peer keeps the leaked key until its own operator revokes it.
    assert!(!send(&peer_server, node, &old, ask).await?.is_null());
    let trusted = peer.node.credentials()?;
    assert_eq!(trusted.invalidate(&admin, None, Some(old.did()))?, 1);
    trusted.grant_credential(&proof, now())?;
    assert!(send(&peer_server, node, &old, ask).await?.is_null());
    assert!(!send(&peer_server, node, &new, ask).await?.is_null());
    peer_server.stop().await?;

    // The server opens the values with the new key and signs with it.
    let server = Switchboard::start(config.clone()).await?;
    assert_eq!(server.app.runtime.key.did(), new.did());
    assert!(send(&server, node, &old, ask).await?.is_null());
    send(&server, node, &new, create).await?;
    let found = send(&server, node, &new, ask).await?;
    assert_eq!(found["findDocuments"]["items"].as_array().unwrap().len(), 2);
    server.stop().await?;
    let stopped = node.stopped_store().await?;
    let vault = Vault::load(
        stopped.store(),
        node.local_keys(),
        false,
        HostKeys::default(),
    )
    .await?;
    let value = vault.setting("provider").await?.context("lost value")?.1;
    assert_eq!(value.expose(), "private");
    stopped.close().await
}
