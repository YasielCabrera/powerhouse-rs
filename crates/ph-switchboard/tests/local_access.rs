//! The access settings for a server on a private computer: the first account
//! becomes its owner, and confirmed credentials outlast an outage of Renown.
use anyhow::Result;
use ph_identity::{AuthorizationPolicy, Wallet};
use ph_runtime::{AppKey, IdentityStore, Renown, now};
use ph_switchboard::{Config, Switchboard};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Account {
    key: AppKey,
    address: String,
    credential: Value,
}
impl Account {
    fn new() -> Result<Self> {
        let folder = tempfile::tempdir()?;
        let wallet = Wallet::create(folder.path().join("wallet.json"), "password")?;
        let key = AppKey::generate();
        Ok(Self {
            credential: wallet.delegate(key.did(), "test", 1, 7)?,
            address: wallet.address(),
            key,
        })
    }
    /// The status of a query, and how many documents the caller finds.
    async fn query(&self, server: &Switchboard) -> Result<(u16, Option<usize>)> {
        let token = self
            .key
            .bearer(&self.address, "eip155", 1, now(), 3600, None)?;
        let search = r#"{findDocuments(search:{type:"powerhouse/reactor-drive"}){items{id}}}"#;
        let request = reqwest::Client::new()
            .post(format!("{}/graphql", server.url()))
            .header("authorization", token)
            .json(&json!({ "query": search }));
        let response = request.send().await?;
        let status = response.status().as_u16();
        let body: Value = response.json().await.unwrap_or_default();
        let items = body["data"]["findDocuments"]["items"].as_array();
        Ok((status, items.map(Vec::len)))
    }
}

/// A Renown service that knows these credentials. `None` hangs up.
type Known = Arc<Mutex<Option<Vec<Value>>>>;
async fn renown(accounts: &[&Account]) -> Result<(Renown, Known)> {
    let proofs = accounts.iter().map(|a| a.credential.clone()).collect();
    let known: Known = Arc::new(Mutex::new(Some(proofs)));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", socket.local_addr()?);
    let current = known.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = socket.accept().await {
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                match stream.read_u8().await {
                    Ok(byte) => request.push(byte),
                    Err(_) => break,
                }
            }
            let request = String::from_utf8_lossy(&request).replace("%3A", ":");
            let Some(proofs) = current.lock().unwrap().clone() else {
                continue;
            };
            let found = proofs.into_iter().find(|proof| {
                let app = proof["credentialSubject"]["id"].as_str();
                app.is_some_and(|did| request.contains(did))
            });
            let (status, body) = match found {
                Some(proof) => ("200 OK", json!({ "credential": proof })),
                None => ("404 Not Found", json!({"error":"no credential"})),
            };
            let body = body.to_string();
            let answer = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(answer.as_bytes()).await;
        }
    });
    // Ask at every request.
    let service = json!({"source":"rest","url":url,"cacheTtlMs":0});
    Ok((serde_json::from_value(service)?, known))
}
/// Both places of an identity. A store needs a key that is there already.
const FORMS: [IdentityStore; 2] = [IdentityStore::File, IdentityStore::Store];
fn config(folder: &Path, service: &Renown, form: IdentityStore) -> Config {
    let mut config = Config::default();
    AppKey::open_or_create(folder.join("app-key.der")).unwrap();
    config.node.identity_store = form;
    config.node.data_dir = folder.into();
    config.node.renown = Some(service.clone());
    config.server.port = 0;
    config.authorization.policy = AuthorizationPolicy::AdminOnly;
    config
}

#[tokio::test]
async fn the_first_verified_account_owns_a_local_server_for_good() -> Result<()> {
    for form in FORMS {
        Box::pin(owns_a_server(form)).await?;
    }
    Ok(())
}
async fn owns_a_server(form: IdentityStore) -> Result<()> {
    let folder = tempfile::tempdir()?;
    let (owner, second, unknown) = (Account::new()?, Account::new()?, Account::new()?);
    let (service, _) = renown(&[&owner, &second]).await?;
    let claimed = || {
        let mut config = config(folder.path(), &service, form);
        config.authorization.owner_claim = true;
        config
    };
    let without = config(folder.path(), &service, form);
    let error = Switchboard::start(without).await.err().expect("refusal");
    assert!(error.to_string().contains("administrator"), "{error:#}");

    let server = Switchboard::start(claimed()).await?;
    let kind = ph_sdk::system_models::DRIVE;
    server.app.runtime.client.create_named(kind, "Home").await?;
    // Neither a caller without a token nor an unproven account can claim it.
    reqwest::get(format!("{}/health", server.url())).await?;
    assert_ne!(unknown.query(&server).await?, (200, Some(1)));
    assert!(!folder.path().join("owner.json").exists());
    assert_eq!(owner.query(&server).await?, (200, Some(1)));
    assert_ne!(second.query(&server).await?, (200, Some(1)));
    server.stop().await?;

    // The other account comes first after the restart, and changes nothing.
    let server = Switchboard::start(claimed()).await?;
    assert_ne!(second.query(&server).await?, (200, Some(1)));
    assert_eq!(owner.query(&server).await?, (200, Some(1)));
    server.stop().await?;

    // An administrator in the settings always wins over the recorded owner.
    let mut named = claimed();
    named.authorization.admins = vec![second.address.clone()];
    let server = Switchboard::start(named).await?;
    assert_ne!(owner.query(&server).await?, (200, Some(1)));
    assert_eq!(second.query(&server).await?, (200, Some(1)));
    server.stop().await
}

#[tokio::test]
async fn two_first_accounts_at_the_same_time_give_one_owner() -> Result<()> {
    for form in FORMS {
        Box::pin(first_accounts(form)).await?;
    }
    Ok(())
}
async fn first_accounts(form: IdentityStore) -> Result<()> {
    let folder = tempfile::tempdir()?;
    let (a, b) = (Account::new()?, Account::new()?);
    let (service, _) = renown(&[&a, &b]).await?;
    let mut config = config(folder.path(), &service, form);
    config.authorization.owner_claim = true;
    let server = Switchboard::start(config).await?;
    let kind = ph_sdk::system_models::DRIVE;
    server.app.runtime.client.create_named(kind, "Home").await?;
    tokio::try_join!(a.query(&server), b.query(&server))?;
    let owners = [a.query(&server).await?, b.query(&server).await?];
    let count = owners.iter().filter(|seen| seen.1 == Some(1)).count();
    assert_eq!(count, 1, "{owners:?}");
    server.stop().await
}

#[tokio::test]
async fn a_kept_credential_works_offline_until_the_service_refuses_it() -> Result<()> {
    for form in FORMS {
        Box::pin(works_offline(form)).await?;
    }
    Ok(())
}
async fn works_offline(form: IdentityStore) -> Result<()> {
    let folder = tempfile::tempdir()?;
    let account = Account::new()?;
    let (service, known) = renown(&[&account]).await?;
    let start = |offline: bool| {
        let mut config = config(folder.path(), &service, form);
        config.authorization.admins = vec![account.address.clone()];
        config.authorization.offline_credentials = offline;
        Switchboard::start(config)
    };
    let server = start(true).await?;
    assert_eq!(account.query(&server).await?.0, 200);
    let proofs = known.lock().unwrap().take();
    assert_eq!(account.query(&server).await?.0, 200);
    server.stop().await?;
    // Also when the server starts without a network.
    let server = start(true).await?;
    assert_eq!(account.query(&server).await?.0, 200);
    // The wallet revoked the login, and the service is back.
    *known.lock().unwrap() = Some(Vec::new());
    assert_ne!(account.query(&server).await?.0, 200);
    known.lock().unwrap().take();
    assert_ne!(account.query(&server).await?.0, 200);
    server.stop().await?;

    // Off again, the server forgets what it kept, and an outage refuses all.
    *known.lock().unwrap() = proofs;
    let server = start(true).await?;
    assert_eq!(account.query(&server).await?.0, 200);
    server.stop().await?;
    known.lock().unwrap().take();
    for offline in [false, true] {
        let server = start(offline).await?;
        assert_ne!(account.query(&server).await?.0, 200);
        server.stop().await?;
    }
    Ok(())
}
