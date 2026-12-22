//! Restart a server on the data of an earlier one, after a refused document
//! and after a model was removed.
use anyhow::Result;
use ph_sdk::{Client, Reactor, Subject};
use ph_switchboard::{Config, Switchboard};
use ph_sync::{Remote, Role, SyncManager};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};

const TIME: Duration = Duration::from_secs(10);

fn config(folder: &Path, examples: bool) -> Config {
    let mut cfg = Config::default();
    cfg.node.data_dir = folder.into();
    cfg.node.examples = examples;
    cfg.server.port = 0;
    cfg
}
async fn text(url: &str, route: &str) -> Result<String> {
    let response = reqwest::get(format!("{url}/{route}")).await?;
    Ok(response.error_for_status()?.text().await?)
}
async fn graphql(url: &str, query: &str) -> Result<Value> {
    let request = reqwest::Client::new()
        .post(format!("{url}/graphql"))
        .json(&json!({ "query": query }));
    Ok(request.send().await?.json().await?)
}

#[tokio::test]
async fn a_server_without_a_used_model_serves_its_documents_read_only() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let sb = Switchboard::start(config(folder.path(), true)).await?;
    let created = graphql(
        &sb.url(),
        r#"mutation{Sprint{createDocument(name:"Release",slug:"release"){id}}}"#,
    )
    .await?;
    let id = created["data"]["Sprint"]["createDocument"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    sb.stop().await?;

    let sb = Switchboard::start(config(folder.path(), false)).await?;
    let url = sb.url();
    assert_eq!(text(&url, "health").await?, "OK");
    assert_eq!(
        text(&url, "ready").await?,
        "OK\nread only, model not installed: lab/sprint v1"
    );
    let query = r#"{document(idOrSlug:"release"){document{id name state}}}"#;
    let read = graphql(&url, query).await?;
    let document = &read["data"]["document"]["document"];
    assert_eq!(
        (&document["id"], &document["name"]),
        (&json!(id), &json!("Release"))
    );
    assert_eq!(document["state"]["global"]["tasks"], json!([]));
    let rename = format!(r#"mutation{{renameDocument(documentIdentifier:"{id}",name:"x"){{id}}}}"#);
    let refused = graphql(&url, &rename).await?.to_string();
    assert!(
        refused.contains("ModelUnavailable: lab/sprint v1"),
        "{refused}"
    );
    let other = r#"mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}"#;
    let other = graphql(&url, other).await?;
    assert!(
        other["data"]["createEmptyDocument"]["id"].is_string(),
        "{other}"
    );
    sb.stop().await?;

    let mut strict = config(folder.path(), false);
    strict.node.strict_models = true;
    let error = Switchboard::start(strict).await.err().expect("refusal");
    assert!(
        format!("{error:#}").contains("ModelUnavailable"),
        "{error:#}"
    );

    let sb = Switchboard::start(config(folder.path(), true)).await?;
    assert_eq!(text(&sb.url(), "ready").await?, "OK");
    let renamed = graphql(&sb.url(), &rename).await?;
    assert_eq!(renamed["data"]["renameDocument"]["id"], id, "{renamed}");
    sb.stop().await
}

#[tokio::test]
async fn a_server_restarts_with_a_page_that_it_cannot_apply() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let peer = || -> Result<(Client, SyncManager)> {
        let mut registry = ph_examples::registry()?;
        ph_sdk::system_models::register(&mut registry)?;
        let reactor = Reactor::memory(registry)?;
        Ok((reactor.clone().into(), SyncManager::new(reactor)))
    };
    let sb = Switchboard::start(config(folder.path(), false)).await?;
    let host = &sb.app.runtime.client;
    let kind = ph_sdk::system_models::DRIVE;
    let hub = host.create_named(kind, "Hub").await?.key();
    let other = host.create_named(kind, "Other").await?.key();
    let (client, a) = peer()?;
    let (second, b) = peer()?;
    let refused = Remote::drive("refused", &hub.document_id);
    let healthy = Remote::drive("healthy", &other.document_id);
    let server = sb.app.api.host.sync.peer(Subject::default());
    a.sync(&refused, &server, TIME).await?;
    b.sync(&healthy, &server, TIME).await?;
    let sprint = client
        .drive(&hub)
        .create(ph_examples::SPRINT, "Unknown here", None)
        .await?;
    a.sync(&refused, &server, TIME).await?;
    sb.stop().await?;

    let sb = Switchboard::start(config(folder.path(), false)).await?;
    assert_eq!(text(&sb.url(), "health").await?, "OK");
    let sync = &sb.app.api.host.sync;
    let letters = sync.load(Role::Serve, "refused").await?.dead_letters;
    assert_eq!(letters.len(), 1);
    assert_eq!(letters[0].document_id, sprint.header.id);
    assert!(letters[0].error.contains("ModelUnavailable"));
    client.rename(&hub, "Also synced").await?;
    a.sync(&refused, &sync.peer(Subject::default()), TIME)
        .await?;
    second.rename(&other, "Still synced").await?;
    b.sync(&healthy, &sync.peer(Subject::default()), TIME)
        .await?;
    let host = &sb.app.runtime.client;
    assert_eq!(
        host.read().require(&other).await?.header.name,
        "Still synced"
    );
    assert_eq!(host.read().require(&hub).await?.header.name, "Also synced");
    sb.stop().await
}
