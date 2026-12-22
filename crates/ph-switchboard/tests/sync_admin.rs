//! Two servers share a drive with a document that one of them cannot open, and
//! an operator repairs it over GraphQL.
use anyhow::{Result, ensure};
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Claims, Peer, now};
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, system_models::DRIVE};
use ph_switchboard::{Config, Switchboard};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};

const OPERATOR: &str = "0x0000000000000000000000000000000000001234";

fn config(folder: &Path, examples: bool) -> Config {
    let mut config = Config::default();
    config.node.data_dir = folder.into();
    config.node.examples = examples;
    config.server.port = 0;
    config
}

struct Operator {
    url: String,
    bearer: Option<String>,
}
impl Operator {
    async fn send(&self, query: &str) -> Result<Value> {
        let mut request = reqwest::Client::new()
            .post(format!("{}/graphql", self.url))
            .json(&json!({ "query": query }));
        if let Some(bearer) = &self.bearer {
            request = request.header("authorization", bearer);
        }
        Ok(request.send().await?.json().await?)
    }
    /// The dead letters as `(id, documentId, errorType)`.
    async fn letters(&self) -> Result<Vec<(String, String, String)>> {
        let found = self
            .send(
                r#"{inspection{deadLetters(remoteName:"office"){
                    results{id documentId errorType}}}}"#,
            )
            .await?;
        let results = &found["data"]["inspection"]["deadLetters"]["results"];
        ensure!(results.is_array(), "{found}");
        let text = |v: &Value| v.as_str().unwrap().to_owned();
        Ok(results
            .as_array()
            .unwrap()
            .iter()
            .map(|d| {
                (
                    text(&d["id"]),
                    text(&d["documentId"]),
                    text(&d["errorType"]),
                )
            })
            .collect())
    }
    /// Runs a repair and returns the error message, if any.
    async fn repair(&self, field: &str, id: &str) -> Result<Option<String>> {
        let query = format!(r#"mutation{{{field}(remoteName:"office",id:"{id}")}}"#);
        let answer = self.send(&query).await?;
        let error = answer["errors"][0]["message"].as_str().map(str::to_owned);
        ensure!(error.is_some() || answer["data"][field] == true, "{answer}");
        Ok(error)
    }
}

async fn wait_for(what: &str, mut done: impl AsyncFnMut() -> Result<bool>) -> Result<()> {
    for _ in 0..200 {
        if done().await? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    anyhow::bail!("timed out: {what}")
}
async fn named(client: &Client, key: &DocumentKey, name: &str) -> Result<bool> {
    let found = client.read().get(key).await?;
    Ok(found.is_some_and(|d| d.header.name == name))
}
fn task(id: &str) -> Action {
    Action::new("ADD_TASK", json!({"id":id,"title":id}))
}

#[tokio::test]
async fn an_operator_repairs_a_document_while_the_drive_keeps_syncing() -> Result<()> {
    let folders = (tempfile::tempdir()?, tempfile::tempdir()?);
    let a = Switchboard::start(config(folders.0.path(), true)).await?;
    let office = &a.app.runtime.client;
    let hub = office.create_named(DRIVE, "Hub").await?.key();
    let child = office.drive(&hub).create(DRIVE, "Child", None).await?.key();

    let mut settings = config(folders.1.path(), false);
    settings.server.inspection_admin = true;
    settings.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    settings.authorization.admins = vec![OPERATOR.into()];
    let mut peer = Peer::new(
        "office",
        &format!("{}/graphql/r", a.url()),
        &hub.document_id,
    );
    peer.interval_ms = 50;
    settings.peers.push(peer);
    let key = AppKey::generate();
    settings.node.credentials()?.grant(
        &Claims {
            address: OPERATOR.into(),
            app_key: key.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        },
        None,
    )?;
    let b = Switchboard::start(settings).await?;
    let branch = &b.app.runtime.client;
    let operator = Operator {
        url: b.url(),
        bearer: Some(key.bearer(OPERATOR, "eip155", 1, now(), 120, None)?),
    };
    wait_for("the first copy", async || {
        named(branch, &child, "Child").await
    })
    .await?;

    // B has no model for these two documents.
    let mut sprints = vec![];
    for name in ["Kept", "Dropped"] {
        let drive = office.drive(&hub);
        let sprint = drive.create(ph_examples::SPRINT, name, None).await?.key();
        office.apply(&sprint, task("first")).await?;
        sprints.push(sprint);
    }
    wait_for("two dead letters", async || {
        Ok(operator.letters().await?.len() == 2)
    })
    .await?;
    office.rename(&child, "Child renamed").await?;
    office.rename(&hub, "Hub renamed").await?;
    wait_for("both renames", async || {
        Ok(named(branch, &child, "Child renamed").await?
            && named(branch, &hub, "Hub renamed").await?)
    })
    .await?;
    branch.rename(&child, "Named at B").await?;
    wait_for("a rename in the other direction", async || {
        named(office, &child, "Named at B").await
    })
    .await?;

    let letters = operator.letters().await?;
    assert!(
        letters
            .iter()
            .all(|(_, _, kind)| kind == "MODEL_UNAVAILABLE")
    );
    let letter = |key: &DocumentKey| {
        let found = letters.iter().find(|(_, id, _)| *id == key.document_id);
        found.unwrap().0.clone()
    };
    let (kept, dropped) = (letter(&sprints[0]), letter(&sprints[1]));
    let visitor = Operator {
        url: b.url(),
        bearer: None,
    };
    let refused = visitor.repair("syncClearDeadLetter", &kept).await?;
    assert!(refused.unwrap().to_uppercase().contains("FORBIDDEN"));
    let error = operator.repair("syncRequeueDeadLetter", &kept).await?;
    assert!(error.unwrap().contains("ModelUnavailable"));
    assert_eq!(operator.letters().await?.len(), 2);

    // The later edit can have arrived on its own. It cannot be applied without
    // the dropped creation, so it gets another dead letter.
    let mut next = Some(dropped);
    for _ in 0..3 {
        let Some(id) = next else { break };
        let error = operator.repair("syncClearDeadLetter", &id).await?;
        assert_eq!(error, None);
        let mut letters = operator.letters().await?.into_iter();
        next = letters
            .find(|(_, document, _)| *document == sprints[1].document_id)
            .map(|(id, _, _)| id);
    }
    let left = operator.letters().await?;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].1, sprints[0].document_id);

    // The same steps as a live package install.
    let reactor = branch.reactor();
    let previous = reactor.registry();
    let mut models = (*previous).clone();
    models.register(ph_examples::sprint()?)?;
    let mut update = reactor.model_update(&previous, false).await?;
    update.publish(Arc::new(models));
    drop(update);
    let error = operator.repair("syncRequeueDeadLetter", &kept).await?;
    assert_eq!(error, None);
    assert!(operator.letters().await?.is_empty());
    let sprint = branch.read().require(&sprints[0]).await?;
    assert_eq!(sprint.state[GLOBAL]["tasks"][0]["id"], "first");
    assert!(branch.read().get(&sprints[1]).await?.is_none());
    office.apply(&sprints[0], task("second")).await?;
    wait_for("an edit of the repaired document", async || {
        let sprint = branch.read().require(&sprints[0]).await?;
        Ok(sprint.state[GLOBAL]["tasks"].as_array().unwrap().len() == 2)
    })
    .await?;
    b.stop().await?;
    a.stop().await
}
