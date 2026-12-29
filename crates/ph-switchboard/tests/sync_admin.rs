//! Two servers share a drive with a document that one of them cannot open, and
//! an operator repairs it over GraphQL.
use anyhow::{Context, Result, ensure};
use ph_identity::AuthorizationPolicy;
use ph_runtime::{AppKey, Claims, Peer, Runtime, now};
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Propagation, system_models::DRIVE};
use ph_store::Commit;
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

    // Three clients know more than this server. The documents of one are lost.
    let store = b.app.runtime.store();
    let own = store.get("sync.channel", "request:office").await?;
    let mut batch = Commit::default();
    for id in ["broken", "laptop", "phone"] {
        let mut value = own.value.clone().context("no channel")?;
        value["id"] = json!(id);
        value["name"] = json!(id);
        value["role"] = json!("serve");
        value["olderCopy"] = json!({ "confirmed": 9 });
        if id != "broken" {
            value["set"] = Value::Null;
        }
        batch.put("sync.channel", format!("serve:{id}"), value);
    }
    store.commit(batch).await?;
    let accept = |drive: &str| format!(r#"mutation{{syncAcceptOlderCopy(driveId:"{drive}")}}"#);
    let refused = visitor.send(&accept(&hub.document_id)).await?;
    assert!(refused["errors"][0].is_object(), "{refused}");
    let answer = operator.send(&accept("other")).await?;
    assert_eq!(answer["data"]["syncAcceptOlderCopy"], 0, "{answer}");
    let answer = operator.send(&accept(&hub.document_id)).await?;
    let error = answer["errors"][0]["message"].as_str().unwrap_or_default();
    assert!(error.contains("serve:broken"), "{answer}");
    for (id, is_left) in [("broken", true), ("laptop", false), ("phone", false)] {
        let row = store.get("sync.channel", &format!("serve:{id}")).await?;
        let settled = &row.value.context("no channel")?["olderCopy"]["settled"];
        assert_eq!(settled.is_null(), is_left, "{id}");
    }
    b.stop().await?;
    a.stop().await
}

/// A server on the heap, because it is large and a test has a small stack.
fn start(config: &Config) -> impl Future<Output = Result<Box<Switchboard>>> {
    let config = Box::new(config.clone());
    Box::pin(async move { Ok(Box::new(Switchboard::start(*config).await?)) })
}
fn stop(server: Box<Switchboard>) -> impl Future<Output = Result<()>> {
    Box::pin(async move { server.stop().await })
}

/// Follow a drive with the MCP tool, end that, and follow it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_ends_the_connection_of_a_remote_drive() -> Result<()> {
    let folders = (tempfile::tempdir()?, tempfile::tempdir()?);
    let a = start(&config(folders.0.path(), true)).await?;
    let office = &a.app.runtime.client;
    let hub = office.create_named(DRIVE, "Hub").await?.key();
    let own = office.create_named(DRIVE, "In the settings").await?.key();
    let mut settings = Box::new(config(folders.1.path(), true));
    settings.server.inspection_admin = true;
    settings.authorization.policy = AuthorizationPolicy::DocumentPermissions;
    settings.authorization.admins = vec![OPERATOR.into()];
    settings.peers.push(Peer::new(
        "office",
        &format!("{}/graphql/r", a.url()),
        &own.document_id,
    ));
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
    let bearer = key.bearer(OPERATOR, "eip155", 1, now(), 3600, None)?;
    let operator = |server: &Switchboard| Operator {
        url: server.url(),
        bearer: Some(bearer.clone()),
    };
    let link = format!("{}/d/{}", a.url(), hub.document_id);
    let connect = async |server: &Switchboard| -> Result<Value> {
        let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
            "name":"addRemoteDrive","arguments":{"url":link}}});
        let answer: Value = reqwest::Client::new()
            .post(format!("{}/mcp", server.url()))
            .header("accept", "application/json, text/event-stream")
            .header("authorization", &bearer)
            .json(&body)
            .send()
            .await?
            .json()
            .await?;
        Ok(answer["result"].clone())
    };
    let disconnect = async |caller: Operator, drive: &str| {
        let query = format!(r#"mutation{{syncDisconnectRemoteDrive(driveId:"{drive}")}}"#);
        caller.send(&query).await
    };
    let followed = async |server: &Switchboard| -> Result<usize> {
        let found = operator(server)
            .send("{inspection{remotes{remoteName}}}")
            .await?;
        let remotes = found["data"]["inspection"]["remotes"].as_array();
        let names = remotes.into_iter().flatten().map(|r| &r["remoteName"]);
        let names = names.filter_map(Value::as_str);
        Ok(names.filter(|n| n.starts_with("remote-drive-")).count())
    };

    let b = start(&settings).await?;
    let connected = connect(&b).await?;
    ensure!(
        connected["structuredContent"]["driveId"] == hub.document_id.as_str(),
        "{connected}"
    );
    wait_for("the first copy", async || {
        named(&b.app.runtime.client, &hub, "Hub").await
    })
    .await?;
    assert_eq!(followed(&b).await?, 1);

    let id = &hub.document_id;
    let visitor = Operator {
        url: b.url(),
        bearer: None,
    };
    let refused = disconnect(visitor, id).await?;
    assert_eq!(refused["errors"][0]["extensions"]["code"], "FORBIDDEN");
    let unknown = disconnect(operator(&b), "unknown").await?;
    let code = &unknown["errors"][0]["extensions"]["code"];
    assert_eq!(code, "NOT_FOUND", "{unknown}");
    let configured = disconnect(operator(&b), &own.document_id).await?;
    let message = configured["errors"][0]["message"].as_str().unwrap();
    assert!(message.contains("`peers`"), "{configured}");
    let ended = disconnect(operator(&b), id).await?;
    assert_eq!(ended["data"]["syncDisconnectRemoteDrive"], true, "{ended}");
    assert_eq!(followed(&b).await?, 0);
    let again = disconnect(operator(&b), id).await?;
    assert!(again["errors"].is_array(), "{again}");

    // The drive of the settings still syncs, so an edit had time to come.
    let idle = async |server: &Switchboard, name: &str| {
        office.rename(&own, name).await?;
        wait_for("the drive of the settings", async || {
            named(&server.app.runtime.client, &own, name).await
        })
        .await
    };
    office.rename(&hub, "Renamed in the office").await?;
    let branch = &b.app.runtime.client;
    branch.create_named(DRIVE, "Another").await?;
    let file = branch.drive(&hub).create(DRIVE, "Made at B", None).await?;
    idle(&b, "One").await?;
    assert!(named(branch, &hub, "Hub").await?);
    stop(b).await?;

    let b = start(&settings).await?;
    assert_eq!(followed(&b).await?, 0);
    idle(&b, "Two").await?;
    assert!(named(&b.app.runtime.client, &hub, "Hub").await?);
    assert!(office.read().get(&file.key()).await?.is_none());

    // Both sides get what they missed.
    let connected = connect(&b).await?;
    ensure!(
        connected["structuredContent"]["driveId"] == id.as_str(),
        "{connected}"
    );
    let both = async |server: &Switchboard| {
        wait_for("the later edits", async || {
            let here = &server.app.runtime.client;
            Ok(named(here, &hub, "Renamed in the office").await?
                && named(office, &file.key(), "Made at B").await?)
        })
        .await
    };
    both(&b).await?;
    stop(b).await?;
    // The new channel continues after a restart.
    let b = start(&settings).await?;
    assert_eq!(followed(&b).await?, 1);
    office.rename(&hub, "Later").await?;
    wait_for("an edit after the restart", async || {
        named(&b.app.runtime.client, &hub, "Later").await
    })
    .await?;
    stop(b).await?;

    // A server that ends in the middle of a disconnection has the first step.
    let runtime = Box::pin(Runtime::open(settings.node.clone())).await?;
    let connections = "server.remote-drives";
    let ended = "server.remote-drives.ended";
    let record = runtime.store().get(connections, id).await?;
    let before = runtime.store().get(ended, id).await?;
    let mut half = Commit::default();
    half.guard(connections, id, record.revision)
        .delete(connections, id)
        .guard(ended, id, before.revision)
        .put(ended, id, record.value.context("no connection")?);
    runtime.store().commit(half).await?;
    runtime.close().await?;
    let b = start(&settings).await?;
    assert_eq!(followed(&b).await?, 0);

    // A link does not send the deletion of the local copy to the office.
    b.app
        .runtime
        .client
        .delete(&hub, Propagation::Orphan)
        .await?;
    let refused = connect(&b).await?;
    assert_eq!(refused["_meta"]["error"]["code"], "CONFLICT", "{refused}");
    idle(&b, "Three").await?;
    assert!(office.read().get(&hub).await?.is_some());
    stop(b).await?;
    stop(a).await
}
