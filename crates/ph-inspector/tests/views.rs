//! What the inspector shows about the channels and drives of a real exchange.
use anyhow::{Result, bail};
use ph_sdk::{Client, DocumentKey, Reactor, Registry, Subject, system_models};
use ph_sync::{Envelope, Page, Poll, Remote, Role, SyncManager, Touch, Touched, Transport};
use ph_wire::Fault;
use serde_json::{Value, json};
use std::time::Duration;

const TIME: Duration = Duration::from_secs(10);
const NAME: &str = "laptop";

fn app() -> Result<(Client, SyncManager)> {
    let mut registry = ph_examples::registry()?;
    registry.register(system_models::drive()?)?;
    let reactor = Reactor::memory(registry)?;
    Ok((reactor.clone().into(), SyncManager::new(reactor)))
}
/// The registry of a process that has only the drive model.
fn drives_only() -> Result<Registry> {
    let mut registry = Registry::new();
    registry.register(system_models::drive()?)?;
    Ok(registry)
}
fn code(error: &anyhow::Error) -> &str {
    Fault::of(error).map_or("", Fault::name)
}

/// A network without a connection.
struct Offline;
#[async_trait::async_trait]
impl Transport for Offline {
    async fn touch(&self, _: Touch) -> Result<Touched> {
        bail!("no route to host")
    }
    async fn poll(&self, _: Poll) -> Result<Page> {
        bail!("no route to host")
    }
    async fn push(&self, _: &[Envelope], _: Option<String>) -> Result<bool> {
        bail!("no route to host")
    }
}

#[tokio::test]
async fn a_synchronized_drive_is_connected_and_complete() -> Result<()> {
    let (host, server) = app()?;
    let hub = host.create_named(system_models::DRIVE, "Hub").await?.key();
    for name in ["Plan", "Review"] {
        let drive = host.drive(&hub);
        drive.create(ph_examples::SPRINT, name, None).await?;
    }
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    let peer = server.peer(Subject::default());
    sync.sync(&remote, &peer, TIME).await?;

    let channel = sync.load(Role::Request, NAME).await?;
    let last = channel.last_exchange_at.unwrap();
    let health = sync.health(NAME);
    let view = ph_inspector::remote(&channel, health.as_ref(), last + 250);
    let connection = &view["connection"];
    assert_eq!(connection["snapshot"]["state"], "connected");
    assert_eq!(connection["snapshot"]["failureCount"], 0);
    assert_eq!(connection["neverSucceeded"], false);
    assert_eq!(connection["stalenessMs"], 250);
    let inbox = &view["inboxCursor"];
    assert!(inbox["cursorOrdinal"].as_u64() > Some(0), "{inbox}");
    assert_eq!(inbox["cursorOrdinal"], inbox["liveLatestOrdinal"]);
    let empty = json!({"inbox":0,"outbox":0,"deadLetter":0});
    assert_eq!(view["mailboxDepths"], empty);
    // The exchanges succeed, but the other side has an older copy of its data.
    let mut older = serde_json::to_value(&channel)?;
    older["olderCopy"] = json!({"confirmed": 0});
    let view = ph_inspector::remote(&serde_json::from_value(older)?, health.as_ref(), last);
    let snapshot = &view["connection"]["snapshot"];
    assert_eq!(snapshot["state"], "error");
    assert_eq!(snapshot["failureCount"], 0);
    let error = snapshot["lastError"].as_str().unwrap_or_default();
    assert!(error.contains("ph-rs sync --channel"), "{error}");
    assert_eq!(ph_inspector::select(&[channel], NAME)?.name, NAME);

    client.create_named(system_models::DRIVE, "Second").await?;
    let [filter, _] = ph_inspector::drive_filters();
    let drives = client.read().find(&filter).await?;
    let first = ph_inspector::drives(drives.clone(), &Value::Null, &json!(1))?;
    let rest = ph_inspector::drives(drives, &first["nextCursor"], &json!(1))?;
    assert_eq!(rest["nextCursor"], Value::Null);
    let rows = [&first["results"][0], &rest["results"][0]];
    let row = rows.iter().find(|row| row["driveId"] == hub.document_id);
    let row = row.expect("the synchronized drive");
    assert_eq!(
        (&row["name"], &row["fileCount"]),
        (&json!("Hub"), &json!(2))
    );

    let drive = client.read().require(&hub).await?;
    let read = |key: DocumentKey| {
        let client = client.clone();
        async move { client.read().get(&key).await }
    };
    let registry = client.reactor().registry();
    let report = ph_inspector::integrity(&drive, &registry, read).await?;
    assert_eq!(report["checkedNodeCount"], 2);
    assert_eq!(report["missingDocuments"], json!([]));
    assert_eq!(report["unsupportedTypes"], json!([]));
    Ok(())
}

#[tokio::test]
async fn failures_name_the_remote_the_document_and_the_reason() -> Result<()> {
    let (host, _) = app()?;
    let hub = host.create_named(system_models::DRIVE, "Hub").await?.key();
    let store = host.reactor().store().clone();
    let reduced = Reactor::builder(drives_only()?).store(store).build()?;
    let server = SyncManager::new(reduced);
    let (client, sync) = app()?;
    let remote = Remote::drive(NAME, &hub.document_id);
    let peer = server.peer(Subject::default());
    sync.sync(&remote, &peer, TIME).await?;

    // The server has no model for this document.
    let drive = client.drive(&hub);
    let sprint = drive.create(ph_examples::SPRINT, "Plan", None).await?.key();
    sync.sync(&remote, &peer, TIME).await?;
    let served = server.load(Role::Serve, NAME).await?;
    let letters = ph_inspector::dead_letters(&served, &Value::Null, &Value::Null)?;
    let letter = &letters["results"][0];
    assert_eq!(letters["remoteName"], NAME);
    assert_eq!(letter["documentId"], sprint.document_id);
    assert_eq!(letter["errorType"], "MODEL_UNAVAILABLE");
    let view = ph_inspector::remote(&served, None, 0);
    assert_eq!(view["mailboxDepths"]["deadLetter"], 1);

    // This channel never reached its peer.
    let lost = Remote::drive("lost", &hub.document_id);
    assert!(sync.sync(&lost, &Offline, TIME).await.is_err());
    let channel = sync.load(Role::Request, "lost").await?;
    let health = sync.health("lost");
    let view = ph_inspector::remote(&channel, health.as_ref(), 0);
    let snapshot = &view["connection"]["snapshot"];
    assert_eq!(view["connection"]["neverSucceeded"], true);
    assert_eq!(snapshot["state"], "error");
    assert_eq!(snapshot["failureCount"], 1);
    assert_eq!(snapshot["lastError"], "no route to host");
    let view = ph_inspector::remote(&channel, None, 0);
    assert_eq!(view["connection"]["snapshot"]["state"], "disconnected");

    // A document that the caller may not read looks like an absent one.
    let drive = client.read().require(&hub).await?;
    let none = async |_| Ok(None);
    let report = ph_inspector::integrity(&drive, &drives_only()?, none).await?;
    let row = json!([{"id":sprint.document_id,"documentType":ph_examples::SPRINT}]);
    assert_eq!(report["missingDocuments"], row);
    assert_eq!(report["unsupportedTypes"], row);
    let plan = client.read().require(&sprint).await?;
    let refused = ph_inspector::integrity(&plan, &drives_only()?, none).await;
    assert_eq!(code(&refused.unwrap_err()), "BAD_USER_INPUT");

    // One name can belong to both directions.
    let both = [served, sync.load(Role::Request, NAME).await?];
    let refused = ph_inspector::select(&both, NAME).unwrap_err();
    assert_eq!(code(&refused), "BAD_USER_INPUT");
    assert_eq!(
        ph_inspector::select(&both, &both[1].storage_key())?.role,
        Role::Request
    );
    let refused = ph_inspector::select(&both, "other").unwrap_err();
    assert_eq!(code(&refused), "RemoteNotFoundError");
    let refused = ph_inspector::page(vec![], &Value::Null, &json!(0)).unwrap_err();
    assert_eq!(code(&refused), "BAD_USER_INPUT");
    Ok(())
}

#[tokio::test]
async fn a_damaged_document_drive_counts_what_it_cannot_read() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    registry.register(system_models::document_drive::model()?)?;
    let client: Client = Reactor::memory(registry)?.into();
    let kind = system_models::document_drive::ID;
    let key = client.create_named(kind, "Old").await?.key();
    let mut drive = client.read().require(&key).await?;
    drive.state["global"]["nodes"] = json!([
        {"id":"plan","kind":"file","documentType":ph_examples::SPRINT},
        {"id":"lost","kind":"file","documentType":"acme/unknown"},
        {"id":"untyped","kind":"file"},
        {"id":"folder","kind":"folder","name":"Archive"},
        {"id":"link","kind":"shortcut"},
        {"id":"half"},
        null,
    ]);
    let page = ph_inspector::drives(vec![drive.clone()], &Value::Null, &Value::Null)?;
    let row = &page["results"][0];
    assert_eq!(row["driveId"], key.document_id);
    assert_eq!(row["documentType"], kind);
    let counts = [
        "nodeCount",
        "fileCount",
        "folderCount",
        "otherNodeCount",
        "unreadableNodeCount",
    ];
    assert_eq!(
        counts.map(|name| row[name].as_u64().unwrap()),
        [7, 3, 1, 1, 2]
    );

    let none = async |_| Ok(None);
    let registry = client.reactor().registry();
    let report = ph_inspector::integrity(&drive, &registry, none).await?;
    assert_eq!(report["checkedNodeCount"], 3);
    assert_eq!(report["missingDocuments"].as_array().unwrap().len(), 3);
    let unsupported = json!([{"id":"lost","documentType":"acme/unknown"}]);
    assert_eq!(report["unsupportedTypes"], unsupported);
    Ok(())
}
