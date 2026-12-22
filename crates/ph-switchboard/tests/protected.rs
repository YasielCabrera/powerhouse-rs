use anyhow::Result;
use ph_switchboard::{
    Config, Switchboard,
    runtime::{Config as Node, Peer, Runtime},
    sdk::{self, AUTH, Action, Creation, DocumentKey, GLOBAL, Subject, system_models},
};
use ph_sync::SyncManager;
use serde_json::{Value, json};
use std::time::Duration;

fn grant(id: &str, who: Value, can: &str) -> Value {
    json!({"id":id,"effect":"allow","description":"fixture","principal":who,"capability":{"can":can}})
}
async fn protect(c: &sdk::Client, k: &DocumentKey, grants: Vec<Value>) -> Result<()> {
    let a = Action::scoped(
        AUTH,
        "INITIALIZE_AUTH",
        json!({"version":1,"grants":grants}),
    );
    c.execute(k, vec![a])
        .await?
        .readable()
        .await?
        .ensure_applied()
}

#[tokio::test]
async fn authorized_http_replication_membership_backfill_and_revoke() -> Result<()> {
    let mut config = Config::default();
    config.node.examples = true;
    config.node.memory = true;
    config.server.port = 0;
    let server = Switchboard::start(config).await?;
    let host = &server.app.runtime;
    let visitor = Runtime::open(Node::in_memory()).await?;
    let actor = visitor.account.subject();
    let client = &host.client;
    let root = client
        .create_named(system_models::DRIVE, "Protected drive")
        .await?;
    let drive = client.drive(&root.key());
    let folder = drive.mkdir("Working documents", None).await?;
    let file = drive
        .create(ph_examples::SPRINT, "Proposals", Some(&folder.id))
        .await?;
    // A group must not seal an unshareable local scope into its bootstrap.
    let team=client.create(system_models::GROUP,Creation{
        name:"Board".into(),initial_state:Some(json!({"global":{"name":"Board","description":"","members":[visitor.account.address]}})),
        ..Default::default()
    }).await?.document().await?;
    let owner = grant(
        "read-owner",
        json!({"address":host.account.address}),
        "read",
    );
    let by_key = |did: &str| json!({"match":{"eq":[{"attr":"subject.key"},{"lit":did}]}});
    let write = grant("actions", by_key(host.key.did()), "execute");
    protect(client, &team.key(), vec![owner.clone(), write.clone()]).await?;
    assert!(
        client
            .as_subject(actor.clone())
            .get(&team.key())
            .await?
            .is_none()
    );
    let read = grant("read-team", json!({"group":team.header.id}), "read");
    protect(
        client,
        &file.key(),
        vec![owner.clone(), read, write.clone()],
    )
    .await?;
    let roster = client
        .as_subject(actor.clone())
        .require(&team.key())
        .await?;
    assert_eq!(roster.state[GLOBAL]["members"][0], visitor.account.address);
    assert!(roster.state.get("local").is_none());
    let block = file.header.id.clone();
    assert!(
        client
            .as_subject(actor.clone())
            .with_permissions(move |_, id| id != block)
            .get(&team.key())
            .await?
            .is_none()
    );
    assert!(
        client
            .as_subject(Subject::default())
            .get(&file.key())
            .await?
            .is_none()
    );

    let sealed = drive
        .create(ph_examples::SPRINT, "Sealed snapshot", None)
        .await?;
    let mut partial = grant("only-global", json!({"anyone":true}), "read");
    partial["capability"]["scope"] = json!("global");
    protect(client, &sealed.key(), vec![owner, partial, write]).await?;
    let visitor_view = client.as_subject(actor.clone());
    let partial_view = visitor_view.require(&sealed.key()).await?;
    assert!(partial_view.initial_state.get("local").is_none());
    assert!(
        !visitor_view
            .can_replicate(&sealed.key(), &visitor_view.access(&sealed.key()).await?)
            .await?
    );

    let mut peer = Peer::new(
        "personal",
        &format!("{}/graphql/r", server.url()),
        &root.header.id,
    );
    peer.authenticated = true;
    let manager = SyncManager::new(visitor.reactor().clone());
    let sync = || peer.sync(&visitor, &manager, Duration::from_secs(7));
    assert!(sync().await.is_err());
    host.credentials.grant(&visitor.account, None)?;
    let result = sync().await?;
    assert_eq!(result.dead_letters, 0);
    assert!(
        visitor
            .reactor()
            .history(&sealed.key())
            .await?
            .effective()
            .is_empty()
    );
    let local = visitor.client.read().require(&file.key()).await?;
    assert_eq!(local.state[GLOBAL], file.state[GLOBAL]);
    assert_eq!(
        visitor
            .client
            .drive(&root.key())
            .node(&file.header.id)
            .await?
            .parent_folder
            .as_deref(),
        Some(folder.id.as_str())
    );
    let mut edit = grant("changes", by_key(visitor.key.did()), "execute");
    edit["capability"]["scope"] = json!("global");
    edit["capability"]["operation"] = json!(["SET_GOAL"]);
    client
        .apply(
            &file.key(),
            Action::scoped(AUTH, "SET_GRANT", json!({"grant":edit})),
        )
        .await?;
    sync().await?;
    visitor
        .client
        .apply(
            &file.key(),
            Action::new("SET_GOAL", json!({"goal":"Read from a member"})),
        )
        .await?;
    sync().await?;
    assert_eq!(
        client.read().require(&file.key()).await?.state[GLOBAL]["goal"],
        "Read from a member"
    );

    client
        .apply(
            &file.key(),
            Action::scoped(AUTH, "REMOVE_GRANT", json!({"id":"changes"})),
        )
        .await?;
    client
        .apply(
            &team.key(),
            Action::new("REMOVE_MEMBER", json!({"address":visitor.account.address})),
        )
        .await?;
    assert!(visitor_view.get(&file.key()).await?.is_none());
    assert!(visitor_view.get(&team.key()).await?.is_none());
    client
        .apply(
            &file.key(),
            Action::new("SET_GOAL", json!({"goal":"New confidential edit"})),
        )
        .await?;
    sync().await?;
    let snapshot = visitor.reactor().history(&file.key()).await?;
    assert!(
        !snapshot
            .effective()
            .iter()
            .any(|op| op.action.input["goal"] == "New confidential edit")
    );
    client
        .apply(
            &team.key(),
            Action::new("ADD_MEMBER", json!({"address":visitor.account.address})),
        )
        .await?;
    sync().await?;
    assert_eq!(
        visitor.client.read().require(&file.key()).await?.state[GLOBAL]["goal"],
        "New confidential edit"
    );
    assert_eq!(sync().await?.received, 0);
    host.credentials.revoke(&visitor.account)?;
    assert!(sync().await.is_err());
    visitor.close().await?;
    server.stop().await
}
