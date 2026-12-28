//! What callers may see and do after the answer of a commit was lost.
use crate::common;
use crate::outage;
use anyhow::{Context, Result};
use futures::{SinkExt, StreamExt};
use outage::{Ended, Outage};
use ph_api::{
    ApiBuilder, FieldRequest, Host, Identity, ModelGraph, RequestContext, Subgraph, Value,
    async_trait, json,
};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_sdk::{Creation, DocumentKey};
use ph_store::Store;
use std::{
    sync::{Arc, atomic::Ordering::SeqCst},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{self, Message, client::IntoClientRequest},
};

const OWNER: &str = "0x000000000000000000000000000000000000aaaa";
const GUEST: &str = "0x000000000000000000000000000000000000bbbb";
/// Where the store keeps who may use each document.
const PERMISSIONS: &str = "switchboard.permissions";

fn login(host: &Host, address: &str) -> Result<Identity> {
    let app = AppKey::generate();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: address.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    host.authenticate(Some(&app.bearer(address, "eip155", 1, now, 120, None)?))
}
fn host(store: &Arc<Outage>, protected: bool) -> Result<Host> {
    let reactor = common::builder(ph_examples::registry()?).store(store.clone());
    let policy = AuthorizationPolicy::DocumentPermissions;
    let auth = Authorization::new(policy, [], protected);
    Ok(Host::new(reactor.build()?, auth, Credentials::default()))
}
fn open(store: &Arc<Outage>, protected: bool) -> Result<(Host, Identity, Identity)> {
    let host = host(store, protected)?;
    let (owner, guest) = (login(&host, OWNER)?, login(&host, GUEST)?);
    Ok((host, owner, guest))
}
fn sprint() -> Creation {
    Creation {
        name: "Team".into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_revoked_grant_ends_although_the_answer_was_lost() -> Result<()> {
    let store = Outage::new();
    let (host, owner, guest) = open(&store, true)?;
    let ctx = host.request(owner);
    let id = ctx.create(ph_examples::SPRINT, sprint()).await?.header.id;
    let mutable = |host: &Host| host.request(guest.clone()).can_change(&id, "SET_GOAL");
    let level = PermissionLevel::Write;
    ctx.grant(&id, GUEST, level).await?;
    assert!(mutable(&host));

    store.lose(PERMISSIONS);
    assert!(ctx.revoke(&id, GUEST).await.is_err());
    assert!(!mutable(&host));

    // Now the store has the change, and does not answer the next question.
    ctx.grant(&id, GUEST, level).await?;
    let other = self::host(&store, true)?;
    other.recover().await?;
    other
        .edit_permissions(|auth| {
            auth.revoke(&id, GUEST);
        })
        .await?;
    assert!(mutable(&host));
    store.down.store(true, SeqCst);
    assert!(host.resume().await.is_err());
    store.down.store(false, SeqCst);
    host.resume().await?;
    assert!(!mutable(&host));
    Ok(())
}

#[tokio::test]
async fn a_new_document_appears_with_its_owner_after_a_lost_answer() -> Result<()> {
    let store = Outage::new();
    // Everyone can read a document without permissions of its own.
    let (host, owner, guest) = open(&store, false)?;
    store.lose(PERMISSIONS);
    let ctx = host.request(owner);
    let created = ctx.create(ph_examples::SPRINT, sprint());
    assert!(created.await.is_err());
    let events = store.inner.feed(0, 1).await?;
    let id = &events[0].stream.document_id;
    assert!(!host.request(guest.clone()).can_read(id));
    let reader = || host.request(guest.clone());
    let shown = async {
        while !reader().can_read(id) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), shown).await?;
    let stored = host.authorization()?;
    assert!(stored.can_manage(id, Some(OWNER)));
    assert!(!stored.can_manage(id, Some(GUEST)));
    Ok(())
}

/// The first request fails, and nobody has to send another one.
#[tokio::test]
async fn a_new_document_without_an_owner_appears_after_a_failed_read() -> Result<()> {
    let store = Outage::new();
    let host = Host::open(
        common::builder(ph_examples::registry()?)
            .store(store.clone())
            .build()?,
    );
    *store.unread.lock().unwrap() = ("reactor.input", 1);
    let ctx = host.request(Identity::default());
    let created = ctx.create(ph_examples::SPRINT, sprint());
    assert!(created.await.is_err());
    let shown = async {
        while store
            .inner
            .scan("reactor.view", "", None, 1)
            .await?
            .is_empty()
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(20), shown).await?
}

/// The graph of a model on a server that loses its lease after each write.
struct Fenced(ModelGraph, Arc<Outage>);
#[async_trait]
impl Subgraph for Fenced {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn sdl(&self) -> &str {
        self.0.sdl()
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        self.0.custom_field(parent, field)
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        let writes = request.parent_type.ends_with("Mutations");
        let answer = self.0.resolve(ctx, request).await;
        self.1.fenced.fetch_or(writes, SeqCst);
        answer
    }
}
#[tokio::test]
async fn a_finished_write_of_a_model_is_no_failure_without_the_lease() -> Result<()> {
    let store = Outage::new();
    let host = Host::open(
        common::builder(ph_examples::registry()?)
            .store(store.clone())
            .build()?,
    );
    let registry = ph_examples::registry()?;
    let model = registry.latest(ph_examples::SPRINT).context("no model")?;
    let graph = Fenced(ModelGraph::new(model)?, store.clone());
    let api = ApiBuilder::new(host).graph(graph)?.build()?;
    let ask = async |query: &str| api.execute("", Identity::default(), query).await;
    let create = r#"mutation { Sprint { createDocument(name: "Once") { name } } }"#;
    let answer = ask(create).await?;
    assert!(answer.errors.is_empty(), "{:?}", answer.errors);
    let expected = json!({"Sprint": {"createDocument": {"name": "Once"}}});
    assert_eq!(answer.data.into_json()?, expected);
    // A read can miss something, so it is still refused.
    let read = ask("{ Sprint { documents { items { name } } } }").await?;
    let error = format!("{:?}", read.errors);
    assert!(error.contains("STORE_UNAVAILABLE"), "{error}");
    Ok(())
}

/// A client that gets 401 throws its sign-in away. So an outage must say that
/// nobody could check it.
#[tokio::test]
async fn an_outage_is_not_an_answer_about_a_credential() -> Result<()> {
    let store = Outage::new();
    let credentials = Credentials::in_store(store.clone()).await?;
    let app = AppKey::generate();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: OWNER.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    credentials.change(|all| all.grant(&claims, None)).await?;
    let auth = Authorization::new(AuthorizationPolicy::AdminOnly, [OWNER.into()], false);
    let reactor = common::memory(ph_examples::registry()?)?;
    let host = Host::new(reactor, auth, credentials.clone());
    let api = ph_api::ApiBuilder::new(host).build()?;
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/graphql", socket.local_addr()?);
    tokio::spawn(axum::serve(socket, ph_api::router(api)).into_future());
    let token = app.bearer(OWNER, "eip155", 1, now, 120, None)?;
    let client = reqwest::Client::new();
    let ask = async || -> Result<(u16, String)> {
        let request = client.post(&url).header("authorization", &token);
        let request = request.json(&serde_json::json!({"query":"{__typename}"}));
        let answer = request.send().await?;
        Ok((answer.status().as_u16(), answer.text().await?))
    };
    assert_eq!(ask().await?.0, 200);
    let connect = async || {
        let url = url.replacen("http", "ws", 1) + "/subscriptions";
        let mut request = url.into_client_request()?;
        let headers = request.headers_mut();
        headers.insert("sec-websocket-protocol", "graphql-ws".parse()?);
        headers.insert("authorization", token.parse()?);
        anyhow::Ok(connect_async(request).await)
    };
    let (mut before, _) = connect().await??;
    let (mut early, _) = connect().await??;
    let init = || Message::text(r#"{"type":"connection_init"}"#);
    before.send(init()).await?;
    let ack = before.next().await.transpose()?;
    assert_eq!(ack, Some(Message::text(r#"{"type":"connection_ack"}"#)));
    store.down.store(true, SeqCst);
    let (status, body) = ask().await?;
    assert_eq!(status, 503, "{body}");
    assert!(body.contains("STORE_UNAVAILABLE"), "{body}");
    match connect().await? {
        Err(tungstenite::Error::Http(answer)) => assert_eq!(answer.status(), 503),
        other => panic!("{other:?}"),
    }
    early.send(init()).await?;
    for mut socket in [before, early] {
        let end = tokio::time::timeout(Duration::from_secs(20), socket.next()).await?;
        let Some(Ok(Message::Close(Some(frame)))) = end else {
            panic!("{end:?}");
        };
        let end = (u16::from(frame.code), frame.reason.as_str());
        assert_eq!(end, (1013, "store-unavailable"));
    }
    store.down.store(false, SeqCst);
    assert_eq!(ask().await?.0, 200);
    credentials.change(|all| all.revoke(&claims)).await?;
    assert_eq!(ask().await?.0, 401);
    Ok(())
}

/// A client that writes again without action IDs writes twice. So the answer
/// names the job, and has no status that makes clients repeat the request.
#[tokio::test]
async fn a_write_whose_end_nobody_knows_names_its_job() -> Result<()> {
    let store = Outage::new();
    let reactor = common::builder(ph_examples::registry()?).store(store.clone());
    let host = Host::open(reactor.build()?);
    let ctx = host.request(Identity::default());
    let api = ApiBuilder::new(host.clone()).build()?;
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/graphql", socket.local_addr()?);
    tokio::spawn(axum::serve(socket, ph_api::router(api)).into_future());
    let client = reqwest::Client::new();
    for accepted in [false, true] {
        let id = ctx.create(ph_examples::SPRINT, sprint()).await?.header.id;
        if accepted {
            *store.ended.lock().unwrap() = Ended::Unread;
        } else {
            store.leaves.store(true, SeqCst);
            store.lose("reactor.job");
        }
        let query = "mutation($id:String!,$actions:[JSONObject!]!){mutateDocument(documentIdentifier:$id,actions:$actions){id}}";
        let actions =
            json!([{"type":"ADD_TASK","scope":"global","input":{"id":"1","title":"Once"}}]);
        let body = json!({"query":query,"variables":{"id":id,"actions":actions}});
        let answer = client.post(&url).json(&body).send().await?;
        *store.ended.lock().unwrap() = Ended::Stored;
        store.leaves.store(false, SeqCst);
        store.down.store(false, SeqCst);
        assert_eq!(answer.status().as_u16(), 200);
        let answer: Value = answer.json().await?;
        let error = &answer["errors"][0];
        let extensions = &error["extensions"];
        assert_eq!(extensions["code"], "WRITE_UNCONFIRMED", "{answer}");
        let job = extensions["jobId"].as_str().context("no job")?;
        let text = error["message"].as_str().context("no text")?;
        assert!(text.contains(&format!("the job {job} first")), "{text}");
        // The store had the write.
        let handle = host.reactor.handle(job).await?;
        let written = tokio::time::timeout(Duration::from_secs(20), handle.document());
        written.await??;
        let document = ctx.require(&DocumentKey::main(&id)).await?;
        assert_eq!(document.revision("global"), 1);
    }
    Ok(())
}
