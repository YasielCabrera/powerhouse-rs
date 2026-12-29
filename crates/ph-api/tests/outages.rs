//! What callers may see and do after the answer of a commit was lost.
use crate::common;
use crate::outage;
use anyhow::{Context, Result};
use futures::{SinkExt, StreamExt};
use outage::{Ended, Fate, Outage};
use ph_api::{
    ApiBuilder, FieldRequest, Host, Identity, ModelGraph, RequestContext, Subgraph, Value,
    async_trait, json,
};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_sdk::{Creation, DocumentKey};
use ph_store::{Store, StoreError};
use ph_wire::Fault;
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

/// The document and the job of its creation are in the same commit, so its
/// answer says whether there is a document without an owner.
#[tokio::test]
async fn a_new_document_is_hidden_while_nobody_knows_whether_the_store_has_it() -> Result<()> {
    // Everyone can read a document without permissions of its own.
    let store = Outage::new();
    let (host, owner, guest) = open(&store, false)?;
    let ctx = host.request(owner);
    let is_open = |key: &DocumentKey| host.request(guest.clone()).can_read(&key.document_id);
    let draft = ctx.draft(ph_examples::SPRINT, None, sprint())?;
    let id = draft["header"]["id"].as_str().context("id")?;
    let key = DocumentKey::main(id);
    store.lose(ph_reactor::CREATED);
    store.leaves.store(true, SeqCst);
    let error = ctx.create_draft(&draft).await.err().context("it is away")?;
    let lost = ph_api::unconfirmed(&error).context("unknown")?;
    assert!(lost.job_id.is_some());
    assert!(store.inner.feed(0, 1).await?.len() == 1 && !is_open(&key));
    store.leaves.store(false, SeqCst);
    store.heal();
    let shown = async {
        while !is_open(&key) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), shown).await?;
    assert!(host.authorization()?.can_manage(id, Some(OWNER)));

    // The store never got this one. The next request can make it.
    let draft = ctx.draft(ph_examples::SPRINT, None, sprint())?;
    let id = draft["header"]["id"].as_str().context("id")?;
    let key = DocumentKey::main(id);
    *store.unwritten.lock().unwrap() = ("reactor.job", usize::MAX);
    assert!(ctx.create_draft(&draft).await.is_err());
    *store.unwritten.lock().unwrap() = ("", 0);
    ctx.create_draft(&draft).await?;
    assert!(is_open(&key) && host.authorization()?.can_manage(id, Some(OWNER)));
    Ok(())
}

/// The store has nothing when the request looks, and then everything.
#[tokio::test]
async fn a_new_document_that_arrives_late_has_its_owner() -> Result<()> {
    let store = Outage::new();
    let (host, owner, guest) = open(&store, false)?;
    let ctx = host.request(owner);
    let draft = ctx.draft(ph_examples::SPRINT, None, sprint())?;
    let id = draft["header"]["id"].as_str().context("id")?;
    *store.late.lock().unwrap() = Some(ph_reactor::CREATED);
    *store.unwritten.lock().unwrap() = ("reactor.queue", usize::MAX);
    assert!(ctx.create_draft(&draft).await.is_err());
    *store.unwritten.lock().unwrap() = ("", 0);
    assert_eq!(store.inner.feed(0, 1).await?.len(), 1);
    assert!(host.request(guest).can_read(id));
    assert!(host.authorization()?.can_manage(id, Some(OWNER)));
    Ok(())
}

/// Nobody creates the document again, but a peer sends one with this ID.
#[tokio::test]
async fn a_new_document_that_the_store_never_got_does_not_hide_the_one_of_a_peer() -> Result<()> {
    futures::try_join!(never_got(false), never_got(true))?;
    Ok(())
}
/// The first commit gets no answer, or the job had to go into the queue first.
async fn never_got(queued: bool) -> Result<()> {
    let store = Outage::new();
    let (host, owner, guest) = open(&store, false)?;
    let ctx = host.request(owner);
    let draft = ctx.draft(ph_examples::SPRINT, None, sprint())?;
    let id = draft["header"]["id"].as_str().context("id")?;
    let key = DocumentKey::main(id);
    *store.unwritten.lock().unwrap() = ("reactor.job", usize::MAX);
    if queued {
        *store.raced.lock().unwrap() = ("reactor.job", 1);
        *store.unwritten.lock().unwrap() = ("reactor.queue", usize::MAX);
        *store.unread.lock().unwrap() = ("reactor.job", usize::MAX);
    }
    assert!(ctx.create_draft(&draft).await.is_err());
    *store.unwritten.lock().unwrap() = ("", 0);
    *store.unread.lock().unwrap() = ("", 0);

    let same = common::builder(ph_examples::registry()?).identity(host.reactor.identity().clone());
    let peer = Host::open(same.build()?);
    peer.request(login(&peer, OWNER)?)
        .create_draft(&draft)
        .await?;
    let rows = peer.reactor.local();
    let rows = rows.operations(&key, &Default::default()).await?;
    let job = host.reactor.ingest("peer", &rows).await?;
    job.ensure_applied()?;
    // The worker of the document looks after the store is back.
    let shown = async {
        while !host.request(guest.clone()).can_read(id) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), shown).await?;
    Ok(())
}

/// The first request gets no answer, and its job still waits. The client sends
/// the same document again.
#[tokio::test]
async fn a_new_document_that_a_client_sends_again_appears() -> Result<()> {
    let store = Outage::new();
    let (host, owner, guest) = open(&store, false)?;
    let ctx = host.request(owner);
    let draft = ctx.draft(ph_examples::SPRINT, None, sprint())?;
    let id = draft["header"]["id"].as_str().context("id")?;
    *store.unwritten.lock().unwrap() = (ph_reactor::CREATED, 1);
    store.lose("reactor.queue");
    store.leaves.store(true, SeqCst);
    assert!(ctx.create_draft(&draft).await.is_err());
    store.leaves.store(false, SeqCst);
    store.heal();
    assert_eq!(store.inner.feed(0, 1).await?.len(), 0);
    let again = ctx.create_draft(&draft).await.err();
    let again = again.context("the first job made it")?;
    assert!(Fault::DOCUMENT_ALREADY_EXISTS.caused(&again), "{again:#}");
    assert!(host.request(guest).can_read(id));
    assert!(host.authorization()?.can_manage(id, Some(OWNER)));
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
    // Somebody was faster, so the job goes into the queue, and there it fails.
    *store.raced.lock().unwrap() = ("reactor.job", 1);
    *store.unread.lock().unwrap() = ("reactor.input", usize::MAX);
    let ctx = host.request(Identity::default());
    let created = ctx.create(ph_examples::SPRINT, sprint());
    assert!(created.await.is_err());
    *store.unread.lock().unwrap() = ("", 0);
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

/// Any resolver that reads after it wrote, in the same field or below it.
struct Reads(Arc<Outage>);
#[async_trait]
impl Subgraph for Reads {
    fn name(&self) -> &str {
        "reads"
    }
    fn sdl(&self) -> &str {
        "type Mutation { newDocument(fenced: Boolean!): String newNote(fenced: Boolean!): Note
                         fails(code: String!): String }
         type Note { id: String text: String }
         type Query { reads: String }"
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        (parent, field) == ("Note", "text")
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        if request.field == "text" {
            let id = request.parent["id"].as_str().context("no note")?;
            let note = ctx.require(&DocumentKey::main(id)).await?;
            return Ok(json!(note.header.name));
        }
        if request.field == "fails" {
            return Err(match request.arguments["code"].as_str() {
                Some("SERVER_BUSY") => Fault::SERVER_BUSY.into(),
                Some("TRUST_UNAVAILABLE") => Fault::TRUST_UNAVAILABLE.into(),
                Some("DRIVE_MOVING") => Fault::DRIVE_MOVING.into(),
                _ => StoreError::Moved("https://new.example".into()).into(),
            });
        }
        let handle = ctx.create_handle(ph_examples::SPRINT, sprint()).await?;
        match request.arguments["fenced"] == true {
            true => self.0.fenced.store(true, SeqCst),
            false => self.0.down.store(true, SeqCst),
        }
        if request.field == "newNote" {
            return Ok(json!({"id": handle.key.document_id}));
        }
        Ok(json!(ctx.require(&handle.key).await?.header.id))
    }
}

/// The store takes the write and goes away before the server reads again. No
/// answer may let the client send the whole write a second time.
#[tokio::test]
async fn each_write_that_the_store_took_is_named_after_an_outage() -> Result<()> {
    let store = Outage::new();
    let reactor = common::builder(ph_examples::registry()?).store(store.clone());
    let host = Host::open(reactor.build()?);
    let ctx = host.request(Identity::default());
    let registry = ph_examples::registry()?;
    let model = registry.latest(ph_examples::SPRINT).context("no model")?;
    let api = ApiBuilder::new(host.clone())
        .graph(ModelGraph::new(model)?)?
        .graph(Reads(store.clone()))?
        .build()?;
    let id = ctx.create(ph_examples::SPRINT, sprint()).await?.header.id;
    let parents = [
        ctx.create(ph_examples::SPRINT, sprint()).await?.header.id,
        ctx.create(ph_examples::SPRINT, sprint()).await?.header.id,
        ctx.create(ph_examples::SPRINT, sprint()).await?.header.id,
    ];
    let task = format!(
        r#"{{id:"a",type:"ADD_TASK",scope:"global",timestampUtcMs:"{}",input:{{id:"1",title:"Once"}}}}"#,
        ph_wire::timestamp()
    );
    let execute = format!(r#"executeAsync(documentIdOrSlug:"{id}",actions:[{task}]){{id}}"#);
    let empty = format!(
        r#"createEmptyDocument(documentType:"{}"){{id}}"#,
        ph_examples::SPRINT
    );
    let under = |parent: &str| {
        let parent = format!(r#"parentIdOrSlug:"{parent}""#);
        format!(r#"Sprint{{createDocument(name:"New",{parent}){{id}}}}"#)
    };
    let relate = format!(
        r#"addRelationship(sourceIdOrSlug:"{}",targetIdOrSlug:"{id}",relationshipType:"child"){{id}}"#,
        parents[2]
    );
    // Whether the error names a job, and how many new documents.
    for (field, fate, named) in [
        (execute, Some(("ADD_TASK", Fate::Last)), (true, 0)),
        (empty, Some(("CREATE_DOCUMENT", Fate::Last)), (true, 0)),
        (
            under(&parents[0]),
            Some(("ADD_RELATIONSHIP", Fate::Last)),
            (true, 1),
        ),
        (
            under(&parents[1]),
            Some(("ADD_RELATIONSHIP", Fate::Refused)),
            (false, 1),
        ),
        (relate, Some(("ADD_RELATIONSHIP", Fate::Last)), (true, 0)),
        ("newDocument(fenced:false)".into(), None, (false, 1)),
        ("newDocument(fenced:true)".into(), None, (false, 1)),
    ] {
        *store.fate.lock().unwrap() = fate;
        let query = format!("mutation{{{field}}}");
        let answer = api.execute("", Identity::default(), query.as_str()).await?;
        store.heal();
        let error = answer.errors.first().context("an answer without a store")?;
        let error = serde_json::to_value(error)?;
        let extensions = &error["extensions"];
        assert_eq!(extensions["code"], "WRITE_UNCONFIRMED", "{field}: {error}");
        let job = extensions["jobId"].as_str();
        let new = extensions["documentIds"].as_array();
        let new: Vec<_> = new
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        assert_eq!((job.is_some(), new.len()), named, "{field}: {error}");
        let text = error["message"].as_str().context("no text")?;
        assert!(
            job.into_iter()
                .chain(new.clone())
                .all(|id| text.contains(id)),
            "{text}"
        );
        // The store has all of that.
        if let Some(job) = job {
            let handle = host.reactor.handle(job).await?;
            let written = tokio::time::timeout(Duration::from_secs(20), handle.document());
            written.await??;
        }
        for id in new {
            ctx.require(&DocumentKey::main(id)).await?;
        }
    }
    let children = async |n: usize| -> Result<usize> {
        let parent = ctx.require(&DocumentKey::main(&parents[n])).await?;
        Ok(parent.relationships.len())
    };
    assert_eq!(
        [children(0).await?, children(1).await?, children(2).await?],
        [1, 0, 1]
    );

    // A write that certainly did not reach the store can be sent again.
    store.judge("SET_GOAL", Fate::Refused);
    let goal = format!(
        r#"mutation{{Sprint{{setGoal(documentIdOrSlug:"{id}",input:{{goal:"Ship"}}){{id}}}}}}"#
    );
    let answer = api.execute("", Identity::default(), goal.as_str()).await?;
    store.heal();
    let error = serde_json::to_value(&answer.errors)?;
    assert_eq!(
        error[0]["extensions"]["code"], "STORE_UNAVAILABLE",
        "{error}"
    );
    let answer = api.execute("", Identity::default(), goal.as_str()).await?;
    assert!(answer.errors.is_empty(), "{:?}", answer.errors);
    Ok(())
}

/// The status belongs to the whole answer, and some clients repeat a request
/// that gets 503. So the error of a field names what the others wrote.
#[tokio::test]
async fn an_error_names_what_the_other_fields_of_the_operation_wrote() -> Result<()> {
    let store = Outage::new();
    let reactor = common::builder(ph_examples::registry()?).store(store.clone());
    let host = Host::open(reactor.build()?);
    let ctx = host.request(Identity::default());
    let api = ApiBuilder::new(host.clone())
        .graph(Reads(store.clone()))?
        .build()?;
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/graphql", socket.local_addr()?);
    tokio::spawn(axum::serve(socket, ph_api::router(api)).into_future());
    let client = reqwest::Client::new();
    let ask = async |query: &str| -> Result<(u16, Value)> {
        let request = client.post(&url).json(&json!({ "query": query }));
        let answer = request.send().await?;
        let status = answer.status().as_u16();
        store.heal();
        Ok((status, answer.json().await?))
    };

    // The first field is done, and the one below it finds no store.
    for fenced in [false, true] {
        let query = format!("mutation{{newNote(fenced:{fenced}){{id text}}}}");
        let (status, answer) = ask(&query).await?;
        let extensions = &answer["errors"][0]["extensions"];
        assert_eq!(status, 200, "{answer}");
        assert_eq!(extensions["code"], "WRITE_UNCONFIRMED", "{answer}");
        let id = &answer["data"]["newNote"]["id"];
        assert!(id.is_string(), "{answer}");
        assert_eq!(extensions["documentIds"], json!([id]), "{answer}");
    }

    // The error of the second field is all that the client gets.
    let id = ctx.create(ph_examples::SPRINT, sprint()).await?.header.id;
    let task = format!(
        r#"{{id:"a",type:"ADD_TASK",scope:"global",timestampUtcMs:"{}",input:{{id:"1",title:"Once"}}}}"#,
        ph_wire::timestamp()
    );
    let add = format!(r#"a:executeAsync(documentIdOrSlug:"{id}",actions:[{task}]){{id}}"#);
    let rename = format!(r#"b:renameDocument(documentIdOrSlug:"{id}",name:"New"){{id}}"#);
    store.judge("SET_NAME", Fate::Refused);
    let (status, answer) = ask(&format!("mutation{{{add} {rename}}}")).await?;
    let extensions = &answer["errors"][0]["extensions"];
    assert_eq!(status, 200, "{answer}");
    assert_eq!(extensions["code"], "WRITE_UNCONFIRMED", "{answer}");
    let job = extensions["jobId"].as_str().context("no job")?;
    let handle = host.reactor.handle(job).await?;
    let written = tokio::time::timeout(Duration::from_secs(20), handle.document());
    assert_eq!(written.await??.revision("global"), 1);

    // An event stream has no such status, but the same error.
    let request = client.post(&url).header("accept", "text/event-stream");
    let query = "mutation{newNote(fenced:false){id text}}";
    let request = request.json(&json!({ "query": query }));
    let events = request.send().await?.text().await?;
    store.heal();
    assert!(events.contains("WRITE_UNCONFIRMED"), "{events}");

    // Another operation has its own.
    store.judge("SET_NAME", Fate::Refused);
    let (status, answer) = ask(&format!("mutation{{{rename}}}")).await?;
    let code = &answer["errors"][0]["extensions"]["code"];
    assert_eq!(
        (status, code),
        (503, &json!("STORE_UNAVAILABLE")),
        "{answer}"
    );

    // The other errors after which clients send the whole request again.
    for (code, alone) in [
        ("SERVER_BUSY", 503),
        ("TRUST_UNAVAILABLE", 503),
        ("DRIVE_MOVING", 503),
        ("STORE_MOVED", 421),
    ] {
        let id = ctx.create(ph_examples::SPRINT, sprint()).await?.header.id;
        let add = format!(r#"a:executeAsync(documentIdOrSlug:"{id}",actions:[{task}]){{id}}"#);
        let fails = format!(r#"fails(code:"{code}")"#);
        for (query, expected) in [(format!("{add} {fails}"), 200), (fails.clone(), alone)] {
            let body = json!({ "query": format!("mutation{{{query}}}") });
            let answer = client.post(&url).json(&body).send().await?;
            let again = answer.headers().contains_key("retry-after");
            let status = answer.status().as_u16();
            let answer: Value = answer.json().await?;
            assert_eq!(status, expected, "{answer}");
            assert!(!(again && status == 200), "{answer}");
            let error = &answer["errors"][0];
            assert_eq!(error["extensions"]["code"], code, "{answer}");
            let job = &error["extensions"]["jobId"];
            assert_eq!(job, &answer["data"]["a"]["id"], "{answer}");
            let text = error["message"].as_str().context("no text")?;
            let named = job.as_str().is_some_and(|job| text.contains(job));
            assert_eq!(named, status == 200, "{text}");
        }
    }
    Ok(())
}

/// The same for an application that calls the server directly.
#[tokio::test]
async fn a_direct_write_names_its_job_after_an_outage() -> Result<()> {
    let store = Outage::new();
    let reactor = common::builder(ph_examples::registry()?).store(store.clone());
    let ctx = Host::open(reactor.build()?).request(Identity::default());
    let source = ctx.create(ph_examples::SPRINT, sprint()).await?.key();
    let target = ctx.create(ph_examples::SPRINT, sprint()).await?.key();

    store.judge("CREATE_DOCUMENT", Fate::Last);
    let created = ctx.create(ph_examples::SPRINT, sprint()).await;
    store.heal();
    let error = created.err().context("a document without a store")?;
    let known = ph_api::unconfirmed(&error).context("not named")?;
    assert!(known.job_id.is_some(), "{error:#}");

    store.judge("ADD_RELATIONSHIP", Fate::Last);
    let added = ctx.relationship(&source, &target, "child", "ADD_RELATIONSHIP", None);
    let added = added.await;
    store.heal();
    let error = added.err().context("a relationship without a store")?;
    let known = ph_api::unconfirmed(&error).context("not named")?;
    assert!(known.job_id.is_some(), "{error:#}");
    Ok(())
}
