//! Several objects that are one server. Here each one is a host in memory, and
//! the test carries the questions between them.
use crate::common;
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::Request,
    http::{StatusCode, header},
    response::Response,
};
use futures::StreamExt;
use ph_api::{
    Api, ApiBuilder, HOME, Host, Identity, ModelGraph, Peers, async_trait,
    socket::{ByHost, Connection},
};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::{
    Action, Admission, Client, Creation, DocumentKey, Filter, GLOBAL, Grant, Principal, Reactor,
};
use ph_store::{Commit, MemoryStore, Store as _};
use ph_system_models::DRIVE;
use ph_wire::Fault;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{Instant, sleep};
use tower::ServiceExt;

const MEMBER: &str = "0x000000000000000000000000000000000000aaaa";
const CREATE: &str = r#"mutation($type:String!,$parent:String){
    createEmptyDocument(documentType:$type,parentIdOrSlug:$parent){id}}"#;
const READ: &str = "query($id:String!){document(idOrSlug:$id){document{id}}}";
const BOTH: &str = "query($id:String!,$other:String!){
    a:document(idOrSlug:$id){document{id}} b:document(idOrSlug:$other){document{id}}}";
const FIND: &str = r#"query($cursor:String,$limit:Int){findDocuments(search:{type:"lab/sprint"},
    paging:{cursor:$cursor,limit:$limit}){items{id} hasNextPage cursor}}"#;

#[derive(Default)]
struct Wire {
    apis: OnceLock<Vec<Api>>,
    down: [AtomicBool; 2],
    questions: AtomicUsize,
    /// What the objects answered about groups.
    shared: Mutex<Vec<String>>,
}
impl Wire {
    fn api(&self, object: usize) -> Result<&Api> {
        ensure!(!self.down[object].load(Ordering::SeqCst), "it is down");
        self.apis
            .get()
            .context("not open yet")?
            .get(object)
            .context("no such object")
    }
}
#[async_trait]
impl Peers for Wire {
    async fn ask(&self, object: usize, question: String) -> Result<String> {
        self.questions.fetch_add(1, Ordering::SeqCst);
        let answer = self.api(object)?.host.answer_object(&question).await?;
        if question.contains(r#""kind":"shared""#) {
            self.shared.lock().unwrap().push(answer.clone());
        }
        Ok(answer)
    }
    async fn send(&self, object: usize, request: Request) -> Result<Response> {
        Ok(ph_api::router(self.api(object)?.clone())
            .oneshot(request)
            .await?)
    }
}

struct Pair {
    wire: Arc<Wire>,
    routers: Vec<Router>,
    app: AppKey,
    stores: Vec<Arc<MemoryStore>>,
    identity: ph_signing::Identity,
    require_authenticated: bool,
}
impl Pair {
    async fn open() -> Result<Self> {
        Self::with(2).await
    }
    async fn with(count: usize) -> Result<Self> {
        Self::made(count, false).await
    }
    async fn made(count: usize, require_authenticated: bool) -> Result<Self> {
        // All of them have the key of the server.
        let user = ph_signing::User {
            address: "0xowner".into(),
            network_id: "eip155".into(),
            chain_id: 1,
        };
        let key = AppKey::generate();
        let identity = ph_signing::Identity::from_key(key.signing_key(), "test", user);
        let stores = (0..count).map(|_| Arc::default()).collect();
        Self::on(stores, identity, AppKey::generate(), require_authenticated).await
    }
    /// All objects end and start again.
    async fn again(self) -> Result<Self> {
        let (stores, identity) = (self.stores.clone(), self.identity.clone());
        let require_authenticated = self.require_authenticated;
        Self::on(stores, identity, self.app, require_authenticated).await
    }
    async fn on(
        stores: Vec<Arc<MemoryStore>>,
        identity: ph_signing::Identity,
        app: AppKey,
        require_authenticated: bool,
    ) -> Result<Self> {
        let wire = Arc::new(Wire::default());
        let mut apis = vec![];
        let count = stores.len();
        for (own, store) in stores.iter().cloned().enumerate() {
            let mut registry = ph_examples::registry()?;
            ph_system_models::register(&mut registry)?;
            let reactor = common::builder(registry)
                .identity(identity.clone())
                .store(store.clone())
                .build()?;
            let auth = Authorization::new(AuthorizationPolicy::Open, [], false);
            let credentials = Credentials::in_store(store).await?;
            let mut host = Host::new(reactor.clone(), auth, credentials);
            host.require_authenticated = require_authenticated;
            if count > 1 {
                host.join_objects(own, count, wire.clone()).await?;
            }
            let mut builder = ApiBuilder::new(host);
            for model in reactor.registry().iter() {
                builder.mount(Arc::new(ModelGraph::new(model)?))?;
            }
            apis.push(builder.build()?);
        }
        let routers = apis.iter().cloned().map(ph_api::router).collect();
        ensure!(wire.apis.set(apis).is_ok());
        Ok(Self {
            wire,
            routers,
            app,
            stores,
            identity,
            require_authenticated,
        })
    }
    fn host(&self, object: usize) -> &Host {
        &self.wire.apis.get().expect("open")[object].host
    }
    fn client(&self, object: usize) -> Client {
        Client::new(self.host(object).reactor.clone())
    }
    fn questions(&self) -> usize {
        self.wire.questions.load(Ordering::SeqCst)
    }
    fn down(&self, object: usize, down: bool) {
        self.wire.down[object].store(down, Ordering::SeqCst);
    }
    fn claims(&self) -> Claims {
        Claims {
            address: MEMBER.into(),
            app_key: self.app.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        }
    }
    async fn login(&self) -> Result<()> {
        let credentials = &self.host(HOME).credentials;
        Ok(credentials
            .change(|all| all.grant(&self.claims(), None))
            .await?)
    }
    /// The status and the answer of a request to this object. `drive` is the
    /// address, as the host in front needs it.
    fn bearer(&self) -> Result<String> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        Ok(self.app.bearer(MEMBER, "eip155", 1, now, 120, None)?)
    }
    async fn call(
        &self,
        object: usize,
        drive: Option<&str>,
        signed: bool,
        query: &str,
        variables: Value,
    ) -> Result<(StatusCode, Value)> {
        let body = json!({"query":query,"variables":variables}).to_string();
        let mut request =
            Request::post("/graphql").header(header::CONTENT_TYPE, "application/json");
        if let Some(drive) = drive {
            request = request.header("Drive-Id", drive);
        }
        if signed {
            request = request.header(header::AUTHORIZATION, self.bearer()?);
        }
        let router = self.routers[object].clone();
        let answer = router.oneshot(request.body(Body::from(body))?).await?;
        let status = answer.status();
        let body = to_bytes(answer.into_body(), usize::MAX).await?;
        Ok((status, serde_json::from_slice(&body)?))
    }
    async fn data(&self, object: usize, query: &str, variables: Value) -> Result<Value> {
        let (status, answer) = self.call(object, None, false, query, variables).await?;
        ensure!(
            status == 200 && answer["errors"].is_null(),
            "{status} {answer}"
        );
        Ok(answer["data"].clone())
    }
    /// The code of a refusal.
    async fn code(
        &self,
        object: usize,
        drive: Option<&str>,
        query: &str,
        id: &str,
    ) -> Result<String> {
        let (_, answer) = self
            .call(object, drive, false, query, json!({"id":id}))
            .await?;
        let code = answer["errors"][0]["extensions"]["code"].as_str();
        Ok(code.with_context(|| answer.to_string())?.to_owned())
    }
    /// A WebSocket of the member or of nobody.
    async fn connect(&self, signed: bool) -> Result<(Connection, Identity)> {
        let mut upgrade = Request::get("/subscriptions")
            .header(header::SEC_WEBSOCKET_PROTOCOL, "graphql-ws")
            .extension(ByHost);
        if signed {
            upgrade = upgrade.header(header::AUTHORIZATION, self.bearer()?);
        }
        let router = self.routers[HOME].clone();
        let mut answer = router.oneshot(upgrade.body(Body::empty())?).await?;
        let connection = answer.extensions_mut().remove::<Connection>();
        let connection = connection.context("no connection")?;
        let identity = connection.verify(Value::Null).await;
        let identity = identity.map_err(|close| anyhow::anyhow!("{close:?}"))?;
        Ok((connection, identity))
    }
    /// Whether the member can read this document.
    async fn reads(&self, object: usize, id: &str) -> Result<bool> {
        let (_, answer) = self
            .call(object, None, true, READ, json!({"id":id}))
            .await?;
        Ok(answer["data"]["document"]["document"]["id"] == id)
    }
    async fn has(&self, object: usize, id: &str) -> Result<bool> {
        self.host(object).reactor.is_document_id_taken(id).await
    }
    /// A sprint in the object that only the members of this group read.
    async fn guarded(&self, object: usize, group: &DocumentKey) -> Result<DocumentKey> {
        let client = self.client(object);
        let doc = client.create_named(ph_examples::SPRINT, "Guarded").await?;
        let members = || Principal::Group(group.document_id.clone());
        let grants = vec![
            client.owner_grant(),
            Grant::read("content", members(), GLOBAL),
            Grant::read("document", members(), "document"),
        ];
        client.sharing(&doc.key()).initialize(grants).await?;
        Ok(doc.key())
    }
    async fn group(&self) -> Result<DocumentKey> {
        let home = self.client(HOME);
        let group = home
            .create_named(ph_system_models::GROUP, "Editors")
            .await?;
        home.roster(&group.key()).add(MEMBER).await?;
        Ok(group.key())
    }
}

#[tokio::test]
async fn each_document_lives_in_the_object_of_its_drive() -> Result<()> {
    let pair = Pair::open().await?;
    // The home gives new drives to all objects.
    let mut drives = [None, None];
    for _ in 0..200 {
        let made = pair.data(HOME, CREATE, json!({"type":DRIVE})).await?;
        let id = made["createEmptyDocument"]["id"]
            .as_str()
            .context("no drive")?
            .to_owned();
        let object = usize::from(!pair.has(0, &id).await?);
        assert!(pair.has(object, &id).await? && !pair.has(1 - object, &id).await?);
        drives[object] = Some(id);
        if drives.iter().all(Option::is_some) {
            break;
        }
    }
    let [Some(near), Some(far)] = &drives else {
        anyhow::bail!("one object got no drive")
    };
    // The home finds the object of a request that names no drive.
    let child = json!({"type":ph_examples::SPRINT,"parent":far});
    let made = pair.data(HOME, CREATE, child.clone()).await?;
    let sprint = made["createEmptyDocument"]["id"]
        .as_str()
        .context("no sprint")?;
    assert!(pair.has(1, sprint).await? && !pair.has(0, sprint).await?);
    let read = pair.data(HOME, READ, json!({"id":sprint})).await?;
    assert_eq!(read["document"]["document"]["id"], *sprint);
    // With a drive, a request stays where it is.
    for (object, drive) in [(0, far), (1, near)] {
        let read = pair.call(object, Some(drive), false, READ, json!({"id":drive}));
        assert_eq!(read.await?.0, 421);
    }
    assert_eq!(
        pair.code(0, Some(near), READ, sprint).await?,
        "WRONG_OBJECT"
    );
    let (status, _) = pair.call(1, Some(far), false, CREATE, child).await?;
    assert_eq!(status, 200);
    let names = json!({"id":near,"other":far});
    let (status, answer) = pair.call(HOME, None, false, BOTH, names).await?;
    assert_eq!(status, 400);
    assert_eq!(answer["errors"][0]["extensions"]["code"], "DRIVES_APART");
    // Nobody has it, which is an ordinary answer.
    let absent = pair.data(HOME, READ, json!({"id":"absent"})).await;
    assert!(!format!("{absent:?}").contains("OBJECT"), "{absent:?}");
    // While an object is away, nobody can say whether it has the document.
    pair.down(1, true);
    assert_eq!(
        pair.code(HOME, None, READ, "absent").await?,
        "OBJECT_UNAVAILABLE"
    );
    assert_eq!(
        pair.code(HOME, None, READ, sprint).await?,
        "OBJECT_UNAVAILABLE"
    );
    pair.data(HOME, READ, json!({"id":near})).await?;
    let names = json!({"id":near,"other":"absent"});
    let (_, answer) = pair.call(HOME, None, false, BOTH, names).await?;
    let code = &answer["errors"][0]["extensions"]["code"];
    assert_eq!(code, "OBJECT_UNAVAILABLE", "{answer}");
    Ok(())
}

#[tokio::test]
async fn a_hidden_document_of_another_object_looks_like_a_missing_one() -> Result<()> {
    let pair = Pair::open().await?;
    pair.login().await?;
    let group = pair.group().await?;
    let open = pair.client(HOME).create_named(DRIVE, "Open").await?.key();
    let open = open.document_id;
    let listing = r#"query($id:String!,$other:String!){a:document(idOrSlug:$id){document{id}}
        b:document(idOrSlug:$other){document{id}}
        findDocuments(search:{type:"lab/sprint"}){items{id}}}"#;
    let alone = "query($other:String!){document(idOrSlug:$other){document{id}}}";
    let api = pair.wire.api(HOME)?.clone();
    let server = ph_api::serve(api, "127.0.0.1:0".parse()?).await?;
    let address = server.address.to_string();
    for owner in [HOME, 1] {
        let hidden = pair.guarded(owner, &group).await?.document_id;
        let readable = match owner {
            HOME => {
                let far = pair.client(1).create_named(DRIVE, "Far").await?;
                far.key().document_id
            }
            _ => open.clone(),
        };
        let asks = |other: &str| json!({"id":readable,"other":other});
        // Without the name, which the answer repeats.
        let unnamed = |answer: &Value| answer.to_string().replace(&hidden, "absent");
        // The object with the drive, as the host in front selects it.
        let here = 1 - owner;
        for (object, drive, query) in [
            (HOME, None, BOTH),
            (here, Some(readable.as_str()), BOTH),
            (here, Some(readable.as_str()), alone),
            (HOME, None, listing),
        ] {
            let answer = pair.call(object, drive, false, query, asks(&hidden));
            let (status, answer) = answer.await?;
            let missing = pair.call(object, drive, false, query, asks("absent"));
            let missing = missing.await?;
            assert_eq!((status, unnamed(&answer)), (missing.0, unnamed(&missing.1)));
            // Somebody who can read both learns what to do.
            let (_, answer) = pair.call(object, drive, true, query, asks(&hidden)).await?;
            let expected = match query == alone {
                true => "WRONG_OBJECT",
                false => "DRIVES_APART",
            };
            assert_eq!(answer["errors"][0]["extensions"]["code"], expected);
        }
        // A connection cannot move to the other object.
        let over_socket = async |id: &str| {
            let query = format!("{{document(idOrSlug:\"{id}\"){{document{{id}}}}}}");
            crate::query_limits::websocket(&address, &query).await
        };
        let missing = over_socket("absent").await?;
        assert_eq!(unnamed(&over_socket(&hidden).await?), unnamed(&missing));
    }
    server.stop().await
}

/// An object that slept knows who is there, but has no credential any more.
#[tokio::test]
async fn a_connection_that_slept_still_finds_out_where_its_document_is() -> Result<()> {
    let pair = Pair::made(2, true).await?;
    pair.login().await?;
    let group = pair.group().await?;
    let id = pair.guarded(1, &group).await?.document_id;
    let (connection, identity) = pair.connect(true).await?;
    let saved = serde_json::to_string(&connection.save(&identity))?;
    let api = pair.wire.api(HOME)?;
    let after = Connection::restore(api, serde_json::from_str(&saved)?)?;
    for (connection, identity) in [(connection, identity), after] {
        let query = format!("{{document(idOrSlug:\"{id}\"){{document{{id}}}}}}");
        let answer = connection.run(&identity, query.into()).next().await;
        let answer = serde_json::to_value(answer.context("no answer")?)?;
        assert_eq!(answer["errors"][0]["extensions"]["code"], "WRONG_OBJECT");
        // The code of a package finds it there too.
        let filter = Filter {
            document_type: Some(ph_examples::SPRINT.into()),
            ..Default::default()
        };
        let ctx = pair.host(HOME).request(identity);
        let names = std::slice::from_ref(&id);
        let (found, _) = ctx.find_named(&filter, names, false, 0..1).await?;
        assert_eq!(found.len(), 1);
        assert_eq!(ctx.find_in_objects(&filter, "", 1).await?.0.len(), 1);
    }
    Ok(())
}

/// The limits of a query come before the work to find its object.
#[tokio::test]
async fn a_request_that_asks_for_too_much_reaches_no_other_object() -> Result<()> {
    let pair = Pair::open().await?;
    let api = pair.wire.api(HOME)?.clone();
    let server = ph_api::serve(api, "127.0.0.1:0".parse()?).await?;
    let address = server.address.to_string();
    let named = |count: usize| {
        let field = |n| format!("n{n}:document(idOrSlug:\"absent-{n}\"){{document{{id}}}}");
        format!("{{{}}}", (0..count).map(field).collect::<String>())
    };
    // The same names again and again are no reason to refuse it later.
    let field = |n| format!("n{n}:documentOperations(filter:$filter){{items{{id}}}}");
    let fields: String = (0..10_001).map(field).collect();
    let large = format!("query($filter:OperationsFilterInput!){{{fields}}}");
    let filter = json!({"filter":{"documentId":"absent"}});
    let client = reqwest::Client::new();
    let stream = async |query: &str, variables: &Value| -> Result<String> {
        let url = format!("http://{address}/graphql/stream");
        let body = json!({"query":query,"variables":variables});
        let request = client.post(url).header("accept", "text/event-stream");
        Ok(request.json(&body).send().await?.text().await?)
    };
    for (query, variables, code) in [
        (large, filter, "QUERY_TOO_COMPLEX"),
        (named(1001), Value::Null, "TOO_MANY_NAMES"),
    ] {
        let (_, answer) = pair
            .call(HOME, None, false, &query, variables.clone())
            .await?;
        assert_eq!(answer["errors"][0]["extensions"]["code"], code);
        let answer = stream(&query, &variables).await?;
        assert!(answer.contains(code), "{answer}");
        if variables.is_null() {
            let answer = crate::query_limits::websocket(&address, &query).await?;
            assert!(answer.to_string().contains(code), "{answer}");
        }
        assert_eq!(pair.questions(), 0);
    }
    let (_, answer) = pair
        .call(HOME, None, false, &named(1000), Value::Null)
        .await?;
    assert!(!answer.to_string().contains("TOO_MANY"), "{answer}");
    assert_eq!(pair.questions(), 1);
    server.stop().await
}

#[tokio::test]
async fn a_caller_waits_for_its_turn_before_a_search_in_all_objects() -> Result<()> {
    let pair = Pair::open().await?;
    let host = pair.host(HOME);
    // The schemas are ready before the turns are taken.
    pair.data(HOME, "{__typename}", Value::Null).await?;
    let (connection, identity) = pair.connect(false).await?;
    connection
        .run(&identity, "{__typename}".into())
        .next()
        .await;
    let (parts, ()) = axum::http::Request::new(()).into_parts();
    let mut turns = vec![];
    for _ in 0..host.limits.max_running_queries {
        turns.push(host.turn(&parts, &Default::default()).await);
    }
    let query = r#"subscription{jobChanges(jobId:"absent"){status}}"#;
    let mut events = connection.run(&identity, query.into());
    let mut event = std::pin::pin!(events.next());
    let mut read = std::pin::pin!(pair.call(HOME, None, false, READ, json!({"id":"absent"})));
    for _ in 0..1000 {
        assert!(futures::poll!(&mut read).is_pending());
        assert!(futures::poll!(&mut event).is_pending());
        tokio::task::yield_now().await;
    }
    assert_eq!(pair.questions(), 0);
    // Only the search of the subscription needs the place.
    turns.pop();
    let mut status = None;
    while status.is_none() || pair.questions() < 2 {
        if status.is_none()
            && let std::task::Poll::Ready(answer) = futures::poll!(&mut read)
        {
            status = Some(answer?.0);
        }
        let _ = futures::poll!(&mut event);
        tokio::task::yield_now().await;
    }
    assert_eq!(status, Some(StatusCode::OK));
    assert_eq!(pair.questions(), 2);
    Ok(())
}

#[tokio::test]
async fn a_chosen_id_is_never_in_two_objects() -> Result<()> {
    let pair = Pair::open().await?;
    let client = pair.client(HOME);
    let create = "mutation($document:JSONObject!){createDocument(document:$document){id}}";
    let mut used = BTreeSet::new();
    while used.len() < 2 {
        let draft = client.new_document(DRIVE, None, Creation::default())?;
        let id = draft["header"]["id"].as_str().context("no ID")?.to_owned();
        let document = json!({ "document": draft });
        pair.data(HOME, create, document.clone()).await?;
        let object = usize::from(!pair.has(0, &id).await?);
        assert!(pair.has(object, &id).await?);
        used.insert(object);
        let (_, again) = pair.call(HOME, None, false, create, document).await?;
        ensure!(!again["errors"].is_null(), "the ID is taken: {again}");
        assert!(!pair.has(1 - object, &id).await?);
    }
    Ok(())
}

#[tokio::test]
async fn a_name_of_another_object_is_taken_on_each_way() -> Result<()> {
    let pair = Pair::open().await?;
    let (home, far) = (pair.client(HOME), pair.client(1));
    let drive = far.create_named(DRIVE, "Far").await?.key();
    let id = &drive.document_id;

    // A slug would lead the requests for the drive to another document.
    let note = home.create_named(ph_examples::SPRINT, "Note").await?.key();
    far.slug(&drive, "team").await?;
    for slug in [id, "team"] {
        let error = home.slug(&note, slug).await.map(drop);
        let error = format!("{:#}", error.expect_err("the name is taken"));
        assert!(error.contains("DocumentSlugAlreadyExistsError"), "{error}");
    }

    // A peer cannot choose another slug, so its document arrives with this one.
    let peer = Client::from(Reactor::memory(ph_examples::registry()?)?);
    let same = peer.create_named(ph_examples::SPRINT, "Same").await?.key();
    peer.slug(&same, "team").await?;
    let streams = peer.reactor().history(&same).await?.streams;
    for scope in ["document", "header"] {
        let actions = streams[scope].iter().map(|op| op.action.clone()).collect();
        let sender = Admission::Peer {
            channel: "peer".into(),
            document_type: ph_examples::SPRINT.into(),
        };
        let sent = home.reactor().submit_as(&same, actions, sender).await?;
        sent.readable().await?.ensure_applied()?;
    }
    assert_eq!(home.read().require(&same).await?.header.slug, "team");
    assert_eq!(far.read().require(&drive).await?.header.slug, "team");

    // No route sees the documents that sync, batches and packages make.
    let draft = || home.new_document(ph_examples::SPRINT, None, Creation::default());
    let create = async |client: &Client, draft: &Value| {
        let made = client.create_document(draft).await?;
        made.written().await?.ensure_success()
    };
    let first = draft()?;
    create(&far, &first).await?;
    let error = create(&home, &first).await.expect_err("the ID is taken");
    assert!(Fault::DOCUMENT_ALREADY_EXISTS.caused(&error), "{error:#}");
    // At the same time, one of them can be made, and never both.
    for _ in 0..10 {
        let draft = draft()?;
        let made = tokio::join!(create(&home, &draft), create(&far, &draft));
        assert!(made.0.is_err() || made.1.is_err(), "it is there twice");
    }
    // Without an answer, the other object could have it.
    let second = draft()?;
    pair.down(1, true);
    let error = create(&home, &second).await.expect_err("nobody knows");
    assert!(Fault::TRUST_UNAVAILABLE.caused(&error), "{error:#}");
    pair.down(1, false);
    create(&home, &second).await
}
#[tokio::test]
async fn the_graph_of_a_drive_spreads_new_drives() -> Result<()> {
    let pair = Pair::open().await?;
    let create = r#"mutation { ReactorDrive { createDocument(name: "a") { id } } }"#;
    let mut used = BTreeSet::new();
    for _ in 0..200 {
        let made = pair.data(HOME, create, Value::Null).await?;
        let id = made["ReactorDrive"]["createDocument"]["id"].as_str();
        used.insert(pair.has(1, id.context("no drive")?).await?);
        if used.len() == 2 {
            return Ok(());
        }
    }
    anyhow::bail!("one object got no drive")
}

#[tokio::test]
async fn a_removed_member_loses_access_in_all_objects() -> Result<()> {
    let pair = Pair::open().await?;
    pair.login().await?;
    let group = pair.group().await?;
    let docs = [
        pair.guarded(0, &group).await?,
        pair.guarded(1, &group).await?,
    ];
    for (object, doc) in docs.iter().enumerate() {
        assert!(pair.reads(object, &doc.document_id).await?);
        let (_, stranger) = pair
            .call(object, None, false, READ, json!({"id":doc.document_id}))
            .await?;
        assert!(stranger["data"]["document"].is_null());
    }
    // Nobody sees the copy, and nobody can change the group there.
    let id = &group.document_id;
    assert_eq!(pair.code(1, None, READ, id).await?, "WRONG_OBJECT");
    let edit = Action::new("ADD_MEMBER", json!({"address":"0xother"}));
    let edit = pair.host(1).reactor.execute(&group, vec![edit]).await;
    let edit = match edit {
        Ok(job) => job.ensure_applied(),
        Err(error) => Err(error),
    };
    assert!(edit.is_err());
    // Nobody asks while nothing happens.
    let before = pair.questions();
    sleep(Duration::from_secs(3)).await;
    assert_eq!(pair.questions(), before);

    pair.client(HOME).roster(&group).remove(MEMBER).await?;
    let removed = Instant::now();
    assert!(!pair.reads(0, &docs[0].document_id).await?);
    while pair.reads(1, &docs[1].document_id).await? {
        ensure!(removed.elapsed() < Duration::from_secs(5), "still a member");
        sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

#[tokio::test]
async fn an_object_takes_only_new_operations_of_groups_after_a_start() -> Result<()> {
    let pair = Pair::open().await?;
    pair.login().await?;
    // Together they are too large for one answer.
    let mut docs = vec![];
    for _ in 0..6 {
        let group = pair.group().await?;
        let large = "x".repeat(1024 * 1024);
        let large = Action::new("ADD_MEMBER", json!({ "address": large }));
        pair.client(HOME).apply(&group, large).await?;
        docs.push((pair.guarded(1, &group).await?.document_id, group));
    }
    let pair = pair.again().await?;
    for (doc, _) in &docs {
        assert!(pair.reads(1, doc).await?);
    }
    for answer in &*pair.wire.shared.lock().unwrap() {
        assert!(!answer.contains("ADD_MEMBER"), "an old operation came");
    }
    // An object that knows nothing needs several answers.
    let (stores, app) = (pair.stores.clone(), pair.app);
    for (_, group) in &docs {
        let mut batch = ph_store::Commit::default();
        batch.delete("reactor.group-place", &group.document_id);
        stores[1].commit(batch).await?;
    }
    let pair = Pair::on(stores, pair.identity, app, false).await?;
    for (doc, _) in &docs {
        assert!(pair.reads(1, doc).await?);
    }
    let answers = std::mem::take(&mut *pair.wire.shared.lock().unwrap());
    let large: Vec<_> = answers
        .iter()
        .filter(|a| a.contains("ADD_MEMBER"))
        .collect();
    assert!(large.len() > 1);
    assert!(large.iter().all(|answer| answer.len() < 6 * 1024 * 1024));
    // What changes now still arrives.
    let (doc, group) = &docs[0];
    pair.client(HOME).roster(group).remove(MEMBER).await?;
    let removed = Instant::now();
    while pair.reads(1, doc).await? {
        ensure!(removed.elapsed() < Duration::from_secs(5), "still a member");
        sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

#[tokio::test]
async fn a_group_that_fails_does_not_stop_the_others() -> Result<()> {
    let pair = Pair::open().await?;
    pair.login().await?;
    let mut groups = [pair.group().await?, pair.group().await?];
    // The object takes them in this order.
    groups.sort_by(|a, b| a.document_id.cmp(&b.document_id));
    let [bad, good] = groups;
    let hidden = pair.guarded(1, &bad).await?.document_id;
    let doc = pair.guarded(1, &good).await?.document_id;
    let pair = pair.again().await?;
    let mut damaged = Commit::default();
    damaged.put("reactor.head", bad.storage_key(), json!("damaged"));
    pair.stores[HOME].commit(damaged).await?;
    assert!(pair.reads(1, &doc).await?);
    // The answer about the damaged one has the other one too.
    let shared = std::mem::take(&mut *pair.wire.shared.lock().unwrap());
    let shared = shared.iter().map(|answer| {
        let answer: Value = serde_json::from_str(answer).unwrap();
        answer["groups"]
            .as_object()
            .map_or(0, |groups| groups.len())
    });
    assert_eq!({ shared }.find(|count| *count > 0), Some(2));
    assert!(!pair.reads(1, &hidden).await?);
    Ok(())
}

#[tokio::test]
async fn an_object_that_cannot_ask_the_home_refuses_the_members() -> Result<()> {
    let pair = Pair::open().await?;
    pair.login().await?;
    let group = pair.group().await?;
    let doc = pair.guarded(1, &group).await?;
    let open = pair
        .client(1)
        .create_named(ph_examples::SPRINT, "Open")
        .await?;
    assert!(pair.reads(1, &doc.document_id).await?);
    pair.down(HOME, true);
    sleep(Duration::from_millis(2100)).await;
    let query = json!({"id":doc.document_id});
    let (_, answer) = pair.call(1, None, true, READ, query).await?;
    assert!(answer["data"]["document"].is_null(), "{answer}");
    assert!(!answer["errors"].is_null());
    // The rest goes on without the home.
    let query = json!({"id":open.key().document_id});
    let (_, answer) = pair.call(1, None, false, READ, query).await?;
    assert!(answer["errors"].is_null(), "{answer}");
    pair.down(HOME, false);
    assert!(pair.reads(1, &doc.document_id).await?);
    Ok(())
}

#[tokio::test]
async fn a_revoked_credential_ends_in_all_objects() -> Result<()> {
    let pair = Pair::open().await?;
    let doc = pair
        .client(1)
        .create_named(ph_examples::SPRINT, "Open")
        .await?;
    let id = doc.key().document_id;
    let read = async || pair.call(1, None, true, READ, json!({"id":id})).await;
    assert_eq!(read().await?.0, 401);
    pair.login().await?;
    sleep(Duration::from_millis(2100)).await;
    assert_eq!(read().await?.0, 200);
    let credentials = &pair.host(HOME).credentials;
    credentials.change(|all| all.revoke(&pair.claims())).await?;
    sleep(Duration::from_millis(2100)).await;
    assert_eq!(read().await?.0, 401);
    Ok(())
}

#[tokio::test]
async fn a_search_over_all_objects_has_each_document_once() -> Result<()> {
    let pair = Pair::open().await?;
    let mut expected = BTreeSet::new();
    for object in [0, 1] {
        let client = pair.client(object);
        for _ in 0..250 {
            let doc = client.create_named(ph_examples::SPRINT, "Old").await?;
            expected.insert(doc.key().document_id);
        }
    }
    let (mut found, mut cursor, mut pages) = (vec![], Value::Null, 0);
    loop {
        let page = pair
            .data(HOME, FIND, json!({"cursor":cursor,"limit":100}))
            .await?;
        let page = &page["findDocuments"];
        let items = page["items"].as_array().context("no items")?;
        ensure!(items.len() <= 100, "the page is too large");
        found.extend(
            items
                .iter()
                .map(|item| item["id"].as_str().unwrap().to_owned()),
        );
        pages += 1;
        // Somebody creates more between two pages.
        for object in [0, 1] {
            pair.client(object)
                .create_named(ph_examples::SPRINT, "Later")
                .await?;
        }
        if page["hasNextPage"] == false {
            break;
        }
        cursor = page["cursor"].clone();
    }
    let once: BTreeSet<_> = found.iter().cloned().collect();
    assert_eq!(once.len(), found.len(), "a document came twice");
    assert!(expected.is_subset(&once), "a document is missing");
    assert!(pages <= 8);
    pair.down(1, true);
    let (_, answer) = pair
        .call(HOME, None, false, FIND, json!({"cursor":"1.","limit":100}))
        .await?;
    assert_eq!(
        answer["errors"][0]["extensions"]["code"],
        "TRUST_UNAVAILABLE"
    );
    Ok(())
}

/// The code of a package can also search in the background.
#[tokio::test]
async fn package_code_finds_documents_by_name_in_all_objects() -> Result<()> {
    let pair = Pair::open().await?;
    let (mut ids, mut slugs) = (vec![], vec![]);
    for n in 0..6 {
        let slug = format!("sprint-{n}");
        let options = Creation {
            slug: slug.clone(),
            ..Default::default()
        };
        let client = pair.client(n % 2);
        let doc = client.create(ph_examples::SPRINT, options).await?;
        ids.push(doc.document().await?.header.id);
        slugs.push(slug);
    }
    slugs.insert(2, "missing".into());
    let filter = Filter {
        document_type: Some(ph_examples::SPRINT.into()),
        ..Default::default()
    };
    for object in [0, 1] {
        let host = pair.host(object);
        let ctx = host.request(host.authenticate_request(None).await?);
        for (names, by_slug) in [(&ids, false), (&slugs, true)] {
            let (mut found, mut place) = (vec![], Some(0));
            while let Some(from) = place {
                let range = from..from + 4;
                let page = ctx.find_named(&filter, names, by_slug, range).await?;
                assert_eq!(page.0.len(), if from == 0 { 4 } else { 2 });
                found.extend(page.0.into_iter().map(|doc| doc.header.id));
                place = page.1;
            }
            assert_eq!(found, ids);
        }
        assert!(ctx.package_searches_objects(&filter));
        let page = ctx.find_in_objects(&filter, "", 10).await?;
        assert_eq!((page.0.len(), page.1), (6, None));
    }
    // Many unknown names make no more questions, and no page has too many.
    let mut names: Vec<_> = (0..100).map(|n| format!("nobody-{n}")).collect();
    names.extend(ids.iter().rev().cloned());
    let ctx = pair.host(HOME).request(Default::default());
    let asked = pair.questions();
    let (found, next) = ctx.find_named(&filter, &names, false, 0..1).await?;
    assert_eq!((found.len(), next), (1, Some(101)));
    assert_eq!(found[0].header.id, ids[5]);
    assert_eq!(pair.questions() - asked, 1);
    // It never says that a document of a silent object is missing.
    pair.down(1, true);
    let host = pair.host(HOME);
    let ctx = host.request(host.authenticate_request(None).await?);
    assert!(ctx.find_named(&filter, &ids, false, 0..4).await.is_err());
    assert_eq!(
        ctx.find_named(&filter, &ids[..1], false, 0..4)
            .await?
            .0
            .len(),
        1
    );
    // A request that names a drive is only for the object of the drive.
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("drive-id", "drive".parse()?);
    let identity = host.authenticate_request(None).await?;
    let ctx = host.request(identity.for_request(&headers));
    assert!(!ctx.package_searches_objects(&filter));
    assert_eq!(ctx.find_named(&filter, &ids, false, 0..6).await?.0.len(), 3);
    Ok(())
}

/// No caller sent a credential for it, and this server asks each one for it.
#[tokio::test]
async fn work_of_the_server_finds_documents_in_all_objects() -> Result<()> {
    let pair = Pair::made(2, true).await?;
    let group = pair.group().await?;
    let guarded = pair.guarded(1, &group).await?.document_id;
    let filter = Filter {
        document_type: Some(ph_examples::SPRINT.into()),
        ..Default::default()
    };
    let host = pair.host(HOME);
    let member = ph_sdk::Subject {
        address: Some(MEMBER.into()),
        ..Default::default()
    };
    for (ctx, sees) in [
        (host.request(Default::default()), false),
        (host.acting_for(member), true),
        (host.processor_context(), true),
    ] {
        let expected: &[&String] = if sees { &[&guarded] } else { &[] };
        let names = std::slice::from_ref(&guarded);
        let named = ctx.find_named(&filter, names, false, 0..9).await?.0;
        let listed = ctx.find_in_objects(&filter, "", 9).await?.0;
        for found in [named, listed] {
            let ids: Vec<_> = found.iter().map(|doc| &doc.header.id).collect();
            assert_eq!(ids, expected);
        }
    }
    Ok(())
}

/// All of them together can need more memory than an object has.
#[tokio::test]
async fn a_page_from_several_objects_has_a_limit_for_its_size() -> Result<()> {
    let pair = Pair::open().await?;
    let mut ids = vec![];
    for n in 0..6 {
        let client = pair.client(1 - n % 2);
        let doc = client.create_named(ph_examples::SPRINT, "Large").await?;
        let goal = json!({"goal":"x".repeat(1_500_000)});
        let goal = Action::new("SET_GOAL", goal);
        client.apply(&doc.key(), goal).await?;
        ids.push(doc.header.id);
    }
    let filter = Filter {
        document_type: Some(ph_examples::SPRINT.into()),
        ..Default::default()
    };
    let ctx = pair.host(HOME).request(Default::default());
    // Each page asks the other object once, also if the first name is unknown.
    ids.insert(0, "nobody".into());
    let (mut found, mut place) = (vec![], Some(0));
    while let Some(from) = place {
        let asked = pair.questions();
        let page = ctx.find_named(&filter, &ids, false, from..from + 9).await?;
        assert!((1..6).contains(&page.0.len()), "{}", page.0.len());
        assert!(pair.questions() - asked <= 1);
        found.extend(page.0.into_iter().map(|doc| doc.header.id));
        place = page.1;
    }
    ids.remove(0);
    assert_eq!(found, ids);
    let (mut listed, mut cursor) = (BTreeSet::new(), Some(String::new()));
    while let Some(from) = cursor {
        let page = ctx.find_in_objects(&filter, &from, 9).await?;
        assert!((1..6).contains(&page.0.len()), "{}", page.0.len());
        listed.extend(page.0.into_iter().map(|doc| doc.header.id));
        cursor = page.1;
    }
    assert_eq!(listed, ids.into_iter().collect());
    Ok(())
}

#[tokio::test]
async fn one_object_asks_nobody() -> Result<()> {
    let pair = Pair::with(1).await?;
    pair.login().await?;
    let group = pair.group().await?;
    let doc = pair.guarded(HOME, &group).await?;
    assert!(pair.reads(HOME, &doc.document_id).await?);
    pair.data(HOME, FIND, json!({"limit":100})).await?;
    assert_eq!(pair.questions(), 0);
    Ok(())
}
