use crate::{common, watched::Watched};
use anyhow::{Context, Result, ensure};
use async_graphql::Variables;
use futures::{FutureExt, Stream, StreamExt};
use ph_api::{
    Api, ApiBuilder, FieldRequest, Host, Identity, ModelGraph, Request, RequestContext, Subgraph,
    Value, async_trait, json,
};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_reactor::MemoryStore;
use ph_sdk::{AUTH, Action, Admission, Client, Creation, DocumentKey};
use std::sync::{Arc, atomic::Ordering::SeqCst};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn api() -> Result<Api> {
    let registry = ph_examples::registry()?;
    let model = ModelGraph::new(registry.latest(ph_examples::SPRINT).unwrap())?;
    ApiBuilder::new(Host::open(common::memory(registry)?))
        .graph(model)?
        .build()
}
async fn graphql(api: &Api, query: &str, vars: Value) -> Result<Value> {
    let req = Request::new(query).variables(Variables::from_json(vars));
    let response = api.execute("", Identity::default(), req).await?;
    ensure!(response.errors.is_empty(), "{:?}", response.errors);
    Ok(response.data.into_json()?)
}

#[tokio::test]
async fn typed_creation_async_jobs_history_paging_and_aliases() -> Result<()> {
    let api = api()?;
    let created=graphql(&api,r#"mutation { Sprint {createDocument(name:"Typed",slug:"s1",initialState:{global:{goal:"start"}}){id name state {global{goal}}}}}"#,json!({})).await?;
    let doc = &created["Sprint"]["createDocument"];
    assert_eq!(doc["state"]["global"]["goal"], "start");
    let mutation = graphql(
        &api,
        r#"mutation {Sprint {addTaskAsync(documentIdOrSlug:"s1",input:{id:"t1",title:"Next"})}}"#,
        json!({}),
    )
    .await?;
    let id = mutation["Sprint"]["addTaskAsync"].as_str().unwrap();
    let job = api.host.reactor.handle(id).await?.readable().await?;
    let view=graphql(&api,r#"query($consistency:ConsistencyTokenInput!,$job:String!){
        document(idOrSlug:"s1",consistency:$consistency){document{id state operations(filter:{scopes:["global"]}){items{action{type input}}}}}
        jobStatus(jobId:$job){documentId status consistencyToken{coordinates{operationIndex}}}
        documentModels(namespace:"lab",paging:{limit:1}){items{id} hasNextPage cursor}
        evaluateActions(documentIdOrSlug:"s1",candidates:[]){allAllowed anyAllowed allDenied anyDenied}
    }"#,json!({"consistency":job.consistency_token,"job":id})).await?;
    assert_eq!(view["document"]["document"]["id"], doc["id"]);
    assert_eq!(
        view["document"]["document"]["operations"]["items"][0]["action"]["type"],
        "ADD_TASK"
    );
    assert_eq!(view["jobStatus"]["status"], "READ_READY");
    assert_eq!(view["documentModels"]["hasNextPage"], true);
    assert_eq!(
        view["evaluateActions"],
        json!({"allAllowed":false,"anyAllowed":false,"allDenied":false,"anyDenied":false})
    );
    Ok(())
}

#[tokio::test]
async fn relationships_can_be_updated_and_moved_only_as_in_typescript() -> Result<()> {
    let api = api()?;
    for slug in ["a", "b", "c"] {
        let create = r#"mutation($s:String!){Sprint{createDocument(name:"Any",slug:$s){id}}}"#;
        graphql(&api, create, json!({"s": slug})).await?;
    }
    let relate = |field: &str, order: u32| {
        format!(
            r#"mutation{{{field}(sourceIdOrSlug:"a",targetIdOrSlug:"c",relationshipType:"ref",metadata:{{order:{order}}}){{id}}}}"#
        )
    };
    let update = relate("updateRelationship", 1);
    let refused = api
        .execute("", Identity::default(), Request::new(&update))
        .await?;
    let error = json!(refused.errors);
    assert_eq!(error[0]["extensions"]["code"], "RelationshipNotFoundError");

    graphql(&api, &relate("addRelationship", 1), json!({})).await?;
    graphql(&api, &relate("addRelationship", 99), json!({})).await?;
    let edges = r#"{documentIncomingRelationshipEdges(targetIdOrSlug:"c"){items{metadata}}}"#;
    let kept = json!({"documentIncomingRelationshipEdges":{"items":[{"metadata":{"order":1}}]}});
    assert_eq!(graphql(&api, edges, json!({})).await?, kept);
    // To the same parent, to another one, and once more.
    for to in ["a", "b", "b"] {
        let moved = r#"mutation($to:String!){moveRelationship(sourceParentIdOrSlug:"a",targetParentIdOrSlug:$to,targetIdOrSlug:"c",relationshipType:"ref"){target{slug}}}"#;
        let moved = graphql(&api, moved, json!({"to": to})).await?;
        assert_eq!(moved["moveRelationship"]["target"]["slug"], to);
        assert_eq!(graphql(&api, edges, json!({})).await?, kept);
    }
    Ok(())
}

#[tokio::test]
async fn a_client_cannot_use_a_slug_twice() -> Result<()> {
    let api = api()?;
    let create = r#"mutation{Sprint{createDocument(name:"Any",slug:"plan"){id}}}"#;
    graphql(&api, create, json!({})).await?;
    let other = r#"mutation{Sprint{createDocument(name:"Any",slug:"other"){id}}}"#;
    graphql(&api, other, json!({})).await?;
    let rename = r#"mutation($action:ActionInput!){execute(documentIdOrSlug:"other",actions:[$action]){slug}}"#;
    let action = json!(Action::scoped("header", "SET_SLUG", json!({"slug":"plan"})));
    for (query, vars) in [(create, json!({})), (rename, json!({"action":action}))] {
        let request = Request::new(query).variables(Variables::from_json(vars));
        let refused = api.execute("", Identity::default(), request).await?;
        let error = json!(refused.errors);
        let code = &error[0]["extensions"]["code"];
        assert_eq!(code, "DocumentSlugAlreadyExistsError", "{error}");
    }
    Ok(())
}

#[tokio::test]
async fn an_action_needs_a_time_that_typescript_accepts() -> Result<()> {
    let api = api()?;
    let create = r#"mutation{Sprint{createDocument(name:"Any",slug:"a"){id}}}"#;
    graphql(&api, create, json!({})).await?;
    let stored = api.host.reactor.store().head().await?;
    for time in ["2026-01-02T03:04:05.678+00:00", "2026-01-02T03:04:05+02:00"] {
        let mut action = json!(Action::new("SET_GOAL", json!({"goal":"Late"})));
        action["timestampUtcMs"] = json!(time);
        let vars = json!({"action":action});
        for field in [
            "execute(documentIdOrSlug",
            "mutateDocument(documentIdentifier",
        ] {
            let query =
                format!(r#"mutation($action:JSONObject!){{{field}:"a",actions:[$action]){{id}}}}"#);
            let query = match field.starts_with("execute") {
                true => query.replace("JSONObject", "ActionInput"),
                false => query,
            };
            let request = Request::new(query).variables(Variables::from_json(vars.clone()));
            let refused = api.execute("", Identity::default(), request).await?;
            let error = json!(refused.errors)[0].clone();
            let code = &error["extensions"]["code"];
            assert_eq!(code, "InvalidOperationTimestampError", "{error}");
            assert!(error["message"].as_str().unwrap().contains(time), "{error}");
        }
    }
    assert_eq!(api.host.reactor.store().head().await?, stored);
    Ok(())
}

struct Echo(&'static str, &'static str);
#[async_trait]
impl Subgraph for Echo {
    fn name(&self) -> &str {
        "echo"
    }
    fn sdl(&self) -> &str {
        self.0
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        let visible = ctx.find(&Default::default()).await?;
        Ok(json!(format!(
            "{} {} {}",
            self.1,
            request.arguments["name"].as_str().unwrap(),
            visible.len()
        )))
    }
}
#[tokio::test]
async fn replacement_validates_all_schemas_before_publication() -> Result<()> {
    const SDL: &str = "type Query {hello(name:String!):String!}";
    let api = api()?;
    let query = r#"{hello(name:"Ada")}"#;
    api.replace(Arc::new(Echo(SDL, "Hi")))?;
    let old = api.schema("echo")?;
    assert_eq!(graphql(&api, query, json!({})).await?["hello"], "Hi Ada 0");
    assert!(
        api.replace(Arc::new(Echo("type Query {document: String}", "Conflict")))
            .is_err()
    );
    assert_eq!(graphql(&api, query, json!({})).await?["hello"], "Hi Ada 0");
    api.replace(Arc::new(Echo(SDL, "Hello")))?;
    assert_eq!(
        graphql(&api, query, json!({})).await?["hello"],
        "Hello Ada 0"
    );
    let old_response = old
        .execute(Request::new(query).data(api.host.request(Identity::default())))
        .await;
    assert_eq!(old_response.data.into_json()?["hello"], "Hi Ada 0");
    api.remove("echo")?;
    assert!(api.schema("echo").is_err());
    Ok(())
}

#[tokio::test]
async fn host_credentials_policy_and_late_revocation() -> Result<()> {
    let r = common::memory(ph_examples::registry()?)?;
    let credentials = Credentials::default();
    let address = "0x000000000000000000000000000000000000aaaa";
    let app = AppKey::generate();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: address.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    let bearer = app.bearer(address, "eip155", 1, now, 120, None)?;
    let host = Host::new(
        r,
        Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
        credentials.clone(),
    );
    assert!(host.authenticate(Some(&bearer)).is_err());
    credentials.grant(&claims, None)?;
    let ctx = host.request(host.authenticate(Some(&bearer))?);
    let doc = ctx.create(ph_examples::SPRINT, Default::default()).await?;
    assert!(ctx.get(&doc.key()).await?.is_some());
    assert!(
        host.request(Identity::default())
            .get(&doc.key())
            .await?
            .is_none()
    );
    assert!(
        ctx.submit(
            &doc.key(),
            vec![Action::scoped(
                AUTH,
                "INITIALIZE_AUTH",
                json!({"version":1,"grants":[]})
            )]
        )
        .await
        .is_err()
    );
    credentials.revoke(&claims)?;
    assert!(ctx.valid().is_err());
    assert!(ctx.get(&doc.key()).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn rust_http_request_and_serve_round_trip() -> Result<()> {
    let api = api()?;
    let origin = Client::new(api.host.reactor.clone());
    let drive = origin.create_named(ph_examples::DRIVE, "Data").await?;
    let file = origin
        .drive(&drive.key())
        .create(ph_examples::SPRINT, "File", None)
        .await?;
    let server = ph_api::serve(api, "127.0.0.1:0".parse()?).await?;
    let local = common::memory(ph_examples::registry()?)?;
    let mgr = ph_sync::SyncManager::new(local.clone());
    let remote = ph_sync::Remote::drive("live", &drive.header.id);
    let transport = ph_sync_graphql::Graphql::new(&format!("http://{}/graphql/r", server.address))?;
    let timeout = Duration::from_secs(5);
    let result = mgr.sync(&remote, &transport, timeout).await?;
    assert_eq!(result.applied, 5);
    local
        .execute(
            &file.key(),
            vec![Action::new("SET_GOAL", json!({"goal":"Shared"}))],
        )
        .await?;
    let result = mgr.sync(&remote, &transport, timeout).await?;
    assert_eq!(result.pushed, 1);
    assert_eq!(
        origin.read().require(&file.key()).await?.state,
        local.local().require(&file.key()).await?.state
    );
    server.stop().await?;
    Ok(())
}

#[tokio::test]
async fn versioned_code_first_abstracts_defaults_and_introspection() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    registry.register_all(ph_sprint_example::board::models()?)?;
    let model = ModelGraph::new(registry.latest("lab/board").unwrap())?;
    let api = ApiBuilder::new(Host::open(common::memory(registry)?))
        .graph(model)?
        .build()?;
    graphql(
        &api,
        r#"mutation {Board{ createDocument(name:"Team",slug:"weekly"){id} }}"#,
        json!({}),
    )
    .await?;
    graphql(
        &api,
        r#"mutation {Board{ renameBoard(documentIdOrSlug:"weekly",input:{title:"Week 02"}){id} }}"#,
        json!({}),
    )
    .await?;
    let updated = graphql(
        &api,
        r#"mutation {Board{ addItem(docId:"weekly",input:{item:{id:"task-1",title:"Review"}}) {
        state { global { title items { id status } history {
            __typename
            ... on Board_BoardRenamed {title}
            ... on Board_ActivityRecord {source}
            ... on Board_ItemAdded {item}
        } } }
    } }}"#,
        json!({}),
    )
    .await?;
    let global = &updated["Board"]["addItem"]["state"]["global"];
    assert_eq!(global["items"][0]["status"], "PLANNED");
    assert_eq!(global["history"][0]["__typename"], "Board_BoardRenamed");
    assert_eq!(global["history"][0]["title"], "Week 02");
    assert!(global["history"][0]["source"].is_string());
    assert_eq!(global["history"][1]["__typename"], "Board_ItemAdded");
    assert_eq!(global["history"][1]["item"], "task-1");
    let info=graphql(&api,r#"{
        status:__type(name:"Board_Status"){description enumValues(includeDeprecated:true){name description isDeprecated deprecationReason}}
        work:__type(name:"Board_WorkItemInput"){inputFields{name defaultValue}}
        query:__type(name:"BoardQueries"){fields{ name args(includeDeprecated:true){name isDeprecated deprecationReason} }}
    }"#,json!({})).await?;
    assert_eq!(info["status"]["description"], "Work item status");
    assert_eq!(
        info["status"]["enumValues"][0]["description"],
        "Waiting for a slot"
    );
    assert_eq!(info["status"]["enumValues"][2]["isDeprecated"], true);
    assert_eq!(info["work"]["inputFields"][2]["defaultValue"], "PLANNED");
    assert_eq!(
        info["query"]["fields"][0]["args"][1]["deprecationReason"],
        "Use idOrSlug."
    );
    let err=api.execute("",Identity::default(),Request::new(r#"mutation {Board{ renameBoard(documentIdOrSlug:"weekly",docId:"weekly",input:{title:"wrong"}){id} }}"#)).await?;
    assert_eq!(err.errors.len(), 1);
    assert_eq!(json!(err.errors[0])["extensions"]["code"], "BAD_USER_INPUT");
    Ok(())
}

#[tokio::test]
async fn connect_drive_union_fragments_keep_fields_aliases_and_validation() -> Result<()> {
    let api = api()?;
    let c = Client::new(api.host.reactor.clone());
    let drive = c.create_named(ph_examples::DRIVE, "Union test").await?;
    let d = c.drive(&drive.key());
    let file = d.create(ph_examples::SPRINT, "Notes", None).await?;
    let vars = json!({"drive":drive.header.id,"file":file.header.id,"include":true});
    let query = r#"query List($drive:ID!,$file:ID!,$include:Boolean!){
      listing:driveNodes(driveId:$drive){items:results{...DriveNodeFields}}
      item:driveNode(driveId:$drive,id:$file){
        __typename
        ... on DriveNode { ...DriveNodeFields @include(if:$include) }
      }
    }
    fragment DriveNodeFields on DriveNode{
      ... on DriveFileNode { key:id title:name documentType }
      ... on DriveFolderNode { key:id title:name }
    }"#;
    let node = json!({"key":file.header.id,"title":"Notes","documentType":ph_examples::SPRINT});
    let data = graphql(&api, query, vars.clone()).await?;
    assert_eq!(data["listing"]["items"], json!([node]));
    assert_eq!(data["item"]["key"], file.header.id);
    let mut omitted = vars.clone();
    omitted["include"] = json!(false);
    let data = graphql(&api, query, omitted).await?;
    assert_eq!(data["item"], json!({"__typename":"DriveFileNode"}));
    let graph = api.schema("r")?;
    for bad in [
        query.replace("key:id", "key:noSuchField"),
        query.replace("on DriveNode{", "on PHDocument{"),
        query.replace("key:id title:name documentType", "...DriveNodeFields"),
    ] {
        let response = graph
            .execute(
                Request::new(bad)
                    .variables(Variables::from_json(vars.clone()))
                    .data(api.host.request(Identity::default())),
            )
            .await;
        assert!(!response.errors.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn both_creation_routes_attach_drive_files_and_reject_foreign_or_protected_drafts()
-> Result<()> {
    use ph_sdk::{Creation, system_models};
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let graph = ModelGraph::new(registry.latest(ph_examples::SPRINT).unwrap())?;
    let reactor = common::memory(registry)?;
    let c = Client::new(reactor.clone());
    let api = ApiBuilder::new(Host::open(reactor)).graph(graph)?.build()?;
    let parent = c.create_named(system_models::DRIVE, "Drive").await?;
    let key = parent.key();
    let create = r#"mutation ($parent:String!,$draft:JSONObject!) {
      createDocument(document:$draft,parentIdOrSlug:$parent){id}
    }"#;
    let foreign = Client::new(common::memory(ph_examples::registry()?)?).new_document(
        ph_examples::SPRINT,
        None,
        Creation::default(),
    )?;
    let mut protected = c.new_document(ph_examples::SPRINT, None, Creation::default())?;
    protected["state"]["auth"]["version"] = json!(1);
    let before = c.reactor().store().head().await?;
    for draft in [
        foreign,
        protected,
        json!({"documentType":ph_examples::SPRINT}),
    ] {
        let result = graphql(
            &api,
            create,
            json!({"parent":key.document_id,"draft":draft}),
        )
        .await;
        assert!(result.is_err());
        assert_eq!(c.reactor().store().head().await?, before);
    }
    let draft = c.new_document(
        ph_examples::SPRINT,
        None,
        Creation {
            name: "Manual".into(),
            ..Default::default()
        },
    )?;
    let result = graphql(
        &api,
        create,
        json!({"parent":key.document_id,"draft":draft}),
    )
    .await?;
    assert_eq!(result["createDocument"]["id"], draft["header"]["id"]);
    let result=graphql(&api,
        r#"mutation ($parent:String!){ Sprint{createDocument(name:"Typed",parentIdOrSlug:$parent){id}}}"#,
        json!({"parent":key.document_id})).await?;
    let doc = c.read().require(&key).await?;
    assert_eq!(doc.relationships.len(), 2);
    for child in [
        &draft["header"]["id"],
        &result["Sprint"]["createDocument"]["id"],
    ] {
        let edge = doc
            .relationships
            .iter()
            .find(|edge| edge.target_id == *child)
            .unwrap();
        assert_eq!(edge.relationship_type, "drive/child");
    }
    let listing = c.drive(&key).listing().await?;
    let mut nodes = listing.list(None, None);
    nodes.sort_by_key(|n| n.name.clone());
    assert_eq!(
        nodes.iter().map(|n| n.name.as_str()).collect::<Vec<_>>(),
        ["Manual", "Typed"]
    );
    // The id of a draft can be the id of a folder, which it would hide.
    let taken = c.new_document(ph_examples::SPRINT, None, Creation::default())?;
    let folder = taken["header"]["id"].as_str().unwrap();
    c.apply(&key, ph_drive::add_folder(folder, "Folder", None))
        .await?;
    let taken = json!({"parent":key.document_id,"draft":taken});
    let refused = graphql(&api, create, taken).await.unwrap_err();
    assert!(refused.to_string().contains("invalid file id"), "{refused}");
    Ok(())
}

#[tokio::test]
async fn a_client_does_not_find_a_deleted_document_but_its_history_stays() -> Result<()> {
    let api = api()?;
    let create = r#"mutation { Sprint { createDocument(name:"A",slug:"a") { id } } }"#;
    let created = graphql(&api, create, json!({})).await?;
    let id = json!({"id": created["Sprint"]["createDocument"]["id"]});
    let rename =
        r#"mutation($id:String!) { renameDocument(documentIdOrSlug:$id,name:"B") { id } }"#;
    graphql(&api, rename, id.clone()).await?;
    let reads = [
        "query($id:String!) { document(idOrSlug:$id) { document { id state } } }",
        "query($id:String!) { Sprint { document(idOrSlug:$id) { document { id } } } }",
    ];
    for query in reads {
        graphql(&api, query, id.clone()).await?;
    }
    let delete = "mutation($id:String!) { deleteDocument(idOrSlug:$id) }";
    assert_eq!(
        graphql(&api, delete, id.clone()).await?["deleteDocument"],
        true
    );
    for query in reads {
        let request = Request::new(query).variables(Variables::from_json(id.clone()));
        let answer = json!(api.execute("", Identity::default(), request).await?);
        assert_eq!(
            answer["errors"][0]["extensions"]["code"], "NOT_FOUND",
            "{answer}"
        );
    }
    // A peer has to find the deletion, and an administrator the history.
    let rest = r#"query($id:String!) {
        documentServed(idOrSlug:$id)
        documentOperations(filter:{documentIdOrSlug:$id}) { items { action { type } } }
    }"#;
    let rest = graphql(&api, rest, id).await?;
    assert_eq!(rest["documentServed"], true);
    let history = rest["documentOperations"]["items"].to_string();
    for kind in ["SET_NAME", "DELETE_DOCUMENT"] {
        assert!(history.contains(kind), "{history}");
    }
    Ok(())
}

async fn job_changes(
    api: &Api,
    who: &Identity,
    id: &str,
) -> Result<impl Stream<Item = Value> + Unpin + use<>> {
    let query = "subscription($id:String!){jobChanges(jobId:$id){jobId status}}";
    let request = Request::new(query).variables(Variables::from_json(json!({"id":id})));
    let changes = api.subscribe("r", who.clone(), request).await?;
    Ok(changes.map(|answer| json!(answer)["data"]["jobChanges"]["status"].clone()))
}

/// A client can subscribe after the job ended. The stream ends with the status
/// that nothing follows.
#[tokio::test]
async fn a_subscriber_gets_the_status_of_a_job_now_and_at_its_end() -> Result<()> {
    let api = api()?;
    let reactor = &api.host.reactor;
    let made = reactor.create(ph_examples::SPRINT, Creation::default());
    let key = made.await?.document().await?.key();
    let goal = Action::new("SET_GOAL", json!({"goal":"a"}));
    // The job waits until somebody runs it.
    let job = reactor.accept(&key, vec![goal], Admission::Local).await?;
    let nobody = Identity::default();
    let mut running = job_changes(&api, &nobody, &job.id).await?;
    assert_eq!(running.next().await, Some(json!("PENDING")));
    reactor.run(&key).await?;
    job.readable().await?;
    let rest: Vec<_> = running.collect().await;
    assert_eq!(rest.last(), Some(&json!("READ_READY")), "{rest:?}");

    let finished = job_changes(&api, &nobody, &job.id).await?;
    let all: Vec<_> = finished.collect().await;
    assert_eq!(all, ["READ_READY"]);
    Ok(())
}

/// A client can wait for a wrong ID for days. The status of a job that it sees
/// still arrives at once, also if another server runs the job.
#[tokio::test(start_paused = true)]
async fn a_subscriber_of_an_unknown_job_reads_the_store_only_now_and_then() -> Result<()> {
    for shared in [false, true] {
        let store = Watched::new(Arc::new(MemoryStore::default()));
        let reactor = common::builder(ph_examples::registry()?).store(store.clone());
        let api = Api::new(Host::open(reactor.build()?))?;
        let reactor = &api.host.reactor;
        let made = reactor.create(ph_examples::SPRINT, Creation::default());
        let key = made.await?.document().await?.key();
        store.shares.store(shared, SeqCst);
        let nobody = Identity::default();

        let mut unknown = job_changes(&api, &nobody, "no-such-job").await?;
        store.take_namespaces();
        let minute = Duration::from_secs(60);
        let answer = tokio::time::timeout(minute, unknown.next()).await;
        assert!(answer.is_err(), "{answer:?}");
        let read = store.take_namespaces()["reactor.job"];
        assert!((2..=20).contains(&read), "{read} reads, shared: {shared}");

        let goal = Action::new("SET_GOAL", json!({"goal":"a"}));
        let job = reactor.accept(&key, vec![goal], Admission::Local).await?;
        let mut running = job_changes(&api, &nobody, &job.id).await?;
        assert_eq!(running.next().await, Some(json!("PENDING")));
        reactor.run(&key).await?;
        job.readable().await?;
        let rest = tokio::time::timeout(Duration::from_millis(500), running.collect::<Vec<_>>());
        assert_eq!(rest.await?.last(), Some(&json!("READ_READY")));
    }
    Ok(())
}

#[tokio::test]
async fn a_job_of_a_hidden_document_tells_a_stranger_nothing() -> Result<()> {
    let address = "0x000000000000000000000000000000000000aaaa";
    let policy = AuthorizationPolicy::DocumentPermissions;
    let host = Host::new(
        common::memory(ph_examples::registry()?)?,
        Authorization::new(policy, [], true),
        Credentials::default(),
    );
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
    let owner = host.authenticate(Some(&app.bearer(address, "eip155", 1, now, 120, None)?))?;
    let ctx = host.request(owner.clone());
    let document = ctx.create(ph_examples::SPRINT, Creation::default()).await?;
    let goal = Action::new("SET_GOAL", json!({"goal":"a"}));
    let job = ctx.submit(&document.key(), vec![goal]).await?;
    job.readable().await?;
    let api = ApiBuilder::new(host).build()?;
    let mut strange = job_changes(&api, &Identity::default(), &job.id).await?;
    let mut own = job_changes(&api, &owner, &job.id).await?;
    let mut seen = None;
    while seen.is_none() {
        assert_eq!(strange.next().now_or_never(), None);
        seen = own.next().now_or_never();
        tokio::task::yield_now().await;
    }
    assert_eq!(seen, Some(Some(json!("READ_READY"))));
    for _ in 0..100 {
        assert_eq!(strange.next().now_or_never(), None);
        tokio::task::yield_now().await;
    }
    Ok(())
}

/// The code is the one of a denied action, also for the author of a signature.
#[tokio::test]
async fn a_denied_write_fails_and_stores_nothing() -> Result<()> {
    let api = api()?;
    let create = r#"mutation{Sprint{createDocument(name:"Any",slug:"a"){id}}}"#;
    graphql(&api, create, json!({})).await?;
    let reactor = &api.host.reactor;
    let key = reactor.resolve(&DocumentKey::main("a")).await?;
    let read = json!({"id":"read","effect":"allow","description":"",
        "capability":{"can":"read"},"principal":{"anyone":true}});
    let mut auth = read.clone();
    auth["id"] = json!("auth");
    auth["capability"] = json!({"can":"execute","scope":AUTH});
    let init = json!({"version":1,"grants":[read,auth]});
    let init = Action::scoped(AUTH, "INITIALIZE_AUTH", init);
    reactor.execute(&key, vec![init]).await?.ensure_applied()?;

    let before = json!(reactor.local().require(&key).await?);
    let author = ph_signing::Identity::ephemeral();
    let write = |field: &str| {
        let goal = Action::new("SET_GOAL", json!({"goal":"No"}));
        // This one alone is permitted.
        let allowed = Action::scoped(AUTH, "REMOVE_GRANT", json!({"id":"read"}));
        let mut actions = [allowed, goal];
        for action in &mut actions {
            author.sign(&key.document_id, action, "")?;
        }
        let query = format!("mutation($a:[JSONObject!]!){{{field}}}");
        let query = match field.starts_with("execute") {
            true => query.replace("JSONObject", "ActionInput"),
            false => query,
        };
        let variables = Variables::from_json(json!({"a":actions}));
        anyhow::Ok(Request::new(query).variables(variables))
    };
    for field in [
        r#"execute(documentIdOrSlug:"a",actions:$a){id}"#,
        r#"mutateDocument(documentIdentifier:"a",actions:$a){id}"#,
    ] {
        let refused = api.execute("", Identity::default(), write(field)?).await?;
        let error = json!(refused.errors)[0].clone();
        assert_eq!(error["extensions"]["code"], "FORBIDDEN", "{error}");
        let text = error["message"].as_str().context("no message")?;
        assert!(
            text.contains("SET_GOAL") && text.contains("grant"),
            "{text}"
        );
    }
    let field = r#"executeAsync(documentIdOrSlug:"a",actions:$a){id}"#;
    let started = api.execute("", Identity::default(), write(field)?).await?;
    let started = started.data.into_json()?;
    let job = started["executeAsync"]["id"].as_str().context("no job")?;
    let mut events = reactor.subscribe();
    while !reactor.job(job).await?.context("no job")?.status.finished() {
        events.recv().await?;
    }
    let status = format!(r#"{{jobStatus(jobId:"{job}"){{status error}}}}"#);
    let ended = graphql(&api, &status, json!({})).await?;
    assert_eq!(ended["jobStatus"]["status"], "FAILED", "{ended}");
    assert_eq!(json!(reactor.local().require(&key).await?), before);
    Ok(())
}

/// One job takes no more actions than this either.
#[tokio::test]
async fn a_list_of_candidates_has_a_limit() -> Result<()> {
    let api = api()?;
    let create = r#"mutation{Sprint{createDocument(name:"Any",slug:"s1"){id}}}"#;
    graphql(&api, create, json!({})).await?;
    let ask = async |count: usize| {
        let query = r#"query($c:[ActionCandidateInput!]!){
            evaluateActions(documentIdOrSlug:"s1",candidates:$c){allAllowed}
        }"#;
        let candidate = json!({"scope":"global","type":"SET_GOAL"});
        graphql(&api, query, json!({"c": vec![candidate; count]})).await
    };
    assert_eq!(ask(4096).await?["evaluateActions"]["allAllowed"], true);
    let error = ask(4097).await.unwrap_err().to_string();
    assert!(error.contains("node.limits.maxActions is 4096"), "{error}");
    Ok(())
}

/// The import of a file has no such limit, but no request can use it.
#[tokio::test]
async fn a_request_cannot_have_more_actions_than_a_job() -> Result<()> {
    let api = api()?;
    let create = r#"mutation{Sprint{createDocument(name:"Any",slug:"a"){id}}}"#;
    graphql(&api, create, json!({})).await?;
    let reactor = &api.host.reactor;
    let key = reactor.resolve(&DocumentKey::main("a")).await?;
    let before = json!(reactor.local().require(&key).await?);
    let author = ph_signing::Identity::ephemeral();
    let mut goal = Action::new("SET_GOAL", json!({"goal":"No"}));
    author.sign(&key.document_id, &mut goal, "")?;
    let actions = json!({"a": vec![goal; 4097]});
    for (kind, field) in [
        (
            "ActionInput",
            "execute(documentIdOrSlug:\"a\",actions:$a){id}",
        ),
        (
            "JSONObject",
            "mutateDocument(documentIdentifier:\"a\",actions:$a){id}",
        ),
    ] {
        let query = format!("mutation($a:[{kind}!]!){{{field}}}");
        let error = graphql(&api, &query, actions.clone()).await.unwrap_err();
        let error = error.to_string();
        assert!(error.contains("node.limits.maxActions is 4096"), "{error}");
    }
    assert_eq!(json!(reactor.local().require(&key).await?), before);
    Ok(())
}

/// The text of a state can have megabytes, so a request must not read it more
/// often than it needs to.
#[tokio::test]
async fn one_request_reads_the_state_only_a_few_times() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let reactor = common::builder(ph_examples::registry()?).store(store.clone());
    let api = Api::new(Host::open(reactor.build()?))?;
    let made = api
        .host
        .reactor
        .create(ph_examples::SPRINT, Creation::default());
    let id = made.await?.document().await?.header.id;
    let read = || store.take_documents().len() + store.take_heads().len();
    read();
    for goal in ["a", "b"] {
        let edit = "mutation($id:String!,$actions:[JSONObject!]!){
            mutateDocument(documentIdentifier:$id,actions:$actions){state}}";
        let action = Action::new("SET_GOAL", json!({"goal":goal}));
        let answer = graphql(&api, edit, json!({"id":id,"actions":[action]})).await?;
        assert_eq!(answer["mutateDocument"]["state"]["global"]["goal"], goal);
        let times = read();
        assert!(times <= 4, "an edit reads the state {times} times");

        let query = "query($id:String!){document(identifier:$id){document{state}}}";
        let answer = graphql(&api, query, json!({"id":id})).await?;
        assert_eq!(
            answer["document"]["document"]["state"]["global"]["goal"],
            goal
        );
        assert_eq!(read(), 1);
    }
    Ok(())
}
