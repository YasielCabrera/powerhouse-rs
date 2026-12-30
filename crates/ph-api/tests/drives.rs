//! The pages of a drive, in the Reactor graph and in the optional subgraph, and
//! the pages of a search.
use crate::common;
use crate::watched;
use anyhow::{Context, Result, ensure};
use async_graphql::Variables;
use ph_api::{
    Api, ApiBuilder, DriveGraph, FieldRequest, Host, Identity, ModelGraph, Request, RequestContext,
    Subgraph, Value, async_trait, json,
};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_reactor::{MemoryStore, Store};
use ph_sdk::{Client, Creation, Document, DocumentKey, Drive, Relationship, system_models};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering::SeqCst},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use watched::Watched;

const OWNER: &str = "0x000000000000000000000000000000000000aaaa";
const GUEST: &str = "0x000000000000000000000000000000000000bbbb";
const PAGE: &str = "query($id:ID!,$paging:ReactorDrivePagingInput,$kind:ReactorDriveNodeKind){
    reactorDrive(id:$id){id name rootNodes(paging:$paging,kind:$kind){hasMore nextCursor
        results{__typename ... on ReactorDriveFileNode{id name documentType}
            ... on ReactorDriveFolderNode{id name children{results{
                ... on ReactorDriveFileNode{name parentFolder}}}}}}}}";

fn login(host: &Host, address: &str) -> Result<Identity> {
    let app = AppKey::generate();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    host.credentials.grant(
        &Claims {
            address: address.into(),
            app_key: app.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        },
        None,
    )?;
    host.authenticate(Some(&app.bearer(address, "eip155", 1, now, 3_600, None)?))
}
async fn ask(api: &Api, who: &Identity, query: &str, vars: Value) -> Result<Value> {
    ask_in("reactor-drive-nodes", api, who, query, vars).await
}
async fn ask_in(graph: &str, api: &Api, who: &Identity, query: &str, vars: Value) -> Result<Value> {
    let request = Request::new(query).variables(Variables::from_json(vars));
    let response = api.execute(graph, who.clone(), request).await?;
    ensure!(response.errors.is_empty(), "{:?}", response.errors);
    Ok(response.data.into_json()?)
}
fn build(store: Arc<dyn Store>) -> Result<Api> {
    build_with(store, AuthorizationPolicy::DocumentPermissions)
}
fn build_with(store: Arc<dyn Store>, policy: AuthorizationPolicy) -> Result<Api> {
    builder(store, policy)?.build()
}
fn builder(store: Arc<dyn Store>, policy: AuthorizationPolicy) -> Result<ApiBuilder> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let sprint = registry.latest(ph_examples::SPRINT).context("no model")?;
    let sprint = ModelGraph::new(sprint)?;
    let host = Host::new(
        common::builder(registry).store(store).build()?,
        Authorization::new(policy, [], true),
        Credentials::default(),
    );
    let mut api = ApiBuilder::new(host);
    api.mount(Arc::new(DriveGraph))?;
    api.graph(sprint)
}
fn named(name: &str) -> Creation {
    Creation {
        name: name.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn pages_leave_out_hidden_files_and_never_name_them() -> Result<()> {
    let api = build(Arc::new(MemoryStore::default()))?;
    let (owner, guest) = (login(&api.host, OWNER)?, login(&api.host, GUEST)?);
    let ctx = api.host.request(owner.clone());
    let drive = ctx.create(system_models::DRIVE, named("Team")).await?;
    let id = &drive.header.id;
    let files = Client::new(api.host.reactor.clone()).drive(&drive.key());
    let folder = files.mkdir("Archive", None).await?;
    let mut ids = vec![];
    for name in ["Budget", "Costs", "Diary", "Estimate"] {
        let doc = ctx.create(ph_examples::SPRINT, named(name)).await?;
        files.add(&doc, None).await?;
        ids.push(doc.header.id);
    }
    let nested = ctx.create(ph_examples::SPRINT, named("Old")).await?;
    files.add(&nested, Some(&folder.id)).await?;

    let full = ask(&api, &owner, PAGE, json!({"id":id})).await?;
    let root = &full["reactorDrive"]["rootNodes"];
    assert_eq!(root["results"].as_array().context("nodes")?.len(), 5);
    assert_eq!(root["results"][0]["__typename"], "ReactorDriveFolderNode");
    let child = json!({"name":"Old","parentFolder":folder.id});
    assert_eq!(root["results"][0]["children"]["results"], json!([child]));
    assert_eq!(root["results"][1]["documentType"], ph_examples::SPRINT);
    assert_eq!(
        (&root["hasMore"], &root["nextCursor"]),
        (&json!(false), &Value::Null)
    );

    // A drive that is missing and one that is hidden give the same answer.
    for id in [id.as_str(), "no-such-drive"] {
        let hidden = ask(&api, &guest, PAGE, json!({"id":id})).await?;
        assert_eq!(hidden, json!({"reactorDrive":null}));
    }
    let level = ph_identity::PermissionLevel::Read;
    for id in [id, &ids[0], &ids[3]] {
        ctx.grant(id, GUEST, level).await?;
    }
    let paging =
        |cursor: Value| json!({"id":id,"kind":"FILE","paging":{"limit":1,"cursor":cursor}});
    let first = ask(&api, &guest, PAGE, paging(Value::Null)).await?;
    let first = &first["reactorDrive"]["rootNodes"];
    assert_eq!(first["results"][0]["id"], json!(ids[0]));
    assert_eq!(first["hasMore"], true);
    let last = ask(&api, &guest, PAGE, paging(first["nextCursor"].clone())).await?;
    let last = &last["reactorDrive"]["rootNodes"];
    assert_eq!(last["results"][0]["id"], json!(ids[3]));
    assert_eq!(
        (&last["hasMore"], &last["nextCursor"]),
        (&json!(false), &Value::Null)
    );

    let query = "query($id:ID!,$node:ID!,$folder:ID!){
        node:reactorDriveNode(driveId:$id,id:$node){__typename}
        tree:reactorDriveDescendants(driveId:$id,root:$folder){__typename}}";
    let vars = json!({"id":id,"node":ids[1],"folder":folder.id});
    let folder_only = json!([{"__typename":"ReactorDriveFolderNode"}]);
    let seen = ask(&api, &guest, query, vars.clone()).await?;
    assert_eq!(seen, json!({"node":null,"tree":folder_only}));
    let seen = ask(&api, &owner, query, vars).await?;
    assert_eq!(seen["node"]["__typename"], "ReactorDriveFileNode");
    assert_eq!(seen["tree"].as_array().context("tree")?.len(), 2);

    for bad in [json!({"cursor":"5"}), json!({"limit":0})] {
        assert!(
            ask(&api, &owner, PAGE, json!({"id":id,"paging":bad}))
                .await
                .is_err()
        );
    }
    Ok(())
}

const NODES: &str = "query($id:ID!,$paging:PagingInput,$kind:DriveNodeKind){
    page:driveNodes(driveId:$id,paging:$paging,kind:$kind){hasMore nextCursor
        results{... on DriveFileNode{id} ... on DriveFolderNode{id}}}}";
const TREE: &str = "query($id:ID!,$paging:ReactorDrivePagingInput,$kind:ReactorDriveNodeKind){
    reactorDrive(id:$id){page:rootNodes(paging:$paging,kind:$kind){hasMore nextCursor
        results{... on ReactorDriveFileNode{id} ... on ReactorDriveFolderNode{id}}}}}";

/// One page of two nodes, from one of the two graphs.
async fn two(api: &Api, tree: bool, drive: &str, cursor: &Value) -> Result<(Vec<String>, Value)> {
    let owner = login(&api.host, OWNER)?;
    let vars = json!({"id":drive,"paging":{"limit":2,"cursor":cursor}});
    let page = if tree {
        let answer = ask(api, &owner, TREE, vars).await?;
        answer["reactorDrive"]["page"].clone()
    } else {
        ask_in("r", api, &owner, NODES, vars).await?["page"].clone()
    };
    assert_eq!(page["hasMore"], !page["nextCursor"].is_null());
    let ids = page["results"].as_array().context("nodes")?.iter();
    let ids = ids.map(|node| node["id"].as_str().unwrap().to_owned());
    Ok((ids.collect(), page["nextCursor"].clone()))
}
async fn rest(api: &Api, tree: bool, drive: &str, mut cursor: Value) -> Result<Vec<String>> {
    let mut found = vec![];
    while !cursor.is_null() {
        let (ids, next) = two(api, tree, drive, &cursor).await?;
        found.extend(ids);
        cursor = next;
    }
    Ok(found)
}

#[tokio::test]
async fn a_change_between_two_pages_loses_and_repeats_no_node() -> Result<()> {
    for tree in [false, true] {
        let api = build(Arc::new(MemoryStore::default()))?;
        let ctx = api.host.request(login(&api.host, OWNER)?);
        let drive = ctx.create(system_models::DRIVE, named("Team")).await?;
        let id = &drive.header.id;
        let files = Client::new(api.host.reactor.clone()).drive(&drive.key());
        let mut nodes = vec![];
        for n in 0..7 {
            nodes.push(files.mkdir(&format!("Folder {n}"), None).await?.id);
        }

        // The deletion of a node of the first page moves no other node.
        let (first, cursor) = two(&api, tree, id, &json!("")).await?;
        assert_eq!(first, nodes[..2]);
        files.remove(&nodes[0], true).await?;
        assert_eq!(rest(&api, tree, id, cursor).await?, nodes[2..]);

        // The node of the cursor itself can also be gone.
        let (first, cursor) = two(&api, tree, id, &json!("")).await?;
        assert_eq!(first, nodes[1..3]);
        files.remove(&nodes[2], true).await?;
        let added = files.mkdir("Added", None).await?.id;
        files.move_node(&nodes[1], Some(&nodes[6])).await?;
        files.move_node(&nodes[1], None).await?;
        let mut expected = nodes[3..].to_vec();
        expected.push(added);
        assert_eq!(rest(&api, tree, id, cursor).await?, expected);
    }
    Ok(())
}

#[tokio::test]
async fn an_invalid_cursor_of_a_drive_is_a_mistake_of_the_client() -> Result<()> {
    let api = build(Arc::new(MemoryStore::default()))?;
    let owner = login(&api.host, OWNER)?;
    let ctx = api.host.request(owner.clone());
    let drive = ctx.create(system_models::DRIVE, named("Team")).await?;
    let id = &drive.header.id;
    let files = Client::new(api.host.reactor.clone()).drive(&drive.key());
    files.mkdir("Folder", None).await?;
    // A number was the cursor of an earlier version. The last one is a place
    // with a NUL in the ID.
    for cursor in ["1", "bad", "e30", "WzEsIlx1MDAwMCJd"] {
        let vars = json!({"id":id,"paging":{"cursor":cursor}});
        for (graph, query) in [("r", NODES), ("reactor-drive-nodes", TREE)] {
            let request = Request::new(query).variables(Variables::from_json(vars.clone()));
            let answer = api.execute(graph, owner.clone(), request).await?;
            let answer = serde_json::to_value(answer)?;
            let code = &answer["errors"][0]["extensions"]["code"];
            assert_eq!(code, "BAD_USER_INPUT", "{cursor} {answer}");
        }
    }
    Ok(())
}

/// Fill a drive up to this number of files. The first ones are in a folder.
async fn fill(client: &Client, drive: &Drive, ids: &mut Vec<String>, files: usize) -> Result<()> {
    while ids.len() < files {
        let start = ids.len();
        let new = (start..files.min(start + 250)).map(|n| {
            let (client, name) = (client.clone(), format!("File {n:05}"));
            tokio::spawn(async move { client.create_named(ph_examples::SPRINT, &name).await })
        });
        let new: Vec<_> = futures::future::try_join_all(new.collect::<Vec<_>>()).await?;
        let new = new.into_iter().collect::<Result<Vec<Document>>>()?;
        let links = new.iter().enumerate().map(|(i, file)| {
            let folder = (start + i < 80).then_some("folder");
            let link = Relationship::new(&drive.key, &file.header.id, ph_drive::CHILD);
            let link = link.metadata(ph_drive::metadata(ph_examples::SPRINT, folder));
            link.action("ADD_RELATIONSHIP")
        });
        let links = client.execute(&drive.key, links.collect()).await?;
        links.readable().await?.ensure_applied()?;
        ids.extend(new.into_iter().map(|file| file.header.id));
    }
    Ok(())
}

/// Count the reads of each query while one drive grows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_reads_the_same_in_a_small_and_in_a_large_drive() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let api = build_with(store.clone(), AuthorizationPolicy::Open)?;
    let client = Client::new(api.host.reactor.clone());
    let owner = login(&api.host, OWNER)?;
    let key = client.create_named(system_models::DRIVE, "Drive").await?;
    let drive = client.drive(&key.key());
    drive.put_folder("folder", "Folder", None).await?;
    let mut ids = vec![];
    let mut expected = BTreeMap::new();
    // A store reads at most 1,000 rows at once.
    for files in [100, 1_200] {
        fill(&client, &drive, &mut ids, files).await?;
        let mut work = BTreeMap::new();
        for (name, graph, query, pages, states) in [
            (
                "driveNode",
                "r",
                "query($drive:ID!,$file:ID!){found:driveNode(driveId:$drive,id:$file){
                    ... on DriveFileNode{name documentType}}}",
                1,
                1,
            ),
            (
                "driveNodes",
                "r",
                "query($drive:ID!,$cursor:String){found:driveNodes(driveId:$drive,
                    paging:{limit:50,cursor:$cursor}){next:nextCursor
                    items:results{... on DriveFileNode{id name}}}}",
                2,
                1,
            ),
            (
                "the nodes of a folder",
                "r",
                "query($drive:ID!,$cursor:String){found:driveNodes(driveId:$drive,
                    parentFolder:\"folder\",paging:{limit:50,cursor:$cursor}){next:nextCursor
                    items:results{... on DriveFileNode{id name}}}}",
                2,
                1,
            ),
            (
                "driveDescendants",
                "r",
                "query($drive:ID!){found:driveDescendants(driveId:$drive,root:\"folder\"){
                    ... on DriveFileNode{name}}}",
                1,
                1,
            ),
            (
                "rootNodes",
                "reactor-drive-nodes",
                "query($drive:ID!){found:reactorDrive(id:$drive){rootNodes(paging:{limit:10}){
                    results{... on ReactorDriveFileNode{name}}}}}",
                1,
                4,
            ),
            (
                "reactorDriveNode",
                "reactor-drive-nodes",
                "query($drive:ID!,$file:ID!){found:reactorDriveNode(driveId:$drive,id:$file){
                    ... on ReactorDriveFileNode{name}}}",
                1,
                3,
            ),
            (
                "findDocuments",
                "r",
                "query($cursor:String){found:findDocuments(search:{type:\"lab/sprint\"},
                    paging:{limit:10,cursor:$cursor}){next:cursor items{id name}}}",
                1,
                10,
            ),
            (
                "the documents of a parent",
                "r",
                "query($drive:String,$cursor:String){found:findDocuments(
                    search:{parentId:$drive},paging:{limit:10,cursor:$cursor}){
                    next:cursor items{id name}}}",
                1,
                14,
            ),
            (
                "typed documents",
                "",
                "query($cursor:String){found:Sprint{documents(paging:{limit:10,
                    cursor:$cursor}){next:cursor items{id}}}}",
                1,
                10,
            ),
            (
                "documentOutgoingRelationships",
                "r",
                "query($drive:String!,$cursor:String){found:documentOutgoingRelationships(
                    sourceIdOrSlug:$drive,relationshipType:\"drive/child\",
                    paging:{limit:10,cursor:$cursor}){next:cursor items{id name}}}",
                1,
                14,
            ),
            (
                "documentIncomingRelationships",
                "r",
                "query($file:String!){found:documentIncomingRelationships(
                    targetIdOrSlug:$file,relationshipType:\"drive/child\"){
                    items{id name}}}",
                1,
                4,
            ),
        ] {
            let mut cursor = Value::Null;
            for page in 0..pages {
                let vars = json!({"drive":drive.key.document_id,"file":ids[files/2],
                    "cursor":cursor});
                store.take();
                store.take_documents();
                store.take_heads();
                let answer = ask_in(graph, &api, &owner, query, vars).await?;
                let (read, heads) = (store.take_documents(), store.take_heads());
                if query.contains("rive(id:") || query.contains("driveId:") {
                    let other = heads.iter().find(|name| **name != key.key().storage_key());
                    assert_eq!(other, None, "{name}");
                }
                assert!(
                    read.len() <= states,
                    "{name}: {} states {answer}",
                    read.len()
                );
                work.insert((name, page), store.take().read);
                cursor = answer["found"]["next"].clone();
                assert!(!answer["found"].is_null(), "{name} {answer}");
            }
        }
        if expected.is_empty() {
            expected = work;
        } else {
            // On a slow computer each round sometimes counts one read more. A
            // query that grows would need far more, because the second drive
            // has twelve times the files.
            work.retain(|query, reads| *reads > expected[query] + 1);
            assert!(
                work.is_empty(),
                "{files} files read more: {work:?}, not {expected:?}"
            );
        }
    }
    Ok(())
}

/// The permissions of the files come from their small records.
#[tokio::test]
async fn a_page_asks_for_permissions_without_the_documents() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let api = build(store.clone())?;
    let (owner, guest) = (login(&api.host, OWNER)?, login(&api.host, GUEST)?);
    let ctx = api.host.request(owner);
    let drive = ctx.create(system_models::DRIVE, named("Team")).await?;
    let id = &drive.header.id;
    let level = ph_identity::PermissionLevel::Read;
    ctx.grant(id, GUEST, level).await?;
    let files = Client::new(api.host.reactor.clone()).drive(&drive.key());
    let mut visible = vec![];
    for n in 0..40 {
        let doc = ctx.create(ph_examples::SPRINT, named("Same")).await?;
        files.add(&doc, None).await?;
        if n % 2 == 0 {
            ctx.grant(&doc.header.id, GUEST, level).await?;
            visible.push(doc.header.id);
        }
    }
    let mut cursor = Value::Null;
    for expected in visible.chunks(10) {
        let vars = json!({"id":id,"paging":{"limit":10,"cursor":cursor}});
        store.take_documents();
        store.take_heads();
        let answer = ask_in("r", &api, &guest, NODES, vars).await?;
        let mut read = store.take_documents();
        read.extend(store.take_heads());
        read.retain(|name| *name != drive.key().storage_key());
        assert!(read.is_empty(), "{read:?}");
        let nodes = answer["page"]["results"].as_array().context("nodes")?;
        let nodes: Vec<_> = nodes.iter().map(|node| &node["id"]).collect();
        assert_eq!(json!(nodes), json!(expected));
        cursor = answer["page"]["nextCursor"].clone();
    }
    assert!(cursor.is_null());
    Ok(())
}

/// The store keeps the nodes of this drive apart from its state. A caller must
/// not notice that.
#[tokio::test]
async fn every_answer_has_the_nodes_of_a_document_drive() -> Result<()> {
    use system_models::document_drive;
    // The other examples have a type with the name of this drive.
    let mut registry = ph_sdk::Registry::new();
    registry.register(document_drive::model()?)?;
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let reactor = common::builder(registry).store(store).build()?;
    let client = Client::new(reactor.clone());
    let drive = client.create_named(document_drive::ID, "Files").await?;
    let api = Api::new(Host::open(reactor))?;
    let id = &drive.header.id;
    let ask = async |query: &str, actions: Value| {
        let vars = json!({"id":id,"actions":actions});
        ask_in("r", &api, &Identity::default(), query, vars).await
    };
    let add = json!([{"type":"ADD_FOLDER","scope":"global","input":{"id":"a","name":"Notes"}}]);
    let expected = json!([{"id":"a","name":"Notes","kind":"folder","parentFolder":null}]);
    let edit = "mutation($id:String!,$actions:[JSONObject!]!){
        found:mutateDocument(documentIdentifier:$id,actions:$actions){state}}";
    let rename =
        "mutation($id:String!){found:renameDocument(documentIdentifier:$id,name:\"New\"){state}}";
    let read = "query($id:String!){found:document(identifier:$id){document{state}}}";
    for (query, actions) in [(edit, add), (rename, json!([])), (read, json!([]))] {
        let mut found = ask(query, actions).await?["found"].take();
        if let Some(document) = found.get_mut("document") {
            found = document.take();
        }
        assert_eq!(found["state"]["global"]["nodes"], expected, "{query}");
    }
    let search = format!(
        r#"{{findDocuments(search:{{type:"{}"}}){{items{{state}}}}}}"#,
        document_drive::ID
    );
    let found = ask(&search, json!([])).await?;
    let state = &found["findDocuments"]["items"][0]["state"];
    assert_eq!(state["global"]["nodes"], expected);
    // Only a caller that asks for less gets less.
    let view = client.read();
    let bare = view.get_bare(&drive.key()).await?.context("no drive")?;
    assert_eq!(bare.state["global"]["nodes"], expected);
    let outline = view.outline(&drive.key(), false).await?;
    let outline = outline.context("no drive")?;
    assert!(outline.state["global"].get("nodes").is_none());
    assert_eq!(outline.header, bare.header);
    Ok(())
}

/// As in TypeScript, the ID is the name of its node. The document itself has no
/// name.
#[tokio::test]
async fn a_document_without_a_name_can_be_a_file_of_both_drives() -> Result<()> {
    use system_models::document_drive;
    let mut registry = ph_sdk::Registry::new();
    registry.register(document_drive::model()?)?;
    registry.register(ph_examples::sprint()?)?;
    system_models::register(&mut registry)?;
    let client: Client = common::memory(registry)?.into();
    let api = Api::new(Host::open(client.reactor().clone()))?;
    let create = "mutation($id:String!,$type:String!){found:createEmptyDocument(
        documentType:$type,parentIdentifier:$id){id name}}";
    let draft = "mutation($id:String!,$document:JSONObject!){found:createDocument(
        document:$document,parentIdentifier:$id){id name}}";
    for model in [document_drive::ID, system_models::DRIVE] {
        let drive = client.create_named(model, "Files").await?;
        let id = &drive.header.id;
        let document = client.new_document(ph_examples::SPRINT, None, Creation::default())?;
        for query in [create, draft] {
            let vars = json!({"id":id,"type":ph_examples::SPRINT,"document":document});
            let made = ask_in("r", &api, &Identity::default(), query, vars).await?;
            let made = &made["found"];
            assert_eq!(made["name"], "", "{model} {query}");
            let node = made["id"].as_str().context("no document")?;
            let node = client.drive(&drive.key()).node(node).await?;
            // The other drive has no names of its own for its files.
            assert_eq!(node.name == node.id, model == document_drive::ID, "{query}");
        }
    }
    Ok(())
}

/// A package that adds a field to the answer of `document`.
struct Count;
#[async_trait]
impl Subgraph for Count {
    fn name(&self) -> &str {
        "count"
    }
    fn sdl(&self) -> &str {
        "type Query { ready: Boolean } extend type DocumentWithChildren { childCount: Int! }"
    }
    fn custom_field(&self, parent: &str, _: &str) -> bool {
        parent == "DocumentWithChildren"
    }
    async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<Value> {
        let children = field.parent["childIds"].as_array();
        Ok(json!(children.context("no children")?.len()))
    }
}

/// A document can have very many children, so only a query for them reads them.
#[tokio::test]
async fn a_query_reads_the_children_only_if_it_asks_for_them() -> Result<()> {
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let api = builder(store.clone(), AuthorizationPolicy::Open)?;
    let api = api.graph(Count)?.build()?;
    let client = Client::new(api.host.reactor.clone());
    let parent = client.create_named(ph_examples::SPRINT, "Parent").await?;
    let (key, mut children) = (parent.key(), vec![]);
    for name in ["One", "Two", "Three"] {
        let child = client.create_named(ph_examples::SPRINT, name).await?;
        let link = Relationship::new(&key, &child.header.id, "child");
        let link = client.execute(&key, vec![link.action("ADD_RELATIONSHIP")]);
        link.await?.readable().await?.ensure_applied()?;
        children.push(child.header.id);
    }
    let ask = async |fields: &str| {
        let query = format!(
            "query($id:String!){{found:document(idOrSlug:$id){{{fields}}}
                Sprint{{found:document(idOrSlug:$id){{{fields}}}}}}}"
        );
        store.take_namespaces();
        let vars = json!({"id":parent.header.id});
        let answer = ask_in("", &api, &Identity::default(), &query, vars).await?;
        assert_eq!(answer["found"], answer["Sprint"]["found"]);
        let read = store.take_namespaces().remove("reactor.link");
        anyhow::Ok((answer["found"].clone(), read.unwrap_or_default()))
    };
    let (found, read) = ask("document{name}").await?;
    assert_eq!(found, json!({"document":{"name":"Parent"}}));
    assert_eq!(read, 0);
    // Also with another name, and in a fragment.
    for fields in ["childIds", "document{name} ...{ids:childIds}"] {
        let (found, read) = ask(fields).await?;
        let ids = found.get("ids").unwrap_or(&found["childIds"]);
        assert_eq!(*ids, json!(children), "{fields}");
        assert_eq!(read, 2 * children.len());
    }
    // The code of a package can use them, and the client does not know it.
    let query = "query($id:String!){found:document(idOrSlug:$id){childCount}}";
    let vars = json!({"id":parent.header.id});
    let answer = ask_in("", &api, &Identity::default(), query, vars).await?;
    assert_eq!(answer["found"]["childCount"], children.len());
    Ok(())
}

const NEW: &str = "mutation($type:String!,$id:String){
    new:createEmptyDocument(documentType:$type,parentIdentifier:$id){id}}";

/// A server with a drive that the guest can read.
struct Made {
    api: Api,
    store: Arc<Watched>,
    owner: Identity,
    drive: DocumentKey,
}
impl Made {
    async fn on(disk: &Arc<MemoryStore>, kind: &str, wait: Duration) -> Result<Self> {
        Self::beside(disk, kind, wait, false).await
    }
    /// With `shares`, other servers can use the store too.
    async fn beside(
        disk: &Arc<MemoryStore>,
        kind: &str,
        wait: Duration,
        shares: bool,
    ) -> Result<Self> {
        let store = Watched::new(disk.clone());
        store.shares.store(shares, SeqCst);
        let mut registry = ph_examples::registry()?;
        system_models::register(&mut registry)?;
        let config = ph_reactor::Config {
            read_timeout: wait,
            ..common::config()
        };
        let reactor = common::builder(registry).config(config);
        let auth = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true);
        let host = Host::new(
            reactor.store(store.clone()).build()?,
            auth,
            Credentials::default(),
        );
        let api = ApiBuilder::new(host).build()?;
        let owner = login(&api.host, OWNER)?;
        let ctx = api.host.request(owner.clone());
        let drive = ctx.create(kind, named("Team")).await?.key();
        let level = ph_identity::PermissionLevel::Read;
        ctx.grant(&drive.document_id, GUEST, level).await?;
        Ok(Self {
            api,
            store,
            owner,
            drive,
        })
    }
    async fn create(&self, parent: Option<&DocumentKey>) -> Result<DocumentKey> {
        let parent = parent.map(|key| &key.document_id);
        let vars = json!({"type":ph_examples::SPRINT,"id":parent});
        let new = ask_in("r", &self.api, &self.owner, NEW, vars).await?;
        let id = new["new"]["id"].as_str().context("id")?;
        Ok(DocumentKey::main(id))
    }
}

/// One has the document with the job for it, and one the rest: its place in the
/// drive, what others see of the drive, and its owner.
#[tokio::test]
async fn a_new_document_needs_few_commits() -> Result<()> {
    let kinds = [system_models::DRIVE, ph_examples::DRIVE];
    let cases = kinds.map(|kind| [false, true].map(|shares| (kind, shares)));
    for (kind, shares) in cases.into_iter().flatten() {
        let wait = Duration::from_secs(30);
        let made = Made::beside(&Arc::default(), kind, wait, shares).await?;
        for parent in [None, Some(&made.drive)] {
            made.create(parent).await?;
            made.store.commits.store(100, SeqCst);
            made.create(parent).await?;
            let needs = 100 - made.store.commits.swap(usize::MAX, SeqCst);
            assert!(needs <= 2, "{needs} commits, {parent:?}, {shares}");
        }
    }
    Ok(())
}

/// What the next start finds: the documents of the drive's owner, and how many
/// of them have their place. Others see only those, if they see `whole`.
async fn after_a_start(
    disk: &Arc<MemoryStore>,
    drive: &DocumentKey,
    whole: &DocumentKey,
) -> Result<(usize, usize)> {
    let api = build(disk.clone())?;
    api.host.recover().await?;
    let left = disk.scan(ph_reactor::CREATED, "", None, 10).await?;
    assert!(left.is_empty());
    let owner = api.host.request(login(&api.host, OWNER)?);
    let guest = api.host.request(login(&api.host, GUEST)?);
    let shared = guest.get(whole).await?.is_some();
    let auth = api.host.authorization()?;
    let (mut there, mut placed) = (0, 0);
    for head in disk.scan("reactor.head", "", None, 100).await? {
        let header = &head.value["document"]["header"];
        if header["documentType"] != ph_examples::SPRINT {
            continue;
        }
        let key = DocumentKey::main(header["id"].as_str().context("id")?);
        owner.require(&key).await?;
        let permissions = auth.permissions(&key.document_id);
        let permissions = permissions.context("no owner")?;
        assert_eq!(permissions.owner.as_deref(), Some(OWNER));
        let has_place = api.host.reactor.is_linked(drive, &key).await?;
        there += 1;
        placed += usize::from(has_place);
        let read = guest.get(&key).await?.is_some();
        assert_eq!(read, has_place && shared, "{there} documents");
    }
    Ok((there, placed))
}

/// The drive never names a document that is not there. A document without its
/// place belongs to its creator, and nobody else sees it.
#[tokio::test]
async fn a_stop_after_each_commit_leaves_no_half_document_in_a_drive() -> Result<()> {
    // The request waits so long for what others see of the drive.
    let wait = Duration::from_secs(2);
    let kinds = [system_models::DRIVE, ph_examples::DRIVE];
    let stops = kinds
        .into_iter()
        .flat_map(|kind| (0..=2).map(move |n| (kind, n)));
    let stops = stops.map(|(kind, commits)| async move {
        let disk = Arc::<MemoryStore>::default();
        let made = Made::on(&disk, kind, wait).await?;
        let whole = made.create(Some(&made.drive)).await?;
        made.store.commits.store(commits, SeqCst);
        let created = made.create(Some(&made.drive)).await;
        assert_eq!(created.is_ok(), commits == 2, "{created:?}");
        made.store.commits.store(0, SeqCst);
        let Made { api, drive, .. } = made;
        drop(api);

        let left = after_a_start(&disk, &drive, &whole).await?;
        let expected = (1 + usize::from(commits >= 1), 1 + usize::from(commits >= 2));
        assert_eq!(left, expected, "{commits} commits");
        anyhow::Ok(())
    });
    futures::future::try_join_all(stops).await?;
    Ok(())
}

/// An earlier version stored the owner after the link, in a commit of its own.
#[tokio::test]
async fn a_start_ends_the_creations_of_an_earlier_version() -> Result<()> {
    for has_link in [false, true] {
        let disk = Arc::<MemoryStore>::default();
        let made = Made::on(&disk, ph_examples::DRIVE, Duration::from_secs(30)).await?;
        let whole = made.create(Some(&made.drive)).await?;
        let Made { api, drive, .. } = made;
        let reactor = api.host.reactor.clone();
        let draft = ph_sdk::Creation::default();
        let draft = draft.prepare(&ph_examples::sprint()?, reactor.identity())?;
        let local = || ph_reactor::Admission::Local;
        let receipt = json!({"creator":OWNER,"parents":[],"place":drive});
        let job = reactor.accept_creation(&draft.key, draft.actions, local(), Some(receipt));
        let job = job.await?;
        reactor.run(&draft.key).await?;
        job.readable().await?.ensure_applied()?;
        if has_link {
            let link = Relationship::new(&drive, &draft.key.document_id, "child");
            let link = vec![link.action("ADD_RELATIONSHIP")];
            let link = reactor.submit_as(&drive, link, local()).await?;
            reactor.run(&drive).await?;
            link.readable().await?.ensure_applied()?;
        }
        drop((api, reactor, job));
        let left = after_a_start(&disk, &drive, &whole).await?;
        assert_eq!(left, (2, 1 + usize::from(has_link)));
    }
    Ok(())
}

/// The commit with the link and the owner does not go through, or nobody knows
/// whether it did. The document then gets both anyway, and only once.
#[tokio::test]
async fn a_failed_commit_of_the_link_loses_no_owner() -> Result<()> {
    let problems = ["raced", "refused", "unanswered", "late"];
    let cases = problems.map(|problem| [false, true].map(|shares| (problem, shares)));
    let kinds = [system_models::DRIVE, ph_examples::DRIVE];
    let cases = cases.into_iter().flatten();
    let cases = cases.flat_map(|case| kinds.map(|kind| (kind, case)));
    let cases = cases.map(|(kind, (problem, shares))| async move {
        let case = format!("{kind}, {problem}, {shares}");
        let disk = Arc::<MemoryStore>::default();
        let made = Made::beside(&disk, kind, Duration::from_secs(30), shares).await?;
        let whole = made.create(Some(&made.drive)).await?;
        let owners = "switchboard.permissions";
        let store = &made.store;
        match problem {
            // Another server starts with other settings.
            "raced" => {
                let settings = ("switchboard.authorization".into(), "current".into());
                *store.rival.lock().unwrap() = Some(settings);
            }
            "refused" => *store.refused.lock().unwrap() = Some(owners),
            // It arrives when the creation already stores the owner without it.
            "late" => {
                *store.refused.lock().unwrap() = Some(owners);
                *store.doubled.lock().unwrap() = Some(owners);
            }
            _ => *store.unanswered.lock().unwrap() = Some(owners),
        }
        let new = made.create(Some(&made.drive)).await.context(case.clone())?;
        let left = [&store.refused, &store.doubled, &store.unanswered];
        let left = left.map(|left| left.lock().unwrap().is_none());
        assert!(left == [true; 3] && store.rival.lock().unwrap().is_none());
        if problem == "unanswered" {
            // The server does this after each commit without an answer.
            made.api.host.resume().await?;
        }
        // The same as without the problem.
        let auth = made.api.host.authorization()?;
        let row = auth.permissions(&new.document_id).context(case.clone())?;
        assert_eq!(row.owner.as_deref(), Some(OWNER), "{case}");
        let other = auth.permissions(&whole.document_id).context("no owner")?;
        assert_eq!(row.protected, other.protected, "{case}");
        let guest = login(&made.api.host, GUEST)?;
        let guest = made.api.host.request(guest);
        let read = [guest.get(&whole).await?, guest.get(&new).await?];
        assert_eq!(read[0].is_some(), read[1].is_some(), "{case}");
        let Made { api, drive, .. } = made;
        drop(api);
        assert_eq!(
            after_a_start(&disk, &drive, &whole).await?,
            (2, 2),
            "{case}"
        );
        anyhow::Ok(())
    });
    futures::future::try_join_all(cases).await?;
    Ok(())
}

/// The commit of the link has the owners of a few documents. More of them get
/// theirs after it.
#[tokio::test]
async fn many_documents_of_one_request_all_get_their_place_and_their_owner() -> Result<()> {
    let disk = Arc::<MemoryStore>::default();
    let made = Made::on(&disk, ph_examples::DRIVE, Duration::from_secs(30)).await?;
    let ctx = made.api.host.request(made.owner.clone());
    let (mut drafts, mut links) = (vec![], vec![]);
    for _ in 0..17 {
        let draft = ctx.draft(ph_examples::SPRINT, None, Creation::default())?;
        let id = draft["header"]["id"].as_str().context("id")?;
        links.push(Relationship::new(&made.drive, id, "child").action("ADD_RELATIONSHIP"));
        drafts.push(draft);
    }
    let (_, new) = ctx.link_drafts(&made.drive, links, &drafts).await?;
    let auth = made.api.host.authorization()?;
    for child in &new {
        let row = auth.permissions(&child.key.document_id);
        assert_eq!(row.context("no owner")?.owner.as_deref(), Some(OWNER));
    }
    let Made { api, drive, .. } = made;
    drop((ctx, api));
    let first = &new[0].key;
    assert_eq!(after_a_start(&disk, &drive, first).await?, (17, 17));
    Ok(())
}

/// The jobs of the drive then wait in its queue, and run without their callers.
#[tokio::test]
async fn documents_that_come_together_all_get_their_place_and_their_owner() -> Result<()> {
    for shares in [false, true] {
        let disk = Arc::<MemoryStore>::default();
        let kind = system_models::DRIVE;
        let made = Made::beside(&disk, kind, Duration::from_secs(30), shares).await?;
        let new = (0..8).map(|_| made.create(Some(&made.drive)));
        let new = futures::future::try_join_all(new).await?;
        let auth = made.api.host.authorization()?;
        for key in &new {
            let row = auth.permissions(&key.document_id).context("no owner")?;
            assert_eq!(row.owner.as_deref(), Some(OWNER));
        }
        let Made { api, drive, .. } = made;
        drop(api);
        assert_eq!(after_a_start(&disk, &drive, &new[0]).await?, (8, 8));
    }
    Ok(())
}

/// Nobody finds the documents of a copy that stopped, unless its error has
/// their IDs. A client still gets the code of the error.
#[tokio::test]
async fn a_copy_that_stops_names_the_documents_without_a_place() -> Result<()> {
    use system_models::document_drive;
    let problems = [
        ("source", 1, "not found"),
        ("folder", 2, "FolderNotFoundError"),
        ("drive", 2, "already exists"),
        ("actions", 0, "maxActions"),
    ];
    for (problem, stored, reason) in problems {
        let mut registry = ph_examples::registry()?;
        registry.register(document_drive::model()?)?;
        let config = ph_reactor::Config {
            max_actions: 8,
            ..common::config()
        };
        let reactor = common::builder(registry).config(config).build()?;
        let client = Client::new(reactor);
        let drive = client.create_named(document_drive::ID, "Drive").await?;
        let drive = drive.key();
        let root = client.drive(&drive);
        let folder = root.mkdir("Copies", None).await?.id;
        let ctx = Host::open(client.reactor().clone()).request(Identity::default());
        let layout = ph_sdk::DriveLayout::read(&ctx.require(&drive).await?)?;
        let (mut sources, mut copies, mut changes) = (vec![], vec![], vec![]);
        for name in ["One", "Two"] {
            let file = root.create(ph_examples::SPRINT, name, None).await?.key();
            let copy = ctx.plan_copy(&file).await?;
            changes.extend(layout.attach(copy.id(), name, &copy.document_type, Some(&folder))?);
            copies.push(copy);
            sources.push(file);
        }
        let ids: Vec<_> = copies.iter().map(|copy| copy.id().to_owned()).collect();
        match problem {
            "source" => {
                let orphan = ph_sdk::Propagation::Orphan;
                client.delete(&sources[1], orphan).await?;
            }
            "folder" => {
                root.remove(&folder, false).await?;
            }
            "drive" => changes.push(layout.mkdir(&folder, "Again", None)),
            _ => {
                let more = (0..8).map(|n| layout.mkdir(&format!("new-{n}"), "New", None));
                changes.extend(more);
            }
        }
        let error = ctx
            .link_copies(&drive, Some(&folder), changes, copies)
            .await;
        let error = error.err().context("the copy stopped")?;
        let code = ph_api::Refusal::of(&error).code().to_owned();
        let refusal = ph_api::Refusal::of(&ph_api::Kept::unplaced(error));
        assert_eq!(refusal.code(), code);
        let text = refusal.to_string();
        assert!(text.contains(reason), "{problem}: {text}");
        for (n, id) in ids.iter().enumerate() {
            assert_eq!(text.contains(id), n < stored, "{problem}: {text}");
            let found = client.read().get(&DocumentKey::main(id)).await?;
            assert_eq!(found.is_some(), n < stored, "{problem}");
        }
    }
    Ok(())
}
