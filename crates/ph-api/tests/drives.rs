//! The optional subgraph that lists a drive one folder page at a time.
use anyhow::{Context, Result, ensure};
use async_graphql::Variables;
use ph_api::{Api, ApiBuilder, DriveGraph, Host, Identity, Request, Value, json};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::{Client, Creation, Reactor, system_models};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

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
    host.authenticate(Some(&app.bearer(address, "eip155", 1, now, 120, None)?))
}
async fn ask(api: &Api, who: &Identity, query: &str, vars: Value) -> Result<Value> {
    let request = Request::new(query).variables(Variables::from_json(vars));
    let response = api
        .execute("reactor-drive-nodes", who.clone(), request)
        .await?;
    ensure!(response.errors.is_empty(), "{:?}", response.errors);
    Ok(response.data.into_json()?)
}

#[tokio::test]
async fn pages_leave_out_hidden_files_and_never_name_them() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let host = Host::new(
        Reactor::memory(registry)?,
        Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true),
        Credentials::default(),
    );
    let mut api = ApiBuilder::new(host);
    api.mount(Arc::new(DriveGraph))?;
    let api = api.build()?;
    let (owner, guest) = (login(&api.host, OWNER)?, login(&api.host, GUEST)?);
    let ctx = api.host.request(owner.clone());
    let named = |name: &str| Creation {
        name: name.into(),
        ..Default::default()
    };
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
