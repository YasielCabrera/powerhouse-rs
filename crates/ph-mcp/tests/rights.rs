//! Who can use the tools for drives, and what a refused document leaves.
use anyhow::{Context, Result};
use ph_api::{Api, Host, Identity, Request};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_mcp::{Options, Tools};
use ph_sdk::{Client, DocumentKey, Reactor, system_models};
use serde_json::{Value, json};
use std::time::{SystemTime, UNIX_EPOCH};
use system_models::document_drive;

const OWNER: &str = "0x000000000000000000000000000000000000aaaa";
const GUEST: &str = "0x000000000000000000000000000000000000bbbb";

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
    host.authenticate(Some(&app.bearer(address, "eip155", 1, now, 3600, None)?))
}
fn tools(host: &Host) -> Tools {
    let options = Options {
        allow_writes: Some(true),
        ..Options::default()
    };
    Tools::local(host.clone(), Identity::default(), options)
}

#[tokio::test]
async fn the_tools_for_drives_need_the_rights_that_graphql_needs() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    system_models::register(&mut registry)?;
    let policy = AuthorizationPolicy::DocumentPermissions;
    let host = Host::new(
        Reactor::memory(registry)?,
        Authorization::new(policy, [], true),
        Credentials::default(),
    );
    let (owner, guest) = (login(&host, OWNER)?, login(&host, GUEST)?);
    let (tools, api) = (tools(&host), Api::new(host.clone())?);
    let nobody = Identity::default();
    // The code of the tool, and that of the same request over GraphQL.
    let ask = async |who: &Identity, tool: &str, args: Value, query: &str| -> Result<_> {
        let refused = tools.call(who.clone(), tool, args).await.err();
        let answer = json!(api.execute("r", who.clone(), Request::new(query)).await?);
        let code = answer["errors"][0]["extensions"]["code"].clone();
        Ok((
            refused.map(|error| (error.code.name(), error.message)),
            code,
        ))
    };
    let new = json!({"name":"Team"});
    let create = r#"mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}"#;
    let (refused, code) = ask(&nobody, "addDrive", new.clone(), create).await?;
    let text = "Authentication required to create documents";
    assert_eq!(refused, Some(("FORBIDDEN", text.into())));
    assert_eq!(code, "FORBIDDEN");
    assert_eq!(
        ask(&guest, "addDrive", new.clone(), create).await?,
        (None, Value::Null)
    );

    let made = tools.call(owner.clone(), "addDrive", new).await?;
    let id = made["driveId"].as_str().context("no drive")?;
    let args = json!({ "documentId": id });
    let delete = format!(r#"mutation{{deleteDocument(idOrSlug:"{id}")}}"#);
    let forbidden = format!("Forbidden: you may not write to {id}");
    for (level, hidden) in [(None, true), (Some(PermissionLevel::Read), false)] {
        if let Some(level) = level {
            host.request(owner.clone()).grant(id, GUEST, level).await?;
        }
        let (refused, code) = ask(&guest, "deleteDrive", args.clone(), &delete).await?;
        assert_eq!(refused, Some(("FORBIDDEN", forbidden.clone())));
        // GraphQL names a hidden document as a missing one.
        let expected = if hidden { "NOT_FOUND" } else { "FORBIDDEN" };
        assert_eq!(code, expected);
    }
    let owner = host.request(owner);
    owner.grant(id, GUEST, PermissionLevel::Write).await?;
    let deleted = tools.call(guest, "deleteDrive", args).await?;
    assert_eq!(deleted, json!({ "driveId": id }));
    assert!(owner.get(&DocumentKey::main(id)).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn a_document_that_its_drive_refuses_does_not_stay() -> Result<()> {
    let mut registry = ph_sdk::Registry::new();
    registry.register(document_drive::model()?)?;
    registry.register(ph_examples::sprint()?)?;
    let client: Client = Reactor::memory(registry)?.into();
    let tools = tools(&Host::open(client.reactor().clone()));
    let drive = client.create_named(document_drive::ID, "Files").await?;
    let create = async |name: &str| {
        let args =
            json!({"documentType":ph_examples::SPRINT,"driveId":drive.header.id,"name":name});
        tools
            .call(Identity::default(), "createDocument", args)
            .await
    };
    // The drive takes no name with a control character.
    let refused = create("a\u{1}b").await.err().context("no refusal")?;
    assert_eq!(refused.code.name(), "REDUCER_ERROR", "{refused}");
    assert!(refused.message.contains("Invalid name"), "{refused}");
    let listed = async || -> Result<usize> {
        let args = json!({ "documentId": drive.header.id });
        let list = tools
            .call(Identity::default(), "getDocuments", args)
            .await?;
        Ok(list["documents"].as_array().map_or(0, Vec::len))
    };
    assert_eq!(listed().await?, 0);
    let filter = ph_sdk::Filter {
        document_type: Some(ph_examples::SPRINT.into()),
        ..Default::default()
    };
    assert!(client.read().find(&filter).await?.is_empty());
    create("Plan").await?;
    assert_eq!(listed().await?, 1);
    Ok(())
}
