//! What a piece learns when a document does not accept its change.
use crate::{places::on_each_host, support};
use anyhow::{Context, Result, ensure};
use ph_api::{Api, ApiBuilder, Host, Identity, RequestContext};
use ph_extensions::NodeOptions;
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_sdk::{Creation, Reactor};
use ph_workflow::{
    pieces::{Access, Grant},
    *,
};
use std::{
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};
use support::*;

on_each_host! {
    a_rejected_action_fails_the_step_with_its_reason,
    a_write_without_permission_names_the_denied_actions,
    a_piece_deletes_no_children_and_runs_no_action_of_the_lifecycle,
}

const PIECE: &str = "@test/writes";
const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";
/// The workflows act for this person.
const EDITOR: &str = "0x000000000000000000000000000000000000bbbb";

struct Setup {
    engine: Engine,
    api: Api,
    login: Identity,
    admin: RequestContext,
    editor: RequestContext,
}
impl Setup {
    async fn start(place: Place) -> Result<Self> {
        let credentials = Credentials::default();
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let bearer = |address: &str| -> Result<String> {
            let key = AppKey::generate();
            let claims = Claims {
                address: address.into(),
                app_key: key.did().into(),
                chain_id: 1,
                network_id: "eip155".into(),
                expires_at: None,
            };
            credentials.grant(&claims, None)?;
            Ok(key.bearer(address, "eip155", 1, now, 600, None)?)
        };
        let (admin, editor) = (bearer(ADMIN)?, bearer(EDITOR)?);
        let grant = Grant {
            write: true,
            ..Default::default()
        };
        let grants = ["change", "explain", "again"].map(|id| (id.to_owned(), grant.clone()));
        let token = editor.clone();
        let access = Access::new(grants.into(), move || Ok(token.clone()));

        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let options = NodeOptions {
            project_root: root.join("../..").canonicalize()?,
            ..Default::default()
        };
        let path = root.join("tests/fixtures/writes.mjs");
        let package = json!({"name":PIECE,"version":"1"});
        let entry = place.entry(path.to_str().context("path")?, "piece", "piece", package)?;
        let mut builder = Builder::new(memory())
            .piece(entry, options, access.clone())
            .await?;
        for (id, action) in [
            ("change", "change"),
            ("explain", "explain"),
            ("again", "change"),
        ] {
            let mut step = json!({"id":"a","key":"a","pieceName":PIECE,"pieceVersion":"1",
                "actionName":action,"config":{
                    "how":"{{trigger.payload.how}}","id":"{{trigger.payload.id}}",
                    "actions":"{{trigger.payload.actions}}"}});
            if id == "again" {
                step["retry"] = json!({"maxAttempts":2,"retryOn":["ReactorActionsFailedError"]});
            }
            builder = builder.workflow(flow(id, Value::Null, vec![step])?)?;
        }
        let engine = builder.build()?;
        let policy = AuthorizationPolicy::DocumentPermissions;
        let permissions = Authorization::new(policy, [ADMIN.into()], true);
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let host = Host::new(reactor, permissions, credentials);
        let context =
            |token: &str| -> Result<_> { Ok(host.request(host.authenticate(Some(token))?)) };
        let login = host.authenticate(Some(&admin))?;
        let (admin, editor) = (context(&admin)?, context(&editor)?);
        let api = ApiBuilder::new(host).build()?;
        access.attach(&api)?;
        Ok(Self {
            engine,
            api,
            login,
            admin,
            editor,
        })
    }
    async fn sprint(&self, owner: &RequestContext) -> Result<String> {
        let doc = owner
            .create(ph_examples::SPRINT, Creation::default())
            .await?;
        Ok(doc.header.id)
    }
    async fn run(&self, flow: &str, how: &str, id: &str, actions: Value) -> Result<Run> {
        let input = json!({"how":how,"id":id,"actions":actions});
        let delivery = format!("{how} {actions}");
        self.engine.run(flow, &delivery, input).await
    }
    async fn explain(&self, how: &str, id: &str, actions: Value) -> Result<Value> {
        let run = self.run("explain", how, id, actions).await?;
        ensure!(run.status == Status::Succeeded, "{:?}", run.error);
        Ok(run.steps[0].output.clone())
    }
}
fn action(kind: &str, input: Value) -> Value {
    json!({"type":kind,"scope":"global","input":input})
}

async fn a_rejected_action_fails_the_step_with_its_reason(place: Place) -> Result<()> {
    let s = Setup::start(place).await?;
    let id = s.sprint(&s.editor).await?;
    let missing = || action("COMPLETE_TASK", json!({"id":"none"}));
    let actions = || json!([action("SET_GOAL", json!({"goal":"Ship"})), missing()]);
    for how in ["executeAsync", "execute"] {
        let run = s.run("change", how, &id, actions()).await?;
        assert_eq!(run.status, Status::Failed);
        let step = &run.steps[0];
        assert_eq!(
            step.error_name.as_deref(),
            Some("ReactorActionsFailedError")
        );
        let error = step.error.as_deref().context("no error")?;
        assert_eq!(error, "Action COMPLETE_TASK failed: MissingTask");
        let known = s.explain(how, &id, actions()).await?;
        assert_eq!(known["name"], "ReactorActionsFailedError");
        assert_eq!(known["rejected"], json!(["reducer-error"]));
    }
    // The write client answers with the outcome of each action.
    let run = s.run("change", "write", &id, actions()).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    let kinds = run.steps[0].output["kinds"].as_array().context("kinds")?;
    assert_eq!(kinds.len(), 2);
    assert_eq!(kinds[1], "reducer-error");
    // An author can ask for another try of it.
    let run = s.run("again", "execute", &id, actions()).await?;
    assert_eq!(run.status, Status::Failed);
    assert_eq!(run.steps[0].attempts, 2);

    let goal = json!([action("SET_GOAL", json!({"goal":"Done"}))]);
    let run = s.run("change", "execute", &id, goal).await?;
    assert_eq!(run.steps[0].output["goal"], "Done");
    Ok(())
}

async fn a_write_without_permission_names_the_denied_actions(place: Place) -> Result<()> {
    let s = Setup::start(place).await?;
    let id = s.sprint(&s.admin).await?;
    s.admin.grant(&id, EDITOR, PermissionLevel::Read).await?;
    let grant = format!(
        r#"mutation{{grantOperationPermission(documentId:"{id}",operationType:"SET_GOAL",userAddress:"{EDITOR}"){{grantedBy}}}}"#
    );
    let reply = s.api.execute("auth", s.login.clone(), &grant).await?;
    ensure!(reply.errors.is_empty(), "{:?}", reply.errors);

    let actions = json!([
        action("RENAME_SPRINT", json!({"name":"Mine"})),
        action("SET_GOAL", json!({"goal":"Mine"})),
        action("ADD_TASK", json!({"id":"1","title":"Mine"})),
    ]);
    for how in ["execute", "executeAsync", "write"] {
        let known = s.explain(how, &id, actions.clone()).await?;
        assert_eq!(known["name"], "ReactorAccessDeniedError", "{known}");
        assert_eq!(known["indexes"], json!([0, 2]), "{known}");
    }
    let run = s.run("change", "delete", &id, Value::Null).await?;
    let step = &run.steps[0];
    assert_eq!(step.error_name.as_deref(), Some("ReactorAccessDeniedError"));
    let goal = |doc: ph_sdk::Document| doc.state["global"]["goal"].clone();
    let key = ph_sdk::DocumentKey::new(&id, "main");
    assert_eq!(goal(s.admin.require(&key).await?), "");
    let run = s.run("change", "execute", &id, json!([actions[1]])).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    Ok(())
}

async fn a_piece_deletes_no_children_and_runs_no_action_of_the_lifecycle(
    place: Place,
) -> Result<()> {
    let s = Setup::start(place).await?;
    let id = s.sprint(&s.editor).await?;
    let delete = json!({"type":"DELETE_DOCUMENT","scope":"document","input":{"documentId":id}});
    let upgrade = json!({"type":"UPGRADE_DOCUMENT","scope":"document",
        "input":{"documentId":id,"fromVersion":1,"toVersion":2}});
    let mut signed = action("SET_GOAL", json!({"goal":"Ship"}));
    signed["context"] = json!({"signer":{"user":{"address":ADMIN}}});
    for (how, actions, reason) in [
        (
            "cascade",
            json!([]),
            "Cascade delete is not offered to pieces",
        ),
        (
            "execute",
            json!([delete]),
            "DELETE_DOCUMENT is a document lifecycle action, which pieces may not execute",
        ),
        (
            "write",
            json!([upgrade]),
            "UPGRADE_DOCUMENT is a document lifecycle action, which pieces may not execute",
        ),
        (
            "execute",
            json!([signed]),
            "Action SET_GOAL carries a signer; the host signs every action",
        ),
    ] {
        let known = s.explain(how, &id, actions).await?;
        assert_eq!(known["name"], "ReactorAccessDeniedError", "{known}");
        assert_eq!(known["message"], reason);
        s.editor
            .require(&ph_sdk::DocumentKey::new(&id, "main"))
            .await?;
    }
    let run = s.run("change", "delete", &id, Value::Null).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    Ok(())
}
