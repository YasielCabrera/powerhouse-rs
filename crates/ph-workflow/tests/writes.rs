//! What a piece learns when a document does not accept its change.
use crate::{
    outage::{Ended, Outage},
    places::on_each_host,
    support,
};
use anyhow::{Context, Result, ensure};
use ph_api::{Api, ApiBuilder, Host, Identity, RequestContext};
use ph_extensions::{Node, NodeOptions, PackageEntry, PieceCall};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_sdk::{Client, Creation, DocumentKey, Grant, Principal, Reactor, Subject, system_models};
use ph_workflow::{
    pieces::{self, Access},
    *,
};
use std::{
    path::PathBuf,
    sync::{Arc, atomic::Ordering::SeqCst},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use support::*;

on_each_host! {
    a_rejected_action_fails_the_step_with_its_reason,
    a_write_without_permission_names_the_denied_actions,
    a_piece_adds_files_and_folders_to_a_drive,
    a_piece_deletes_no_children_and_runs_no_action_of_the_lifecycle,
}

const PIECE: &str = "@test/writes";
const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";
/// The workflows act for this person.
const EDITOR: &str = "0x000000000000000000000000000000000000bbbb";

struct Setup {
    engine: Engine,
    /// The store of the Reactor. The runs have another one.
    store: Arc<Outage>,
    host: Host,
    entry: PackageEntry,
    options: NodeOptions,
    api: Api,
    login: Identity,
    admin: RequestContext,
    editor: RequestContext,
}
impl Setup {
    async fn start(place: Place) -> Result<Self> {
        Self::with_limit(place, NodeOptions::default().max_frame_bytes).await
    }
    /// `limit` is the size of one message to the code of the piece.
    async fn with_limit(place: Place, limit: usize) -> Result<Self> {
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
        let grant = pieces::Grant {
            write: true,
            ..Default::default()
        };
        let grants =
            ["change", "explain", "again", "always"].map(|id| (id.to_owned(), grant.clone()));
        let token = editor.clone();
        let access = Access::new(grants.into(), move || Ok(token.clone()));

        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let options = NodeOptions {
            project_root: root.join("../..").canonicalize()?,
            max_frame_bytes: limit,
            ..Default::default()
        };
        let path = root.join("tests/fixtures/writes.mjs");
        let package = json!({"name":PIECE,"version":"1"});
        let entry = place.entry(path.to_str().context("path")?, "piece", "piece", package)?;
        let mut builder = Builder::new(memory())
            .piece(entry.clone(), options.clone(), access.clone())
            .await?;
        for (id, action) in [
            ("change", "change"),
            ("explain", "explain"),
            ("again", "change"),
            ("always", "change"),
        ] {
            let mut step = json!({"id":"a","key":"a","pieceName":PIECE,"pieceVersion":"1",
                "actionName":action,"config":{
                    "how":"{{trigger.payload.how}}","id":"{{trigger.payload.id}}",
                    "actions":"{{trigger.payload.actions}}"}});
            if id == "again" {
                step["retry"] = json!({"maxAttempts":2,"retryOn":["ReactorActionsFailedError"]});
            }
            if id == "always" {
                step["retry"] = json!({"maxAttempts":2});
            }
            builder = builder.workflow(flow(id, Value::Null, vec![step])?)?;
        }
        let engine = builder.build()?;
        let mut registry = system_models::registry()?;
        registry.register_all([
            ph_examples::sprint()?,
            system_models::document_drive::model()?,
        ])?;
        let policy = AuthorizationPolicy::DocumentPermissions;
        let permissions = Authorization::new(policy, [ADMIN.into()], true);
        let store = Outage::new();
        let reactor = Reactor::builder(registry).store(store.clone()).build()?;
        let host = Host::new(reactor, permissions, credentials);
        let context =
            |token: &str| -> Result<_> { Ok(host.request(host.authenticate(Some(token))?)) };
        let login = host.authenticate(Some(&admin))?;
        let (admin, editor) = (context(&admin)?, context(&editor)?);
        let api = ApiBuilder::new(host.clone()).build()?;
        access.attach(&api)?;
        Ok(Self {
            engine,
            store,
            host,
            entry,
            options,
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
        let delivery = format!("{how} {id} {actions}");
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
    let key = DocumentKey::new(&id, "main");
    assert_eq!(goal(s.admin.require(&key).await?), "");
    let run = s.run("change", "execute", &id, json!([actions[1]])).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    Ok(())
}

/// The server took the write, and then its store fails. An ordinary failure
/// would let the step write again.
#[tokio::test]
async fn a_write_whose_end_nobody_knows_has_no_second_try() -> Result<()> {
    let s = Setup::start(Place::Node).await?;
    let goal = json!([action("SET_GOAL", json!({"goal":"Once"}))]);
    for (ended, how, model) in [
        (Ended::Unread, "execute", ph_examples::SPRINT),
        (Ended::Unread, "delete", ph_examples::SPRINT),
        (Ended::Unread, "addFile", system_models::DRIVE),
        (Ended::Missing, "executeAsync", ph_examples::SPRINT),
    ] {
        let doc = s.editor.create(model, Creation::default()).await?;
        *s.store.ended.lock().unwrap() = ended;
        let run = s.run("always", how, &doc.header.id, goal.clone()).await;
        *s.store.ended.lock().unwrap() = Ended::Stored;
        let run = run?;
        let step = &run.steps[0];
        assert_eq!(step.status, StepStatus::Indeterminate, "{how}: {step:?}");
        let name = step.error_name.as_deref();
        assert_eq!(name, Some("ReactorJobPendingError"), "{how}");
        let error = step.error.as_deref().context("no error")?;
        assert!(error.contains("Reactor job "), "{how}: {error}");
        assert_eq!(step.attempts, 1, "{how}");
        if how.starts_with("execute") {
            let doc = s.editor.require(&doc.key()).await?;
            assert_eq!(doc.revision("global"), 1, "{how}");
        }
    }
    Ok(())
}

/// The same, but the store did not confirm that it has the write, and gave no
/// answer about its job while the server asked. The run itself needs the store,
/// so everything else works.
#[tokio::test]
async fn a_write_that_the_store_never_confirmed_has_no_second_try() -> Result<()> {
    let s = Setup::start(Place::Node).await?;
    let key = DocumentKey::new(s.sprint(&s.editor).await?, "main");
    let goal = json!([action("SET_GOAL", json!({"goal":"Once"}))]);
    // More than the server asks. The job runs after the others too.
    s.store.forgets.store(8, SeqCst);
    s.store.lose("reactor.job");
    let run = s.run("always", "execute", &key.document_id, goal).await?;
    let step = &run.steps[0];
    assert_eq!(step.status, StepStatus::Indeterminate, "{step:?}");
    let name = step.error_name.as_deref();
    assert_eq!(name, Some("ReactorJobPendingError"));
    let error = step.error.as_deref().context("no error")?;
    assert!(error.contains("Reactor job "), "{error}");
    assert_eq!(step.attempts, 1);
    // The store had it.
    let applied = async {
        while s.editor.require(&key).await?.revision("global") == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        anyhow::Ok(())
    };
    tokio::time::timeout(Duration::from_secs(20), applied).await??;
    assert_eq!(s.editor.require(&key).await?.revision("global"), 1);
    Ok(())
}

/// The step only learns that the document is too large to read it.
#[tokio::test]
async fn a_write_to_a_large_document_has_no_second_try() -> Result<()> {
    let s = Setup::with_limit(Place::Node, 64 * 1024).await?;
    let key = DocumentKey::new(s.sprint(&s.editor).await?, "main");
    let goal = json!({"goal":"x".repeat(100 * 1024)});
    let goal = ph_sdk::Action::new("SET_GOAL", goal);
    s.editor.execute(&key, vec![goal]).await?;
    let rename = json!([action("RENAME_SPRINT", json!({"name":"Once"}))]);
    let run = s.run("always", "execute", &key.document_id, rename).await?;
    let step = &run.steps[0];
    assert_eq!(step.status, StepStatus::Indeterminate, "{step:?}");
    let name = step.error_name.as_deref();
    assert_eq!(name, Some("ReactorJobPendingError"));
    let error = step.error.as_deref().context("no error")?;
    assert!(error.contains("too large for one message"), "{error}");
    assert_eq!(step.attempts, 1);
    let doc = s.editor.require(&key).await?;
    assert_eq!(doc.revision("global"), 2);
    Ok(())
}

/// Another try of it would write the same again.
#[tokio::test]
async fn a_write_that_its_author_cannot_read_is_applied() -> Result<()> {
    let s = Setup::start(Place::Node).await?;
    let id = s.sprint(&s.editor).await?;
    let client = Client::new(s.host.reactor.clone());
    let key = DocumentKey::new(&id, "main");
    let editor = || Principal::Address(EDITOR.into());
    let grants = vec![
        client.owner_grant(),
        Grant::read("document", editor(), "document"),
        Grant::read("local", editor(), "local"),
        Grant::execute("write", editor(), "global"),
        Grant::read("hidden", editor(), "global").deny(),
    ];
    client.sharing(&key).initialize(grants).await?;
    // As a workflow document writes: the server signs for the person.
    let person = Subject {
        address: Some(EDITOR.into()),
        ..Default::default()
    };
    let context = s.host.acting_for(person);
    let node = Node::open(s.entry.clone(), s.options.clone()).await?;
    let goal = |text: &str| action("SET_GOAL", json!({"goal":text}));
    let missing = action("COMPLETE_TASK", json!({"id":"none"}));
    for (how, actions, output) in [
        (
            "executeAsync",
            json!([goal("One")]),
            json!({"job":"READ_READY"}),
        ),
        (
            "write",
            json!([goal("Two"), missing]),
            json!({"kinds":["applied","reducer-error"]}),
        ),
    ] {
        let input = json!({"how":how,"id":id,"actions":actions});
        let call = PieceCall {
            arguments: json!({"task":"run","kind":"action","name":"change",
                "context":{"version":"1","propsValue":input}}),
            context: Some(&context),
            write: true,
            ..Default::default()
        };
        let reply = node.piece(call).await?;
        assert_eq!(reply["value"], output, "{reply}");
    }
    node.close().await?;
    assert!(context.require(&key).await?.state["global"].is_null());
    let doc = client.rename(&key, "Done").await?;
    assert_eq!(doc.state["global"]["goal"], "Two");
    Ok(())
}

/// Another server that gets the document has to know who may use it.
#[tokio::test]
async fn a_piece_creates_a_document_for_the_person_of_its_run() -> Result<()> {
    let s = Setup::start(Place::Node).await?;
    let person = Subject {
        address: Some(EDITOR.into()),
        ..Default::default()
    };
    let context = s.host.acting_for(person);
    let node = Node::open(s.entry.clone(), s.options.clone()).await?;
    let call = PieceCall {
        arguments: json!({"task":"run","kind":"action","name":"change",
            "context":{"version":"1","propsValue":{"how":"create","id":"none"}}}),
        context: Some(&context),
        write: true,
        ..Default::default()
    };
    let reply = node.piece(call).await?;
    node.close().await?;
    let id = reply["value"]["id"].as_str().context("no document")?;
    let auth = s.editor.require(&DocumentKey::main(id)).await?.state["auth"].clone();
    assert_eq!(auth["version"], 1, "{auth}");
    let ids = ["run-user", "run-host"].map(|id| json!(id));
    let grants = auth["grants"].as_array().context("grants")?;
    assert!(grants.iter().map(|grant| &grant["id"]).eq(&ids), "{auth}");
    // The signed permissions name no administrator of this server.
    let doc = s.admin.get(&DocumentKey::main(id)).await?;
    assert!(doc.is_none());
    Ok(())
}

async fn a_piece_adds_files_and_folders_to_a_drive(place: Place) -> Result<()> {
    let s = Setup::start(place).await?;
    for (model, file) in [
        (system_models::document_drive::ID, "ADD_FILE"),
        (system_models::DRIVE, "ADD_RELATIONSHIP"),
    ] {
        let drive = s.editor.create(model, Creation::default()).await?.header.id;
        let made = s.explain("addFile", &drive, Value::Null).await?;
        assert_eq!(made["done"]["name"], "New", "{made}");
        let made = s.explain("addFolder", &drive, Value::Null).await?;
        assert_eq!(made["done"]["kind"], "folder", "{made}");
        assert_eq!(made["done"]["name"], "Folder", "{made}");
        assert_eq!(made["done"]["known"], true, "{made}");

        let drive = s.admin.create(model, Creation::default()).await?.header.id;
        s.admin.grant(&drive, EDITOR, PermissionLevel::Read).await?;
        for (how, kind) in [("addFile", file), ("addFolder", "ADD_FOLDER")] {
            let known = s.explain(how, &drive, Value::Null).await?;
            assert_eq!(known["name"], "ReactorAccessDeniedError", "{known}");
            assert_eq!(known["indexes"], json!([0]), "{known}");
            let message = known["message"].as_str().context("no message")?;
            assert!(message.contains(&format!("apply {kind} (")), "{message}");
        }
    }
    let id = s.sprint(&s.editor).await?;
    let known = s.explain("addFile", &id, Value::Null).await?;
    assert_eq!(known["name"], "ReactorAccessDeniedError", "{known}");
    let reason = format!("Document {id} is a lab/sprint, not a drive");
    assert_eq!(known["message"], reason);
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
        s.editor.require(&DocumentKey::new(&id, "main")).await?;
    }
    let run = s.run("change", "delete", &id, Value::Null).await?;
    assert_eq!(run.status, Status::Succeeded, "{:?}", run.error);
    Ok(())
}
