//! What a caller learns about documents through the runs of a workflow.
use crate::support;
use anyhow::{Context, Result, ensure};
use ph_api::{Api, ApiBuilder, Host, Identity};
use ph_extensions::{CancellationToken, NodeOptions, PackageEntry, Runner, Task};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_sdk::{Action as Edit, Client, Creation, Reactor};
use ph_secrets::{MasterKey, Vault};
use ph_store::{Commit, MemoryStore, Store};
use ph_workflow::{
    pieces::{Access, Grant},
    *,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};
use support::{ended, flow, unlisted, until};

const PIECE: &str = "@activepieces/piece-subflows";
const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";
const READER: &str = "0x000000000000000000000000000000000000bbbb";
const GOAL: &str = "only for some";

fn step(id: &str, action: &str, config: Value) -> Value {
    json!({"id":id,"key":id,"actionName":action,"pieceName":PIECE,"pieceVersion":"1","config":config})
}
struct Setup {
    api: Api,
    engine: Engine,
    store: Arc<dyn Store>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<Result<()>>,
    admin: Identity,
    reader: Identity,
    document: String,
}
impl Setup {
    /// The reader may start each workflow, and read no document.
    async fn start() -> Result<Self> {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        let policy = AuthorizationPolicy::DocumentPermissions;
        let mut permissions = Authorization::new(policy, [ADMIN.into()], true);
        let credentials = Credentials::default();
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let bearer = |address: &str| -> Result<String> {
            let key = AppKey::generate();
            credentials.grant(
                &Claims {
                    address: address.into(),
                    app_key: key.did().into(),
                    chain_id: 1,
                    network_id: "eip155".into(),
                    expires_at: None,
                },
                None,
            )?;
            Ok(key.bearer(address, "eip155", 1, now, 600, None)?)
        };
        let (admin, reader) = (bearer(ADMIN)?, bearer(READER)?);

        let token = admin.clone();
        let workflows = ["read", "child"];
        let grants = workflows.map(|id| (id.to_owned(), Grant::default()));
        let access = Access::new(BTreeMap::from(grants), move || Ok(token.clone()));
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let options = NodeOptions {
            project_root: root.join("../..").canonicalize()?,
            ..Default::default()
        };
        let path = root.join("tests/fixtures/documents.mjs");
        let package = json!({"name":PIECE,"version":"1"});
        let path = path.to_str().context("path")?;
        let entry = PackageEntry::trusted(path, "piece", "piece", package);
        let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
        let mut builder = Builder::new(store.clone())
            .piece(entry, options, access.clone())
            .await?;

        let read = || step("get", "read", json!({"id":"{{trigger.payload.id}}"}));
        // The child reads a document that its caller does not name.
        let callable =
            json!({"id":"start","pieceName":PIECE,"pieceVersion":"1","triggerName":"callableFlow"});
        // This ID also belongs to a document of the reader, who owns it.
        permissions.initialize("owned", READER, None);
        let host = Host::new(reactor, permissions, credentials.clone());
        let owner = host.request(host.authenticate(Some(&admin))?);
        let document = owner.create("lab/sprint", Creation::default()).await?;
        owner
            .execute(
                &document.key(),
                vec![Edit::new("SET_GOAL", json!({"goal":GOAL}))],
            )
            .await?;
        let document = document.header.id;
        let answer = step(
            "answer",
            "reply",
            json!({"url":"{{trigger.payload.callbackUrl}}","value":"{{steps.get.output.goal}}"}),
        );
        let after = json!({"id":"after","key":"after","pieceName":CORE,"pieceVersion":"1","actionName":"assert",
            "config":{"value":"{{steps.get.output.goal}}"}});
        let fails = json!({"id":"fails","key":"fails","pieceName":CORE,"pieceVersion":"1","actionName":"assert",
            "config":{"value":""}});
        let ask = json!({"id":"ask","key":"ask","pieceName":CORE,"pieceVersion":"1","actionName":"approval",
            "config":{"title":"Go"}});
        let renews =
            json!({"id":"start","pieceName":PIECE,"pieceVersion":"1","triggerName":"renews"});
        let mut parks = flow("parks", callable.clone(), vec![fails])?;
        parks.policy = serde_json::from_value(json!({"onFailure":"PARK"}))?;
        for workflow in [
            flow("read", Value::Null, vec![read(), after])?,
            flow(
                "child",
                callable,
                vec![step("get", "read", json!({"id":document})), answer],
            )?,
            flow(
                "parent",
                Value::Null,
                vec![step("call", "call", json!({"flow":"child"}))],
            )?,
            flow("owned", Value::Null, vec![])?,
            flow("plain", Value::Null, vec![])?,
            flow("asks", Value::Null, vec![ask])?,
            flow(
                "caller",
                Value::Null,
                vec![step("call", "call", json!({"flow":"parks"}))],
            )?,
            parks,
            flow("renews", renews, vec![])?,
        ] {
            builder = builder.workflow(workflow)?;
        }
        for id in ["read", "child", "parent", "plain"] {
            owner.grant(id, READER, PermissionLevel::Write).await?;
        }
        // Nothing here comes from outside, so the workflows need no routes.
        let engine = builder.build()?;
        let stop = CancellationToken::new();
        let task = tokio::spawn({
            let (engine, stop) = (engine.clone(), stop.clone());
            async move { Task::run(&engine, stop).await }
        });
        let vault = Vault::open(store.clone(), MasterKey::generate()).await?;
        let graph = RuntimeGraph::new(engine.clone(), vault, RuntimeOptions::default());
        let identities = (
            host.authenticate(Some(&admin))?,
            host.authenticate(Some(&reader))?,
        );
        let api = ApiBuilder::new(host).graph(graph)?.build()?;
        access.attach(&api)?;
        Ok(Self {
            api,
            engine,
            store,
            stop,
            task,
            admin: identities.0,
            reader: identities.1,
            document,
        })
    }
    async fn call(&self, caller: &Identity, query: &str) -> Result<Value> {
        let reply = self
            .api
            .execute("workflow-runtime", caller.clone(), query)
            .await?;
        ensure!(reply.errors.is_empty(), "{:?}", reply.errors);
        Ok(reply.data.into_json()?["workflowRuntime"].take())
    }
    async fn visible(&self, caller: &Identity) -> Result<Vec<String>> {
        let query = "{workflowRuntime{runs{workflowId triggerKind}}}";
        let found = self.call(caller, query).await?;
        let mut names = vec![];
        for run in found["runs"].as_array().context("runs")? {
            let name = |field: &str| run[field].as_str().unwrap_or_default().to_owned();
            names.push(format!("{} {}", name("workflowId"), name("triggerKind")));
        }
        names.sort();
        Ok(names)
    }
    /// Callers of another workflow can only start it when its trigger is ready.
    async fn enabled(&self, flow: &str) -> Result<()> {
        until("the trigger", async || {
            let states = "{workflowRuntime{triggerStates{workflowId status}}}";
            let found = self.call(&self.admin, states).await?;
            let on = json!({"workflowId":flow,"status":"ENABLED"});
            let states = found["triggerStates"].as_array().context("states")?;
            Ok(states.contains(&on).then_some(()))
        })
        .await
    }
    async fn stop(self) -> Result<()> {
        self.stop.cancel();
        self.task.await?
    }
    async fn share(&self) -> Result<()> {
        let owner = self.api.host.request(self.admin.clone());
        let level = PermissionLevel::Read;
        owner.grant(&self.document, READER, level).await
    }
}

#[tokio::test]
async fn a_run_is_hidden_from_who_cannot_read_its_documents() -> Result<()> {
    let s = Setup::start().await?;
    let fire = format!(
        r#"mutation{{workflowRuntime{{fire(workflowId:"read",payload:{{id:"{}"}}){{runId status error steps{{output}}}}}}}}"#,
        s.document
    );
    let blind = s.call(&s.reader, &fire).await?;
    assert_eq!(blind["fire"]["status"], "SUCCEEDED", "{blind}");
    assert!(!blind.to_string().contains(GOAL), "{blind}");
    let full = s.call(&s.admin, &fire).await?;
    assert!(full.to_string().contains(GOAL), "{full}");

    // A rerun starts with what the first run knew.
    let id = full["fire"]["runId"].as_str().context("run")?;
    let rerun = format!(r#"{{rerun(runId:"{id}"){{status steps{{status output}}}}}}"#);
    let again = s
        .call(&s.admin, &format!("mutation{{workflowRuntime{rerun}}}"))
        .await?;
    assert_eq!(again["rerun"]["status"], "SUCCEEDED", "{again}");
    assert_eq!(s.visible(&s.admin).await?.len(), 3);
    assert!(s.visible(&s.reader).await?.is_empty());

    s.share().await?;
    assert_eq!(s.visible(&s.reader).await?.len(), 3);
    s.stop().await
}

#[tokio::test]
async fn the_signed_policy_of_a_document_also_hides_its_runs() -> Result<()> {
    let s = Setup::start().await?;
    let client = Client::new(s.api.host.reactor.clone());
    let private = client
        .create_protected("lab/sprint", Creation::default())
        .await?;
    let private = private.document().await?.header.id;
    let owner = s.api.host.request(s.admin.clone());
    for id in [&private, &s.document] {
        owner.grant(id, READER, PermissionLevel::Read).await?;
    }
    for (n, id) in [&private, &s.document].into_iter().enumerate() {
        let delivery = format!("reactor/document-event/{n}");
        let run = s
            .engine
            .fire("plain", &delivery, json!({"documentId":id}))
            .await?;
        ended(&s.engine, &run.id).await?;
    }
    assert_eq!(s.visible(&s.admin).await?.len(), 2);
    assert_eq!(s.visible(&s.reader).await?, ["plain document-event"]);
    s.stop().await
}

/// Nobody can decide about its document, and the list has the other runs.
#[tokio::test]
async fn a_run_below_a_damaged_drive_does_not_hide_the_others() -> Result<()> {
    let s = Setup::start().await?;
    let owner = s.api.host.request(s.admin.clone());
    let drive = owner
        .create(ph_examples::DRIVE, Creation::default())
        .await?;
    let below = owner.create("lab/sprint", Creation::default()).await?;
    let (drive, below) = (drive.key(), below.header.id);
    let link = ph_sdk::Relationship::new(&drive, &below, "child");
    owner
        .execute(&drive, vec![link.action("ADD_RELATIONSHIP")])
        .await?;
    for (n, id) in [&below, &s.document].into_iter().enumerate() {
        owner.grant(id, READER, PermissionLevel::Read).await?;
        let event = json!({"documentId":id});
        let run = s.engine.fire("plain", &n.to_string(), event).await?;
        ended(&s.engine, &run.id).await?;
    }
    assert_eq!(s.visible(&s.reader).await?.len(), 2);

    let reactor = &s.api.host.reactor;
    let mut batch = Commit::default();
    batch.put("reactor.head", drive.storage_key(), json!({}));
    reactor.store().commit(batch).await?;
    reactor.load_parents().await?;
    assert_eq!(s.visible(&s.reader).await?.len(), 1);
    assert_eq!(s.visible(&s.admin).await?.len(), 2);
    s.stop().await
}

#[tokio::test]
async fn the_answer_of_a_called_workflow_stays_with_its_documents() -> Result<()> {
    let s = Setup::start().await?;
    let run = s.engine.fire("parent", "1", json!({})).await?;
    let run = ended(&s.engine, &run.id).await?;
    assert_eq!(run.status, Status::Succeeded, "{run:?}");
    assert!(run.steps[0].output.to_string().contains(GOAL), "{run:?}");
    let all = ["child webhook", "parent manual"];
    until("the called run", async || {
        Ok((s.visible(&s.admin).await?.len() == all.len()).then_some(()))
    })
    .await?;
    assert!(s.visible(&s.reader).await?.is_empty());
    s.share().await?;
    assert_eq!(s.visible(&s.reader).await?.len(), all.len());
    s.stop().await
}

#[tokio::test]
async fn a_new_workflow_can_be_called_before_its_trigger_is_on() -> Result<()> {
    let s = Setup::start().await?;
    s.enabled("child").await?;
    // As right after a start: the trigger is not on, and enabling it takes a while.
    let lease = s
        .store
        .acquire_lease("workflow/source/child", "test", 60_000)
        .await?;
    let mut batch = Commit::default();
    batch.fence(&lease).delete("workflow.sources", "child");
    s.store.commit(batch).await?;
    let run = s.engine.fire("parent", "1", json!({})).await?;
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    s.store.release_lease(&lease).await?;
    let run = ended(&s.engine, &run.id).await?;
    assert_eq!(run.status, Status::Succeeded, "{run:?}");
    s.stop().await
}

#[tokio::test]
async fn samples_and_step_tests_keep_the_documents_they_came_from() -> Result<()> {
    let s = Setup::start().await?;
    let sample = format!(
        r#"mutation{{workflowRuntime{{testTrigger(workflowId:"read",payload:{{id:"{}"}})}}}}"#,
        s.document
    );
    s.call(&s.reader, &sample).await?;
    let test = |step: &str| {
        format!(
            r#"mutation{{workflowRuntime{{testStep(workflowId:"read",stepId:"{step}"){{status output error}}}}}}"#
        )
    };
    let tree = r#"{workflowRuntime{stepOutputTree(workflowId:"read",stepId:"get")}}"#;
    let blind = s.call(&s.reader, &test("get")).await?;
    assert_eq!(blind["testStep"]["status"], "SUCCEEDED", "{blind}");
    assert_eq!(blind["testStep"]["output"], Value::Null);
    let hidden = s.call(&s.reader, tree).await?;
    assert_eq!(hidden["stepOutputTree"]["source"], "none", "{hidden}");
    // The next step must not get the sample either.
    let next = s.call(&s.reader, &test("after")).await?;
    assert_ne!(next["testStep"]["status"], "SUCCEEDED", "{next}");

    let seen = s.call(&s.admin, &test("after")).await?;
    assert!(seen.to_string().contains(GOAL), "{seen}");
    assert!(s.call(&s.admin, tree).await?.to_string().contains(GOAL));
    // The output of the second step has the same data.
    let after = r#"{workflowRuntime{stepOutputTree(workflowId:"read",stepId:"after")}}"#;
    assert!(!s.call(&s.reader, after).await?.to_string().contains(GOAL));
    s.share().await?;
    for query in [tree, after] {
        assert!(s.call(&s.reader, query).await?.to_string().contains(GOAL));
    }
    s.stop().await
}

#[tokio::test]
async fn options_of_a_piece_need_a_workflow_that_the_caller_may_start() -> Result<()> {
    let s = Setup::start().await?;
    let options = |name: &str, workflow: &str| {
        format!(
            r#"{{workflowRuntime{{blockOptions(block:{{pieceName:"{PIECE}",pieceVersion:"1",name:"{name}",kind:"action"}},propName:"id"{workflow})}}}}"#
        )
    };
    let own = r#",workflowId:"read""#;
    assert!(s.call(&s.reader, &options("choose", own)).await.is_ok());
    for (name, workflow) in [
        ("choose", ""),
        ("choose", r#",workflowId:"missing""#),
        // It reads documents with the access of the workflow.
        ("pick", own),
    ] {
        let reply = s.call(&s.reader, &options(name, workflow)).await;
        assert!(reply.is_err(), "{name} {workflow}: {reply:?}");
    }
    assert!(s.call(&s.admin, &options("choose", "")).await.is_ok());
    assert!(s.call(&s.admin, &options("pick", own)).await.is_ok());
    s.stop().await
}

#[tokio::test]
async fn a_caller_goes_on_when_the_called_workflow_is_parked() -> Result<()> {
    let s = Setup::start().await?;
    s.enabled("parks").await?;
    let poll = r#"mutation{workflowRuntime{pollNow(workflowId:"parks")}}"#;
    for (event, name) in [("1", None), ("2", Some("WorkflowParked"))] {
        let run = s.engine.fire("caller", event, json!({})).await?;
        let run = ended(&s.engine, &run.id).await?;
        let answer = &run.steps[0].output;
        assert_eq!(answer["status"], "error", "{:?} {answer}", run.error);
        let called = s.engine.list(None, 100).await?;
        let called = called.iter().filter(|r| r.workflow_id == "parks");
        assert!(name.is_none() || called.clone().any(|r| r.error_name.as_deref() == name));
        until("the parked workflow", async || {
            Ok(s.engine.parked().await?.contains("parks").then_some(()))
        })
        .await?;
    }
    assert_eq!(s.call(&s.admin, poll).await?["pollNow"], false);
    s.stop().await
}

#[tokio::test]
async fn an_editor_gets_the_form_of_a_piece_block() -> Result<()> {
    let s = Setup::start().await?;
    let form = |name: &str, kind: &str, version: &str| {
        format!(
            r#"{{workflowRuntime{{blockDescriptor(block:{{pieceName:"{PIECE}",pieceVersion:"{version}",name:"{name}",kind:"{kind}"}}) pieceCatalog}}}}"#
        )
    };
    let reply = s.call(&s.reader, &form("pick", "action", "1")).await?;
    let action = &reply["blockDescriptor"]["action"];
    assert_eq!(action["requireReactor"], "read");
    assert_eq!(action["ports"], json!(["next", "error"]));
    let prop = json!({"name":"id","displayName":"Text","type":"DROPDOWN","required":false,
        "hasDynamicResolver":true,"dynamicResolverId":format!("activepieces:{PIECE}#pick.id")});
    assert_eq!(action["props"], json!([prop]));
    let catalog = reply["pieceCatalog"].as_array();
    let listed = catalog
        .context("catalog")?
        .iter()
        .find(|p| p["name"] == PIECE);
    let listed = listed.context("piece")?;
    assert_eq!(
        (&listed["actionCount"], &listed["triggerCount"]),
        (&json!(6), &json!(3))
    );

    let started = s
        .call(&s.reader, &form("callableFlow", "trigger", "1"))
        .await?;
    let trigger = &started["blockDescriptor"]["trigger"];
    assert_eq!(trigger["strategy"], "WEBHOOK");
    for (name, version) in [("missing", "1"), ("callableFlow", "2")] {
        let reply = s.call(&s.reader, &form(name, "trigger", version)).await?;
        assert_eq!(reply["blockDescriptor"], Value::Null);
    }
    // It cannot run, so the editor shows the reason and no form.
    for (name, reason) in [("app", "APP_WEBHOOK"), ("renews", "is invalid")] {
        let refused = s.call(&s.reader, &form(name, "trigger", "1")).await;
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains(reason), "{refused}");
    }
    // The server does not register it at a provider either.
    let error = until("the refused trigger", async || {
        let states = "{workflowRuntime{triggerStates{workflowId lastError}}}";
        let found = s.call(&s.admin, states).await?;
        let mut states = found["triggerStates"].as_array().context("states")?.iter();
        let state = states.find(|state| state["workflowId"] == "renews");
        Ok(state.and_then(|state| state["lastError"].as_str().map(str::to_owned)))
    })
    .await?;
    assert!(error.contains("cron \"bad\" is invalid"), "{error}");
    s.stop().await
}

#[tokio::test]
async fn runs_of_earlier_versions_with_pieces_stay_with_administrators() -> Result<()> {
    let s = Setup::start().await?;
    s.share().await?;
    let payload = json!({"id":s.document});
    let run = s.engine.fire("read", "1", payload).await?;
    ended(&s.engine, &run.id).await?;
    assert_eq!(s.visible(&s.reader).await?.len(), 1);

    let namespace = "workflow.runs";
    let row = s.store.get(namespace, &run.id).await?;
    let mut old = row.value.context("run")?;
    let known = old["run"].as_object_mut().context("run")?;
    known.remove("documentsRecorded").context("mark")?;
    let mut change = Commit::default();
    change
        .guard(namespace, &run.id, row.revision)
        .put(namespace, &run.id, old);
    s.store.commit(change).await?;
    assert!(s.visible(&s.reader).await?.is_empty());
    assert_eq!(s.visible(&s.admin).await?.len(), 1);

    // A list does not show the steps of loops, but it has to look at them.
    let fixture: Value = serde_json::from_str(include_str!("fixtures/earlier-runs.json"))?;
    let mut rows = fixture["rows"].as_array().context("rows")?.iter();
    let row = rows.find(|row| row[1] == fixture["ended"]).context("run")?;
    for (id, piece, visible) in [("plain", CORE, true), ("piece", PIECE, false)] {
        let mut old = row[2].clone();
        let run = &mut old["run"];
        run["id"] = json!(id);
        run["workflowId"] = json!("read");
        run.as_object_mut()
            .context("run")?
            .remove("documentsRecorded");
        for step in run["steps"].as_array_mut().context("steps")? {
            if step["path"] != step["stepId"] {
                step["pieceName"] = json!(piece);
            }
        }
        let mut change = Commit::default();
        change.put(namespace, id, old);
        unlisted(&s.store, &mut change).await?;
        s.store.commit(change).await?;
        let query = format!(r#"{{workflowRuntime{{run(id:"{id}"){{status}}}}}}"#);
        let found = s.call(&s.reader, &query).await?;
        assert_eq!(found["run"].is_object(), visible, "{id}");
        let listed = s.visible(&s.reader).await?;
        assert_eq!(listed.len(), 1, "{listed:?}");
    }
    assert_eq!(s.visible(&s.admin).await?.len(), 3);
    s.stop().await
}

#[tokio::test]
async fn a_document_with_the_id_of_a_workflow_gives_its_owner_nothing() -> Result<()> {
    let s = Setup::start().await?;
    let fire = r#"mutation{workflowRuntime{fire(workflowId:"owned",payload:{}){status}}}"#;
    assert!(s.call(&s.reader, fire).await.is_err());
    s.call(&s.admin, fire).await?;
    assert!(s.visible(&s.reader).await?.is_empty());
    let secret = r#"mutation{workflowRuntime{createSecret(value:"x",documentId:"owned"){ref}}}"#;
    assert!(s.call(&s.reader, secret).await.is_err());
    s.call(&s.admin, secret).await?;
    s.stop().await
}

/// Purge the document, and hand that to the workflows as a server does.
async fn purge(s: &Setup) -> Result<()> {
    let owner = s.api.host.request(s.admin.clone());
    owner.delete(vec![s.document.clone()], false).await?;
    let reactor = s.api.host.reactor.clone();
    reactor.purge(&s.document).await?;
    feed(s).await
}
async fn feed(s: &Setup) -> Result<()> {
    for processor in s.engine.document_triggers().await? {
        let reactor = s.api.host.reactor.clone();
        Runner::shared(reactor, processor)?.catch_up().await?;
    }
    Ok(())
}
#[tokio::test]
async fn a_purge_deletes_the_runs_and_samples_with_data_of_the_document() -> Result<()> {
    let s = Setup::start().await?;
    let sample = format!(
        r#"mutation{{workflowRuntime{{testTrigger(workflowId:"read",payload:{{id:"{}"}})}}}}"#,
        s.document
    );
    s.call(&s.admin, &sample).await?;
    let test =
        r#"mutation{workflowRuntime{testStep(workflowId:"read",stepId:"get"){status output}}}"#;
    let tested = s.call(&s.admin, test).await?;
    assert!(tested.to_string().contains(GOAL), "{tested}");
    let tree = r#"{workflowRuntime{stepOutputTree(workflowId:"read",stepId:"get")}}"#;
    assert!(s.call(&s.admin, tree).await?.to_string().contains(GOAL));

    let engine = &s.engine;
    let other = s.api.host.request(s.admin.clone());
    let other = other.create("lab/sprint", Creation::default()).await?;
    let start = async |flow: &str, delivery: &str, payload: Value| -> Result<String> {
        let run = engine.fire(flow, delivery, payload).await?;
        Ok(ended(engine, &run.id).await?.id)
    };
    // No trigger names the document. A step reads it.
    let read = start("read", "1", json!({"id":s.document})).await?;
    let rerun = engine.rerun(&read, "2").await?.id;
    let again = ended(engine, &rerun).await?.id;
    let again = engine.rerun(&again, "3").await?.id;
    let mut gone = vec![read, rerun, again];
    for name in ["documentId", "driveId", "parentId"] {
        gone.push(start("plain", name, json!({name:s.document})).await?);
    }
    let waiting = engine.fire("asks", "1", json!({"driveId":s.document}));
    let waiting = until_waiting(engine, &waiting.await?.id).await?;
    gone.push(waiting.id.clone());
    // An earlier version did not record the documents of these two.
    let named = start(
        "plain",
        "4",
        json!({"note":format!("about {}", s.document)}),
    )
    .await?;
    let longer = start("plain", "5", json!({"note":format!("{}0", s.document)})).await?;
    for id in [&named, &longer] {
        let row = s.store.get("workflow.runs", id).await?;
        let mut old = row.value.context("run")?;
        let run = old["run"].as_object_mut().context("run")?;
        run.remove("documentsRecorded").context("mark")?;
        let mut change = Commit::default();
        change.put("workflow.runs", id, old);
        s.store.commit(change).await?;
    }
    gone.push(named);
    // The row of a version that stored a run as a whole.
    let fixture: Value = serde_json::from_str(include_str!("fixtures/earlier-runs.json"))?;
    let mut rows = fixture["rows"].as_array().context("rows")?.iter();
    let row = rows.find(|row| row[1] == fixture["ended"]).context("run")?;
    let mut change = Commit::default();
    for (id, note) in [("whole", s.document.as_str()), ("elsewhere", "")] {
        let mut old = row[2].clone();
        let run = &mut old["run"];
        run["id"] = json!(id);
        run["workflowId"] = json!("plain");
        run["trigger"] = json!({"note":note});
        // Where the workflow is says nothing about the data of the run.
        run["driveId"] = json!(s.document);
        run.as_object_mut()
            .context("run")?
            .remove("documentsRecorded");
        change.put("workflow.runs", id, old);
    }
    // What a run that waits keeps for its next step.
    let sealed = format!("{}/trigger", waiting.id);
    change.put("workflow.run.values.v1", sealed, json!({}));
    s.store.commit(change).await?;
    gone.push("whole".into());
    let stay = [
        "elsewhere".into(),
        longer,
        start("read", "6", json!({"id":other.header.id})).await?,
        start("plain", "7", json!({"note":s.document})).await?,
    ];
    for id in &gone {
        ended_or_waiting(engine, id).await?;
    }

    purge(&s).await?;
    let left = engine.list(None, 100).await?;
    let left: BTreeSet<_> = left.into_iter().map(|run| run.id).collect();
    assert_eq!(left, BTreeSet::from(stay));
    let tree = s.call(&s.admin, tree).await?;
    assert_eq!(tree["stepOutputTree"]["source"], "none", "{tree}");
    let wait = waiting.waiting.context("wait")?.waitpoint_id;
    let answer = engine.resume(&waiting.id, &wait, json!({"approved":true}));
    assert!(answer.await.is_err());
    for namespace in [
        "runs",
        "progress",
        "steps",
        "waits",
        "links",
        "run.documents",
        "run.values.v1",
    ] {
        for row in s
            .store
            .scan(&format!("workflow.{namespace}"), "", None, 256)
            .await?
        {
            let of = gone.iter().find(|id| row.key.starts_with(id.as_str()));
            assert!(of.is_none(), "{namespace} {}", row.key);
        }
    }
    for row in s.store.scan("workflow.index", "", None, 256).await? {
        assert!(!gone.iter().any(|id| row.value["id"] == *id));
    }
    s.stop().await
}
async fn ended_or_waiting(engine: &Engine, id: &str) -> Result<Run> {
    until("the run", async || {
        let run = engine.get(id).await?;
        let rests = run.status.terminal() || run.status == Status::Waiting;
        Ok(rests.then_some(run))
    })
    .await
}
async fn until_waiting(engine: &Engine, id: &str) -> Result<Run> {
    let run = ended_or_waiting(engine, id).await?;
    ensure!(run.status == Status::Waiting, "{run:?}");
    Ok(run)
}

/// Another caller must not have to wait for a run that nobody can start.
#[tokio::test]
async fn a_called_workflow_goes_on_after_its_caller_was_erased() -> Result<()> {
    let s = Setup::start().await?;
    let run = s.engine.fire("parent", "1", json!({})).await?;
    assert_eq!(ended(&s.engine, &run.id).await?.status, Status::Succeeded);
    let row = s.store.get("workflow.sources", "child").await?;
    let mut source = row.value.context("source")?;
    source["batch"] =
        json!({"id":"owed","items":[{}],"parent":{"runId":"erased","waitpointId":null}});
    let mut change = Commit::default();
    change.put("workflow.sources", "child", source);
    s.store.commit(change).await?;
    let run = s.engine.fire("parent", "2", json!({})).await?;
    let run = ended(&s.engine, &run.id).await?;
    assert_eq!(run.status, Status::Succeeded, "{run:?}");
    s.stop().await
}
