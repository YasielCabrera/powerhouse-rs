//! Workflows that are documents. Their published version runs with the access
//! of the person who signed the publication.
use anyhow::{Context, Result, ensure};
use ph_api::{Api, ApiBuilder, Host, Identity, RequestContext};
use ph_extensions::{CancellationToken, NodeOptions, PackageEntry, Runner, Task};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_rt::duty::Budget;
use ph_sdk::{Action as Edit, Creation, DocumentKey, Reactor, system_models};
use ph_secrets::{MasterKey, Vault};
use ph_store::{MemoryStore, Store};
use ph_workflow::{pieces::Access, *};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
mod arrival;
pub(crate) mod clock;
mod connections;
mod drafts;
mod sign_in;
use crate::{support, watched::Watched};
mod tools;
use support::{ended, flow, until};

const PIECE: &str = "@activepieces/piece-subflows";
const REACTOR: &str = "@powerhousedao/piece-reactor";
const ADMIN: &str = "0x000000000000000000000000000000000000aaaa";
const EDITOR: &str = "0x000000000000000000000000000000000000bbbb";
const READER: &str = "0x000000000000000000000000000000000000cccc";
const WORKFLOW: &str = system_models::workflow::ID;
const CONNECTION: &str = system_models::connection::ID;

/// A person with the key that signs what they do.
struct Person {
    signer: ph_signing::Identity,
    bearer: String,
}
impl Person {
    fn new(address: &str) -> Result<Self> {
        let key = AppKey::generate();
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let user = ph_signing::User {
            address: address.into(),
            network_id: "eip155".into(),
            chain_id: 1,
        };
        Ok(Self {
            bearer: key.bearer(address, "eip155", 1, now, 3600, None)?,
            signer: ph_signing::Identity::from_key(key.signing_key(), "test", user),
        })
    }
    fn claims(&self) -> Claims {
        Claims {
            address: self.signer.user().address.clone(),
            app_key: self.signer.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        }
    }
}
/// The sign-ins of a server and the addresses that they can use.
#[derive(Clone, Default)]
struct SignIns {
    settings: oauth::Settings,
    addresses: Vec<String>,
    public: Option<String>,
}
/// What stays when a server stops.
struct World {
    store: Arc<dyn Store>,
    host_key: ph_signing::Identity,
    vault: Vault,
    admin: Person,
    editor: Person,
    reader: Person,
    sign_ins: Option<SignIns>,
    /// The version of the pieces that the server has.
    installed: &'static str,
    wait_limit: Option<Duration>,
    /// Whether the server knows the document-drive.
    drives: bool,
}
struct Server {
    api: Api,
    graph: RuntimeGraph,
    engine: Engine,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<Result<()>>,
}
impl World {
    async fn new() -> Result<Self> {
        Self::on(Arc::new(MemoryStore::default())).await
    }
    async fn on(store: Arc<dyn Store>) -> Result<Self> {
        Ok(Self {
            vault: Vault::open(store.clone(), MasterKey::generate()).await?,
            store,
            host_key: ph_signing::Identity::ephemeral(),
            admin: Person::new(ADMIN)?,
            editor: Person::new(EDITOR)?,
            reader: Person::new(READER)?,
            sign_ins: None,
            installed: "1.0.0",
            wait_limit: None,
            drives: false,
        })
    }
    /// A server that takes over this store, with these workflows in its
    /// settings.
    async fn serve(&self, configured: Vec<Workflow>, documents: bool) -> Result<Server> {
        let mut registry = match self.drives {
            true => ph_sdk::Registry::new(),
            false => ph_examples::registry()?,
        };
        if self.drives {
            // The drive of the examples has the same name in GraphQL.
            let drive = system_models::document_drive::model()?;
            registry.register_all([ph_examples::sprint()?, drive])?;
        }
        registry.register_all(system_models::workflows()?)?;
        registry.register(system_models::drive()?)?;
        let reactor = Reactor::builder(registry)
            .store(self.store.clone())
            .identity(self.host_key.clone())
            .build()?;
        let policy = AuthorizationPolicy::DocumentPermissions;
        let permissions = Authorization::new(policy, [ADMIN.into()], true);
        let credentials = Credentials::default();
        for person in [&self.admin, &self.editor, &self.reader] {
            credentials.grant(&person.claims(), None)?;
        }
        let host = Host::new(reactor, permissions, credentials);
        host.recover().await?;
        // The workflows of the settings act for the editor.
        let grants = configured
            .iter()
            .map(|flow| (flow.id.clone(), pieces::Grant::default()));
        let bearer = self.editor.bearer.clone();
        let access = Access::new(grants.collect(), move || Ok(bearer.clone()));
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let options = NodeOptions {
            project_root: root.join("../..").canonicalize()?,
            ..Default::default()
        };
        let mut builder = Builder::new(self.store.clone())
            .secrets(self.vault.clone())
            .public_url("https://flows.example.test")?;
        let mut pieces = vec![
            ("documents.mjs", PIECE),
            ("reactor.mjs", REACTOR),
            ("piece.mjs", "piece-test"),
        ];
        if let Some(SignIns {
            settings,
            addresses,
            public,
        }) = self.sign_ins.clone()
        {
            pieces = vec![
                ("signin.mjs", "piece-signin"),
                ("api-key.mjs", "piece-api-key"),
            ];
            let (store, vault) = (self.store.clone(), self.vault.clone());
            let manager =
                oauth::Manager::open(settings, store, vault, public.as_deref(), "").await?;
            let limits = Limits {
                allow_addresses: addresses,
                ..Default::default()
            };
            builder = builder.limits(limits).oauth(manager);
        }
        for (file, name) in pieces {
            let path = root.join("tests/fixtures").join(file);
            let package = json!({"name":name,"version":self.installed});
            let entry =
                PackageEntry::trusted(path.to_str().context("path")?, "piece", "piece", package);
            builder = builder
                .piece(entry, options.clone(), access.clone())
                .await?;
        }
        for flow in configured {
            builder = builder.workflow(flow)?;
        }
        if documents {
            builder = builder.documents(host.clone());
        }
        let engine = builder.build()?;
        let stop = CancellationToken::new();
        let task = tokio::spawn({
            let (engine, stop) = (engine.clone(), stop.clone());
            async move { Task::run(&engine, stop).await }
        });
        let options = RuntimeOptions {
            wait_limit: self.wait_limit,
            ..Default::default()
        };
        let graph = RuntimeGraph::new(engine.clone(), self.vault.clone(), options);
        let api = ApiBuilder::new(host).graph(graph.clone())?.build()?;
        access.attach(&api)?;
        Ok(Server {
            api,
            graph,
            engine,
            stop,
            task,
        })
    }
}
impl Server {
    async fn stop(self) -> Result<()> {
        self.stop.cancel();
        self.task.await?
    }
    fn login(&self, person: &Person) -> Result<Identity> {
        self.api.host.authenticate(Some(&person.bearer))
    }
    fn acts(&self, person: &Person) -> Result<RequestContext> {
        Ok(self.api.host.request(self.login(person)?))
    }
    /// A new document that a person owns. Its slug comes from the name.
    async fn create(&self, person: &Person, model: &str, name: &str) -> Result<DocumentKey> {
        let options = Creation {
            name: name.into(),
            slug: name.to_ascii_lowercase().replace(' ', "-"),
            ..Default::default()
        };
        Ok(self.acts(person)?.create(model, options).await?.key())
    }
    /// Actions that the person signs.
    async fn edit(&self, person: &Person, key: &DocumentKey, edits: Vec<Edit>) -> Result<()> {
        for mut edit in edits {
            person.signer.sign(&key.document_id, &mut edit, "")?;
            self.acts(person)?.execute(key, vec![edit]).await?;
        }
        Ok(())
    }
    /// Only the state of the workflow decides whether it starts.
    async fn fire(&self, person: &Person, key: &DocumentKey) -> Result<Value> {
        let id = &key.document_id;
        let query = format!(
            r#"mutation{{workflowRuntime{{fire(workflowId:"{id}"){{runId status error errorName steps{{status output error}}}}}}}}"#
        );
        Ok(self.call(person, &query).await?["fire"].take())
    }
    async fn refused(&self, person: &Person, key: &DocumentKey, reason: &str) -> Result<()> {
        match self.fire(person, key).await {
            Ok(run) => anyhow::bail!("this run started: {run}"),
            Err(error) => ensure!(error.to_string().contains(reason), "{error}"),
        }
        Ok(())
    }
    /// Hand the log to the triggers of the documents, as a server does.
    async fn feed(&self) -> Result<()> {
        for processor in self.engine.document_triggers().await? {
            let reactor = self.api.host.reactor.clone();
            Runner::shared(reactor, processor)?.catch_up().await?;
        }
        Ok(())
    }
    async fn approve(&self, run: &str) -> Result<Run> {
        let waiting = self.engine.get(run).await?.waiting;
        let waiting = waiting.context("no question")?;
        let answer = json!({"body":{"approved":true}});
        self.engine
            .resume(run, &waiting.waitpoint_id, answer)
            .await?;
        ended(&self.engine, run).await
    }
    async fn call(&self, person: &Person, query: &str) -> Result<Value> {
        let login = self.login(person)?;
        let reply = self.api.execute("workflow-runtime", login, query).await?;
        if let Some(error) = reply.errors.first() {
            anyhow::bail!("{}", error.message);
        }
        Ok(reply.data.into_json()?["workflowRuntime"].take())
    }
}

fn trigger(piece: &str, name: &str, config: Value) -> Edit {
    let input = json!({"id":"start","pieceName":piece,"pieceVersion":"1.0.0","triggerName":name,
        "config":config});
    Edit::new("SET_TRIGGER", input)
}
fn step(key: &str, piece: &str, action: &str, config: Value) -> Value {
    json!({"id":key,"key":key,"name":key,"pieceName":piece,"pieceVersion":"1.0.0",
        "actionName":action,"config":config})
}
fn add(step: Value) -> [Edit; 2] {
    let id = step["id"].clone();
    let edge = json!({"id":format!("to-{id}"),"from":"start","to":id,"port":"next"});
    [Edit::new("ADD_STEP", step), Edit::new("ADD_EDGE", edge)]
}
fn says(value: &str) -> Edit {
    let input = json!({"id":"say","config":{"value":value}});
    Edit::new("SET_STEP_CONFIG", input)
}
fn publish() -> Edit {
    Edit::new(
        "PUBLISH_WORKFLOW",
        json!({"publishedAt":"2026-01-01T00:00:00.000Z"}),
    )
}
fn status(status: &str) -> Edit {
    Edit::new("SET_WORKFLOW_STATUS", json!({"status":status}))
}
/// A workflow with one step that says `first`. It is a draft.
fn draft() -> Vec<Edit> {
    let mut edits = vec![
        Edit::new("SET_WORKFLOW_NAME", json!({"name":"Greeting"})),
        trigger(CORE, "manual", json!({})),
    ];
    edits.extend(add(step("say", CORE, "assert", json!({"value":"first"}))));
    edits
}
fn output(run: &Value) -> &Value {
    &run["steps"][0]["output"]["value"]
}

#[tokio::test]
async fn a_server_follows_the_published_version_of_a_document() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (me, key) = (&w.editor, s.create(&w.editor, WORKFLOW, "Document").await?);
    s.edit(me, &key, draft()).await?;
    s.refused(me, &key, "DRAFT").await?;

    s.edit(me, &key, vec![publish()]).await?;
    s.refused(me, &key, "only ENABLED workflows can fire")
        .await?;
    s.edit(me, &key, vec![status("ENABLED")]).await?;
    let run = s.fire(me, &key).await?;
    assert_eq!(
        (output(&run), &run["status"]),
        (&json!("first"), &json!("SUCCEEDED"))
    );

    // Edits change only the draft.
    s.edit(me, &key, vec![says("second")]).await?;
    assert_eq!(output(&s.fire(me, &key).await?), "first");
    s.edit(me, &key, vec![publish()]).await?;
    assert_eq!(output(&s.fire(me, &key).await?), "second");
    s.edit(
        me,
        &key,
        vec![
            says("third"),
            Edit::new("REVERT_TO_PUBLISHED", json!({})),
            publish(),
        ],
    )
    .await?;
    assert_eq!(output(&s.fire(me, &key).await?), "second");

    for off in ["DISABLED", "ARCHIVED"] {
        s.edit(me, &key, vec![status(off)]).await?;
        s.refused(me, &key, off).await?;
        s.edit(me, &key, vec![status("ENABLED")]).await?;
        assert_eq!(s.fire(me, &key).await?["status"], "SUCCEEDED");
    }
    let runs = s
        .call(me, "{workflowRuntime{runs{workflowName workflowId}}}")
        .await?;
    let shown = json!({"workflowName":"Greeting","workflowId":key.document_id});
    assert_eq!(runs["runs"][0], shown);
    s.stop().await
}

#[tokio::test]
async fn a_server_that_takes_over_goes_on_with_the_same_workflows() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let waits = s.create(me, WORKFLOW, "Waits").await?;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(step("ask", CORE, "approval", json!({}))));
    edits.push(Edit::new(
        "ADD_STEP",
        step("say", CORE, "assert", json!({"value":"first"})),
    ));
    let edge = json!({"id":"then","from":"ask","to":"say","port":"next"});
    edits.extend([Edit::new("ADD_EDGE", edge), publish(), status("ENABLED")]);
    s.edit(me, &waits, edits).await?;
    let hook = s.create(me, WORKFLOW, "Hook").await?;
    let open = trigger(
        CORE,
        "webhook",
        json!({"verification":{"scheme":"none"},"scheme":"none"}),
    );
    s.edit(me, &hook, vec![open, publish(), status("ENABLED")])
        .await?;
    let address = format!(
        r#"{{workflowRuntime{{webhookEndpoint(workflowId:"{}"){{url}}}}}}"#,
        hook.document_id
    );
    let url = s.call(me, &address).await?;
    assert!(url["webhookEndpoint"]["url"].is_string(), "{url}");
    let mut runs = vec![];
    for _ in 0..2 {
        let run = s.fire(me, &waits).await?;
        assert_eq!(run["status"], "WAITING", "{run}");
        runs.push(run["runId"].as_str().context("run")?.to_owned());
    }
    let off = s.create(me, WORKFLOW, "Off").await?;
    s.edit(me, &off, draft()).await?;
    s.edit(me, &off, vec![publish(), status("DISABLED")])
        .await?;
    s.stop().await?;

    let s = w.serve(vec![], true).await?;
    assert_eq!(s.call(me, &address).await?, url);
    s.refused(me, &off, "DISABLED").await?;
    // The waiting run finishes the version that it started with.
    s.edit(me, &waits, vec![says("second"), publish()]).await?;
    let run = s.approve(&runs[0]).await?;
    assert_eq!(run.step("say").context("say")?.output["value"], "first");
    // One of a disabled workflow does not go on.
    s.edit(me, &waits, vec![status("DISABLED")]).await?;
    let run = s.approve(&runs[1]).await?;
    assert_eq!(run.status, Status::Cancelled);
    assert_eq!(run.error_name.as_deref(), Some("WorkflowDisabled"));
    s.stop().await
}

/// A missing workflow counts as deleted, and then its runs end for good.
#[tokio::test]
async fn a_damaged_workflow_goes_on_after_the_repair() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let key = s.create(me, WORKFLOW, "Waits").await?;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(step("ask", CORE, "approval", json!({}))));
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &key, edits).await?;
    let run = s.fire(me, &key).await?["runId"].as_str().map(str::to_owned);
    let run = run.context("run")?;
    s.stop().await?;

    let mut damage = ph_store::Commit::default();
    damage.put("reactor.view", key.storage_key(), json!("cut"));
    w.store.commit(damage).await?;
    let s = w.serve(vec![], true).await?;
    s.refused(me, &key, "cannot read a stored record").await?;
    assert!(s.engine.follow().await.is_err());
    // The answer waits for the repair too.
    let waiting = s.engine.get(&run).await?.waiting.context("no question")?;
    let answer = json!({"body":{"approved":true}});
    let id = &waiting.waitpoint_id;
    s.engine.resume(&run, id, answer).await?;
    assert_eq!(s.engine.get(&run).await?.status, Status::Pending);
    s.api.host.reactor.rebuild(&key).await?;
    assert_eq!(ended(&s.engine, &run).await?.status, Status::Succeeded);
    assert_eq!(s.fire(me, &key).await?["status"], "WAITING");
    s.stop().await
}

#[tokio::test]
async fn a_configured_workflow_wins_over_a_document_with_its_id() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (me, key) = (&w.admin, s.create(&w.admin, WORKFLOW, "Same").await?);
    s.edit(me, &key, draft()).await?;
    s.edit(me, &key, vec![publish(), status("ENABLED")]).await?;
    assert_eq!(output(&s.fire(me, &key).await?), "first");
    s.stop().await?;

    let own = step("say", CORE, "assert", json!({"value":"configured"}));
    let own = flow(&key.document_id, Value::Null, vec![own])?;
    let s = w.serve(vec![own], true).await?;
    assert_eq!(output(&s.fire(me, &key).await?), "configured");
    // The document changes nothing now.
    s.edit(me, &key, vec![status("DISABLED")]).await?;
    assert_eq!(output(&s.fire(me, &key).await?), "configured");
    s.stop().await
}

async fn local(s: &Server, me: &Person) -> Result<DocumentKey> {
    let connection = s.create(me, CONNECTION, "Local").await?;
    let input = json!({"connectorId":system_models::connection::REACTOR_CONNECTOR,
        "authType":"REACTOR"});
    let config = Edit::new("SET_CONFIG", json!({"config":{"endpoint":"local"}}));
    let edits = vec![Edit::new("SET_CONNECTOR", input), config];
    s.edit(me, &connection, edits).await?;
    Ok(connection)
}
/// A workflow that reads `target` through a new Reactor connection.
async fn reads(s: &Server, me: &Person, target: &DocumentKey) -> Result<[DocumentKey; 2]> {
    let connection = local(s, me).await?;
    let mut read = step("get", PIECE, "read", json!({"id":target.document_id}));
    read["reactorConnectionId"] = json!(connection.document_id);
    let key = s.create(me, WORKFLOW, "Reads").await?;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(read));
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &key, edits).await?;
    Ok([key, connection])
}

#[tokio::test]
async fn a_run_has_the_access_of_the_publisher_and_no_more() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (admin, me) = (s.acts(&w.admin)?, &w.editor);
    let secret = s.create(&w.admin, "lab/sprint", "Private").await?;
    let goal = Edit::new("SET_GOAL", json!({"goal":"only for some"}));
    s.edit(&w.admin, &secret, vec![goal]).await?;
    let [key, connection] = reads(&s, me, &secret).await?;

    // An administrator starts it, and it still cannot read the document.
    let run = s.fire(&w.admin, &key).await?;
    assert_eq!(run["status"], "FAILED", "{run}");
    assert!(!run.to_string().contains("only for some"), "{run}");
    let level = PermissionLevel::Read;
    admin.grant(&secret.document_id, EDITOR, level).await?;
    let run = s.fire(&w.admin, &key).await?;
    assert_eq!(run["steps"][0]["output"]["goal"], "only for some", "{run}");

    // Somebody else publishes it, who cannot read the connection.
    admin
        .grant(&key.document_id, READER, PermissionLevel::Write)
        .await?;
    s.edit(&w.reader, &key, vec![publish()]).await?;
    let reason = format!(
        "{READER} cannot read reactor connection \"{}\"",
        connection.document_id
    );
    s.refused(&w.admin, &key, &reason).await?;
    let denial = format!(
        r#"{{workflowRuntime{{reactorAccessDenial(workflowId:"{}")}}}}"#,
        key.document_id
    );
    assert_eq!(s.call(me, &denial).await?["reactorAccessDenial"], reason);
    let states = "{workflowRuntime{triggerStates{status lastError}}}";
    let shown = json!([{"status":"ERROR","lastError":reason}]);
    assert_eq!(s.call(me, states).await?["triggerStates"], shown);

    // The server signs what comes unsigned, and it vouches for nobody.
    s.acts(me)?.execute(&key, vec![publish()]).await?;
    s.refused(&w.admin, &key, "published unsigned").await?;
    s.edit(me, &key, vec![publish()]).await?;
    assert_eq!(s.fire(&w.admin, &key).await?["status"], "SUCCEEDED");
    // A connection can also be taken away.
    let input = json!({"status":"REVOKED","checkedAt":"2026-01-01T00:00:00.000Z"});
    let revoke = Edit::new("RECORD_CHECK_RESULT", input);
    s.edit(me, &connection, vec![revoke]).await?;
    let run = s.fire(&w.admin, &key).await?;
    assert!(run.to_string().contains("is revoked"), "{run}");
    s.stop().await
}

#[tokio::test]
async fn a_run_keeps_the_access_of_the_publisher_of_its_version() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let secret = s.create(&w.admin, "lab/sprint", "Private").await?;
    let goal = Edit::new("SET_GOAL", json!({"goal":"only for some"}));
    s.edit(&w.admin, &secret, vec![goal]).await?;
    let connection = local(&s, me).await?;
    let mut read = step("get", PIECE, "read", json!({"id":secret.document_id}));
    read["reactorConnectionId"] = json!(connection.document_id);
    let key = s.create(me, WORKFLOW, "Asks first").await?;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(step("ask", CORE, "approval", json!({}))));
    let edge = json!({"id":"then","from":"ask","to":"get","port":"next"});
    edits.extend([Edit::new("ADD_STEP", read), Edit::new("ADD_EDGE", edge)]);
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &key, edits).await?;
    let run = s.fire(me, &key).await?;
    let first = run["runId"].as_str().context("run")?;

    // The administrator can read the document, but did not publish this version.
    s.edit(&w.admin, &key, vec![publish()]).await?;
    let run = s.approve(first).await?;
    assert_eq!(run.status, Status::Failed);
    assert!(!json!(run.steps).to_string().contains("only for some"));
    let run = s.fire(me, &key).await?;
    let run = s.approve(run["runId"].as_str().context("run")?).await?;
    let read = run.step("get").context("get")?;
    assert_eq!(read.output["goal"], "only for some", "{read:?}");

    // One that did not begin yet is not started with a former version.
    s.stop.cancel();
    until("the scheduler", async || {
        Ok(s.task.is_finished().then_some(()))
    })
    .await?;
    let late = s.engine.fire(&key.document_id, "late", json!({})).await?;
    let asks = Edit::new(
        "SET_STEP_CONFIG",
        json!({"id":"ask","config":{"title":"Go?"}}),
    );
    s.edit(me, &key, vec![asks, publish()]).await?;
    s.stop().await?;
    let s = w.serve(vec![], true).await?;
    let late = ended(&s.engine, &late.id).await?;
    assert_eq!(late.status, Status::Cancelled);
    let reason = late.error.unwrap_or_default();
    assert!(reason.contains("was re-published"), "{reason}");
    s.stop().await
}

#[tokio::test]
async fn a_new_document_does_not_read_every_drive() -> Result<()> {
    const DRIVE: &str = system_models::document_drive::ID;
    let store = Watched::new(Arc::new(MemoryStore::default()));
    let w = World {
        drives: true,
        ..World::on(store.clone()).await?
    };
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let connection = local(&s, me).await?;
    let mut on = trigger(
        REACTOR,
        "document-created",
        json!({"documentType":["lab/sprint"]}),
    );
    on.input["reactorConnectionId"] = json!(connection.document_id);
    let flow = s.create(me, WORKFLOW, "Follows").await?;
    s.edit(me, &flow, vec![on, publish(), status("ENABLED")])
        .await?;
    let mut drives = vec![];
    for n in 0..50 {
        drives.push(s.create(me, DRIVE, &format!("Drive {n}")).await?);
    }
    let child = |drive: &DocumentKey, id: &str| {
        let link = json!({"sourceId":drive.document_id,"targetId":id,"relationshipType":"child"});
        Edit::scoped("document", "ADD_RELATIONSHIP", link)
    };
    let folder = json!({"id":"folder","name":"Folder","parentFolder":null});
    s.edit(me, &drives[7], vec![Edit::new("ADD_FOLDER", folder)])
        .await?;
    let holder = s.create(me, "lab/sprint", "Holder").await?;
    s.feed().await?;

    for (name, drive, parent) in [
        ("Alone", None, Value::Null),
        // Its last link comes from a document that is no drive.
        ("Held", None, json!(holder.document_id)),
        ("Filed", Some(&drives[7]), json!("folder")),
        ("Linked", Some(&drives[3]), Value::Null),
        ("Linked twice", Some(&drives[4]), Value::Null),
    ] {
        let sprint = s.create(me, "lab/sprint", name).await?;
        let id = &sprint.document_id;
        let edit = match name {
            "Filed" => Some(Edit::new(
                "ADD_FILE",
                json!({"id":id,"name":name,"documentType":"lab/sprint","parentFolder":"folder"}),
            )),
            "Alone" => None,
            "Held" => {
                s.edit(me, &drives[6], vec![child(&drives[6], id)]).await?;
                s.edit(me, &holder, vec![child(&holder, id)]).await?;
                None
            }
            _ => Some(child(drive.context("no drive")?, id)),
        };
        if name == "Linked twice" {
            // The last link counts.
            s.edit(me, &drives[5], vec![child(&drives[5], id)]).await?;
        }
        if let (Some(drive), Some(edit)) = (drive, edit) {
            s.edit(me, drive, vec![edit]).await?;
        }
        store.take_documents();
        store.take_heads();
        s.feed().await?;
        let read = [store.take_documents(), store.take_heads()].concat();
        let read = drives
            .iter()
            .filter(|drive| read.iter().any(|key| key.contains(&drive.document_id)));
        let others: Vec<_> = read.filter(|read| Some(*read) != drive).collect();
        assert!(others.is_empty(), "{name} reads {others:?}");
        let runs = s.engine.list(None, 10).await?;
        let run = runs.iter().find(|run| run.trigger["documentId"] == *id);
        let payload = &run.context("no run")?.trigger;
        let drive = drive.map(|drive| &drive.document_id);
        assert_eq!(payload["driveId"], json!(drive), "{name}");
        assert_eq!(payload["parentId"], parent, "{name}");
    }
    s.stop().await
}

#[tokio::test]
async fn a_schedule_that_another_server_changed_counts_at_once() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let every = |every: u64, unit: &str| {
        trigger(
            CORE,
            "schedule",
            json!({"mode":"interval","every":every,"unit":unit}),
        )
    };
    let key = s.create(me, WORKFLOW, "Timed").await?;
    let mut edits = vec![every(5, "hours")];
    edits.extend(add(step("done", CORE, "stop", json!({}))));
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &key, edits).await?;
    s.stop.cancel();
    until("the scheduler", async || {
        Ok(s.task.is_finished().then_some(()))
    })
    .await?;

    let mut duties = s.engine.duties().into_iter();
    let runs = duties.find(|duty| duty.name() == "workflows");
    let runs = runs.context("no scheduler")?;
    let next = async || -> Result<u64> {
        // Changes of documents only count once each second.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let next = runs.pass(&Budget::unlimited()).await?;
        let wait = next
            .at()
            .context("no time")?
            .duration_since(SystemTime::now());
        Ok(wait.unwrap_or_default().as_secs())
    };
    assert!(next().await? > 3600);
    let other = w.serve(vec![], false).await?;
    other
        .edit(me, &key, vec![every(30, "minutes"), publish()])
        .await?;
    assert!(next().await? <= 1800);
    runs.close().await?;
    other.stop().await?;
    s.stop().await
}

#[tokio::test]
async fn a_document_trigger_starts_with_what_happens_later() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], false).await?;
    let me = &w.editor;
    let sprint = s.create(me, "lab/sprint", "Sprint").await?;
    let connection = local(&s, me).await?;
    let mut on = trigger(REACTOR, "document-event", json!({"actionType":"SET_GOAL"}));
    on.input["reactorConnectionId"] = json!(connection.document_id);
    let key = s.create(me, WORKFLOW, "Follows").await?;
    s.edit(me, &key, vec![on, publish(), status("ENABLED")])
        .await?;
    // Documents only run if the host asks for it.
    s.refused(&w.admin, &key, "not available").await?;
    let goal = |goal: &str| vec![Edit::new("SET_GOAL", json!({"goal":goal}))];
    let mut late = goal("late");
    s.edit(me, &sprint, goal("before the setting")).await?;
    s.stop().await?;

    let s = w.serve(vec![], true).await?;
    let list = "{workflowRuntime{runs{id}}}";
    s.feed().await?;
    assert_eq!(s.call(me, list).await?["runs"], json!([]));
    // To enable a workflow once more skips nothing.
    s.edit(me, &sprint, goal("after")).await?;
    s.edit(me, &key, vec![status("ENABLED")]).await?;
    s.feed().await?;
    let runs = s.call(me, list).await?["runs"].take();
    assert_eq!(runs.as_array().map(Vec::len), Some(1), "{runs}");
    let run = runs[0]["id"].as_str().context("run")?;
    assert_eq!(ended(&s.engine, run).await?.status, Status::Succeeded);

    // What happens while the code of the piece does not run comes later.
    let absent = Absent {
        reason: "its code did not start".into(),
        starts: false,
    };
    let names = vec![(REACTOR.to_owned(), "1.0.0".to_owned())];
    s.engine
        .suspend_pieces("@test/reactor", Some(names), absent);
    s.edit(me, &sprint, goal("without the piece")).await?;
    ensure!(s.feed().await.is_err());
    s.engine.replace_pieces("@test/reactor", vec![])?;
    s.feed().await?;
    let both = s.call(me, list).await?["runs"].take();
    assert_eq!(both.as_array().map(Vec::len), Some(2), "{both}");

    // A late edit writes all goals to the log again. They start nothing, also
    // if the clean-up of the history forgot their runs.
    let mut forgotten = ph_store::Commit::default();
    for claim in w.store.scan("workflow.claims", "", None, 100).await? {
        forgotten.delete("workflow.claims", claim.key);
    }
    assert_eq!(forgotten.changes.len(), 2);
    w.store.commit(forgotten).await?;
    late[0].keep_time();
    s.edit(me, &sprint, late).await?;
    let copies = w.store.feed(0, 1000).await?;
    let copies = copies.iter().filter(|event| {
        event.payload["operation"]["action"]["type"] == "SET_GOAL"
            && ph_sdk::reactor::is_replay(event)
    });
    assert_eq!(copies.count(), 3);
    s.feed().await?;
    let all = s.call(me, list).await?["runs"].take();
    assert_eq!(all.as_array().map(Vec::len), Some(3), "{all}");

    // Nothing of an erased workflow stays.
    let gone = vec![key.document_id.clone()];
    s.acts(me)?.delete(gone, false).await?;
    s.api.host.reactor.purge(&key.document_id).await?;
    s.feed().await?;
    assert!(s.engine.get(run).await.is_err());
    s.stop().await
}

/// Later steps have the document, and a rerun reads it again.
#[tokio::test]
async fn the_history_only_names_the_documents_of_a_step() -> Result<()> {
    history_with_documents(false).await?;
    history_with_documents(true).await
}
/// `earlier` if a version from before the encrypted values started the run.
async fn history_with_documents(earlier: bool) -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let goal = |goal: &str| vec![Edit::new("SET_GOAL", json!({"goal":goal}))];
    let sprint = s.create(me, "lab/sprint", "Sprint").await?;
    s.edit(me, &sprint, goal("the first goal")).await?;
    let connection = local(&s, me).await?;
    let mut get = step("get", PIECE, "get", json!({"id":sprint.document_id}));
    get["reactorConnectionId"] = json!(connection.document_id);
    let key = s.create(me, WORKFLOW, "Gets").await?;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(get));
    let says =
        json!({"value":"{{steps.get.output.state.global.goal}}!","rejectValues":"the first goal!"});
    for (from, step) in [
        ("get", step("ask", CORE, "approval", json!({}))),
        ("ask", step("say", CORE, "assert", says)),
    ] {
        let edge = json!({"id":format!("from-{from}"),"from":from,"to":step["id"],"port":"next"});
        edits.extend([Edit::new("ADD_STEP", step), Edit::new("ADD_EDGE", edge)]);
    }
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &key, edits).await?;
    let run = s.fire(me, &key).await?;
    let first = run["runId"].as_str().context("run")?.to_owned();
    let read = s.acts(me)?.require(&sprint).await?.as_ph_document();
    let revision = &read["header"]["revision"];
    let marker = json!({"$documentRef":{"documentId":sprint.document_id,
        "documentType":"lab/sprint","branch":"main","revision":revision}});
    assert_eq!(run["steps"][0]["output"], marker, "{run}");
    let waiting = s.engine.get(&first).await?;
    assert_eq!(waiting.step("get").context("get")?.output, marker);

    // Another server has the state that the step read, and not a later one.
    s.edit(me, &sprint, goal("another goal")).await?;
    s.stop().await?;
    if earlier {
        const PROGRESS: &str = "workflow.progress";
        let mut row = w.store.get(PROGRESS, &first).await?.value;
        let fields = row.as_mut().and_then(Value::as_object_mut);
        fields.context("progress")?.remove("sealed");
        let mut change = ph_store::Commit::default();
        change.put(PROGRESS, &first, row.unwrap_or_default());
        w.store.commit(change).await?;
    }
    let s = w.serve(vec![], true).await?;
    let said = |run: &Run| run.step("say").map(|step| step.output["value"].clone());
    let done = s.approve(&first).await?;
    let error = done.step("say").and_then(|step| step.error.clone());
    assert!(
        error.unwrap_or_default().contains("the first goal!"),
        "{done:?}"
    );
    assert_eq!(done.step("get").context("get")?.output, marker);
    assert!(!json!(done.steps[0]).to_string().contains("the first goal"));

    let again = s.engine.rerun(&first, "again").await?;
    let done = ended(&s.engine, &again.id).await?;
    assert_eq!(said(&done), Some(json!("another goal!")), "{done:?}");
    assert_eq!(done.steps[0].status, StepStatus::Succeeded);
    s.stop().await
}

/// The feed goes on with the next event, and the history shows the loss.
#[tokio::test]
async fn an_event_that_is_too_large_is_a_failed_run() -> Result<()> {
    let w = World::new().await?;
    let start = json!({"id":"start","pieceName":REACTOR,"pieceVersion":"1.0.0",
        "triggerName":"document-event","config":{"actionType":"SET_GOAL"}});
    let s = w.serve(vec![flow("daily", start, vec![])?], true).await?;
    let me = &w.editor;
    let sprint = s.create(me, "lab/sprint", "Sprint").await?;
    let connection = local(&s, me).await?;
    let mut on = trigger(REACTOR, "document-event", json!({"actionType":"SET_GOAL"}));
    on.input["reactorConnectionId"] = json!(connection.document_id);
    let key = s.create(me, WORKFLOW, "Follows").await?;
    let goes_on = Edit::new("SET_POLICY", json!({"onFailure":"IGNORE"}));
    s.edit(me, &key, vec![on, goes_on, publish(), status("ENABLED")])
        .await?;
    s.feed().await?;
    for goal in ["x".repeat(2 * 1024 * 1024), "small".into()] {
        let goal = Edit::new("SET_GOAL", json!({"goal":goal}));
        s.edit(me, &sprint, vec![goal]).await?;
    }
    s.feed().await?;
    for id in ["daily", &key.document_id] {
        let mut runs = s.engine.list(None, 10).await?;
        runs.retain(|run| run.workflow_id == id);
        runs.sort_by_key(|run| run.id.clone());
        let [lost, kept] = &runs[..] else {
            anyhow::bail!("{id}: {runs:?}");
        };
        let name = lost.error_name.as_deref();
        assert_eq!(
            (lost.status, name),
            (Status::Failed, Some("TriggerItemTooLarge"))
        );
        assert!(lost.trigger.to_string().len() < 200, "{}", lost.trigger);
        let kept = ended(&s.engine, &kept.id).await?;
        assert_eq!(kept.trigger["action"]["input"]["goal"], "small");
        assert_eq!(kept.status, Status::Succeeded);
    }
    s.stop().await
}

/// Nobody has to wait until the time of the test ends.
#[tokio::test]
async fn a_test_of_a_trigger_tells_that_the_event_is_too_large() -> Result<()> {
    let w = World::new().await?;
    let start = json!({"id":"start","pieceName":REACTOR,"pieceVersion":"1.0.0",
        "triggerName":"document-event","config":{"actionType":"SET_GOAL"}});
    let s = w.serve(vec![flow("daily", start, vec![])?], true).await?;
    let sprint = s.create(&w.editor, "lab/sprint", "Sprint").await?;
    s.feed().await?;
    let query = r#"mutation{workflowRuntime{testTrigger(workflowId:"daily",timeoutSeconds:300)}}"#;
    let mut test = Box::pin(s.call(&w.admin, query));
    let answer = loop {
        // The test listens a moment after the request.
        let event = async {
            let goal = json!({"goal":"x".repeat(2 * 1024 * 1024)});
            let goal = vec![Edit::new("SET_GOAL", goal)];
            s.edit(&w.editor, &sprint, goal).await?;
            s.feed().await
        };
        tokio::select! {
            answer = &mut test => break answer,
            sent = event => sent?,
        }
    };
    drop(test);
    let error = answer.err().context("the test worked")?.to_string();
    let reason = "Trigger test failed: The trigger gave an item of";
    ensure!(
        error.contains(reason) && error.contains("inputBytes"),
        "{error}"
    );
    s.stop().await
}

/// The log repeats the events after an outage, but nothing repeats the pieces.
#[tokio::test]
async fn a_piece_that_changed_during_an_outage_counts_after_it() -> Result<()> {
    let store = Arc::new(clock::Clock::default());
    let mut w = World::on(store.clone()).await?;
    w.wait_limit = Some(Duration::ZERO);
    let s = w.serve(vec![], true).await?;
    let absent = Absent {
        reason: "its code did not start".into(),
        starts: false,
    };
    let names = vec![("piece-late".to_owned(), "1.0.0".to_owned())];
    s.engine.suspend_pieces("@test/late", Some(names), absent);
    let key = s.create(&w.editor, WORKFLOW, "Late").await?;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(step("late", "piece-late", "act", json!({}))));
    edits.extend([publish(), status("ENABLED")]);
    s.edit(&w.editor, &key, edits).await?;
    s.fire(&w.editor, &key).await?;

    store.outage(true);
    s.engine.replace_pieces("@test/late", vec![])?;
    assert!(s.engine.follow().await.is_err());
    store.outage(false);
    s.refused(&w.editor, &key, "piece-late").await?;
    s.stop().await
}

#[tokio::test]
async fn who_reads_a_workflow_starts_it_and_who_edits_it_decides() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let (admin, me) = (s.acts(&w.admin)?, &w.editor);
    let key = s.create(me, WORKFLOW, "Asks").await?;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(step("ask", CORE, "approval", json!({}))));
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &key, edits).await?;
    let list = "{workflowRuntime{runs{id}}}";
    assert!(s.fire(&w.reader, &key).await.is_err());
    admin
        .grant(&key.document_id, READER, PermissionLevel::Read)
        .await?;
    let run = s.fire(&w.reader, &key).await?;
    let id = run["runId"].as_str().context("run")?;
    let cancel = format!(r#"mutation{{workflowRuntime{{cancelRun(runId:"{id}"){{status}}}}}}"#);
    assert!(s.call(&w.reader, &cancel).await.is_err());
    assert_eq!(s.call(&w.reader, list).await?["runs"][0]["id"], id);
    admin.revoke(&key.document_id, READER).await?;
    assert_eq!(s.call(&w.reader, list).await?["runs"], json!([]));
    assert_eq!(
        s.call(me, &cancel).await?["cancelRun"]["status"],
        "CANCELLED"
    );
    s.stop().await
}

#[tokio::test]
async fn a_connection_serves_its_piece_with_secrets_of_its_own() -> Result<()> {
    let w = World::new().await?;
    let daily = flow("daily", Value::Null, vec![])?;
    let s = w.serve(vec![daily], true).await?;
    let me = &w.editor;
    let connection = s.create(me, CONNECTION, "Daily").await?;
    let level = PermissionLevel::Read;
    s.acts(&w.admin)?.grant("daily", EDITOR, level).await?;
    let own = w
        .vault
        .create(Some(&connection.document_id), None, None, "own-secret");
    let other = w
        .vault
        .create(Some("daily"), None, None, "configured-secret");
    let (own, other) = (own.await?.reference, other.await?.reference);
    let connector = |piece: &str| {
        let input = json!({"connectorId":format!("{piece}#test"),"authType":"CUSTOM_AUTH"});
        Edit::new("SET_CONNECTOR", input)
    };
    let uses = |reference: &str| {
        let input = json!({"id":"s1","name":"password","ref":reference});
        Edit::new("SET_SECRET_REF", input)
    };
    let edits = vec![connector("piece-test"), uses(&own)];
    s.edit(me, &connection, edits).await?;
    // The slug of the document is the ID of a workflow of the settings.
    let mut login = step("login", "piece-test", "leak", json!({}));
    login["connectionId"] = json!("daily");
    let key = s.create(me, WORKFLOW, "Login").await?;
    let mut edits = vec![trigger(CORE, "manual", json!({}))];
    edits.extend(add(login));
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &key, edits).await?;
    let run = s.fire(me, &key).await?;
    assert_eq!(
        run["steps"][0]["error"],
        "login failed for [redacted:secret]"
    );
    // The credential belongs to one piece.
    let edits = vec![connector("piece-other"), uses(&own)];
    s.edit(me, &connection, edits).await?;
    let run = s.fire(me, &key).await?;
    let error = "Connection is not available to this block";
    assert_eq!(run["steps"][0]["error"], error);
    let edits = vec![connector("piece-test"), uses(&other)];
    s.edit(me, &connection, edits).await?;
    let run = s.fire(me, &key).await?;
    let error = "The secret \"password\" of this connection is unavailable";
    assert_eq!(run["steps"][0]["error"], error);
    s.stop().await
}

#[tokio::test]
async fn a_piece_trigger_is_released_with_its_connection() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let folder = tempfile::tempdir()?;
    let log = folder.path().join("log");
    let connection = s.create(me, CONNECTION, "Account").await?;
    let connector = json!({"connectorId":"piece-test#test","authType":"CUSTOM_AUTH"});
    let config = json!({"config":{"user":"me"}});
    let edits = vec![
        Edit::new("SET_CONNECTOR", connector),
        Edit::new("SET_CONFIG", config),
    ];
    s.edit(me, &connection, edits).await?;
    let mut on = trigger("piece-test", "registers", json!({"log":log}));
    on.input["connectionId"] = json!(connection.document_id);
    let key = s.create(me, WORKFLOW, "Registers").await?;
    let edits = vec![on, publish(), status("ENABLED")];
    s.edit(me, &key, edits).await?;
    let says = async |wanted: &str| {
        until("the trigger", async || {
            s.engine.follow().await?;
            let text = std::fs::read_to_string(&log).unwrap_or_default();
            Ok((text == wanted).then_some(()))
        })
        .await
    };
    says("on me\n").await?;
    s.edit(me, &key, vec![status("DISABLED")]).await?;
    says("on me\noff me\n").await?;
    s.edit(me, &key, vec![status("ENABLED")]).await?;
    says("on me\noff me\non me\n").await?;
    // Nobody published a deleted document, and its provider still has to know.
    let gone = vec![key.document_id.clone()];
    s.acts(me)?.delete(gone, false).await?;
    says("on me\noff me\non me\noff me\n").await?;
    s.stop().await
}

#[tokio::test]
async fn a_document_uses_a_secret_and_a_typed_variable() -> Result<()> {
    let w = World::new().await?;
    let s = w.serve(vec![], true).await?;
    let me = &w.editor;
    let key = s.create(me, WORKFLOW, "Variables").await?;
    let id = &key.document_id;
    let secret = "value-of-a-secret-variable";
    let create = format!(
        r#"mutation{{workflowRuntime{{createSecret(documentId:"{id}",value:"{secret}"){{ref}}}}}}"#
    );
    let reference = s.call(me, &create).await?["createSecret"]["ref"].take();
    let variable = |kind: &str, value: &Value| {
        let input = json!({"id":kind,"key":kind.to_ascii_lowercase(),"type":kind,"value":value});
        Edit::new("SET_VARIABLE", input)
    };
    let mut edits = vec![
        trigger(CORE, "manual", json!({})),
        variable("SECRET", &reference),
        variable("NUMBER", &json!("5")),
    ];
    let value = json!({"x-key":"{{variables.secret}}","n":"{{variables.number}}"});
    edits.extend(add(step("say", CORE, "assert", json!({"value":value}))));
    edits.extend([publish(), status("ENABLED")]);
    s.edit(me, &key, edits).await?;
    let run = s.fire(me, &key).await?;
    assert_eq!(run["status"], "SUCCEEDED", "{run}");
    let shown = json!({"x-key":"[redacted:secret]","n":5});
    assert_eq!(output(&run), &shown);
    let stored = serde_json::to_string(&w.store.export().await?)?;
    assert!(!stored.contains(secret));

    s.edit(me, &key, vec![variable("NUMBER", &json!("x")), publish()])
        .await?;
    let reason = "Variable \"number\" is a NUMBER, but its value \"x\" is not a number";
    s.refused(me, &key, reason).await?;
    s.stop().await
}

/// What the graph shows of a token that a step got.
#[tokio::test]
async fn no_answer_of_the_graph_has_a_token_of_a_step() -> Result<()> {
    let w = World::new().await?;
    let token = "tok-fetched-at-runtime-123456";
    let mut say = step(
        "say",
        CORE,
        "assert",
        json!({"value":{"access_token":"{{trigger.payload.pin}}"}}),
    );
    say["pieceVersion"] = json!("1");
    let s = w
        .serve(vec![flow("daily", Value::Null, vec![say])?], false)
        .await?;
    let ask = async |query: &str| s.call(&w.admin, query).await;
    let fire = format!(
        r#"mutation{{workflowRuntime{{fire(workflowId:"daily",payload:{{pin:"Bearer {token}"}}){{runId status steps{{output}}}}}}}}"#
    );
    let fired = ask(&fire).await?;
    assert_eq!(fired["fire"]["status"], "SUCCEEDED", "{fired}");
    let id = fired["fire"]["runId"].as_str().context("run")?;
    let sample = format!(
        r#"mutation{{workflowRuntime{{testTrigger(workflowId:"daily",payload:{{pin:"Bearer {token}"}})}}}}"#
    );
    let test = r#"mutation{workflowRuntime{testStep(workflowId:"daily",stepId:"say"){output}}}"#;
    let steps = "steps{input output error}";
    let mut answers = vec![fired.clone(), ask(&sample).await?, ask(test).await?];
    for query in [
        format!(r#"{{workflowRuntime{{run(id:"{id}"){{triggerPayload {steps}}}}}}}"#),
        format!(r#"{{workflowRuntime{{runs{{triggerPayload {steps}}}}}}}"#),
        r#"{workflowRuntime{stepOutputTree(workflowId:"daily",stepId:"say")}}"#.into(),
    ] {
        answers.push(ask(&query).await?);
    }
    for answer in answers {
        assert!(!answer.to_string().contains(token), "{answer}");
    }
    let stored = serde_json::to_string(&w.store.export().await?)?;
    assert!(!stored.contains(token));
    s.stop().await
}
