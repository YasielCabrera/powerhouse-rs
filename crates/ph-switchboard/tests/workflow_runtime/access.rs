//! Who may use which field of the `workflow-runtime` graph.
use super::*;
use anyhow::Context;
use std::{collections::BTreeSet, time::Duration};

const READER: &str = "0x000000000000000000000000000000000000af01";
const WRITER: &str = "0x000000000000000000000000000000000000af02";
const STRANGER: &str = "0x000000000000000000000000000000000000af03";

/// What a caller gets. A refusal is the text of its error.
#[derive(Clone, Copy, Debug)]
enum Gets {
    Data,
    /// `null` or an empty list.
    Nothing,
    Error(&'static str),
    /// The code `FORBIDDEN` with this text.
    Denied(&'static str),
}
use Gets::{Data, Denied, Error, Nothing};
const ANONYMOUS: Gets = Error("UNAUTHENTICATED");
const FORBIDDEN: Gets = Error("FORBIDDEN");
const NO_FLOW: Gets = Denied("workflow not available");
const NO_RUN: Gets = Error("workflow run not found");
const NO_WAIT: Gets = Error("pending waitpoint not found");
const NO_CONNECTION: Gets = Error("no connection with this identifier");

/// Without a token, without a grant, with READ, with WRITE, administrator.
type Row = (&'static str, &'static str, [Gets; 5]);
const PUBLIC: [Gets; 5] = [Data; 5];
const IDENTITY: [Gets; 5] = [Nothing, Data, Data, Data, Data];
const SIGNED_IN: [Gets; 5] = [ANONYMOUS, Data, Data, Data, Data];
const LIST: [Gets; 5] = [ANONYMOUS, Nothing, Data, Data, Data];
const READ: [Gets; 5] = [ANONYMOUS, NO_FLOW, Data, Data, Data];
const WRITE: [Gets; 5] = [ANONYMOUS, NO_FLOW, FORBIDDEN, Data, Data];
const RUN: [Gets; 5] = [ANONYMOUS, NO_RUN, FORBIDDEN, Data, Data];

/// `$run` waits at `$wait`, and `$done` has ended.
const QUERIES: &[Row] = &[
    ("health", "health", PUBLIC),
    ("authEnforcement", "authEnforcement", PUBLIC),
    ("reactorIdentity", "reactorIdentity{key address}", IDENTITY),
    ("authConditions", "authConditions", IDENTITY),
    ("host", "host{id label}", SIGNED_IN),
    ("pieceCatalog", "pieceCatalog", SIGNED_IN),
    ("pieceActions", "pieceActions(packageName:$core)", SIGNED_IN),
    (
        "pieceTriggers",
        "pieceTriggers(packageName:$core)",
        SIGNED_IN,
    ),
    ("pieceDetail", "pieceDetail(packageName:$core)", SIGNED_IN),
    (
        "searchPieces",
        r#"searchPieces(query:"approval",kind:"action"){pieces{pieceName}}"#,
        SIGNED_IN,
    ),
    (
        "blockDescriptor",
        "blockDescriptor(block:$block)",
        SIGNED_IN,
    ),
    (
        "blockOutputTree",
        "blockOutputTree(block:$block)",
        SIGNED_IN,
    ),
    (
        "blockOptions",
        r#"blockOptions(block:$block,propName:"unit")"#,
        SIGNED_IN,
    ),
    (
        "reactorAccessDenial",
        r#"reactorAccessDenial(workflowId:"qa")"#,
        [ANONYMOUS, NO_FLOW, Nothing, Nothing, Nothing],
    ),
    (
        "blockResolutions",
        r#"blockResolutions(workflowId:"qa"){name}"#,
        READ,
    ),
    (
        "stepOutputTree",
        r#"stepOutputTree(workflowId:"qa",stepId:"start")"#,
        READ,
    ),
    ("triggerStates", "triggerStates{workflowId}", LIST),
    ("runs", "runs{id}", LIST),
    ("runs", r#"runs(workflowId:"qa"){id}"#, READ),
    (
        "runs",
        r#"runs(workflowId:"missing"){id}"#,
        [ANONYMOUS, NO_FLOW, NO_FLOW, NO_FLOW, Nothing],
    ),
    ("runsPage", "runsPage{items{id}}", LIST),
    ("runsPage", r#"runsPage(workflowId:"qa"){items{id}}"#, READ),
    ("run", "run(id:$run){id steps{output}}", LIST),
    ("waitingRuns", "waitingRuns{id}", LIST),
    (
        "webhookEndpoint",
        r#"webhookEndpoint(workflowId:"hook"){url}"#,
        WRITE,
    ),
    ("secrets", "secrets{ref}", LIST),
    ("secret", "secret(ref:$secret){ref}", LIST),
    (
        "connections",
        "connections{id}",
        [ANONYMOUS, Nothing, Nothing, Nothing, Nothing],
    ),
    (
        "oauthRedirectUri",
        "oauthRedirectUri",
        [ANONYMOUS, FORBIDDEN, FORBIDDEN, FORBIDDEN, Nothing],
    ),
    (
        "oauthSignIn",
        r#"oauthSignIn(appId:"x")"#,
        [ANONYMOUS, FORBIDDEN, FORBIDDEN, FORBIDDEN, Data],
    ),
    (
        "oauthAttempt",
        r#"oauthAttempt(state:"x"){status}"#,
        [ANONYMOUS, FORBIDDEN, FORBIDDEN, FORBIDDEN, Nothing],
    ),
];
const MUTATIONS: &[Row] = &[
    (
        "fire",
        r#"fire(workflowId:"qa",payload:{name:"x"}){runId steps{output}}"#,
        WRITE,
    ),
    ("pollNow", r#"pollNow(workflowId:"qa")"#, WRITE),
    (
        "testTrigger",
        r#"testTrigger(workflowId:"qa",payload:{name:"x"})"#,
        WRITE,
    ),
    (
        "cancelTriggerTest",
        r#"cancelTriggerTest(workflowId:"qa")"#,
        WRITE,
    ),
    (
        "testStep",
        r#"testStep(workflowId:"qa",stepId:"validate"){status}"#,
        WRITE,
    ),
    ("rerun", "rerun(runId:$done){runId}", RUN),
    (
        "rerun",
        r#"rerun(runId:"missing"){runId}"#,
        [ANONYMOUS, NO_RUN, NO_RUN, NO_RUN, NO_RUN],
    ),
    ("cancelRun", "cancelRun(runId:$run){runId}", RUN),
    (
        "resolveWaitpoint",
        "resolveWaitpoint(waitpointId:$wait,approved:true){status}",
        [ANONYMOUS, NO_WAIT, FORBIDDEN, Data, Data],
    ),
    (
        "createSecret",
        r#"createSecret(value:"v",documentId:"qa"){ref}"#,
        [ANONYMOUS, FORBIDDEN, FORBIDDEN, Data, Data],
    ),
    // Only the creator may change a secret.
    (
        "rotateSecret",
        r#"rotateSecret(ref:$secret,value:"v"){ref}"#,
        [ANONYMOUS, FORBIDDEN, FORBIDDEN, FORBIDDEN, Data],
    ),
    (
        "deleteSecret",
        "deleteSecret(ref:$secret)",
        [ANONYMOUS, FORBIDDEN, FORBIDDEN, FORBIDDEN, Data],
    ),
    (
        "checkConnection",
        r#"checkConnection(connectionId:"x"){ok}"#,
        [
            ANONYMOUS,
            NO_CONNECTION,
            NO_CONNECTION,
            NO_CONNECTION,
            NO_CONNECTION,
        ],
    ),
    (
        "startOAuth",
        r#"startOAuth(connectionId:"x"){state}"#,
        [
            ANONYMOUS,
            FORBIDDEN,
            FORBIDDEN,
            FORBIDDEN,
            Error("This host serves no OAuth2 callback"),
        ],
    ),
];

fn flow(
    id: &str,
    trigger: Value,
    steps: &[(&str, Value)],
) -> Result<ph_switchboard::workflow::Workflow> {
    let mut trigger = trigger;
    trigger["id"] = json!("start");
    trigger["pieceName"] = json!(CORE);
    trigger["pieceVersion"] = json!("1");
    let mut from = "start";
    let mut edges = vec![];
    let mut list = vec![];
    for (name, config) in steps {
        edges.push(json!({"id":format!("to-{name}"),"from":from,"to":name,"port":"next"}));
        list.push(json!({"id":name,"key":name,"pieceName":CORE,"pieceVersion":"1","actionName":name,"config":config}));
        from = name;
    }
    Ok(serde_json::from_value(
        json!({"id":id,"definition":{"trigger":trigger,"steps":list,"edges":edges}}),
    )?)
}
struct Callers {
    server: Switchboard,
    guest: Endpoint,
    stranger: Endpoint,
    reader: Endpoint,
    writer: Endpoint,
    admin: Endpoint,
}
impl Callers {
    async fn start(cfg: Config) -> Result<Self> {
        let token = |address: &str| identity(&cfg, address);
        let tokens = [
            String::new(),
            token(STRANGER)?,
            token(READER)?,
            token(WRITER)?,
            token(A)?,
        ];
        let server = Switchboard::start(cfg).await?;
        let url = format!("{}/graphql/workflow-runtime", server.url());
        let [guest, stranger, reader, writer, admin] = tokens.map(|token| Endpoint {
            url: url.clone(),
            token,
            http: reqwest::Client::new(),
        });
        Ok(Self {
            server,
            guest,
            stranger,
            reader,
            writer,
            admin,
        })
    }
    fn all(&self) -> [(&str, &Endpoint); 5] {
        [
            ("no token", &self.guest),
            ("no grant", &self.stranger),
            ("READ", &self.reader),
            ("WRITE", &self.writer),
            ("administrator", &self.admin),
        ]
    }
    async fn grant(&self, workflow: &str, address: &str, level: &str) -> Result<()> {
        let auth = Endpoint {
            url: format!("{}/graphql/auth", self.server.url()),
            token: self.admin.token.clone(),
            http: self.admin.http.clone(),
        };
        auth.call(
            "mutation($id:String!,$user:String!,$level:DocumentPermissionLevel!){grantDocumentPermission(documentId:$id,userAddress:$user,permission:$level){permission}}",
            json!({"id":workflow,"user":address,"level":level}),
        )
        .await?;
        Ok(())
    }
}
async fn run(caller: &Endpoint, workflow: &str, payload: Value) -> Result<Value> {
    let fire = "mutation($id:String!,$payload:Unknown){workflowRuntime{fire(workflowId:$id,payload:$payload){runId status error steps{output}}}}";
    let reply = caller
        .call(fire, json!({"id":workflow,"payload":payload}))
        .await?;
    Ok(reply["fire"].clone())
}
async fn fields(caller: &Endpoint, name: &str) -> Result<BTreeSet<String>> {
    let query = "query($name:String!){__type(name:$name){fields{name}}}";
    let reply = caller.request(query, json!({"name":name})).await?;
    let list = reply["data"]["__type"]["fields"].as_array();
    let names = list.context("missing type")?.iter();
    Ok(names
        .filter_map(|field| Some(field["name"].as_str()?.to_owned()))
        .collect())
}

#[tokio::test]
async fn every_field_answers_each_caller_by_its_grant() -> Result<()> {
    let base = tempfile::tempdir()?;
    let mut cfg = configuration(base.path())?;
    cfg.workflows[0].definition.steps[1].config["approvers"] =
        json!(format!("{A}, did:pkh:eip155:1:{WRITER}"));
    cfg.workflows.push(flow(
        "hook",
        json!({"triggerName":"webhook","config":{"scheme":"none"}}),
        &[],
    )?);
    // A workflow that nobody but the administrator may use.
    cfg.workflows
        .push(flow("private", json!({"triggerName":"manual"}), &[])?);
    let callers = Callers::start(cfg).await?;
    for workflow in ["qa", "hook"] {
        callers.grant(workflow, READER, "READ").await?;
        callers.grant(workflow, WRITER, "WRITE").await?;
    }
    let admin = &callers.admin;
    let private = run(admin, "private", json!({})).await?["runId"].clone();
    // Without its value, this run fails at once.
    let done = run(admin, "qa", json!({"name":null})).await?;
    assert_eq!(done["status"], "FAILED", "{done}");
    // A run that waits, and its waitpoint.
    let wait = async || -> Result<(Value, Value)> {
        let id = run(admin, "qa", json!({"name":"x"})).await?["runId"].clone();
        let query = "query($id:String!){workflowRuntime{run(id:$id){waitpoints{id}}}}";
        let found = admin.call(query, json!({"id":id})).await?;
        Ok((id, found["run"]["waitpoints"][0]["id"].clone()))
    };
    let secret = async || -> Result<Value> {
        let create = r#"mutation{workflowRuntime{createSecret(value:"v",documentId:"qa"){ref}}}"#;
        let made = admin.call(create, json!({})).await?;
        Ok(made["createSecret"]["ref"].clone())
    };
    // The queries change nothing, so they share these.
    let (kept, kept_secret) = (wait().await?, secret().await?);

    for (kind, name, rows) in [
        ("query", "WorkflowRuntimeQueries", QUERIES),
        ("mutation", "WorkflowRuntimeMutations", MUTATIONS),
    ] {
        let covered = rows.iter().map(|(field, ..)| field.to_string()).collect();
        assert_eq!(
            fields(admin, name).await?,
            covered,
            "add a row for each field"
        );
        for (field, selection, expected) in rows {
            for ((who, caller), expected) in callers.all().into_iter().zip(expected) {
                let changes = |names: &[&str]| {
                    kind == "mutation" && names.iter().any(|name| selection.contains(name))
                };
                let own_run = changes(&["$run", "$wait"]);
                let (waiting, waitpoint) = match own_run {
                    true => wait().await?,
                    false => kept.clone(),
                };
                let secret = match changes(&["$secret"]) {
                    true => secret().await?,
                    false => kept_secret.clone(),
                };
                let variables = json!({"run":waiting,"done":done["runId"],"core":CORE,
                    "wait":waitpoint,"secret":secret,
                    "block":{"pieceName":CORE,"pieceVersion":"1","name":"delay","kind":"action"}});
                let declared = [
                    ("run", "String!"),
                    ("done", "String!"),
                    ("core", "String!"),
                    ("wait", "String!"),
                    ("secret", "String!"),
                    ("block", "BlockInput!"),
                ];
                let mut used = vec![];
                for (name, ty) in declared {
                    if selection.contains(&format!("${name}")) {
                        used.push(format!("${name}:{ty}"));
                    }
                }
                let head = if used.is_empty() {
                    String::new()
                } else {
                    format!("({})", used.join(","))
                };
                let query = format!("{kind}{head}{{workflowRuntime{{{selection}}}}}");
                let reply = caller.request(&query, variables.clone()).await?;
                let mut value = &reply["data"]["workflowRuntime"][field];
                if *field == "runsPage" {
                    value = &value["items"];
                }
                let empty = value.is_null() || value == &json!([]);
                let right = match expected {
                    Data => reply["errors"].is_null() && !empty,
                    Nothing => reply["errors"].is_null() && empty,
                    Error(text) => reply["errors"].to_string().contains(text) && empty,
                    Denied(text) => {
                        let error = &reply["errors"][0];
                        error["message"] == *text
                            && error["extensions"]["code"] == "FORBIDDEN"
                            && empty
                    }
                };
                assert!(
                    right,
                    "{selection}: {who} must get {expected:?}, not {reply}"
                );
                if who != "administrator" {
                    assert!(!reply.to_string().contains(private.as_str().context("run")?));
                }
                // Leave nothing that waits, or the queue fills up.
                if own_run {
                    let cancel =
                        "mutation($id:String!){workflowRuntime{cancelRun(runId:$id){status}}}";
                    admin.call(cancel, json!({"id":waiting})).await?;
                }
            }
        }
    }
    // The management graph has no such rules.
    let managed = Endpoint {
        url: format!("{}/graphql/workflows", callers.server.url()),
        token: callers.writer.token.clone(),
        http: reqwest::Client::new(),
    };
    for query in [
        "{workflowRuns}",
        "{workflows}",
        r#"mutation{unparkWorkflow(id:"qa")}"#,
    ] {
        managed.deny(query, json!({})).await?;
    }
    callers.server.stop().await?;
    Ok(())
}

#[tokio::test]
async fn an_approver_decides_with_a_grant_and_nobody_else_does() -> Result<()> {
    let base = tempfile::tempdir()?;
    let mut cfg = configuration(base.path())?;
    // The payload names the approvers, as text.
    let config = &mut cfg.workflows[0].definition.steps[1].config;
    config["approvers"] = json!("{{trigger.payload.approvers}}");
    let callers = Callers::start(cfg).await?;
    callers.grant("qa", WRITER, "WRITE").await?;
    let wait = async |approvers: &str| -> Result<Value> {
        let payload = json!({"name":"x","approvers":approvers});
        let id = run(&callers.admin, "qa", payload).await?["runId"].clone();
        let found = callers
            .writer
            .call(
                "query($id:String!){workflowRuntime{run(id:$id){waitpoints{id approval{approvers}}}}}",
                json!({"id":id}),
            )
            .await?;
        Ok(found["run"]["waitpoints"][0].clone())
    };
    let decide = "mutation($id:String!){workflowRuntime{resolveWaitpoint(waitpointId:$id,approved:true){status decidedBy}}}";
    let other = wait(&format!("{A}\n{READER},")).await?;
    assert_eq!(other["approval"]["approvers"], json!([A, READER]));
    let refused = callers
        .writer
        .request(decide, json!({"id":other["id"]}))
        .await?;
    assert!(refused.to_string().contains("approvers"), "{refused}");
    // The list alone gives no access to the workflow.
    callers
        .reader
        .deny(decide, json!({"id":other["id"]}))
        .await?;

    let own = wait(&WRITER.to_uppercase().replace("0X", "0x")).await?;
    let done = callers.writer.call(decide, json!({"id":own["id"]})).await?;
    assert_eq!(done["resolveWaitpoint"]["decidedBy"], WRITER);

    let failed = run(&callers.admin, "qa", json!({"name":"x","approvers":""})).await?;
    assert_eq!(failed["status"], "FAILED", "{failed}");
    callers.server.stop().await?;
    Ok(())
}

#[tokio::test]
async fn hidden_runs_leave_no_trace_in_lists_and_pages() -> Result<()> {
    let base = tempfile::tempdir()?;
    let mut cfg = configuration(base.path())?;
    cfg.workflows = vec![
        flow("notes", json!({"triggerName":"manual"}), &[])?,
        flow("private", json!({"triggerName":"manual"}), &[])?,
    ];
    let callers = Callers::start(cfg).await?;
    let created = Endpoint {
        url: format!("{}/graphql/r", callers.server.url()),
        token: callers.admin.token.clone(),
        http: reqwest::Client::new(),
    }
    .request(
        r#"mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}"#,
        json!({}),
    )
    .await?;
    let secret = &created["data"]["createEmptyDocument"]["id"];
    ensure!(secret.is_string(), "{created}");
    callers.grant("notes", READER, "WRITE").await?;
    let mut ids = vec![];
    for (flow, payload) in [
        ("notes", json!({"n":1})),
        ("notes", json!({"documentId":secret})),
        ("private", json!({})),
        ("notes", json!({"documentId":"no document has this name"})),
        ("notes", json!({"driveId":secret})),
        ("private", json!({})),
    ] {
        ids.push(run(&callers.admin, flow, payload).await?["runId"].clone());
    }
    let page = "query($cursor:String,$limit:Int){workflowRuntime{runsPage(paging:{cursor:$cursor,limit:$limit}){hasNextPage cursor items{id}}}}";
    let pages = async |caller: &Endpoint| -> Result<Vec<Value>> {
        let mut found = vec![];
        let mut cursor = Value::Null;
        loop {
            let reply = caller
                .call(page, json!({"cursor":cursor,"limit":1}))
                .await?["runsPage"]
                .clone();
            let items = reply["items"].as_array().context("items")?;
            found.extend(items.iter().map(|run| run["id"].clone()));
            // The next page has a run exactly if this one says so.
            ensure!(items.len() == 1, "an empty page: {reply}");
            if reply["hasNextPage"] != true {
                return Ok(found);
            }
            cursor = reply["cursor"].clone();
        }
    };
    assert_eq!(
        pages(&callers.reader).await?,
        [ids[3].clone(), ids[0].clone()]
    );
    let mut all = ids.clone();
    all.reverse();
    assert_eq!(pages(&callers.admin).await?, all);
    let none = callers.stranger.call(page, json!({})).await?;
    assert_eq!(
        none["runsPage"],
        json!({"hasNextPage":false,"cursor":null,"items":[]})
    );

    // The caller started it, but may not see what the document gave it.
    let blind = run(&callers.reader, "notes", json!({"documentId":secret})).await?;
    assert_eq!(blind["status"], "SUCCEEDED");
    assert_eq!(blind["steps"], json!([]));
    assert!(
        blind["error"].to_string().contains("cannot read"),
        "{blind}"
    );
    let rerun = "mutation($id:String!){workflowRuntime{rerun(runId:$id){runId}}}";
    callers.reader.deny(rerun, json!({"id":ids[1]})).await?;

    callers
        .grant(secret.as_str().context("id")?, READER, "READ")
        .await?;
    assert_eq!(pages(&callers.reader).await?.len(), 5);
    callers.server.stop().await?;
    Ok(())
}

#[tokio::test]
async fn documents_open_to_everyone_do_not_open_the_workflows() -> Result<()> {
    let base = tempfile::tempdir()?;
    let mut cfg = configuration(base.path())?;
    cfg.authorization.protected_by_default = false;
    let callers = Callers::start(cfg).await?;
    let runs = r#"{workflowRuntime{runs(workflowId:"qa"){id}}}"#;
    let states = "{workflowRuntime{triggerStates{workflowId}}}";
    for caller in [&callers.stranger, &callers.guest] {
        caller.deny(runs, json!({})).await?;
        assert!(run(caller, "qa", json!({"name":"x"})).await.is_err());
    }
    let seen = callers.stranger.call(states, json!({})).await?;
    assert_eq!(seen["triggerStates"], json!([]));
    callers.server.stop().await?;
    Ok(())
}

#[tokio::test]
async fn a_run_shows_no_address_that_resumes_it() -> Result<()> {
    let base = tempfile::tempdir()?;
    let mut cfg = configuration(base.path())?;
    cfg.server.public_url = Some("http://localhost".into());
    cfg.workflows = vec![flow(
        "pause",
        json!({"triggerName":"manual"}),
        &[("waitForWebhook", json!({}))],
    )?];
    let callers = Callers::start(cfg).await?;
    callers.grant("pause", READER, "READ").await?;
    let started = run(&callers.admin, "pause", json!({})).await?;
    assert_eq!(started["status"], "WAITING", "{started}");
    let query = "query($id:String!){workflowRuntime{run(id:$id){steps{output}}}}";
    let read = callers
        .reader
        .call(query, json!({"id":started["runId"]}))
        .await?;
    for output in [
        &started["steps"][0]["output"],
        &read["run"]["steps"][0]["output"],
    ] {
        let url = output["resumeUrl"].as_str().context("address")?;
        assert!(url.ends_with("/workflows/waitpoints/[REDACTED]"), "{url}");
    }
    tokio::time::timeout(Duration::from_secs(20), callers.server.stop()).await??;
    Ok(())
}
