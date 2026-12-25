//! Start the real binary with a PostgreSQL database.
use anyhow::{Context, Result, ensure};
use ph_switchboard::{Config, workflow::CORE};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::{Instant, sleep, timeout},
};
#[path = "../../ph-runtime/tests/common/outage.rs"]
mod outage;
#[path = "../../ph-runtime/tests/common/records.rs"]
mod records;
#[allow(dead_code, reason = "the other tests use the rest")]
#[path = "../../ph-store-pg/tests/support/mod.rs"]
mod support;
use support::Cluster;

const CREATE: &str =
    r#"mutation{createEmptyDocument(documentType:"powerhouse/reactor-drive"){id}}"#;
const TABLES: &str = "SELECT count(*) FROM pg_class WHERE relname LIKE 'ph\\_store%'";

fn command(folder: &Path, url: &str, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ph-switchboard"));
    let system = ["PATH", "SystemRoot", "TEMP"];
    let system = system.map(|name| Some((name, std::env::var_os(name)?)));
    command
        .current_dir(folder)
        .env_clear()
        .envs(system.into_iter().flatten())
        .env("PH_REACTOR_DATABASE_URL", url)
        .args(["--data-dir", "data"])
        .args(args)
        .kill_on_drop(true);
    command
}
async fn check(folder: &Path, url: &str, allow: bool) -> Result<Output> {
    let mut command = command(folder, url, &["--check"]);
    if allow {
        command.env("PH_ALLOW_TYPESCRIPT_DATABASE", "true");
    }
    Ok(timeout(Duration::from_secs(60), command.output()).await??)
}

#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn the_database_of_a_typescript_server_is_refused_until_it_is_allowed() -> Result<()> {
    let pg = Cluster::start();
    for name in ["typescript", "empty"] {
        pg.sql("postgres", &format!("CREATE DATABASE {name}"));
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let url = pg.database("typescript");
    let fill = Command::new("node")
        .current_dir(&root)
        .args(["interop/postgres-store.mjs", &url])
        .output();
    let fill = timeout(Duration::from_secs(60), fill).await??;
    ensure!(
        fill.status.success(),
        "{}",
        String::from_utf8_lossy(&fill.stderr)
    );
    let operations = r#"SELECT count(*) FROM reactor."Operation""#;
    let stored = pg.sql("typescript", operations);
    ensure!(stored != "0", "the reactor wrote no operation");

    let dir = tempfile::tempdir()?;
    let output = check(dir.path(), &url, false).await?;
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{error}");
    assert!(error.contains("schema \"reactor\""), "{error}");
    assert!(error.contains("docs/operations.md"), "{error}");
    assert!(error.contains("PH_ALLOW_TYPESCRIPT_DATABASE"), "{error}");
    assert_eq!(pg.sql("typescript", TABLES), "0");
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 0);

    // The override, the same database when it has the tables of this server,
    // and an empty database.
    for (url, allow) in [(&url, true), (&url, false), (&pg.database("empty"), false)] {
        let output = check(dir.path(), url, allow).await?;
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{error}");
    }
    assert_eq!(pg.sql("typescript", operations), stored);
    Ok(())
}

#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_server_writes_again_after_40_seconds_without_postgres() -> Result<()> {
    let pg = Cluster::start();
    let dir = tempfile::tempdir()?;
    let mut child = command(dir.path(), &pg.url(), &["--port", "0"])
        .stdout(Stdio::piped())
        .spawn()?;
    let mut output = BufReader::new(child.stdout.take().context("stdout")?);
    let mut ready = String::new();
    timeout(Duration::from_secs(60), output.read_line(&mut ready)).await??;
    let ready: Value = serde_json::from_str(&ready)?;
    let url = ready["url"].as_str().context("url")?;
    let client = reqwest::Client::new();
    let create = async || -> Result<(u16, Value)> {
        let request = client.post(format!("{url}/graphql"));
        let request = request.json(&json!({"query": CREATE})).send();
        let response = timeout(Duration::from_secs(60), request).await??;
        Ok((response.status().as_u16(), response.json().await?))
    };
    let (status, body) = create().await?;
    ensure!(status == 200 && body["errors"].is_null(), "{body}");

    // The outage itself is longer than the default lease of 30 seconds.
    let stopped = Instant::now();
    pg.stop();
    let asked = Instant::now();
    let answer = client.get(format!("{url}/ready")).send().await?;
    assert_eq!(answer.status(), 503);
    assert!(asked.elapsed() < Duration::from_secs(10));
    sleep(Duration::from_secs(38).saturating_sub(stopped.elapsed())).await;
    let (status, body) = create().await?;
    assert_eq!(status, 503, "{body}");
    let code = &body["errors"][0]["extensions"]["code"];
    assert_eq!(code, "STORE_UNAVAILABLE", "{body}");
    sleep(Duration::from_secs(40).saturating_sub(stopped.elapsed())).await;
    pg.resume();

    timeout(Duration::from_secs(30), async {
        while client.get(format!("{url}/ready")).send().await?.status() != 200 {
            sleep(Duration::from_millis(100)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    let (status, body) = create().await?;
    ensure!(status == 200 && body["errors"].is_null(), "{body}");
    assert!(child.try_wait()?.is_none());
    child.kill().await?;
    Ok(())
}

/// A started server and the address from its first line of output.
async fn serve(folder: &Path, url: &str) -> Result<(tokio::process::Child, String)> {
    let mut child = command(folder, url, &["--port", "0", "--config", "settings.json"])
        .env("PH_WORKFLOWS_SECRETS_MASTER_KEY", "a".repeat(64))
        .stdout(Stdio::piped())
        .spawn()?;
    let mut output = BufReader::new(child.stdout.take().context("stdout")?);
    let mut ready = String::new();
    timeout(Duration::from_secs(60), output.read_line(&mut ready)).await??;
    let ready: Value = serde_json::from_str(&ready)?;
    Ok((child, ready["url"].as_str().context("url")?.to_owned()))
}
struct Caller(String);
impl Caller {
    async fn ask(&self, url: &str, query: &str, variables: Value) -> Result<Value> {
        let request = reqwest::Client::new().post(format!("{url}/graphql"));
        let request = request.header("authorization", &self.0);
        let request = request.json(&json!({"query":query,"variables":variables}));
        let mut reply: Value = timeout(Duration::from_secs(60), request.send())
            .await??
            .json()
            .await?;
        ensure!(reply["errors"].is_null(), "{}", reply["errors"]);
        Ok(reply["data"].take())
    }
    async fn change(&self, url: &str, id: &str, edits: &[(&str, Value)]) -> Result<()> {
        let query = "mutation($id:String!,$actions:[JSONObject!]!){mutateDocument(documentIdentifier:$id,actions:$actions){id}}";
        let actions: Vec<_> = edits
            .iter()
            .map(|(kind, input)| ph_switchboard::sdk::Action::new(kind, input.clone()))
            .collect();
        self.ask(url, query, json!({"id":id,"actions":actions}))
            .await?;
        Ok(())
    }
    async fn fire(&self, url: &str, id: &str) -> Result<Value> {
        let query = "mutation($id:String!){workflowRuntime{fire(workflowId:$id){runId status steps{output}}}}";
        let reply = self.ask(url, query, json!({"id":id})).await?;
        Ok(reply["workflowRuntime"]["fire"].clone())
    }
}

/// Only one server at a time writes to a store. The next one knows from the
/// store which workflow documents run, and it finishes the runs that wait.
#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_second_server_takes_over_the_workflow_documents() -> Result<()> {
    let pg = Cluster::start();
    let (first, second) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let mut config = Config::default();
    config.node.data_dir = first.path().join("data");
    let (key, claims) = config.node.identity()?;
    config.node.credentials()?.grant(&claims, None)?;
    let now = std::time::UNIX_EPOCH.elapsed()?.as_secs() as i64;
    let caller = Caller(key.bearer(&claims.address, "eip155", 1, now, 3600, None)?);
    std::fs::create_dir(second.path().join("data"))?;
    for name in ["app-key.der", "credentials.json"] {
        let from = config.node.data_dir.join(name);
        std::fs::copy(from, second.path().join("data").join(name))?;
    }
    let settings = json!({"workflowDocuments":true,"node":{"leaseMs":5000},
        "authorization":{"policy":"ADMIN_ONLY","admins":[claims.address]}});
    for folder in [&first, &second] {
        std::fs::write(folder.path().join("settings.json"), settings.to_string())?;
    }

    let (mut child, url) = serve(first.path(), &pg.url()).await?;
    let create = r#"mutation{createEmptyDocument(documentType:"powerhouse/workflow"){id}}"#;
    let mut ids = vec![];
    for _ in 0..2 {
        let made = caller.ask(&url, create, json!({})).await?;
        let id = made["createEmptyDocument"]["id"].as_str().context("id")?;
        let step = |key: &str, action: &str, config: Value| {
            json!({"id":key,"key":key,"name":key,"pieceName":CORE,"pieceVersion":"1.0.0",
                "actionName":action,"config":config})
        };
        let edge = |from: &str, to: &str| json!({"id":to,"from":from,"to":to,"port":"next"});
        let start = json!({"id":"start","pieceName":CORE,"pieceVersion":"1.0.0","triggerName":"manual","config":{}});
        let edits = [
            ("SET_TRIGGER", start),
            ("ADD_STEP", step("ask", "approval", json!({}))),
            ("ADD_STEP", step("say", "assert", json!({"value":"first"}))),
            ("ADD_EDGE", edge("start", "ask")),
            ("ADD_EDGE", edge("ask", "say")),
            (
                "PUBLISH_WORKFLOW",
                json!({"publishedAt":"2026-01-01T00:00:00.000Z"}),
            ),
            ("SET_WORKFLOW_STATUS", json!({"status":"ENABLED"})),
        ];
        caller.change(&url, id, &edits).await?;
        ids.push(id.to_owned());
    }
    let run = caller.fire(&url, &ids[0]).await?;
    assert_eq!(run["status"], "WAITING", "{run}");
    let publish = (
        "PUBLISH_WORKFLOW",
        json!({"publishedAt":"2026-01-02T00:00:00.000Z"}),
    );
    let edit = (
        "SET_STEP_CONFIG",
        json!({"id":"say","config":{"value":"second"}}),
    );
    caller.change(&url, &ids[0], &[edit, publish]).await?;
    let off = ("SET_WORKFLOW_STATUS", json!({"status":"DISABLED"}));
    caller.change(&url, &ids[1], &[off]).await?;

    // The second one waits for the store until the first one is gone.
    let database = pg.url();
    let (next, stopped) = tokio::join!(serve(second.path(), &database), async {
        sleep(Duration::from_secs(1)).await;
        child.kill().await
    });
    stopped?;
    let (mut child, url) = next?;
    let error = caller.fire(&url, &ids[1]).await.unwrap_err().to_string();
    assert!(error.contains("Workflow is DISABLED"), "{error}");
    let decide = async |run: &Value| -> Result<Value> {
        let query = "mutation($id:String!){workflowRuntime{resolveWaitpoint(waitpointId:$id,approved:true){status}}}";
        let runs = "query($run:String!){workflowRuntime{run(id:$run){status waitpoints{id} steps{output}}}}";
        let id = run["runId"].clone();
        let before = caller.ask(&url, runs, json!({"run":id})).await?;
        let point = &before["workflowRuntime"]["run"]["waitpoints"][0]["id"];
        caller.ask(&url, query, json!({"id":point})).await?;
        let limit = Instant::now() + Duration::from_secs(30);
        loop {
            let mut reply = caller.ask(&url, runs, json!({"run":id})).await?;
            let run = reply["workflowRuntime"]["run"].take();
            if run["status"] == "SUCCEEDED" {
                return Ok(run["steps"][1]["output"]["value"].clone());
            }
            ensure!(Instant::now() < limit, "{run}");
            sleep(Duration::from_millis(100)).await;
        }
    };
    assert_eq!(decide(&run).await?, "first");
    let run = caller.fire(&url, &ids[0]).await?;
    assert_eq!(decide(&run).await?, "second");
    child.kill().await?;
    Ok(())
}

/// A server that cannot reach the database loses its lease, and the next one
/// can change the permissions. The first one must not answer with the
/// permissions from before, also not in the moment when it reaches the
/// database again. It then finds the other server and stops.
#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_revoked_grant_ends_on_a_server_that_lost_its_store() -> Result<()> {
    let pg = Cluster::start();
    // Only the first server uses this role, so the test can lock it out.
    let mut own = reqwest::Url::parse(&pg.url())?;
    let password = own.password().unwrap_or("unused").to_owned();
    pg.sql(
        "postgres",
        &format!("CREATE ROLE first_server SUPERUSER LOGIN PASSWORD '{password}'"),
    );
    own.set_username("first_server").ok().context("role")?;
    let (first, second) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let mut config = Config::default();
    config.node.data_dir = first.path().join("data");
    let (key, claims) = config.node.identity()?;
    config.node.credentials()?.grant(&claims, None)?;
    let now = std::time::UNIX_EPOCH.elapsed()?.as_secs() as i64;
    let admin = Caller(key.bearer(&claims.address, "eip155", 1, now, 3600, None)?);
    let key = ph_identity::AppKey::generate();
    let reader = "0x00000000000000000000000000000000000000b2";
    let account = ph_identity::Claims {
        address: reader.into(),
        app_key: key.did().into(),
        ..claims.clone()
    };
    config.node.credentials()?.grant(&account, None)?;
    let token = key.bearer(reader, "eip155", 1, now, 3600, None)?;
    std::fs::create_dir(second.path().join("data"))?;
    for name in ["app-key.der", "credentials.json"] {
        let from = config.node.data_dir.join(name);
        std::fs::copy(from, second.path().join("data").join(name))?;
    }
    let settings = json!({"node":{"leaseMs":5000},"server":{"leaseWaitMs":60000},
        "authorization":{"policy":"DOCUMENT_PERMISSIONS","protectedByDefault":true,
            "admins":[claims.address]}});
    for folder in [&first, &second] {
        std::fs::write(folder.path().join("settings.json"), settings.to_string())?;
    }

    let (mut child, url) = serve(first.path(), own.as_str()).await?;
    let made = admin.ask(&url, CREATE, json!({})).await?;
    let id = made["createEmptyDocument"]["id"].as_str().context("id")?;
    let (id, user) = (id.to_owned(), json!({"id":id,"user":reader}));
    let grant = "mutation($id:String!,$user:String!){grantDocumentPermission(documentId:$id,userAddress:$user,permission:READ){permission}}";
    admin.ask(&url, grant, user.clone()).await?;
    let client = reqwest::Client::new();
    let read = async |url: &str| -> Result<(u16, Value)> {
        let query = "query($id:String!){document(identifier:$id){document{id}}}";
        let request = client.post(format!("{url}/graphql"));
        let request = request.header("authorization", &token);
        let request = request.json(&json!({"query":query,"variables":{"id":id}}));
        let response = timeout(Duration::from_secs(60), request.send()).await??;
        Ok((response.status().as_u16(), response.json().await?))
    };
    let allowed = |body: &Value| body["data"]["document"]["document"]["id"] == id.as_str();
    let (_, body) = read(&url).await?;
    ensure!(allowed(&body), "{body}");

    let database = pg.url();
    let (next, locked) = tokio::join!(serve(second.path(), &database), async {
        sleep(Duration::from_secs(1)).await;
        pg.sql("postgres", "ALTER ROLE first_server NOLOGIN");
        pg.sql(
            "postgres",
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename='first_server'",
        );
        Instant::now()
    });
    let (mut other, second_url) = next?;
    ensure!(locked.elapsed() < Duration::from_secs(30));
    let (_, body) = read(&second_url).await?;
    ensure!(allowed(&body), "{body}");
    let revoke = "mutation($id:String!,$user:String!){revokeDocumentPermission(documentId:$id,userAddress:$user)}";
    admin.ask(&second_url, revoke, user).await?;
    let (_, body) = read(&second_url).await?;
    ensure!(!allowed(&body), "{body}");

    // A sync client tries again after this answer.
    let (status, body) = read(&url).await?;
    assert_eq!(status, 503, "{body}");
    let code = &body["errors"][0]["extensions"]["code"];
    assert_eq!(code, "STORE_UNAVAILABLE", "{body}");
    let link = client.get(format!("{url}/d/{id}"));
    let link = link.header("authorization", &token);
    assert_eq!(link.send().await?.status(), 503);
    pg.sql("postgres", "ALTER ROLE first_server LOGIN");
    let returned = Instant::now();
    let mut answers = 0;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if let Ok((_, body)) = read(&url).await {
            answers += 1;
            ensure!(!allowed(&body), "after {:?}: {body}", returned.elapsed());
        }
        ensure!(returned.elapsed() < Duration::from_secs(60), "still runs");
    };
    println!("{answers} answers, stopped after {:?}", returned.elapsed());
    assert!(!status.success());
    other.kill().await?;
    Ok(())
}

/// Two writers use one database one after the other. The first one keeps
/// records in memory and does not know yet that it lost the lease.
#[tokio::test]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_replaced_server_never_shows_an_old_record() -> Result<()> {
    let cluster = Cluster::start();
    let store = ph_store_pg::PgStore::connect(&cluster.url()).await?;
    let store = outage::Outage::over(store);
    let mut config = ph_runtime::Config::in_memory();
    config.lease_ms = 3000;
    let node = ph_runtime::Builder::new(config).store(store.clone());
    let node = node.open().await?;
    records::never_older_than(&store, &node).await?;
    assert!(node.close().await.is_err());
    Ok(())
}
