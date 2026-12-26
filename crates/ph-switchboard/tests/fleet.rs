//! Several processes of the real server with `node.instances` "many" on one
//! PostgreSQL database. Each has a folder of its own, so they share only the
//! database, the settings and the key.
use crate::support;
use anyhow::{Context, Result, ensure};
use ph_identity::{Claims, Credentials};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_runtime::{AppKey, Approved, IdentityStore, Instances, Role, now};
use ph_store::Store;
use ph_store_pg::PgStore;
use ph_switchboard::{Builder, Config, Switchboard, sdk::Action, workflow::CORE};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};
use support::Cluster;
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    time::{Instant, sleep, timeout},
};

/// The first start of a package reads many npm modules. On a slow disk that
/// alone can take a minute.
const LIMIT: Duration = Duration::from_secs(180);
const TOKEN: &str = "a-token-for-the-timer-of-a-platform";
const SPRINT: &str = "lab/sprint";
const READ: &str = "query($id:String!){document(identifier:$id){document{id state}}}";
const EDIT: &str = "mutation($id:String!,$actions:[JSONObject!]!){mutateDocumentAsync(documentIdentifier:$id,actions:$actions)}";

struct User {
    address: &'static str,
    key: AppKey,
    client: reqwest::Client,
}
impl User {
    fn new(address: &'static str) -> Self {
        let (key, client) = (AppKey::generate(), reqwest::Client::new());
        Self {
            address,
            key,
            client,
        }
    }
    fn claims(&self) -> Claims {
        Claims {
            address: self.address.into(),
            app_key: self.key.did().into(),
            network_id: "eip155".into(),
            chain_id: 1,
            expires_at: None,
        }
    }
    async fn post(&self, url: String, body: Value) -> Result<Value> {
        let bearer = self
            .key
            .bearer(self.address, "eip155", 1, now(), 3600, None)?;
        let request = self.client.post(url).header("authorization", bearer);
        let request = request
            .header("accept", "application/json, text/event-stream")
            .json(&body);
        let reply = timeout(LIMIT, request.send()).await;
        let reply = reply.with_context(|| format!("no answer to {body}"))??;
        Ok(reply.json().await?)
    }
    async fn answer(&self, url: &str, query: &str, variables: Value) -> Result<Value> {
        let body = json!({"query":query,"variables":variables});
        self.post(format!("{url}/graphql"), body).await
    }
    async fn ask(&self, url: &str, query: &str, variables: Value) -> Result<Value> {
        let mut reply = self.answer(url, query, variables).await?;
        ensure!(reply["errors"].is_null(), "{}", reply["errors"]);
        Ok(reply["data"].take())
    }
    async fn create(&self, url: &str, kind: &str) -> Result<String> {
        let query = "mutation($kind:String!){createEmptyDocument(documentType:$kind){id}}";
        let made = self.ask(url, query, json!({"kind":kind})).await?;
        let id = made["createEmptyDocument"]["id"].as_str();
        Ok(id.context("no ID")?.to_owned())
    }
    /// Whether this user can read the document now.
    async fn reads(&self, url: &str, id: &str) -> Result<bool> {
        let answer = self.answer(url, READ, json!({"id":id})).await?;
        Ok(answer["data"]["document"]["document"]["id"] == id)
    }
}

/// What all servers of a group share.
struct Group {
    // The servers stop before their database.
    folder: TempDir,
    admin: User,
    reader: User,
    key: String,
    settings: Value,
    pg: Cluster,
}
impl Group {
    async fn new() -> Result<Self> {
        let (admin, reader) = (
            User::new("0x00000000000000000000000000000000000000a1"),
            User::new("0x00000000000000000000000000000000000000b2"),
        );
        let key = AppKey::generate();
        let mut private = key.public_jwk();
        private["d"] = json!(base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            key.signing_key().to_bytes(),
        ));
        let pair = json!({"publicKey":key.public_jwk(),"privateKey":private});
        let root = dunce::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))?;
        let group = Self {
            // A package needs the npm modules of the checkout.
            folder: tempfile::tempdir_in(root.join("target"))?,
            settings: json!({
                "workflowDocuments": true,
                "attachments": {"enabled": false},
                "server": {"requestSeconds": LIMIT.as_secs()},
                "node": {"examples": true},
                "authorization": {"policy": "DOCUMENT_PERMISSIONS", "protectedByDefault": true,
                    "admins": [admin.address]},
            }),
            admin,
            reader,
            key: pair.to_string(),
            pg: Cluster::start(),
        };
        let credentials = Credentials::in_store(group.store().await?).await?;
        for user in [&group.admin, &group.reader] {
            let claims = user.claims();
            let grant = move |all: &Credentials| all.grant(&claims, None);
            credentials.change(grant).await?;
        }
        Ok(group)
    }
    async fn store(&self) -> Result<Arc<dyn Store>> {
        Ok(Arc::new(PgStore::connect(&self.pg.url()).await?))
    }
    fn command(&self, place: &str) -> Result<Command> {
        let folder = self.folder.path().join(place);
        std::fs::create_dir_all(&folder)?;
        std::fs::write(folder.join("settings.json"), self.settings.to_string())?;
        let mut command = Command::new(env!("CARGO_BIN_EXE_ph-switchboard"));
        let system = ["PATH", "SystemRoot", "TEMP"];
        let system = system.map(|name| Some((name, std::env::var_os(name)?)));
        command
            .current_dir(&folder)
            .env_clear()
            .envs(system.into_iter().flatten())
            .env("PH_REACTOR_DATABASE_URL", self.pg.url())
            .env("PH_INSTANCES", "many")
            .env("PH_IDENTITY_STORE", "store")
            .env("PH_RENOWN_PRIVATE_KEY", &self.key)
            .env("PH_WORKFLOWS_SECRETS_MASTER_KEY", "a".repeat(64))
            .args(["--data-dir", "data", "--port", "0"])
            .args(["--config", "settings.json"])
            .kill_on_drop(true);
        Ok(command)
    }
    /// A started server, and the address from its first line of output.
    async fn start_as(&self, place: &str, role: &str) -> Result<(Child, String)> {
        let mut command = self.command(place)?;
        command.env("PH_ROLE", role).env("PH_RUN_DUE_TOKEN", TOKEN);
        let mut child = command.stdout(Stdio::piped()).spawn()?;
        let mut output = BufReader::new(child.stdout.take().context("stdout")?);
        let mut ready = String::new();
        let started = timeout(LIMIT, output.read_line(&mut ready)).await;
        started.with_context(|| format!("{place} is not ready"))??;
        let ready: Value = serde_json::from_str(&ready).context("the server did not start")?;
        let url = ready["url"].as_str().context("url")?.to_owned();
        Ok((child, url))
    }
    /// A server in this process. All of them have the same folder.
    async fn inside(&self, role: Role) -> Result<Switchboard> {
        let folder = self.folder.path().join("inside");
        let mut config: Config = serde_json::from_value(self.settings.clone())?;
        config.workflow_documents = false;
        config.server.port = 0;
        config.node.data_dir = folder;
        config.node.instances = Instances::Many;
        config.node.identity_store = IdentityStore::Store;
        config.node.role = role;
        let mut builder = Builder::new(config);
        builder.runtime = builder.runtime.store(self.store().await?);
        Box::pin(builder.start()).await
    }
    /// Call `/operator/run-due` as the timer of a platform does.
    async fn run_due(&self, url: &str) -> Result<Value> {
        let request = self.admin.client.post(format!("{url}/operator/run-due"));
        let reply = timeout(LIMIT, request.bearer_auth(TOKEN).send()).await??;
        ensure!(reply.status().is_success(), "{}", reply.text().await?);
        Ok(reply.json().await?)
    }
    /// The answer of `/ready`, which is 200.
    async fn ready(&self, url: &str) -> Result<String> {
        let reply = self.admin.client.get(format!("{url}/ready")).send().await?;
        ensure!(reply.status().is_success(), "{}", reply.text().await?);
        Ok(reply.text().await?)
    }
}
async fn until<F: Future<Output = Result<bool>>>(
    what: &str,
    mut done: impl FnMut() -> F,
) -> Result<()> {
    let wait = async {
        while !done().await? {
            sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    };
    timeout(LIMIT, wait)
        .await
        .with_context(|| what.to_owned())?
}

/// A job that a server accepted.
struct Accepted {
    job: String,
    goal: String,
    wait: Duration,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn accepted_work_ends_exactly_once_although_servers_are_killed() -> Result<()> {
    Box::pin(accepted_work([("a", "all"), ("b", "all"), ("c", "all")])).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn accepted_work_ends_exactly_once_with_one_server_of_each_role() -> Result<()> {
    let places = [("a", "requests"), ("b", "all"), ("c", "background")];
    Box::pin(accepted_work(places)).await
}
/// Three servers, of which one is killed and started again all the time. The
/// last one can be the one with the role `background`, which answers nobody.
async fn accepted_work(places: [(&str, &str); 3]) -> Result<()> {
    const KILLS: usize = 20;
    let group = Group::new().await?;
    let start = |(place, role)| group.start_as(place, role);
    let started = futures::future::try_join_all(places.map(start)).await?;
    let (mut servers, urls): (Vec<_>, Vec<_>) = started.into_iter().unzip();
    let answers = places.iter().filter(|(_, role)| *role != "background");
    let urls = urls.into_iter().take(answers.count());
    let urls = urls.map(RwLock::new).collect::<Vec<_>>();
    let url = |n: usize| urls[n % urls.len()].read().unwrap().clone();
    let sprint = group.admin.create(&url(0), SPRINT).await?;
    let flow = pauses(&group.admin, &url(0)).await?;

    let (over, turn) = (AtomicBool::new(false), AtomicUsize::new(0));
    // Any server can answer, and one that is away says nothing.
    let anywhere = async |query: &str, variables: Value| {
        let began = Instant::now();
        loop {
            let url = url(turn.fetch_add(1, SeqCst));
            match group.admin.ask(&url, query, variables.clone()).await {
                Ok(answer) => return answer,
                Err(error) => assert!(began.elapsed() < LIMIT / 2, "{error:#}"),
            }
            sleep(Duration::from_millis(20)).await;
        }
    };
    let write = async |writer: usize| {
        let mut accepted = vec![];
        for n in 0.. {
            if over.load(SeqCst) {
                break;
            }
            let goal = format!("{writer}/{n}");
            let edit = Action::new("SET_GOAL", json!({"goal":goal}));
            let input = json!({"id":sprint,"actions":[edit]});
            let url = url(turn.fetch_add(1, SeqCst));
            let Ok(answer) = group.admin.ask(&url, EDIT, input).await else {
                sleep(Duration::from_millis(20)).await;
                continue;
            };
            let job = answer["mutateDocumentAsync"].as_str().unwrap().to_owned();
            let began = Instant::now();
            loop {
                let query = "query($id:String!){jobStatus(jobId:$id){status error}}";
                let answer = anywhere(query, json!({"id":job})).await;
                match answer["jobStatus"]["status"].as_str() {
                    Some("READ_READY") => break,
                    Some("FAILED") => panic!("{job} of {goal}: {answer}"),
                    _ => assert!(began.elapsed() < LIMIT, "{job} waits: {answer}"),
                }
                sleep(Duration::from_millis(20)).await;
            }
            let wait = began.elapsed();
            accepted.push(Accepted { job, goal, wait });
        }
        accepted
    };
    let fire = async || {
        let mut runs = vec![];
        while !over.load(SeqCst) {
            let url = url(turn.fetch_add(1, SeqCst));
            match fire(&group.admin, &url, &flow).await {
                Ok(run) => runs.push(run),
                // The server is away. Every other one knows the workflow.
                Err(error) => assert!(error.is::<reqwest::Error>(), "{error:#}"),
            }
            sleep(Duration::from_secs(1)).await;
        }
        runs
    };
    let mut kill = async || {
        for n in 0..KILLS {
            sleep(Duration::from_millis(300)).await;
            let n = n % servers.len();
            servers[n].kill().await?;
            let (child, new) = group.start_as(places[n].0, places[n].1).await?;
            servers[n] = child;
            if let Some(url) = urls.get(n) {
                *url.write().unwrap() = new;
            }
        }
        over.store(true, SeqCst);
        anyhow::Ok(())
    };
    let writers = futures::future::join_all((0..6).map(write));
    let (killed, accepted, runs) = tokio::join!(kill(), writers, fire());
    killed?;
    let accepted: Vec<_> = accepted.into_iter().flatten().collect();
    let longest = accepted.iter().map(|job| job.wait).max().unwrap();
    println!(
        "{} edits and {} runs, the longest wait for a job was {longest:?}",
        accepted.len(),
        runs.len()
    );

    // What the document consists of. An edit that waited for a new server is
    // older than others that are stored, so they get another place after it.
    let (store, mut history, mut after) = (group.store().await?, vec![], 0);
    loop {
        let page = store.feed(after, 1000).await?;
        let Some(last) = page.last() else { break };
        after = last.ordinal;
        for event in page {
            let operation = &event.payload["operation"];
            if let Some(goal) = operation["action"]["input"]["goal"].as_str() {
                let place = |name: &str| operation[name].as_u64().unwrap();
                let from = place("index") - place("skip");
                history.retain(|(index, _)| *index < from);
                history.push((place("index"), goal.to_owned()));
            }
        }
    }
    let mut goals = BTreeMap::new();
    for (_, goal) in history {
        *goals.entry(goal).or_insert(0) += 1;
    }
    for Accepted { job, goal, .. } in &accepted {
        assert_eq!(goals.get(goal), Some(&1), "{job} of {goal}");
    }
    // Nobody heard of the others, and they are not there twice either.
    assert!(goals.values().all(|count| *count == 1), "{goals:?}");
    // This has room for a slow computer.
    assert!(longest < Duration::from_secs(30), "{longest:?}");

    assert!(!runs.is_empty());
    for run in &runs {
        let last = RwLock::new(Value::Null);
        let ended = until("a run did not end", async || {
            let query = "query($run:String!){workflowRuntime{run(id:$run){status error steps{stepKey status}}}}";
            let answer = anywhere(query, json!({"run":run})).await;
            let run = &answer["workflowRuntime"]["run"];
            *last.write().unwrap() = run.clone();
            let steps = run["steps"].as_array().map_or(0, Vec::len);
            match run["status"].as_str() {
                Some("SUCCEEDED") => {
                    ensure!(steps == 4, "{run}");
                    Ok(true)
                }
                Some("PENDING" | "RUNNING" | "WAITING") => Ok(false),
                _ => anyhow::bail!("{run}"),
            }
        });
        ended
            .await
            .with_context(|| last.read().unwrap().to_string())?;
    }
    for mut server in servers {
        server.kill().await?;
    }
    Ok(())
}
/// A workflow that waits before each of its steps.
async fn pauses(user: &User, url: &str) -> Result<String> {
    let id = user.create(url, "powerhouse/workflow").await?;
    let block = |key: &str, action: &str, config: Value| {
        json!({"id":key,"key":key,"name":key,"pieceName":CORE,"pieceVersion":"1.0.0",
            "actionName":action,"config":config})
    };
    let edge = |from: &str, to: &str| json!({"id":to,"from":from,"to":to,"port":"next"});
    let start = json!({"id":"start","pieceName":CORE,"pieceVersion":"1.0.0","triggerName":"manual","config":{}});
    let pause = json!({"mode":"duration","amount":1,"unit":"seconds"});
    let say = json!({"value":"here"});
    let edits = [
        ("SET_TRIGGER", start),
        ("ADD_STEP", block("rest", "delay", pause.clone())),
        ("ADD_STEP", block("say", "assert", say.clone())),
        ("ADD_STEP", block("rest_again", "delay", pause)),
        ("ADD_STEP", block("end", "assert", say)),
        ("ADD_EDGE", edge("start", "rest")),
        ("ADD_EDGE", edge("rest", "say")),
        ("ADD_EDGE", edge("say", "rest_again")),
        ("ADD_EDGE", edge("rest_again", "end")),
        (
            "PUBLISH_WORKFLOW",
            json!({"publishedAt":"2026-01-01T00:00:00.000Z"}),
        ),
        ("SET_WORKFLOW_STATUS", json!({"status":"ENABLED"})),
    ];
    let actions = edits.map(|(kind, input)| Action::new(kind, input));
    let query = EDIT.replace("mutateDocumentAsync", "x:mutateDocument");
    let query = query.replace("actions:$actions)", "actions:$actions){id}");
    let input = json!({"id":id,"actions":actions});
    user.ask(url, &query, input).await?;
    Ok(id)
}
async fn fire(user: &User, url: &str, flow: &str) -> Result<String> {
    let query = "mutation($id:String!){workflowRuntime{fire(workflowId:$id){runId}}}";
    let reply = user.ask(url, query, json!({"id":flow})).await?;
    let run = reply["workflowRuntime"]["fire"]["runId"].as_str();
    Ok(run.context("no run")?.to_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_permission_that_one_server_removes_ends_on_the_other_at_once() -> Result<()> {
    Box::pin(permissions("all", 1000)).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_removed_permission_ends_at_once_without_a_background_server() -> Result<()> {
    Box::pin(permissions("requests", 200)).await
}
async fn permissions(role: &str, rounds: usize) -> Result<()> {
    let group = Group::new().await?;
    let (a, b) = tokio::try_join!(group.start_as("a", role), group.start_as("b", role))?;
    let urls = [&a.1, &b.1];
    let (admin, reader) = (&group.admin, &group.reader);
    let id = admin.create(urls[0], SPRINT).await?;
    let user = json!({"id":id,"user":reader.address});
    let grant = "mutation($id:String!,$user:String!){grantDocumentPermission(documentId:$id,userAddress:$user,permission:READ){permission}}";
    let revoke = "mutation($id:String!,$user:String!){revokeDocumentPermission(documentId:$id,userAddress:$user)}";
    ensure!(!reader.reads(urls[1], &id).await?);
    for n in 0..rounds {
        let (here, there) = (urls[n % 2], urls[(n + 1) % 2]);
        admin.ask(here, grant, user.clone()).await?;
        let answer = reader.answer(there, READ, json!({"id":id})).await?;
        let seen = &answer["data"]["document"]["document"]["id"];
        ensure!(seen == id.as_str(), "grant {n} is missing: {answer}");
        admin.ask(here, revoke, user.clone()).await?;
        ensure!(!reader.reads(there, &id).await?, "grant {n} still counts");
    }

    // A new document belongs to its owner before anybody else can see it.
    let store = group.store().await?;
    let over = AtomicBool::new(false);
    let stranger = User::new("0x00000000000000000000000000000000000000c3");
    let ask = async |url: &str, query: &str, variables: Value| -> Result<Value> {
        let request = stranger.client.post(format!("{url}/graphql"));
        let request = request.json(&json!({"query":query,"variables":variables}));
        Ok(request.send().await?.json().await?)
    };
    let watch = async {
        let mut looks = 0;
        while !over.load(SeqCst) {
            for url in urls {
                // The documents whose owner is not stored yet.
                for row in store.scan("reactor.created", "", None, 8).await? {
                    let answer = ask(url, READ, json!({"id":row.key})).await?;
                    ensure!(answer["data"]["document"].is_null(), "{answer}");
                    looks += 1;
                }
                let all = "{findDocuments(search:{type:\"lab/sprint\"}){items{id}}}";
                let answer = ask(url, all, json!({})).await?;
                ensure!(
                    answer["data"]["findDocuments"]["items"] == json!([]),
                    "{answer}"
                );
            }
        }
        anyhow::Ok(looks)
    };
    let create = async {
        let made = async {
            for n in 0..200 {
                let id = reader.create(urls[n % 2], SPRINT).await?;
                // The answer of one server is true on the other one.
                let owned = reader.reads(urls[(n + 1) % 2], &id).await?;
                ensure!(owned, "the owner cannot read document {n}");
            }
            anyhow::Ok(())
        };
        let made = made.await;
        over.store(true, SeqCst);
        made
    };
    let (looks, made) = tokio::join!(watch, create);
    made?;
    println!("{} looks at a document without an owner", looks?);
    Ok(())
}

/// A package whose subgraph gives this answer.
fn package(folder: &Path, answer: &str) -> Result<(PathBuf, Approved)> {
    std::fs::create_dir_all(folder)?;
    let source = format!(
        r#"import {{ BaseSubgraph }} from "@powerhousedao/reactor-api";
        import {{ parse }} from "graphql";
        export class Entry extends BaseSubgraph {{
          name = "notes";
          typeDefs = parse("type Query {{ notes: String! }}");
          resolvers = {{ Query: {{ notes: () => "{answer}" }} }};
        }}"#
    );
    std::fs::write(folder.join("entry.ts"), source)?;
    let mut package = PackageManifest::new("notes");
    package
        .artifacts
        .push(Artifact::capture(folder, "entry.ts")?);
    package.extensions.push(ExtensionEntry {
        kind: "subgraph".into(),
        export: "Entry".into(),
        path: "entry.ts".into(),
        options: json!({}),
    });
    let manifest = folder.join("powerhouse.json");
    std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
    let mut approved = Approved::local(&manifest);
    approved.version = Some(answer.into());
    approved.digest = Some(ph_packages::verify(&manifest)?.digest()?);
    Ok((manifest, approved))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn what_one_server_installs_or_connects_works_on_the_other_without_a_restart() -> Result<()> {
    Box::pin(installs("all")).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn what_a_request_installs_or_connects_works_beside_a_background_server() -> Result<()> {
    Box::pin(installs("requests")).await
}
async fn installs(role: &str) -> Result<()> {
    let mut group = Group::new().await?;
    let (_, approved) = package(&group.folder.path().join("notes"), "1")?;
    group.settings["node"]["catalog"] = json!([approved]);
    let ((mut first, a), (_second, b)) =
        tokio::try_join!(group.start_as("a", role), group.start_as("b", role))?;
    let _background = match role {
        "requests" => Some(group.start_as("c", "background").await?),
        _ => None,
    };
    let admin = &group.admin;
    let answers = async |url: &str| -> Result<bool> {
        let answer = admin.answer(url, "{notes}", json!({})).await?;
        Ok(answer["data"]["notes"] == "1")
    };
    ensure!(!answers(&a).await? && !answers(&b).await?);
    let install = r#"mutation{Packages{installPackage(name:"notes"){package{version}}}}"#;
    admin.ask(&a, install, json!({})).await?;
    ensure!(answers(&a).await?);
    let began = Instant::now();
    until("the package is missing on the other server", async || {
        answers(&b).await
    })
    .await?;
    println!(
        "the other server had the package after {:?}",
        began.elapsed()
    );
    let remove = r#"mutation{Packages{uninstallPackage(name:"notes")}}"#;
    admin.ask(&b, remove, json!({})).await?;
    until("the package is still on the other server", async || {
        Ok(!answers(&a).await?)
    })
    .await?;

    // A drive that one server connected. The other one goes on with it.
    let office = office().await?;
    let client = &office.app.runtime.client;
    let drive = ph_switchboard::sdk::system_models::DRIVE;
    let hub = client.create_named(drive, "Hub").await?.key();
    let file = async |name: &str| -> Result<String> {
        let node = client.drive(&hub).create(SPRINT, name, None).await?;
        Ok(node.key().document_id)
    };
    connect(
        admin,
        &a,
        &format!("{}/d/{}", office.url(), hub.document_id),
    )
    .await?;
    let early = file("Early").await?;
    until("the drive did not arrive", async || {
        admin.reads(&b, &early).await
    })
    .await?;
    first.kill().await?;
    let late = file("Late").await?;
    until("nobody follows the drive any more", async || {
        admin.reads(&b, &late).await
    })
    .await?;
    office.stop().await
}

/// A server of somebody else.
async fn office() -> Result<Switchboard> {
    let mut office = Config::default();
    office.node.memory = true;
    office.node.examples = true;
    office.server.port = 0;
    Switchboard::start(office).await
}
async fn connect(admin: &User, url: &str, drive: &str) -> Result<()> {
    let call = json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{
        "name":"addRemoteDrive","arguments":{"url":drive}}});
    let added = admin.post(format!("{url}/mcp"), call).await?;
    ensure!(added["result"]["isError"] != true, "{added}");
    Ok(())
}

/// No server does background work here, except in a call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn calls_run_schedules_and_links_without_a_background_server() -> Result<()> {
    let group = Group::new().await?;
    let start = |place| group.start_as(place, "requests");
    let ((_a, a), (_b, b)) = tokio::try_join!(start("a"), start("b"))?;
    let (admin, store) = (&group.admin, group.store().await?);
    let address = format!("{a}/operator/run-due");
    for (token, status) in [(None, 403), (Some("another-token-of-32-characters-0"), 403)] {
        let mut request = admin.client.post(&address);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        assert_eq!(request.send().await?.status(), status);
    }
    ensure!(group.ready(&a).await?.contains("no background server"));

    let flow = admin.create(&a, "powerhouse/workflow").await?;
    let edits = [
        (
            "SET_TRIGGER",
            json!({"id":"start","pieceName":CORE,"pieceVersion":"1.0.0","triggerName":"schedule",
                "config":{"mode":"cron","cron":"* * * * *"}}),
        ),
        (
            "ADD_STEP",
            json!({"id":"say","key":"say","name":"say","pieceName":CORE,"pieceVersion":"1.0.0",
                "actionName":"assert","config":{"value":"here"}}),
        ),
        (
            "ADD_EDGE",
            json!({"id":"say","from":"start","to":"say","port":"next"}),
        ),
        (
            "PUBLISH_WORKFLOW",
            json!({"publishedAt":"2026-01-01T00:00:00.000Z"}),
        ),
        ("SET_WORKFLOW_STATUS", json!({"status":"ENABLED"})),
    ];
    let actions = edits.map(|(kind, input)| Action::new(kind, input));
    let edit = "mutation($id:String!,$actions:[JSONObject!]!){mutateDocument(documentIdentifier:$id,actions:$actions){id}}";
    admin
        .ask(&a, edit, json!({"id":flow,"actions":actions}))
        .await?;
    let office = office().await?;
    let client = &office.app.runtime.client;
    let drive = ph_switchboard::sdk::system_models::DRIVE;
    let hub = client.create_named(drive, "Hub").await?.key();
    connect(
        admin,
        &a,
        &format!("{}/d/{}", office.url(), hub.document_id),
    )
    .await?;
    let file = client.drive(&hub).create(SPRINT, "Late", None).await?;
    let file = file.key().document_id;

    // Longer than a background server needs for all of this.
    sleep(Duration::from_secs(4)).await;
    ensure!(!admin.reads(&b, &file).await?);
    let duties = store.scan("runtime.duties", "", None, 8).await?;
    ensure!(duties.is_empty(), "{duties:?}");

    // The server with the link is not the one that gets the call.
    let last = Mutex::new(Value::Null);
    until("the link has no turn", async || {
        // A slow computer can miss a lease. The next call tries it again.
        let called = group.run_due(&b).await;
        *last.lock().unwrap() = called.unwrap_or_else(|error| json!(error.to_string()));
        admin.reads(&a, &file).await
    })
    .await
    .with_context(|| last.lock().unwrap().to_string())?;
    ensure!(group.ready(&a).await? == "OK");
    let runs = "query($id:String!){workflowRuntime{runs(workflowId:$id){status}}}";
    until("the schedule has no turn", async || {
        let calls = tokio::join!(group.run_due(&a), group.run_due(&b));
        *last.lock().unwrap() = json!(format!("{calls:?}"));
        let answer = admin.ask(&b, runs, json!({"id":flow})).await?;
        let runs = answer["workflowRuntime"]["runs"].as_array();
        let run = runs.and_then(|runs| runs.first());
        Ok(run.is_some_and(|run| run["status"] == "SUCCEEDED"))
    })
    .await
    .with_context(|| last.lock().unwrap().to_string())?;
    let duties = store.scan("runtime.duties", "", None, 8).await?;
    ensure!(duties.is_empty(), "{duties:?}");
    office.stop().await
}

/// The platform freezes a server for longer than its lease. Its next request
/// already sees what the others changed, and can write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_server_that_was_frozen_answers_its_next_request_with_everything_new() -> Result<()> {
    let group = Arc::new(Group::new().await?);
    let inside = group.folder.path().join("inside");
    std::fs::create_dir_all(&inside)?;
    AppKey::open_or_create(inside.join("app-key.der"))?;
    let other = group.inside(Role::All).await?;
    // Its own thread does everything, so that it can stand still.
    let (freeze, mut frozen) = tokio::sync::mpsc::channel::<std::sync::mpsc::Receiver<()>>(1);
    let (started, address) = tokio::sync::oneshot::channel();
    let thread = std::thread::Builder::new().stack_size(8 << 20);
    let thread = thread.spawn({
        let group = group.clone();
        move || -> Result<()> {
            let runtime = tokio::runtime::Builder::new_current_thread();
            let runtime = { runtime }.enable_all().build()?;
            runtime.block_on(async move {
                let server = group.inside(Role::Requests).await?;
                let _ = started.send(server.url());
                while let Some(end) = frozen.recv().await {
                    let _ = end.recv();
                }
                server.stop().await
            })
        }
    })?;
    let (here, there) = (address.await?, other.url());
    let (admin, reader) = (&group.admin, &group.reader);
    let id = admin.create(&there, SPRINT).await?;
    let user = json!({"id":id,"user":reader.address});
    let grant = "mutation($id:String!,$user:String!){grantDocumentPermission(documentId:$id,userAddress:$user,permission:READ){permission}}";
    let revoke = "mutation($id:String!,$user:String!){revokeDocumentPermission(documentId:$id,userAddress:$user)}";
    admin.ask(&there, grant, user.clone()).await?;
    ensure!(reader.reads(&here, &id).await?);

    let store = group.store().await?;
    let names = async || -> Result<Vec<String>> {
        let leases = store.leases("runtime/instance/requests-").await?;
        Ok(leases.into_iter().map(|lease| lease.name).collect())
    };
    let before = names().await?;
    let (thaw, end) = std::sync::mpsc::channel();
    freeze.send(end).await.ok().context("the server ended")?;
    sleep(Duration::from_millis(200)).await;
    admin.ask(&there, revoke, user).await?;
    let new = admin.create(&there, SPRINT).await?;
    until(
        "the lease of the frozen server is still there",
        async || {
            let now = store.now_ms().await?;
            let leases = store.leases("runtime/instance/requests-").await?;
            Ok(leases.iter().all(|lease| lease.expires_at_ms < now))
        },
    )
    .await?;
    let thaw = async {
        // The requests wait in the socket until the server goes on.
        sleep(Duration::from_millis(500)).await;
        thaw.send(())
    };
    let edit = Action::new("SET_GOAL", json!({"goal":"back"}));
    let edit = json!({"id":new,"actions":[edit]});
    let (_, read, seen, written) = tokio::join!(
        thaw,
        reader.reads(&here, &id),
        admin.reads(&here, &new),
        admin.ask(&here, EDIT, edit)
    );
    ensure!(!read?, "the removed permission still counts");
    ensure!(seen?, "the new document is missing");
    written?;
    let after = names().await?;
    let new = after.iter().filter(|name| !before.contains(name)).count();
    ensure!(new == 1, "{before:?} {after:?}");

    drop(freeze);
    let ended = tokio::task::spawn_blocking(move || thread.join());
    ended.await?.map_err(|_| anyhow::anyhow!("panic"))??;
    other.stop().await
}

/// How many requests this server got so far, with this one.
async fn requests(admin: &User, url: &str) -> Result<usize> {
    let bearer = admin
        .key
        .bearer(admin.address, "eip155", 1, now(), 3600, None)?;
    let request = admin.client.get(format!("{url}/metrics"));
    let request = request.header("authorization", bearer).send();
    let text = request.await?.error_for_status()?.text().await?;
    let mut lines = text.lines();
    let count = lines.find_map(|line| line.strip_prefix("powerhouse_http_requests_total "));
    Ok(count.context("no count of requests")?.parse()?)
}

/// The platform can end a server right after its answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn an_answer_comes_after_the_work_of_its_request() -> Result<()> {
    let group = Group::new().await?;
    let ((_reads, reads), _background) = tokio::try_join!(
        group.start_as("reads", "requests"),
        group.start_as("works", "background")
    )?;
    let (admin, store) = (&group.admin, group.store().await?);
    let sprint = admin.create(&reads, SPRINT).await?;
    let flow = pauses(admin, &reads).await?;
    for n in 0..3 {
        let (mut server, url) = group.start_as("ends", "requests").await?;
        let goal = json!(n.to_string());
        let edit = Action::new("SET_GOAL", json!({"goal":goal}));
        let input = json!({"id":sprint,"actions":[edit]});
        admin.ask(&url, EDIT, input).await?;
        server.kill().await?;
        // Nobody else had the time to do it.
        let rows = store.feed(0, 1000).await?;
        let done = rows
            .iter()
            .any(|row| row.payload["operation"]["action"]["input"]["goal"] == goal);
        ensure!(done, "the job of request {n} had not ended");

        let (mut server, url) = group.start_as("ends", "requests").await?;
        let run = fire(admin, &url, &flow).await?;
        server.kill().await?;
        until("nobody heard of the run", async || {
            let query = "query($run:String!){workflowRuntime{run(id:$run){status}}}";
            let answer = admin.ask(&reads, query, json!({"run":run})).await?;
            Ok(answer["workflowRuntime"]["run"]["status"] == "SUCCEEDED")
        })
        .await?;
    }
    Ok(())
}

/// A platform sends SIGTERM and waits for the answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "starts a temporary isolated PostgreSQL cluster using initdb and pg_ctl"]
async fn a_stop_during_20_requests_loses_none() -> Result<()> {
    let group = Group::new().await?;
    let inside = group.folder.path().join("inside");
    std::fs::create_dir_all(&inside)?;
    AppKey::open_or_create(inside.join("app-key.der"))?;
    let server = group.inside(Role::Requests).await?;
    let (url, admin) = (server.url(), &group.admin);
    let sprint = admin.create(&url, SPRINT).await?;
    let bearer = admin
        .key
        .bearer(admin.address, "eip155", 1, now(), 3600, None)?;
    let (go, went) = tokio::sync::watch::channel(false);
    let asked = (0..20).map(|n| {
        let edit = Action::new("SET_GOAL", json!({"goal":n.to_string()}));
        let body = json!({"query":EDIT,"variables":{"id":sprint,"actions":[edit]}}).to_string();
        let (first, rest) = body.split_at(body.len() / 2);
        let (first, rest) = (first.to_owned(), rest.to_owned());
        let mut went = went.clone();
        let rest = async move {
            let _ = went.wait_for(|went| *went).await;
            std::io::Result::Ok(rest)
        };
        // The server has the first half when the stop comes.
        let first = futures::stream::iter([std::io::Result::Ok(first)]);
        let body = futures::StreamExt::chain(first, futures::stream::once(rest));
        let request = admin.client.post(format!("{url}/graphql"));
        let request = request
            .header("authorization", &bearer)
            .header("content-type", "application/json");
        tokio::spawn(request.body(reqwest::Body::wrap_stream(body)).send())
    });
    let before = requests(admin, &url).await?;
    let asked: Vec<_> = asked.collect();
    let looks = AtomicUsize::new(0);
    until("the requests did not arrive", async || {
        let looks = looks.fetch_add(1, SeqCst) + 1;
        Ok(requests(admin, &url).await? >= before + looks + 20)
    })
    .await?;
    let stop = tokio::spawn(server.stop());
    sleep(Duration::from_millis(200)).await;
    go.send(true)?;
    let mut jobs = vec![];
    for reply in asked {
        let answer: Value = reply.await??.json().await?;
        let job = answer["data"]["mutateDocumentAsync"].as_str();
        jobs.push(job.with_context(|| answer.to_string())?.to_owned());
    }
    stop.await??;
    // No other server is there that could have ended them.
    let store = group.store().await?;
    let mut goals = std::collections::BTreeSet::new();
    for event in store.feed(0, 1000).await? {
        let goal = &event.payload["operation"]["action"]["input"]["goal"];
        goals.extend(goal.as_str().map(str::to_owned));
    }
    assert_eq!((jobs.len(), goals.len()), (20, 20));
    let leases = store.leases("runtime/instance/").await?;
    ensure!(leases.is_empty(), "{leases:?}");
    Ok(())
}
