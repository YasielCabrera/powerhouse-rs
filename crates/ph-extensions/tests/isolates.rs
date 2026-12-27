//! What an isolate can do, and how it ends.
use crate::support::{Place, on_each_host, package, root};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures::StreamExt;
use ph_api::{ApiBuilder, Host, Identity};
use ph_extensions::{
    ByteStream, Node, NodeGraph, NodeOptions, NodeTask, Value,
    isolate::{Companion, IsolateCode, IsolateEvents, IsolateHost, IsolatePort, Isolates},
    json,
};
use ph_packages::Runs;
use ph_rt::{
    duty::{Budget, Duty, Next},
    time::SystemTime,
};
use ph_sdk::Reactor;
use ph_store::MemoryStore;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
#[cfg(not(windows))]
use {
    ph_extensions::{PackageEntry, isolate::StartsLater},
    ph_store::Store,
};

on_each_host! {
    routes_stream_in_both_directions,
    a_call_that_never_ends_does_not_stop_the_next_one,
    a_job_waits_for_its_next_time_also_after_a_restart,
    a_job_that_takes_too_long_does_nothing_afterwards,
}

fn write(source: &str) -> Result<(tempfile::TempDir, String)> {
    let folder = tempfile::tempdir()?;
    let path = folder.path().join("package.mjs");
    std::fs::write(&path, source)?;
    Ok((folder, path.to_str().context("a path")?.to_owned()))
}
fn options(timeout: Duration) -> NodeOptions {
    NodeOptions {
        project_root: root(),
        output: ph_extensions::Output::Print,
        timeout,
        ..Default::default()
    }
}
fn host() -> Result<Host> {
    Ok(Host::open(Reactor::memory(ph_examples::registry()?)?))
}
async fn answer(graph: &NodeGraph, host: &Host, query: &str) -> Result<Value> {
    let api = ApiBuilder::new(host.clone())
        .graph(graph.clone())?
        .build()?;
    let answer = api.execute("test", Identity::default(), query).await?;
    if let Some(error) = answer.errors.first() {
        anyhow::bail!("{}", error.message);
    }
    Ok(answer.data.into_json()?)
}

/// The second run of a job fails.
const JOB: &str = r#"
let runs = 0;
export const Clean = {
  name: "clean",
  run(config) {
    if (runs++ || config.fails) throw Error("the job ran again");
  },
};
"#;

async fn a_job_waits_for_its_next_time_also_after_a_restart(place: Place) -> Result<()> {
    let (_folder, path) = write(JOB)?;
    let hour = 60 * 60 * 1000;
    let store = Arc::new(MemoryStore::default());
    let open = async |options: Value| {
        let entry = place.entry(&path, "Clean", "job", options)?;
        let job = NodeTask::open(entry, self::options(Duration::from_secs(10))).await?;
        anyhow::Ok(job.kept_in(store.clone()))
    };
    let pass = async |job: &NodeTask| job.pass(&Budget::new(1, 1)).await;
    let within = |next: Next, millis: u64| -> Result<()> {
        let at = next.at().context("a time")?;
        let rest = at.duration_since(SystemTime::now())?;
        ensure!(rest <= Duration::from_millis(millis), "{rest:?}");
        ensure!(rest > Duration::from_millis(millis / 2), "{rest:?}");
        Ok(())
    };
    let job = open(json!({"intervalMs":hour})).await?;
    within(pass(&job).await?, hour)?;
    // The host can come too early.
    within(pass(&job).await?, hour)?;
    job.node().close().await?;
    let job = open(json!({"intervalMs":hour,"fails":true})).await?;
    within(pass(&job).await?, hour)?;
    job.node().close().await?;
    // A shorter interval counts at once.
    let job = open(json!({"intervalMs":hour / 4,"fails":true})).await?;
    within(pass(&job).await?, hour / 4)?;
    job.node().close().await?;
    // This one comes back so soon that nobody keeps its time.
    let job = open(json!({"intervalMs":1000,"fails":true})).await?;
    let error = pass(&job).await.err().context("the job ran")?.to_string();
    ensure!(error.contains("the job ran again"), "{error}");
    job.node().close().await
}

const BUSY: &str = r#"
import { appendFile } from "node:fs/promises";
export const Busy = {
  name: "busy",
  async run({ output }) {
    for (;;) {
      await appendFile(output, ".");
      await new Promise((done) => setTimeout(done, 20));
    }
  },
};
"#;
/// Otherwise it would work beside its next try.
async fn a_job_that_takes_too_long_does_nothing_afterwards(place: Place) -> Result<()> {
    let (folder, path) = write(BUSY)?;
    let output = folder.path().join("output");
    let work = || anyhow::Ok(std::fs::metadata(&output)?.len());
    let entry = place.entry(&path, "Busy", "job", json!({"output":output}))?;
    let job = NodeTask::open(entry, options(Duration::from_secs(1))).await?;
    ensure!(job.pass(&Budget::new(1, 1)).await.is_err());
    tokio::time::sleep(Duration::from_secs(1)).await;
    let before = work()?;
    ensure!(before > 1, "{before}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    ensure!(work()? == before, "it goes on");
    job.node().close().await
}

const ROUTES: &str = r#"
export const Routes = async ({ http }) => {
  http.post("web/:id", { body: "stream" }, async (request, { params }) =>
    new Response(request.body, {
      status: 201,
      headers: { "x-id": params.id, "set-cookie": "a=1" },
    }));
  http.nodeRoute({ method: "POST", path: "node", handler: async (request, response) => {
    let length = 0;
    for await (const chunk of request) length += chunk.length;
    response.writeHead(202, { "content-type": "text/plain" });
    response.write("got ");
    response.end(String(length));
  } });
  await http.webhooks.register({ name: "inbox", onRequest: async ({ raw }) =>
    ({ status: 200, body: Buffer.from(raw).toString("utf8").toUpperCase() }) });
  return { name: "test", sdl: "type Query { a: Int }", resolvers: { Query: { a: () => 1 } } };
};
"#;
async fn routes_stream_in_both_directions(place: Place) -> Result<()> {
    let (_folder, path) = write(ROUTES)?;
    let entry = place.entry(&path, "Routes", "subgraph", json!({}))?;
    let graph = NodeGraph::open(entry, options(Duration::from_secs(10))).await?;
    let node: Node = graph.node();
    ensure!(node.description()["http"]["hooks"] == json!(["inbox"]));
    let host = host()?;
    let send = |index: usize, parts: Vec<Vec<u8>>| {
        let body: ByteStream =
            futures::stream::iter(parts.into_iter().map(|p| Ok(p.into()))).boxed();
        let request = json!({"index":index,"verb":"POST","path":"/x","url":"http://localhost/x",
            "headers":{"content-type":"text/plain"},"params":{"id":"7"},"body":"","transport":"http"});
        node.stream_http(
            host.request(Identity::default()),
            request,
            false,
            Some(body),
        )
    };
    // More than one message in each direction.
    let parts = vec![vec![b'a'; 200_000], vec![b'b'; 5]];
    let mut reply = send(0, parts.clone()).await?;
    ensure!(reply.head["status"] == 201, "{}", reply.head);
    ensure!(
        reply.head["headers"]
            .to_string()
            .contains(r#"["x-id","7"]"#)
    );
    let mut body = vec![];
    while let Some(chunk) = reply.body.next().await {
        body.extend_from_slice(&chunk?);
    }
    ensure!(body == parts.concat(), "{} bytes", body.len());
    let mut reply = send(1, parts).await?;
    ensure!(reply.head["status"] == 202, "{}", reply.head);
    let mut body = vec![];
    while let Some(chunk) = reply.body.next().await {
        body.extend_from_slice(&chunk?);
    }
    ensure!(
        body == b"got 200005",
        "{:?}",
        String::from_utf8_lossy(&body)
    );
    let input = json!({"name":"inbox","input":{"raw":STANDARD.encode("hey")}});
    let hook = node
        .handle_http(&host.request(Identity::default()), "webhook", input, false)
        .await?;
    ensure!(hook["body"] == "HEY", "{hook}");
    node.close().await
}

/// `count` shows whether the code started again.
const COUNT: &str = r#"
let count = 0;
export const Count = () => ({
  name: "test",
  sdl: "type Query { count: Int! wait: Int! } type Subscription { counts: Int! }",
  resolvers: {
    Query: { count: () => ++count, wait: () => new Promise(() => {}) },
    Subscription: { counts: { async *subscribe() { for (;;) yield { counts: ++count }; } } },
  },
});
"#;
async fn a_call_that_never_ends_does_not_stop_the_next_one(place: Place) -> Result<()> {
    let (_folder, path) = write(COUNT)?;
    let entry = place.entry(&path, "Count", "subgraph", json!({}))?;
    let graph = NodeGraph::open(entry, options(Duration::from_millis(1500))).await?;
    let host = host()?;
    let (waits, counts) = tokio::join!(answer(&graph, &host, "{wait}"), async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        answer(&graph, &host, "{count}").await
    });
    ensure!(counts? == json!({"count":1}));
    let error = waits.unwrap_err().to_string();
    ensure!(error.ends_with("did not answer in 1.5 seconds"), "{error}");
    ensure!(answer(&graph, &host, "{count}").await? == json!({"count":2}));
    graph.close().await
}

#[cfg(not(windows))]
#[tokio::test]
async fn a_new_isolate_opens_the_export_again() -> Result<()> {
    let (_folder, path) = write(COUNT)?;
    let entry = Place::Isolate.entry(&path, "Count", "subgraph", json!({}))?;
    let limit = options(Duration::from_secs(10));
    let graph = NodeGraph::open(entry.clone(), limit.clone()).await?;
    let host = host()?;
    ensure!(answer(&graph, &host, "{count}").await? == json!({"count":1}));
    let api = ApiBuilder::new(host.clone())
        .graph(graph.clone())?
        .build()?;
    let query = "subscription { counts }";
    let mut counts = api.subscribe("test", Identity::default(), query).await?;
    let event = counts.next().await.context("an event")?;
    ensure!(event.data.into_json()? == json!({"counts":2}));
    // The program of the server starts again. It uses the same isolate, which
    // does not know the old session any more. To the old one this looks as if
    // the platform had replaced the isolate.
    let next = NodeGraph::open(entry, limit).await?;
    answer(&next, &host, "{count}").await?;
    for _ in 0..3 {
        answer(&graph, &host, "{count}").await?;
        answer(&next, &host, "{count}").await?;
    }
    // Its state was in the isolate, so the client has to know that it ended.
    let mut errors = vec![];
    while let Some(event) = counts.next().await {
        errors.extend(event.errors);
    }
    ensure!(errors.len() == 1, "{errors:?}");
    graph.close().await?;
    answer(&next, &host, "{count}").await?;
    next.close().await
}

#[cfg(not(windows))]
#[tokio::test]
async fn an_export_starts_from_its_description_before_isolates_can_run() -> Result<()> {
    let (_folder, path) = write(COUNT)?;
    let limit = options(Duration::from_secs(10));
    let host = host()?;
    let isolate = |path: &str| {
        let store = host.reactor.store().clone();
        Place::Isolate.isolate(path, "Count", "subgraph", json!({}), store)
    };
    let (entry, isolates) = isolate(&path)?;
    let open = |entry: PackageEntry| NodeGraph::open_with(entry, limit.clone(), Some(host.clone()));
    let error = open(entry.clone()).await.err().context("it cannot run")?;
    ensure!(error.is::<StartsLater>(), "{error:#}");
    isolates.begin();
    open(entry).await?.close().await?;
    // Another start of the server has the store, and no isolate yet.
    let (entry, isolates) = isolate(&path)?;
    let graph = open(entry).await?;
    isolates.begin();
    answer(&graph, &host, "{count}").await?;
    graph.close().await?;
    // Other code describes itself again.
    let (_folder, path) = write(&COUNT.replace("count: Int!", "count: Int"))?;
    let (entry, _) = isolate(&path)?;
    let error = open(entry).await.err().context("it is unknown")?;
    ensure!(error.is::<StartsLater>(), "{error:#}");
    Ok(())
}

#[cfg(not(windows))]
#[tokio::test]
async fn an_export_that_failed_waits_for_its_next_try() -> Result<()> {
    let limit = options(Duration::from_secs(10));
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let (_folder, path) = write(r#"throw Error("no luck");"#)?;
    let (entry, isolates) =
        Place::Isolate.isolate(&path, "Count", "subgraph", json!({}), store.clone())?;
    isolates.begin();
    let open = async |entry: PackageEntry| {
        let error = NodeGraph::open(entry, limit.clone()).await.err();
        error.context("it cannot run")
    };
    ensure!(open(entry).await?.to_string().contains("no luck"));
    // The next start knows the reason and need not wait for the code.
    let again = || Place::Isolate.isolate(&path, "Count", "subgraph", json!({}), store.clone());
    let error = open(again()?.0).await?.to_string();
    ensure!(
        error.contains("no luck") && error.contains("tries it again"),
        "{error}"
    );
    // Then its time has come.
    let known = "extensions.descriptions";
    for entry in store.scan(known, "", None, 10).await? {
        let mut value = entry.value;
        ensure!(value["known"]["failed"]["failures"] == 1, "{value}");
        value["known"]["failed"]["until"] = json!(0);
        let mut batch = ph_store::Commit::default();
        batch.put(known, &entry.key, value);
        store.commit(batch).await?;
    }
    let error = open(again()?.0).await?;
    ensure!(error.is::<StartsLater>(), "{error:#}");
    Ok(())
}

#[cfg(not(windows))]
#[tokio::test]
async fn code_that_needs_node_is_refused_with_its_reason() -> Result<()> {
    let source = "import { spawn } from 'node:child_process'; export const Shell = () => spawn;";
    let (_folder, path) = write(source)?;
    for (kind, options, reason) in [
        ("subgraph", json!({}), "needs node:child_process"),
        ("plugin", json!({}), "Set extensions.companion to true"),
        ("subgraph", json!({"database":"memory"}), "needs a database"),
    ] {
        let entry = Place::Isolate.entry(&path, "Shell", kind, options)?;
        let error = Node::open(entry, Default::default()).await.err();
        let error = error.context("it is refused")?.to_string();
        ensure!(error.contains(reason), "{error}");
    }
    Ok(())
}

/// A platform that is a part of the test. It keeps the requests, and the test
/// sends what code would send.
#[derive(Default)]
struct Platform {
    events: Mutex<Option<Arc<IsolateEvents>>>,
    requests: Mutex<Vec<(u64, Value)>>,
}
impl Platform {
    fn events(&self) -> Arc<IsolateEvents> {
        self.events.lock().unwrap().clone().unwrap()
    }
    /// The number of the request that resolves this field.
    async fn resolving(&self, field: &str) -> u64 {
        loop {
            let requests = self.requests.lock().unwrap().clone();
            let found = requests
                .iter()
                .find(|(_, request)| request["field"]["field"] == field);
            if let Some((id, _)) = found {
                return *id;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}
struct Shared(Arc<Platform>);
impl Isolates for Shared {
    fn open(&self, _: Arc<IsolateCode>, events: IsolateEvents) -> Result<Arc<dyn IsolatePort>> {
        *self.0.events.lock().unwrap() = Some(Arc::new(events));
        Ok(Arc::new(Self(self.0.clone())))
    }
}
impl IsolatePort for Shared {
    fn request(&self, id: u64, text: &str) {
        let request = serde_json::from_str::<Value>(text).unwrap()["request"].take();
        if request["method"] == "open" {
            let value = json!({"name":"test","fields":["Query.a","Query.b"],
                "sdl":"type Query { a: Int b: Int }"});
            let answer = json!({"id":id,"value":value}).to_string();
            self.0.events().receive(id, &answer);
        }
        self.0.requests.lock().unwrap().push((id, request));
    }
    fn answer(&self, _: u64, _: &str) {}
    fn cancel(&self, _: u64) {}
    fn close(&self) {}
}

#[tokio::test]
async fn a_request_can_only_use_its_own_rights() -> Result<()> {
    let platform = Arc::new(Platform::default());
    let files = [("entry.js".to_owned(), "export {};".to_owned())];
    let entry = package(files.into(), Runs::Isolate, "Test", "subgraph", json!({}))?;
    let isolates = IsolateHost::new(
        Arc::new(Shared(platform.clone())),
        Companion::Off,
        Arc::new(ph_store::MemoryStore::default()),
    );
    isolates.begin();
    let graph = NodeGraph::open(entry.on(isolates), options(Duration::from_secs(10))).await?;
    let host = host()?;
    let work = async {
        let (a, b) = (platform.resolving("a").await, platform.resolving("b").await);
        let events = platform.events();
        let call = |own: u64, named: u64| {
            let call = json!({"id":named,"call":named,"method":"find","args":{}});
            events.call(own, &call.to_string())
        };
        ensure!(call(a, b).is_err() && call(b, a).is_err() && call(a, 999).is_err());
        ensure!(call(a, a)? == a);
        events.receive(a, &json!({"id":a,"value":1}).to_string());
        // Its answer has ended the request.
        ensure!(call(a, a).is_err());
        // Nor can it answer for another one, which ends all of its requests.
        events.receive(a, &json!({"id":b,"value":2}).to_string());
        Ok(())
    };
    let (answers, checked) = tokio::join!(answer(&graph, &host, "{a b}"), work);
    checked?;
    let error = answers.err().context("the isolate ended")?.to_string();
    ensure!(error.contains("invalid extension response"), "{error}");
    Ok(())
}
