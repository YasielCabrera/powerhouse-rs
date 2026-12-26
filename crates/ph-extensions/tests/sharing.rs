//! The exports of a package share one process, which ends when it is idle.
use anyhow::{Context, Result};
use ph_api::{Api, ApiBuilder, Host, Identity};
use ph_extensions::{NodeGraph, NodeOptions, NodeTask, Output, PackageEntry, SharedProcess, json};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest, VerifiedPackage};
use ph_sdk::Reactor;
use std::{sync::Arc, time::Duration};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    time::timeout,
};

const SOURCE: &str = r#"
import { connect } from "node:net";
import { randomUUID } from "node:crypto";
// The test sees the end of the process as the end of this connection.
const life = connect(PORT, "127.0.0.1");
life.unref();
await new Promise((resolve) => life.once("connect", resolve));
const process = randomUUID();
let slow = false;
const never = new Promise(() => {});
const actions = {
  id: () => process,
  wait: () => never,
  crash() {
    setTimeout(() => { throw new Error("broken"); });
    return never;
  },
  reject() {
    void (async () => { throw new Error("broken"); })();
    return never;
  },
  block() { for (;;); },
  timer() {
    setTimeout(() => {}, 4000);
    return process;
  },
  slow() {
    slow = true;
    return process;
  },
};
const graph = (name) => () => ({
  name,
  typeDefs: `type Query { ${name}(run: String!): String! }`,
  resolvers: { Query: { [name]: (_, { run }) => actions[run]() } },
  async onDisconnect() {
    if (!slow || name !== "a") return;
    life.write("x");
    await new Promise((resolve) => setTimeout(resolve, 1000));
  },
});
export const a = graph("a");
export const b = graph("b");
export const c = graph("c");
export const job = () => {};
"#;
const LIMIT: Duration = Duration::from_secs(20);

struct Package {
    _folder: tempfile::TempDir,
    package: Arc<VerifiedPackage>,
    process: Arc<SharedProcess>,
    processes: TcpListener,
    options: NodeOptions,
}
impl Package {
    async fn new(idle: Option<Duration>) -> Result<Self> {
        let processes = TcpListener::bind("127.0.0.1:0").await?;
        let folder = tempfile::tempdir()?;
        let root = folder.path().canonicalize()?;
        let port = processes.local_addr()?.port().to_string();
        std::fs::write(root.join("main.mjs"), SOURCE.replace("PORT", &port))?;
        let mut manifest = PackageManifest::new("@team/shared");
        manifest
            .artifacts
            .push(Artifact::capture(&root, "main.mjs")?);
        for export in ["a", "b", "c", "job"] {
            manifest.extensions.push(ExtensionEntry {
                kind: if export == "job" { "job" } else { "subgraph" }.into(),
                path: "main.mjs".into(),
                export: export.into(),
                options: json!({}),
            });
        }
        let file = root.join("approved.json");
        std::fs::write(&file, serde_json::to_vec(&manifest)?)?;
        let package = Arc::new(ph_packages::verify(&file)?);
        Ok(Self {
            _folder: folder,
            process: SharedProcess::new(&package),
            package,
            processes,
            options: NodeOptions {
                idle,
                timeout: Duration::from_secs(3),
                output: Output::Print,
                ..Default::default()
            },
        })
    }
    fn entry(&self, index: usize) -> Result<PackageEntry> {
        let entry = PackageEntry::approved(self.package.clone(), index)?;
        Ok(entry.shared(self.process.clone()))
    }
    async fn graphs(&self) -> Result<Graphs> {
        let mut api = ApiBuilder::new(Host::open(Reactor::memory(ph_examples::registry()?)?));
        let mut graphs = vec![];
        for index in 0..3 {
            let graph = NodeGraph::open(self.entry(index)?, self.options.clone()).await?;
            api = api.graph(graph.clone())?;
            graphs.push(graph);
        }
        Ok(Graphs {
            api: api.build()?,
            graphs,
        })
    }
    /// The connection of the next process.
    async fn started(&self) -> Result<TcpStream> {
        let started = timeout(LIMIT, self.processes.accept()).await;
        Ok(started.context("no process started")??.0)
    }
    async fn starts_no_more(&self) {
        let more = timeout(Duration::from_millis(50), self.processes.accept()).await;
        assert!(more.is_err(), "another process started");
    }
}
struct Graphs {
    api: Api,
    graphs: Vec<NodeGraph>,
}
impl Graphs {
    async fn ask(&self, graph: &str, run: &str) -> Result<String, String> {
        let query = format!("{{{graph}(run:{run:?})}}");
        let answer = self.api.execute(graph, Identity::default(), query).await;
        let answer = answer.map_err(|error| error.to_string())?;
        match answer.errors.first() {
            Some(error) => Err(error.message.clone()),
            None => Ok(answer.data.into_json().unwrap()[graph]
                .as_str()
                .unwrap()
                .to_owned()),
        }
    }
    async fn close(&self) -> Result<()> {
        for graph in &self.graphs {
            graph.close().await?;
        }
        Ok(())
    }
}
/// Wait until the process has ended.
async fn ended(process: &mut TcpStream) -> Result<()> {
    let end = timeout(LIMIT, process.read(&mut [0])).await;
    // Windows reports an ended process as a broken connection.
    assert!(matches!(
        end.context("the process still runs")?,
        Ok(0) | Err(_)
    ));
    Ok(())
}
async fn runs(process: &mut TcpStream) -> bool {
    let wait = Duration::from_millis(1);
    timeout(wait, process.read(&mut [0])).await.is_err()
}

#[tokio::test]
async fn an_export_that_crashes_stops_the_others_only_once() -> Result<()> {
    crashes("crash").await
}
#[tokio::test]
async fn an_export_with_a_lost_rejection_stops_the_others_only_once() -> Result<()> {
    crashes("reject").await
}
async fn crashes(how: &str) -> Result<()> {
    let package = Package::new(None).await?;
    let graphs = package.graphs().await?;
    let mut first = package.started().await?;
    package.starts_no_more().await;
    let id = graphs.ask("a", "id").await.unwrap();
    assert_eq!(graphs.ask("b", "id").await, Ok(id.clone()));

    // Nobody runs the call of the other export again, and nobody hides its end.
    let (crash, other) = tokio::join!(graphs.ask("a", how), graphs.ask("b", "wait"));
    assert!(
        crash
            .unwrap_err()
            .contains("the process of the package ended")
    );
    assert!(
        other
            .unwrap_err()
            .contains("the process of the package ended")
    );
    ended(&mut first).await?;

    let shared = graphs.ask("b", "id").await.unwrap();
    assert_ne!(shared, id);
    assert_eq!(graphs.ask("c", "id").await, Ok(shared.clone()));
    let mut second = package.started().await?;
    // The export that failed can only stop itself now.
    let alone = graphs.ask("a", "id").await.unwrap();
    assert_ne!(alone, shared);
    let mut third = package.started().await?;
    graphs.ask("a", how).await.unwrap_err();
    ended(&mut third).await?;
    assert!(runs(&mut second).await);
    assert_eq!(graphs.ask("b", "id").await, Ok(shared));
    graphs.close().await?;
    ended(&mut second).await
}

#[tokio::test]
async fn an_export_that_blocks_the_process_stops_the_others_only_once() -> Result<()> {
    let package = Package::new(None).await?;
    let graphs = package.graphs().await?;
    let mut first = package.started().await?;
    let error = graphs.ask("a", "block").await.unwrap_err();
    assert!(error.contains("did not answer in 3 seconds"), "{error}");
    ended(&mut first).await?;
    // Nobody can see whose code it was.
    let mut ids = vec![];
    for graph in ["a", "b", "c"] {
        ids.push(graphs.ask(graph, "id").await.unwrap());
        package.started().await?;
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 3);
    graphs.close().await
}

#[tokio::test]
async fn an_unused_process_ends_and_the_next_call_starts_it() -> Result<()> {
    let package = Package::new(Some(Duration::from_secs(2))).await?;
    let graphs = package.graphs().await?;
    let mut first = package.started().await?;
    let id = graphs.ask("a", "id").await.unwrap();
    ended(&mut first).await?;
    package.starts_no_more().await;

    let (a, b) = tokio::join!(graphs.ask("a", "id"), graphs.ask("b", "id"));
    assert_eq!(a, b);
    assert_ne!(a, Ok(id));
    let mut second = package.started().await?;
    package.starts_no_more().await;
    // A timer of the package is work.
    let before = std::time::Instant::now();
    graphs.ask("a", "timer").await.unwrap();
    ended(&mut second).await?;
    assert!(before.elapsed() > Duration::from_secs(4));
    graphs.close().await
}

#[tokio::test]
async fn a_process_with_a_job_or_a_call_does_not_end() -> Result<()> {
    let mut package = Package::new(Some(Duration::from_secs(2))).await?;
    package.options.timeout = Duration::from_secs(4);
    let graphs = package.graphs().await?;
    let mut first = package.started().await?;
    let error = graphs.ask("a", "wait").await.unwrap_err();
    assert!(error.contains("did not answer in 4 seconds"), "{error}");
    ended(&mut first).await?;

    let job = NodeTask::open(package.entry(3)?, package.options.clone()).await?;
    let mut second = package.started().await?;
    let id = graphs.ask("b", "id").await.unwrap();
    tokio::time::sleep(Duration::from_millis(4500)).await;
    assert!(runs(&mut second).await);
    assert_eq!(graphs.ask("b", "id").await, Ok(id));
    package.starts_no_more().await;
    job.node().close().await?;
    ended(&mut second).await?;
    graphs.close().await
}

#[tokio::test]
async fn a_new_process_waits_for_the_cleanup_of_the_old_one() -> Result<()> {
    let package = Package::new(Some(Duration::from_secs(2))).await?;
    let graphs = package.graphs().await?;
    let mut first = package.started().await?;
    let id = graphs.ask("a", "slow").await.unwrap();
    let cleans = timeout(LIMIT, first.read(&mut [0])).await;
    assert_eq!(cleans.context("the process does not end")??, 1);
    assert_ne!(graphs.ask("b", "id").await, Ok(id));
    assert!(!runs(&mut first).await, "two processes ran at once");
    graphs.close().await
}
