//! What the companion adds to a server without processes, and how a process in
//! it ends.
use crate::support::{Place, package, root};
use anyhow::{Context, Result, ensure};
use ph_api::{ApiBuilder, Host, Identity};
use ph_extensions::{
    Node, NodeGraph, NodeOptions, Value,
    isolate::{Companion, IsolateCode, IsolateEvents, IsolateHost, IsolatePort, Isolates},
    json,
};
use ph_packages::Runs;
use ph_sdk::Reactor;
use ph_store::{MemoryStore, Store};
use std::{path::Path, sync::Arc, time::Duration};

/// `document` comes from the library of the package, so the program needs that
/// library, too.
const SHELL: &str = r#"
import { execFileSync, spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { parse } from "graphql";
const typeDefs = parse(`type Query {
  shell: String!
  secret: String
  long(size: Int!): String!
  exit(status: Int!): Int
  leave(file: String!): Boolean
}`);
export const Shell = {
  name: "shell",
  typeDefs,
  resolvers: {
    Query: {
      shell: () => execFileSync(process.execPath, ["-p", "6 * 7"]).toString().trim(),
      secret: () => process.env.PH_EXTENSION_HOST_TOKEN ?? process.env.OWN,
      long: (_, { size }) => "x".repeat(size),
      exit: (_, { status }) => process.exit(status),
      async leave(_, { file }) {
        const code = `setInterval(() => require("node:fs").appendFileSync(${JSON.stringify(file)}, "."), 10)`;
        spawn(process.execPath, ["-e", code], { stdio: "ignore" });
        while (!existsSync(file)) await new Promise((done) => setTimeout(done, 10));
        return true;
      },
    },
  },
};
"#;

fn options() -> NodeOptions {
    NodeOptions {
        project_root: root(),
        output: ph_extensions::Output::Print,
        environment: [("OWN".into(), "mine".into())].into(),
        ..Default::default()
    }
}
async fn ask(graph: &NodeGraph, query: &str) -> Result<Value> {
    let host = Host::open(Reactor::memory(ph_examples::registry()?)?);
    let api = ApiBuilder::new(host).graph(graph.clone())?.build()?;
    let answer = api.execute("shell", Identity::default(), query).await?;
    if let Some(error) = answer.errors.first() {
        anyhow::bail!("{}", error.message);
    }
    Ok(answer.data.into_json()?)
}
async fn shell(folder: &Path) -> Result<NodeGraph> {
    let path = folder.join("package.mjs");
    std::fs::write(&path, SHELL)?;
    let path = path.to_str().context("a path")?;
    let entry = Place::Companion.entry(path, "Shell", "subgraph", json!({}))?;
    NodeGraph::open(entry, options()).await
}

#[tokio::test]
async fn code_that_needs_node_works_and_starts_again_after_its_end() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let graph = shell(folder.path()).await?;
    ensure!(ask(&graph, "{shell secret}").await? == json!({"shell":"42","secret":"mine"}));
    let long = ask(&graph, "{long(size: 3000000)}").await?;
    ensure!(long["long"].as_str().map(str::len) == Some(3_000_000));
    let error = ask(&graph, "{exit(status: 7)}").await.unwrap_err();
    ensure!(error.to_string().contains("exit code 7"), "{error:#}");
    ensure!(ask(&graph, "{shell}").await? == json!({"shell":"42"}));
    // An answer that is too large ends the process, as on each other host.
    let error = ask(&graph, "{long(size: 9000000)}").await.unwrap_err();
    ensure!(error.to_string().contains("response limit"), "{error:#}");
    ensure!(ask(&graph, "{shell}").await? == json!({"shell":"42"}));
    graph.close().await
}

/// Otherwise it would work beside the next try of its call.
#[tokio::test]
async fn what_the_code_has_started_ends_with_it() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let graph = shell(folder.path()).await?;
    let file = folder.path().join("output");
    let query = format!("{{leave(file: {:?})}}", file.to_str().context("a path")?);
    ask(&graph, &query).await?;
    graph.close().await?;
    let size = || anyhow::Ok(std::fs::metadata(&file)?.len());
    let limit = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let before = size()?;
        tokio::time::sleep(Duration::from_millis(300)).await;
        if size()? == before {
            return Ok(());
        }
        ensure!(tokio::time::Instant::now() < limit, "it still works");
    }
}

pub struct Never;
impl Isolates for Never {
    fn open(&self, _: Arc<IsolateCode>, _: IsolateEvents) -> Result<Arc<dyn IsolatePort>> {
        anyhow::bail!("nothing may start here")
    }
}
#[tokio::test]
async fn without_a_companion_the_error_names_the_setting() -> Result<()> {
    for (code, runs, companion, reason) in [
        (
            "import 'node:sqlite';",
            Runs::Isolate,
            Companion::Off,
            "node:sqlite",
        ),
        ("export {};", Runs::Node, Companion::Off, "Node"),
        ("export {};", Runs::Node, Companion::Missing, "Node"),
    ] {
        let files = [("entry.js".to_owned(), code.to_owned())];
        let entry = package(files.into(), runs, "Test", "piece", json!({}))?;
        let host = IsolateHost::new(Arc::new(Never), companion, Arc::new(MemoryStore::default()));
        host.begin();
        let error = Node::open(entry.on(host), options()).await.err();
        let error = error.context("it is refused")?.to_string();
        let text = format!("needs {reason}, which an isolate does not have");
        ensure!(error.contains(&text), "{error}");
        ensure!(error.contains("extensions.companion"), "{error}");
    }
    Ok(())
}

/// A companion that nobody can reach.
pub struct Away;
impl Isolates for Away {
    fn open(&self, _: Arc<IsolateCode>, events: IsolateEvents) -> Result<Arc<dyn IsolatePort>> {
        events.away("no companion: it sleeps");
        Ok(Arc::new(Away))
    }
}
impl IsolatePort for Away {
    fn request(&self, _: u64, _: &str) {}
    fn answer(&self, _: u64, _: &str) {}
    fn cancel(&self, _: u64) {}
    fn close(&self) {}
}
/// Otherwise the package would stay out for half an hour after the repair.
#[tokio::test]
async fn a_companion_that_is_away_is_not_a_failure_of_the_package() -> Result<()> {
    let files = [("entry.js".to_owned(), "export {};".to_owned())];
    let entry = package(files.into(), Runs::Node, "Test", "subgraph", json!({}))?;
    let store = Arc::new(MemoryStore::default());
    let companion = Companion::On(Arc::new(Away));
    let host = IsolateHost::new(Arc::new(Never), companion, store.clone());
    host.begin();
    let error = Node::open(entry.on(host), options()).await.err();
    let error = format!("{:#}", error.context("nobody answers")?);
    ensure!(error.contains("no companion: it sleeps"), "{error}");
    let known = store.scan("extensions.descriptions", "", None, 1).await?;
    let failures = &known.first().context("a record")?.value["known"]["failed"]["failures"];
    ensure!(*failures == json!(0), "{known:?}");
    Ok(())
}
