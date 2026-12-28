//! The processes of packages: when they start, what they share and when they
//! end.
use crate::probe;
use anyhow::Result;
use ph_packages::{Artifact, ExtensionEntry, NodeTree, PackageManifest};
use ph_switchboard::{Config, Switchboard};
use probe::{Probe, lines, until};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

const EXPORTS: usize = 6;

/// A package with its own dependencies and several subgraphs.
fn package(folder: &Path) -> Result<PathBuf> {
    let mut code = String::new();
    for n in 0..EXPORTS {
        code += &format!(
            "export const g{n} = {{ name: 'g{n}', typeDefs: 'type Query {{ g{n}: Int! }}', resolvers: {{ Query: {{ g{n}: () => {n} }} }} }};\n"
        );
    }
    package_of(folder, &code, EXPORTS)
}
/// The code has the subgraphs `g0`, `g1` and so on.
fn package_of(folder: &Path, code: &str, exports: usize) -> Result<PathBuf> {
    std::fs::create_dir_all(folder.join("node_modules/library"))?;
    std::fs::write(folder.join("node_modules/library/index.js"), "export {}")?;
    std::fs::write(folder.join("graphs.mjs"), code)?;
    std::fs::write(folder.join("package.json"), "{\"type\":\"module\"}")?;
    std::fs::write(folder.join("package-lock.json"), "{}")?;
    let mut manifest = PackageManifest::new("large");
    manifest.format_version = 2;
    manifest.node_tree = Some(NodeTree::capture(folder)?);
    for file in ["graphs.mjs", "package.json", "package-lock.json"] {
        manifest.artifacts.push(Artifact::capture(folder, file)?);
    }
    for n in 0..exports {
        manifest.extensions.push(ExtensionEntry {
            kind: "subgraph".into(),
            path: "graphs.mjs".into(),
            export: format!("g{n}"),
            options: json!({}),
        });
    }
    let file = folder.join("approved.json");
    std::fs::write(&file, serde_json::to_vec(&manifest)?)?;
    Ok(file)
}
fn config(package: PathBuf) -> Config {
    let mut config = Config::default();
    config.node.memory = true;
    config.node.packages = vec![package];
    config.server.port = 0;
    config
}
async fn ask(server: &Switchboard, query: &str) -> Result<Value> {
    let request = reqwest::Client::new().post(format!("{}/graphql", server.url()));
    let answer = request.json(&json!({"query":query})).send().await?;
    Ok(answer.json().await?)
}

#[tokio::test]
async fn a_server_checks_the_dependencies_of_a_package_once() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let package = package(&folder.path().canonicalize()?)?;
    let server = Switchboard::start(config(package)).await?;
    let answer = ask(&server, "{g0 g5}").await?;
    assert_eq!(answer["data"], json!({"g0":0,"g5":5}), "{answer}");
    assert_eq!(server.app.runtime.packages[0].checks(), 1);
    server.stop().await
}

/// Four subgraphs that tell when their end begins.
const ENDS: &str = r#"
import { appendFileSync } from "node:fs";
import { join } from "node:path";
const tell = (word) =>
  appendFileSync(join(import.meta.dirname, "ends.txt"), JSON.stringify(word) + "\n");
let ending = 0;
let all;
const together = new Promise((resolve) => (all = resolve));
const graph = (name) => ({
  name,
  typeDefs: `type Query { ${name}: Int }`,
  resolvers: { Query: { [name]: () => 1 } },
  async onDisconnect() {
    tell("begin");
    if (++ending === 4) all();
    await END;
    tell("end");
  },
});
export const g0 = graph("g0");
export const g1 = graph("g1");
export const g2 = graph("g2");
export const g3 = graph("g3");
"#;

#[tokio::test]
async fn the_exports_of_a_package_end_at_the_same_time() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let folder = folder.path().canonicalize()?;
    // Each one waits for the end of all others to begin.
    let package = package_of(&folder, &ENDS.replace("END;", "together;"), 4)?;
    let server = Switchboard::start(config(package)).await?;
    server.stop().await?;
    let told = lines(&folder.join("ends.txt"));
    let count = |word: &str| told.iter().filter(|line| *line == word).count();
    assert_eq!((count("begin"), count("end")), (4, 4));
    Ok(())
}

#[tokio::test]
async fn exports_that_never_end_do_not_keep_the_store() -> Result<()> {
    let home = tempfile::tempdir()?;
    let folder = home.path().canonicalize()?;
    let never = ENDS.replace("END;", "new Promise(() => {});");
    let mut config = config(package_of(&folder, &never, 4)?);
    config.node.memory = false;
    config.node.data_dir = home.path().join("data");
    config.server.lease_wait_ms = Some(0);
    let server = Switchboard::start(config.clone()).await?;
    assert!(server.stop().await.is_err());
    let told = lines(&folder.join("ends.txt"));
    assert_eq!(told, ["begin"; 4]);
    // The lease is free, so the next server does not wait for it.
    config.node.packages.clear();
    Switchboard::start(config).await?.stop().await
}

const WORK: &str = r#"
import { appendFileSync } from "node:fs";
import { join } from "node:path";
const tell = (word: string) =>
  appendFileSync(join(import.meta.dirname, "work.txt"), JSON.stringify(word) + "\n");
const crash = (name: string) => ({
  name,
  typeDefs: `type Query { ${name}: Int }`,
  resolvers: { Query: { [name]: () => process.exit(3) } },
});
export const Crash = crash("crash");
export const Other = crash("other");
export const processorFactory = () => () => [
  {
    filter: {},
    processor: {
      async onOperations(operations: any[]) {
        const types = operations.map((item) => item.context.documentType);
        if (!types.includes("lab/sprint")) return;
        tell("start");
        await new Promise((resolve) => setTimeout(resolve, 1500));
        tell("done");
      },
      async onDisconnect() {},
    },
  },
];
"#;

/// The work of a processor is not lost with the process of its package.
#[tokio::test]
async fn a_processor_gets_its_operations_again_after_each_crash_of_a_subgraph() -> Result<()> {
    let mut probe = Probe::new()?;
    probe.settings["node"]["drives"] = json!([{"slug": "work", "name": "Work"}]);
    let exports = [
        ("subgraph", "Crash"),
        ("subgraph", "Other"),
        ("processor", "processorFactory"),
    ];
    probe.env("NO_COLOR", "1");
    probe.package_of("@team/work", WORK, &exports)?;
    let server = probe.start()?;
    let file = probe.path("-team-work").join("work.txt");
    let told = |word: &str| lines(&file).iter().filter(|line| *line == word).count();
    let query = r#"mutation{Sprint{createDocument(name:"Team",parentIdentifier:"work"){id}}}"#;
    let created = server.post(query, &[]).await?;
    assert!(created["errors"].is_null(), "{created}");
    until("the processor got nothing", || told("start") == 1).await?;
    let answer = server.post("{crash}", &[]).await?;
    let message = answer["errors"][0]["message"].as_str();
    let expected = "the process of the package ended: exit code 3";
    assert_eq!(message, Some(expected), "{answer}");
    // A second one is no fault of the processor either, so it does not stop.
    until("the processor got nothing again", || told("start") == 2).await?;
    let answer = server.post("{other}", &[]).await?;
    assert!(!answer["errors"].is_null(), "{answer}");
    until("the operations are lost", || told("done") == 1).await?;
    assert_eq!(told("start"), 3);
    let log = server.log();
    // The processor can report the same end before the package does.
    let named = r#"package="@team/work" extension="Crash""#;
    let told = |line: &str| line.contains(expected) && line.contains(named);
    assert!(log.lines().any(told), "{log}");
    server.stop()
}
