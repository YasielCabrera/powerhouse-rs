//! Measure the Node processes of packages: their memory, the start of a server
//! and the start of processes that ended. It needs `ps` and `kill`.
//!
//!     cargo run --release -p ph-switchboard --example package_processes -- memory 10
//!     cargo run --release -p ph-switchboard --example package_processes -- start
//!
//! `memory` starts packages with a model, a subgraph and a processor. With a
//! second number, the idle time in seconds, they have no processor, because
//! that needs its process all the time. `start` has one package with six
//! subgraphs and 4,400 files of dependencies.
use anyhow::{Context, Result, ensure};
use ph_packages::{Artifact, Capture, ExtensionEntry, NodeTree, PackageManifest};
use ph_switchboard::{Config, Switchboard};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

const EXTENSIONS: &str = r#"
import { Subgraph } from "@powerhousedao/reactor-api";
export const base = Subgraph;
export const graph = {
  name: "graphN",
  typeDefs: "type Query { answerN: Int! }",
  resolvers: { Query: { answerN: () => N } },
};
export const processorFactory = () => () => [
  { processor: { onOperations() {}, onDisconnect() {} }, filter: {} },
];
"#;

fn root() -> Result<PathBuf> {
    Ok(PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?)
}
fn extension(kind: &str, path: &str, export: &str) -> ExtensionEntry {
    ExtensionEntry {
        kind: kind.into(),
        path: path.into(),
        export: export.into(),
        options: json!({}),
    }
}
fn save(folder: &Path, manifest: &PackageManifest) -> Result<PathBuf> {
    let file = folder.join("approved.json");
    std::fs::write(&file, serde_json::to_vec(manifest)?)?;
    Ok(file)
}
fn usual(folder: &Path, n: usize, processor: bool) -> Result<PathBuf> {
    std::fs::create_dir_all(folder)?;
    let model = std::fs::read_to_string(root()?.join("interop/sprint.ts"))?;
    let model = model
        .replace("lab/sprint", &format!("lab/sprint-{n}"))
        .replace("name: \"Sprint\"", &format!("name: \"Sprint{n}\""))
        .replace("\"SprintTask\"", &format!("\"Sprint{n}Task\""))
        .replace("\"SprintState\"", &format!("\"Sprint{n}State\""));
    std::fs::write(folder.join("model.ts"), model)?;
    let code = EXTENSIONS
        .replace("graphN", &format!("graph{n}"))
        .replace("answerN", &format!("answer{n}"))
        .replace("() => N", &format!("() => {n}"));
    std::fs::write(folder.join("extensions.ts"), code)?;
    let mut manifest = Capture {
        name: format!("package-{n}"),
        runtime: "node".into(),
        path: "model.ts".into(),
        extra: vec!["extensions.ts".into()],
        ..Default::default()
    }
    .build(folder)?;
    manifest.extensions = vec![extension("subgraph", "extensions.ts", "graph")];
    if processor {
        let factory = extension("processor", "extensions.ts", "processorFactory");
        manifest.extensions.push(factory);
    }
    save(folder, &manifest)
}
fn large(folder: &Path) -> Result<PathBuf> {
    for directory in 0..44 {
        let path = folder.join(format!("node_modules/library-{directory}"));
        std::fs::create_dir_all(&path)?;
        for file in 0..100 {
            let text = format!("// {directory} {file}\n").repeat(3200);
            std::fs::write(path.join(format!("{file}.js")), &text[..19_300])?;
        }
    }
    let mut code = String::new();
    for n in 0..6 {
        code += &format!(
            "export const g{n} = {{ name: 'g{n}', typeDefs: 'type Query {{ g{n}: Int! }}', resolvers: {{ Query: {{ g{n}: () => {n} }} }} }};\n"
        );
    }
    std::fs::write(folder.join("graphs.mjs"), code)?;
    std::fs::write(folder.join("package.json"), "{\"type\":\"module\"}")?;
    std::fs::write(folder.join("package-lock.json"), "{}")?;
    let mut manifest = PackageManifest::new("large");
    manifest.format_version = 2;
    manifest.node_tree = Some(NodeTree::capture(folder)?);
    for file in ["graphs.mjs", "package.json", "package-lock.json"] {
        manifest.artifacts.push(Artifact::capture(folder, file)?);
    }
    for n in 0..6 {
        let export = format!("g{n}");
        manifest
            .extensions
            .push(extension("subgraph", "graphs.mjs", &export));
    }
    save(folder, &manifest)
}

/// The Node processes that this one started, with their memory in MB.
fn processes() -> Result<Vec<(u32, f64)>> {
    let list = Command::new("ps")
        .args(["-axo", "pid=,ppid=,rss=,comm="])
        .output()?;
    let list = String::from_utf8(list.stdout)?;
    let mut found = vec![];
    for line in list.lines() {
        let fields: Vec<_> = line.split_whitespace().collect();
        if fields[1].parse() == Ok(std::process::id()) && fields[3].ends_with("node") {
            found.push((fields[0].parse()?, fields[2].parse::<f64>()? / 1024.0));
        }
    }
    Ok(found)
}
fn report(when: &str) -> Result<()> {
    let found = processes()?;
    let memory: f64 = found.iter().map(|p| p.1).fold(0.0, |sum, one| sum + one);
    let each: Vec<_> = found.iter().map(|p| format!("{:.0}", p.1)).collect();
    let (count, each) = (found.len(), each.join(" + "));
    println!("{when}: {count} Node processes, {memory:.0} MB ({each})");
    Ok(())
}
async fn ask(url: &str, query: &str) -> Result<Value> {
    let request = reqwest::Client::new().post(format!("{url}/graphql"));
    let answer = request.json(&json!({"query":query})).send().await?;
    let answer: Value = answer.json().await?;
    ensure!(answer["errors"].is_null(), "{answer}");
    Ok(answer["data"].clone())
}
async fn serve(packages: Vec<PathBuf>, idle: Option<u64>) -> Result<(Switchboard, Duration)> {
    let mut config = Config::default();
    config.node.memory = true;
    config.node.packages = packages;
    config.server.port = 0;
    config.extension_limits.idle_seconds = idle;
    let started = Instant::now();
    let server = Switchboard::start(config).await?;
    Ok((server, started.elapsed()))
}

async fn memory(count: usize, idle: Option<u64>) -> Result<()> {
    let folder = tempfile::tempdir_in(root()?.join("target"))?;
    let packages = (0..count)
        .map(|n| usual(&folder.path().join(n.to_string()), n, idle.is_none()))
        .collect::<Result<Vec<_>>>()?;
    let (server, start) = serve(packages, idle).await?;
    println!("{count} packages, start in {:.2} s", start.as_secs_f64());
    let mut edits = vec![];
    for n in 0..count {
        let query = format!("mutation{{Sprint{n}{{createDocument(name:\"Team\"){{id}}}}}}");
        let id = ask(&server.url(), &query).await?[format!("Sprint{n}")]["createDocument"]["id"]
            .as_str()
            .context("no document")?
            .to_owned();
        edits.push(format!(
            "mutation{{Sprint{n}{{setGoal(documentIdOrSlug:\"{id}\",input:{{goal:\"Ship\"}}){{id state{{global{{goal}}}}}}}}}}"
        ));
        ask(&server.url(), &edits[n]).await?;
        ask(&server.url(), &format!("{{answer{n}}}")).await?;
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    report("after a call of each part")?;
    if let Some(idle) = idle {
        tokio::time::sleep(Duration::from_secs(idle + 3)).await;
        report("after the idle time")?;
        for (part, query) in [("subgraph", "{answer0}"), ("model", edits[0].as_str())] {
            for call in ["first", "second"] {
                let started = Instant::now();
                ask(&server.url(), &query.replace("Ship", call)).await?;
                let time = started.elapsed().as_millis();
                println!("{call} call of a {part}: {time} ms");
            }
        }
    }
    server.stop().await
}

async fn start() -> Result<()> {
    let folder = tempfile::tempdir()?;
    let package = large(&folder.path().canonicalize()?)?;
    let (server, start) = serve(vec![package], None).await?;
    println!("start of 6 exports: {:.2} s", start.as_secs_f64());
    let url = server.url();
    let health = tokio::spawn(slowest_health(url.clone()));
    for round in 0..3 {
        for (process, _) in processes()? {
            Command::new("kill")
                .args(["-9", &process.to_string()])
                .status()?;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        let started = Instant::now();
        ask(&url, "{g0 g1 g2 g3 g4 g5}").await?;
        let time = started.elapsed().as_millis();
        println!("round {round}: all exports answer again after {time} ms");
    }
    health.abort();
    let slowest = SLOWEST.load(std::sync::atomic::Ordering::Relaxed);
    println!("slowest /health meanwhile: {slowest} ms");
    server.stop().await
}
static SLOWEST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// On its own thread, as another client of the server.
async fn slowest_health(url: String) {
    let ask = move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            let client = reqwest::Client::new();
            loop {
                let started = Instant::now();
                client.get(format!("{url}/health")).send().await?;
                let time = started.elapsed().as_millis() as u64;
                SLOWEST.fetch_max(time, std::sync::atomic::Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            #[allow(unreachable_code)]
            anyhow::Ok(())
        })
    };
    std::thread::spawn(ask);
}

fn main() -> Result<()> {
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    let number = |at: usize| arguments.get(at).map(|n| n.parse()).transpose();
    // A container with one CPU has one of these.
    let threads = std::env::var("THREADS").map_or(Ok(1), |n| n.parse())?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        match arguments.first().map(String::as_str) {
            Some("memory") => {
                let count = number(1)?.context("expected a number of packages")?;
                Box::pin(memory(count as usize, number(2)?)).await
            }
            Some("start") => Box::pin(start()).await,
            _ => anyhow::bail!("expected memory or start"),
        }
    })
}
