//! `ph-rs dev --watch` while somebody edits a package.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, ChildStdout, Command, Stdio},
    time::{Duration, Instant},
};

struct Project {
    folder: tempfile::TempDir,
}
impl Project {
    fn new() -> Result<Self> {
        let root = dunce::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))?;
        // The package needs the npm modules of the checkout.
        let project = Self {
            folder: tempfile::tempdir_in(root.join("target"))?,
        };
        let package = json!({"name": "@team/live", "version": "1.0.0", "type": "module"});
        project.save("package.json", &package.to_string())?;
        fs::create_dir(project.path("subgraphs"))?;
        project.save(
            "subgraphs/index.ts",
            r#"
            import { BaseSubgraph } from "@powerhousedao/reactor-api";
            import { parse } from "graphql";
            import { answer } from "../answer.ts";
            export class Live extends BaseSubgraph {
              name = "live";
              typeDefs = parse("type Query { live: String! }");
              resolvers = { Query: { live: () => answer } };
            }"#,
        )?;
        // A server without an administrator refuses workflow pieces.
        let settings = json!({
            "node": {"examples": false},
            "authorization": {
                "policy": "DOCUMENT_PERMISSIONS",
                "admins": ["0x0000000000000000000000000000000000001234"],
            },
        });
        project.save(".server.json", &settings.to_string())?;
        project.answer("one")?;
        Ok(project)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.folder.path().join(name)
    }
    fn save(&self, name: &str, text: &str) -> Result<()> {
        Ok(fs::write(self.path(name), text)?)
    }
    fn answer(&self, text: &str) -> Result<()> {
        self.save("answer.ts", &format!("export const answer = {text:?};\n"))
    }
    fn command(&self) -> Result<Command> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ph-rs"));
        let system = ["PATH", "SystemRoot", "TEMP"];
        command
            .current_dir(self.folder.path())
            .env_clear()
            .envs(
                system
                    .iter()
                    .filter_map(|name| Some((name, std::env::var_os(name)?))),
            )
            .env("PH_SWITCHBOARD_CONFIG", ".server.json")
            .args(["dev", "--watch", ".", "--port", "0"])
            .stderr(fs::File::create(self.path(".log"))?);
        Ok(command)
    }
    fn log(&self) -> String {
        fs::read_to_string(self.path(".log")).unwrap_or_default()
    }
}

struct Server {
    child: Child,
    url: String,
    // The server ends when nobody reads what it prints.
    _output: BufReader<ChildStdout>,
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Server {
    fn start(project: &Project) -> Result<Self> {
        let mut child = project.command()?.stdout(Stdio::piped()).spawn()?;
        let mut output = BufReader::new(child.stdout.take().context("stdout")?);
        let mut line = String::new();
        output.read_line(&mut line)?;
        let ready: Value = serde_json::from_str(&line).with_context(|| project.log())?;
        Ok(Self {
            child,
            url: ready["url"].as_str().context("url")?.to_owned(),
            _output: output,
        })
    }
    async fn send(&self, query: &str) -> Result<Value> {
        ph_http::use_ring();
        let request = reqwest::Client::new().post(format!("{}/graphql", self.url));
        let request = request.json(&json!({ "query": query }));
        Ok(request.send().await?.json().await?)
    }
    async fn live(&self) -> Result<Value> {
        Ok(self.send("{live}").await?["data"]["live"].clone())
    }
    async fn until(&self, project: &Project, expected: &str) -> Result<()> {
        let started = Instant::now();
        loop {
            // No server listens during a restart.
            let answer = self.live().await.unwrap_or_default();
            if answer == expected {
                return Ok(());
            }
            ensure!(
                started.elapsed() < Duration::from_secs(180),
                "{answer} instead of {expected}\n{}",
                project.log()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}
async fn logged(project: &Project, text: &str) -> Result<()> {
    let started = Instant::now();
    while !project.log().contains(text) {
        ensure!(
            started.elapsed() < Duration::from_secs(180),
            "no {text:?} in\n{}",
            project.log()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

#[tokio::test]
async fn an_edit_reaches_the_running_server() -> Result<()> {
    let project = Project::new()?;
    let server = Server::start(&project)?;
    assert_eq!(server.live().await?, "one");

    project.answer("two")?;
    server.until(&project, "two").await?;

    // A mistake names its file and leaves the last good version.
    project.save("answer.ts", "export const answer = ;\n")?;
    logged(&project, "the previous version keeps running").await?;
    let log = project.log();
    ensure!(log.contains("answer.ts:1:23: "), "{log}");
    assert_eq!(server.live().await?, "two");
    // The same for one that only shows when the code runs.
    project.save(
        "answer.ts",
        "throw Error('first line');\nexport const answer = '';\n",
    )?;
    logged(&project, "answer.ts:1:").await?;
    logged(&project, "first line").await?;
    assert_eq!(server.live().await?, "two");

    // Many files at once, as from a formatter or a change of the branch.
    let reloads = || project.log().matches("reloaded @team/live").count();
    for i in 0..30 {
        project.save(&format!("part-{i}.ts"), "export {};\n")?;
        project.answer(&format!("three-{i}"))?;
    }
    server.until(&project, "three-29").await?;
    // A slow machine can pause between two of the 60 files.
    ensure!(reloads() < 10, "{}", project.log());

    // A piece starts only with the server.
    let piece = r#"export const pieces = [{ name: "hello", entry: "./hello.ts" }];"#;
    let hello = include_str!("fixtures/piece.ts");
    project.save("hello.ts", hello)?;
    fs::create_dir(project.path("pieces"))?;
    project.save("pieces/index.ts", piece)?;
    logged(&project, "so the server restarts").await?;
    logged(&project, "restarted with @team/live").await?;
    // The address is the same as before.
    server.until(&project, "three-29").await?;
    project.answer("four")?;
    server.until(&project, "four").await?;

    // The restart also keeps the last version that works as a whole.
    let source = fs::read_to_string(project.path("subgraphs/index.ts"))?;
    let broken = source.replace(
        "name = ",
        "onSetup() { throw Error('no setup'); }\n name = ",
    );
    project.save("subgraphs/index.ts", &broken)?;
    logged(&project, "the previous version starts again").await?;
    server.until(&project, "four").await
}

#[tokio::test]
async fn a_change_that_documents_do_not_permit_restarts_the_server() -> Result<()> {
    let project = Project::new()?;
    // Here everybody can create a document.
    project.save(".server.json", r#"{"node": {"examples": false}}"#)?;
    // The own name means the source, also if the package has a build.
    let package = json!({
        "name": "@team/live", "version": "1.0.0", "type": "module",
        "main": "./dist/index.js", "exports": {".": "./dist/index.js"},
    });
    project.save("package.json", &package.to_string())?;
    fs::create_dir(project.path("dist"))?;
    project.save("dist/index.js", "export const words = ['build'];")?;
    project.save("index.ts", "export const words = ['source'];")?;
    fs::create_dir(project.path("document-models"))?;
    let model = include_str!("fixtures/notes.js").replace("@team/words", "@team/live");
    project.save("document-models/index.js", &model)?;

    let server = Server::start(&project)?;
    let create = r#"mutation{Notes{createDocument(name:"First"){state{global{text}}}}}"#;
    let created = server.send(create).await?;
    let text = &created["data"]["Notes"]["createDocument"]["state"]["global"]["text"];
    ensure!(text == "source", "{created}\n{}", project.log());

    project.save(
        "document-models/index.js",
        &model.replace("team/notes", "team/other"),
    )?;
    project.answer("two")?;
    logged(&project, "restarted with @team/live").await?;
    server.until(&project, "two").await
}

#[test]
fn a_network_cannot_reach_a_server_that_reloads() -> Result<()> {
    let project = Project::new()?;
    let output = project
        .command()?
        .env("PH_SWITCHBOARD_HOST", "0.0.0.0")
        // The operator accepted an open server, but not with this option.
        .env("PH_ALLOW_PUBLIC_OPEN", "true")
        .output()?;
    ensure!(!output.status.success(), "the server started");
    let log = project.log();
    ensure!(log.contains("--watch works only on this computer"), "{log}");
    ensure!(output.stdout.is_empty(), "the server listened");
    Ok(())
}

#[test]
fn a_package_that_does_not_build_ends_the_start() -> Result<()> {
    let project = Project::new()?;
    project.save("answer.ts", "export const answer = ;\n")?;
    let output = project.command()?.output()?;
    ensure!(!output.status.success(), "the server started");
    let log = project.log();
    ensure!(log.contains("answer.ts:1:23: "), "{log}");
    Ok(())
}
