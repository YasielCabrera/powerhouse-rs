//! The real server with packages that report what their host gives them.
use anyhow::{Context, Result, ensure};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

pub struct Probe {
    // The package needs the npm modules of the checkout.
    pub folder: tempfile::TempDir,
    pub settings: Value,
    pub env: Vec<(String, String)>,
}
impl Probe {
    pub fn new() -> Result<Self> {
        let root = dunce::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))?;
        Ok(Self {
            folder: tempfile::tempdir_in(root.join("target"))?,
            settings: json!({
                "node": {"dataDir": "data", "packages": [], "examples": true},
                "server": {"port": 0},
            }),
            env: vec![],
        })
    }
    #[allow(dead_code)]
    pub fn env(&mut self, name: &str, value: &str) {
        self.env.push((name.into(), value.into()));
    }
    pub fn path(&self, name: &str) -> PathBuf {
        self.folder.path().join(name)
    }
    /// Add a package with these exports of `fixtures/probe.ts`.
    #[allow(dead_code)]
    pub fn package(&mut self, name: &str, entries: &[(&str, &str)]) -> Result<()> {
        self.package_of(name, include_str!("../fixtures/probe.ts"), entries)
    }
    /// Add a package with these exports of another source.
    pub fn package_of(&mut self, name: &str, source: &str, entries: &[(&str, &str)]) -> Result<()> {
        let folder = self.path(&name.replace(['@', '/'], "-"));
        std::fs::create_dir(&folder)?;
        std::fs::write(folder.join("probe.ts"), source)?;
        let mut package = PackageManifest::new(name);
        package
            .artifacts
            .push(Artifact::capture(&folder, "probe.ts")?);
        for (kind, export) in entries {
            let prefix = name.replace(|c: char| !c.is_ascii_alphanumeric(), "");
            let options = match *kind {
                "piece" => json!({"name": name, "version": "1.0.0"}),
                "plugin" => json!({}),
                _ => json!({
                    "name": format!("{prefix}{export}"),
                    "prefix": prefix,
                    "factory": *kind == "processor",
                    "intervalMs": 200,
                    "config": {"notes": !self.settings["node"]["drives"].is_null()},
                }),
            };
            package.extensions.push(ExtensionEntry {
                kind: (*kind).into(),
                export: (*export).into(),
                path: "probe.ts".into(),
                options,
            });
        }
        let manifest = folder.join("powerhouse.json");
        std::fs::write(&manifest, serde_json::to_vec(&package)?)?;
        let list = self.settings["node"]["packages"].as_array_mut();
        list.context("packages")?.push(json!(manifest));
        Ok(())
    }
    fn command(&self) -> Result<Command> {
        let settings = self.path("settings.json");
        std::fs::write(&settings, serde_json::to_vec(&self.settings)?)?;
        let mut command = Command::new(env!("CARGO_BIN_EXE_ph-switchboard"));
        // Nothing of the developer's own environment may decide the result.
        command
            .current_dir(self.folder.path())
            .env_clear()
            .envs(
                ["PATH", "SystemRoot", "TEMP"]
                    .iter()
                    .filter_map(|name| Some((name, std::env::var_os(name)?))),
            )
            // Half the stack of a real server, so that a path that needs too
            // much fails here each time and not once in many runs.
            .env("RUST_MIN_STACK", (1024 * 1024).to_string())
            .envs(self.env.iter().map(|(name, value)| (name, value)))
            .arg("--config")
            .arg(settings);
        Ok(command)
    }
    /// The message of a start that must fail.
    #[allow(dead_code)]
    pub fn refused(&self) -> Result<String> {
        let out = self.command()?.arg("--check").output()?;
        ensure!(!out.status.success(), "the server accepted its settings");
        Ok(String::from_utf8(out.stderr)?)
    }
    pub fn start(&self) -> Result<Server> {
        let log = self.path("server.log");
        let mut child = self
            .command()?
            .stdout(Stdio::piped())
            .stderr(File::create(&log)?)
            .spawn()?;
        let mut line = String::new();
        BufReader::new(child.stdout.take().context("stdout")?).read_line(&mut line)?;
        let mut server = Server {
            child,
            log,
            ready: Value::Null,
        };
        server.ready = serde_json::from_str(&line).with_context(|| server.log())?;
        Ok(server)
    }
}

pub struct Server {
    child: Child,
    log: PathBuf,
    pub ready: Value,
}
impl Server {
    pub fn url(&self) -> &str {
        self.ready["url"].as_str().unwrap_or_default()
    }
    #[allow(dead_code)]
    pub fn id(&self) -> u32 {
        self.child.id()
    }
    pub fn log(&self) -> String {
        String::from_utf8_lossy(&std::fs::read(&self.log).unwrap_or_default()).into_owned()
    }
    /// Wait for a text in the log. A client can have its answer before the
    /// server has written the line about it.
    #[allow(dead_code)]
    pub async fn logged(&self, text: &str) -> Result<()> {
        let written = until("the text is not in the log", || self.log().contains(text)).await;
        written.with_context(|| format!("{text}: {}", self.log()))
    }
    pub async fn post(&self, query: &str, headers: &[(&str, &str)]) -> Result<Value> {
        let mut request = reqwest::Client::new()
            .post(format!("{}/graphql", self.url()))
            .json(&json!({ "query": query }));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        // The end of the server is in its log.
        let answer = request.send().await;
        let answer = answer.with_context(|| format!("{query}: {}", self.log()))?;
        Ok(answer.json().await?)
    }
    /// Run one action of the probe subgraph of `@team/<package>`.
    #[allow(dead_code)]
    pub async fn ask(&self, package: &str, action: &str, input: &str) -> Result<Value> {
        let field = format!("team{package}");
        let input = Value::from(input);
        let query = format!(r#"{{{field}(action:"{action}",input:{input})}}"#);
        let answer = self.post(&query, &[]).await?;
        ensure!(answer["errors"].is_null(), "{answer}");
        let text = answer["data"][&field].as_str().context("answer")?;
        Ok(serde_json::from_str(text)?)
    }
    /// Stop the server the way an operator does.
    #[allow(dead_code)]
    pub fn stop(mut self) -> Result<()> {
        let pid = self.child.id();
        #[cfg(windows)]
        drop(
            File::options()
                .write(true)
                .open(format!(r"\\.\pipe\ph-stop-{pid}"))?,
        );
        #[cfg(not(windows))]
        Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()?;
        ensure!(self.child.wait()?.success(), "{}", self.log());
        Ok(())
    }
    /// End the server without any warning.
    #[allow(dead_code)]
    pub fn kill(mut self) -> Result<()> {
        self.child.kill()?;
        self.child.wait()?;
        Ok(())
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[allow(dead_code)]
pub fn lines(path: &Path) -> Vec<Value> {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let complete = text
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok());
    complete.collect()
}

#[allow(dead_code)]
pub async fn until(what: &str, mut done: impl FnMut() -> bool) -> Result<()> {
    let started = Instant::now();
    while !done() {
        ensure!(started.elapsed() < Duration::from_secs(10), "{what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}
