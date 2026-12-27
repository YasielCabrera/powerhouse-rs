//! A registry, a project and its server for the tests of packages. Nothing is
//! downloaded from another computer.
#![allow(dead_code)] // Each test file uses a part of it.
use anyhow::{Context, Result, ensure};
use ph_runtime::{AppKey, Claims, now};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

pub const ADMIN: &str = "0x0000000000000000000000000000000000001234";
pub const TOKEN: &str = "registry-token-of-the-test";
pub const WORDS: &str = "export const words = ['first'];";

pub struct Registry {
    server: Child,
    folder: tempfile::TempDir,
    packages: Vec<String>,
    pub url: String,
}
impl Drop for Registry {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}
impl Registry {
    pub fn start() -> Result<Self> {
        let root = dunce::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))?;
        let folder = tempfile::tempdir()?;
        fs::write(folder.path().join("packages.json"), "[]")?;
        let server = Command::new("node")
            .current_dir(root)
            .arg("crates/ph-cli/tests/fixtures/registry.mjs")
            .arg(folder.path())
            .arg(TOKEN)
            .stdin(Stdio::piped())
            .spawn()?;
        let mut registry = Self {
            server,
            folder,
            packages: vec![],
            url: String::new(),
        };
        let address = registry.path("registry.url");
        let started = Instant::now();
        while registry.url.is_empty() {
            ensure!(started.elapsed() < Duration::from_secs(60), "no registry");
            std::thread::sleep(Duration::from_millis(20));
            registry.url = fs::read_to_string(&address).unwrap_or_default();
        }
        Ok(registry)
    }
    pub fn path(&self, name: &str) -> PathBuf {
        self.folder.path().join(name)
    }
    /// Publish a package. Every package also has a script that must never run.
    pub fn publish(
        &mut self,
        name: &str,
        version: &str,
        meta: Value,
        files: &[(&str, &str)],
    ) -> Result<()> {
        // npm puts the files of an archive in a folder with this name.
        let place = format!("{}-{version}/package", name.replace('/', "-"));
        let folder = self.path(&place);
        fs::create_dir_all(&folder)?;
        let flag = self.path("script-ran").display().to_string();
        let flag = flag.replace('\\', "/");
        let script = format!("node -e \"require('fs').writeFileSync('{flag}','')\"");
        let mut package = json!({
            "name": name, "version": version, "type": "module",
            "scripts": {"preinstall": script, "install": script, "postinstall": script, "prepare": script},
        });
        let all = package.as_object_mut().context("object")?;
        all.extend(meta.as_object().cloned().unwrap_or_default());
        fs::write(folder.join("package.json"), package.to_string())?;
        for (name, text) in files {
            fs::write(folder.join(name), text)?;
        }
        self.packages.push(place);
        fs::write(self.path("packages.json"), json!(self.packages).to_string())?;
        Ok(())
    }
    /// Put other files behind a version that is already published.
    pub fn replace(&mut self, name: &str, version: &str, title: &str) -> Result<()> {
        let old = format!("{}-{version}/package", name.replace('/', "-"));
        let new = format!("changed/{old}");
        fs::create_dir_all(self.path(&new))?;
        for entry in fs::read_dir(self.path(&old))? {
            let entry = entry?;
            let target = self.path(&new).join(entry.file_name());
            fs::copy(entry.path(), target)?;
        }
        fs::write(self.path(&new).join("changed.js"), title)?;
        self.packages.retain(|place| *place != old);
        self.packages.push(new);
        fs::write(self.path("packages.json"), json!(self.packages).to_string())?;
        Ok(())
    }
    /// A package with a model that uses another package of the registry.
    pub fn notes(&mut self, version: &str, title: &str) -> Result<()> {
        let meta = json!({
            "exports": {"./document-models": "./models.js"},
            "dependencies": {"@team/words": "^1.0.0", "@team/unused": "1.0.0"},
            "peerDependencies": {"document-model": "*"},
        });
        let model = include_str!("../fixtures/notes.js").replace("TITLE", title);
        self.publish("@team/notes", version, meta, &[("models.js", &model)])
    }
}

pub struct Project<'a> {
    pub registry: &'a Registry,
    pub folder: tempfile::TempDir,
}
impl<'a> Project<'a> {
    pub fn new(registry: &'a Registry) -> Result<Self> {
        let folder = tempfile::tempdir()?;
        // npm keeps the token in a variable, as in a build.
        let host = registry.url.trim_start_matches("http:");
        fs::write(
            folder.path().join("user.npmrc"),
            format!(
                "registry={}/\n{host}/:_authToken=${{TEAM_TOKEN}}\n",
                registry.url
            ),
        )?;
        Ok(Self { registry, folder })
    }
    pub fn path(&self, name: &str) -> PathBuf {
        self.folder.path().join(name)
    }
    pub fn save(&self, name: &str, text: &str) -> Result<()> {
        Ok(fs::write(self.path(name), text)?)
    }
    pub fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_ph-rs"));
        command
            .current_dir(self.folder.path())
            .env_clear()
            .envs(
                ["PATH", "SystemRoot", "TEMP", "TMP", "ComSpec", "PATHEXT"]
                    .iter()
                    .filter_map(|name| Some((name, std::env::var_os(name)?))),
            )
            .env("HOME", self.folder.path())
            .env("USERPROFILE", self.folder.path())
            .env("APPDATA", self.folder.path())
            .env("LOCALAPPDATA", self.folder.path())
            .env("NPM_CONFIG_USERCONFIG", self.path("user.npmrc"))
            // npm waits 10 and then 60 seconds before it loads a wrong file again.
            .env("npm_config_fetch_retry_mintimeout", "1")
            .env("npm_config_fetch_retry_maxtimeout", "1")
            .env("TEAM_TOKEN", TOKEN)
            .args(args);
        command
    }
    pub fn run(&self, args: &[&str]) -> Result<(bool, String, String)> {
        let output = self.command(args).output()?;
        let [out, err] =
            [output.stdout, output.stderr].map(|b| String::from_utf8_lossy(&b).into_owned());
        ensure!(
            !out.contains(TOKEN) && !err.contains(TOKEN),
            "token in the output"
        );
        Ok((output.status.success(), out, err))
    }
    pub fn add(&self, args: &[&str]) -> Result<Value> {
        let args = [&["package", "add", "--registry", &self.registry.url], args].concat();
        let (ok, out, err) = self.run(&args)?;
        ensure!(ok, "{err}");
        Ok(serde_json::from_str(&out)?)
    }
    pub fn refused(&self, args: &[&str]) -> Result<String> {
        let args = [&["package", "add", "--registry", &self.registry.url], args].concat();
        let (ok, out, err) = self.run(&args)?;
        ensure!(!ok, "{out}");
        Ok(err)
    }
    pub fn catalog(&self) -> Result<Value> {
        Ok(serde_json::from_slice(&fs::read(
            self.path("ph-packages/catalog.json"),
        )?)?)
    }
}

/// Every file below the folder with its text.
pub fn files(folder: &Path, found: &mut Vec<(PathBuf, Vec<u8>)>) -> Result<()> {
    for entry in fs::read_dir(folder)? {
        let path = entry?.path();
        if path.is_dir() {
            files(&path, found)?;
        } else {
            found.push((path.clone(), fs::read(&path)?));
        }
    }
    Ok(())
}

pub fn registry() -> Result<Registry> {
    let mut registry = Registry::start()?;
    for name in ["@team/words", "@team/unused"] {
        let meta = json!({"exports": "./index.js"});
        registry.publish(name, "1.0.0", meta, &[("index.js", WORDS)])?;
    }
    registry.notes("1.0.0", "old")?;
    Ok(registry)
}

/// The server of the project, with a token of an administrator.
pub struct Server {
    child: Child,
    url: String,
    token: String,
    // The server ends when nobody reads what it prints.
    _output: BufReader<std::process::ChildStdout>,
}
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Server {
    pub fn start(project: &Project) -> Result<Self> {
        let settings = json!({
            "server": {"port": 0},
            "node": {"dataDir": "data", "examples": false, "catalog": []},
            "authorization": {"policy": "ADMIN_ONLY", "admins": [ADMIN]},
        });
        let file = project.path("server.json");
        fs::write(&file, settings.to_string())?;
        Self::open(project, "server.json")
    }
    /// The server that loads the packages of the project at its start.
    pub fn open_project(project: &Project) -> Result<Self> {
        let settings = json!({
            "server": {"port": 0},
            "node": {"dataDir": "data", "examples": false},
            "authorization": {"policy": "ADMIN_ONLY", "admins": [ADMIN]},
        });
        project.save("server.json", &settings.to_string())?;
        Self::open(project, "server.json")
    }
    pub fn open(project: &Project, settings: &str) -> Result<Self> {
        let key = AppKey::generate();
        let claims = Claims {
            address: ADMIN.into(),
            app_key: key.did().into(),
            network_id: "eip155".into(),
            chain_id: 1,
            expires_at: None,
        };
        let config = ph_switchboard::Config::load(&project.path(settings))?;
        config.node.credentials()?.grant(&claims, None)?;
        let mut child = project
            .command(&["switchboard", "--switchboard-config", settings])
            .stdout(Stdio::piped())
            .spawn()?;
        let mut output = BufReader::new(child.stdout.take().context("stdout")?);
        let line = (&mut output).lines().find_map(|line| {
            let line = line.ok()?;
            let (_, rest) = line.split_once("\"http://")?;
            Some(rest.split(['"', '/']).next()?.to_owned())
        });
        Ok(Self {
            child,
            url: format!(
                "http://{}/graphql",
                line.context("the server did not start")?
            ),
            token: key.bearer(ADMIN, "eip155", 1, now(), 3600, None)?,
            _output: output,
        })
    }
    pub async fn send(&self, query: &str) -> Result<Value> {
        ph_http::use_ring();
        let client = reqwest::Client::new();
        let request = client.post(&self.url).header("authorization", &self.token);
        let request = request.json(&json!({ "query": query }));
        Ok(request.send().await?.json().await?)
    }
    pub async fn ask(&self, query: &str) -> Result<Value> {
        let answer = self.send(query).await?;
        ensure!(answer["errors"].is_null(), "{answer}");
        Ok(answer["data"]["Packages"].clone())
    }
    /// The first text of a new document comes from the dependency.
    pub async fn create(&self) -> Result<Value> {
        self.send(r#"mutation{Notes{createDocument(name:"First"){state{global{text}}}}}"#)
            .await
    }
}
