//! `ph-rs package add` against a local registry, up to a server that has the
//! package. Nothing is downloaded from another computer.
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

const ADMIN: &str = "0x0000000000000000000000000000000000001234";
const TOKEN: &str = "registry-token-of-the-test";

struct Registry {
    server: Child,
    folder: tempfile::TempDir,
    packages: Vec<String>,
    url: String,
}
impl Drop for Registry {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}
impl Registry {
    fn start() -> Result<Self> {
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
    fn path(&self, name: &str) -> PathBuf {
        self.folder.path().join(name)
    }
    /// Publish a package. Every package also has a script that must never run.
    fn publish(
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
    /// A package with a model that uses another package of the registry.
    fn notes(&mut self, version: &str, title: &str) -> Result<()> {
        let meta = json!({
            "exports": {"./document-models": "./models.js"},
            "dependencies": {"@team/words": "^1.0.0"},
            "peerDependencies": {"document-model": "*"},
        });
        let model = include_str!("fixtures/notes.js").replace("TITLE", title);
        self.publish("@team/notes", version, meta, &[("models.js", &model)])
    }
}

struct Project<'a> {
    registry: &'a Registry,
    folder: tempfile::TempDir,
}
impl<'a> Project<'a> {
    fn new(registry: &'a Registry) -> Result<Self> {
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
    fn path(&self, name: &str) -> PathBuf {
        self.folder.path().join(name)
    }
    fn save(&self, name: &str, text: &str) -> Result<()> {
        Ok(fs::write(self.path(name), text)?)
    }
    fn command(&self, args: &[&str]) -> Command {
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
            .env("TEAM_TOKEN", TOKEN)
            .args(args);
        command
    }
    fn run(&self, args: &[&str]) -> Result<(bool, String, String)> {
        let output = self.command(args).output()?;
        let [out, err] =
            [output.stdout, output.stderr].map(|b| String::from_utf8_lossy(&b).into_owned());
        ensure!(
            !out.contains(TOKEN) && !err.contains(TOKEN),
            "token in the output"
        );
        Ok((output.status.success(), out, err))
    }
    fn add(&self, args: &[&str]) -> Result<Value> {
        let args = [&["package", "add", "--registry", &self.registry.url], args].concat();
        let (ok, out, err) = self.run(&args)?;
        ensure!(ok, "{err}");
        Ok(serde_json::from_str(&out)?)
    }
    fn refused(&self, args: &[&str]) -> Result<String> {
        let args = [&["package", "add", "--registry", &self.registry.url], args].concat();
        let (ok, out, err) = self.run(&args)?;
        ensure!(!ok, "{out}");
        Ok(err)
    }
    fn catalog(&self) -> Result<Value> {
        Ok(serde_json::from_slice(&fs::read(
            self.path("ph-packages/catalog.json"),
        )?)?)
    }
}

/// Every file below the folder with its text.
fn files(folder: &Path, found: &mut Vec<(PathBuf, Vec<u8>)>) -> Result<()> {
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

fn registry() -> Result<Registry> {
    let mut registry = Registry::start()?;
    let words = [("index.js", "export const words = ['first'];")];
    registry.publish(
        "@team/words",
        "1.0.0",
        json!({"exports": "./index.js"}),
        &words,
    )?;
    registry.notes("1.0.0", "old")?;
    Ok(registry)
}

#[test]
fn one_command_prepares_a_published_package_for_the_server() -> Result<()> {
    let mut registry = registry()?;
    let project = Project::new(&registry)?;

    let missing = project.refused(&["@team/absent"])?;
    ensure!(
        !project.path("ph-packages/catalog.json").exists(),
        "{missing}"
    );

    let added = project.add(&["@team/notes"])?;
    assert_eq!(added["name"], "@team/notes");
    assert_eq!(added["version"], "1.0.0");
    assert_eq!(added["atStart"], false);
    ensure!(
        added["integrity"]
            .as_str()
            .is_some_and(|v| v.starts_with("sha512-")),
        "{added}"
    );
    let catalog = project.catalog()?;
    let entry = &catalog["catalog"][0];
    assert_eq!(entry["version"], "1.0.0");
    assert_eq!(entry["digest"], added["digest"]);
    let manifest = entry["manifest"].as_str().context("manifest")?;
    ensure!(
        !manifest.contains('\\') && !Path::new(manifest).is_absolute(),
        "{manifest}"
    );

    // The same version again changes nothing.
    project.add(&["@team/notes@1.0.0"])?;
    assert_eq!(project.catalog()?, catalog);

    // The project lists it beside one that only TypeScript loads.
    let named = r#"{"packages":[{"packageName":"@team/notes"},{"packageName":"@team/typescript","version":"2.0.0"}]}"#;
    project.save("powerhouse.config.json", named)?;
    let (ok, out, err) = project.run(&["list"])?;
    ensure!(ok, "{err}");
    let list: Value = serde_json::from_str(&out)?;
    let list = list.as_array().context("a list")?.iter();
    let list: Vec<_> = list
        .map(|p| (&p["name"], &p["version"], &p["approved"]))
        .collect();
    assert_eq!(
        json!(list),
        json!([
            ["@team/notes", "1.0.0", true],
            ["@team/typescript", "2.0.0", false]
        ])
    );
    let (ok, out, err) = project.run(&["inspect", "@team/notes"])?;
    ensure!(ok && out.contains("team/notes"), "{out}{err}");
    let (ok, _, err) = project.run(&["inspect", "@team/typescript"])?;
    ensure!(
        !ok && err.contains("has no package @team/typescript"),
        "{err}"
    );
    fs::remove_file(project.path("powerhouse.config.json"))?;

    // No file has the token, and no script of a package ran.
    let mut all = vec![];
    files(&project.path("ph-packages"), &mut all)?;
    for (path, bytes) in &all {
        let text = String::from_utf8_lossy(bytes);
        ensure!(!text.contains(TOKEN), "token in {}", path.display());
    }
    ensure!(!registry.path("script-ran").exists(), "a script ran");
    let left = fs::read_dir(project.path("ph-packages"))?
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| name.starts_with(".staging"));
    assert_eq!(left.count(), 0);

    // With --at-start each command of this project has the model.
    let (ok, _, err) = project.run(&[
        "package",
        "add",
        "--registry",
        &registry.url,
        "--at-start",
        "@team/notes",
    ])?;
    ensure!(ok, "{err}");
    let catalog = project.catalog()?;
    assert_eq!(catalog["catalog"], json!([]));
    assert_eq!(catalog["packages"], json!([manifest]));
    let (ok, out, err) = project.run(&["models"])?;
    ensure!(ok && out.contains("team/notes"), "{out}{err}");

    // A broken archive leaves the approved version.
    drop(project);
    let wrong = format!("sha512-{}==", "A".repeat(86));
    registry.publish(
        "@team/broken",
        "1.0.0",
        json!({"exports": {"./document-models": "./models.js"}, "testIntegrity": wrong}),
        &[("models.js", "")],
    )?;
    registry.publish(
        "@team/empty",
        "1.0.0",
        json!({"exports": {"./document-models": "./models.js"}}),
        &[("models.js", "this is not JavaScript")],
    )?;
    let project = Project::new(&registry)?;
    fs::create_dir(project.path("ph-packages"))?;
    let before = "{\"packages\": [], \"catalog\": []}";
    fs::write(project.path("ph-packages/catalog.json"), before)?;
    for name in ["@team/broken", "@team/empty"] {
        project.refused(&[name])?;
        let after = fs::read_to_string(project.path("ph-packages/catalog.json"))?;
        assert_eq!(after, before, "{name}");
        ensure!(!project.path("ph-packages").join(name).exists(), "{name}");
    }
    Ok(())
}

/// The server of the project, with a token of an administrator.
struct Server {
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
    fn start(project: &Project) -> Result<Self> {
        let settings = json!({
            "server": {"port": 0},
            "node": {"dataDir": "data", "examples": false, "catalog": []},
            "authorization": {"policy": "ADMIN_ONLY", "admins": [ADMIN]},
        });
        let file = project.path("server.json");
        fs::write(&file, settings.to_string())?;
        Self::open(project, "server.json")
    }
    fn open(project: &Project, settings: &str) -> Result<Self> {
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
    async fn send(&self, query: &str) -> Result<Value> {
        let client = reqwest::Client::new();
        let request = client.post(&self.url).header("authorization", &self.token);
        let request = request.json(&json!({ "query": query }));
        Ok(request.send().await?.json().await?)
    }
    async fn ask(&self, query: &str) -> Result<Value> {
        let answer = self.send(query).await?;
        ensure!(answer["errors"].is_null(), "{answer}");
        Ok(answer["data"]["Packages"].clone())
    }
    /// The first text of a new document comes from the dependency.
    async fn create(&self) -> Result<Value> {
        self.send(r#"mutation{Notes{createDocument(name:"First"){state{global{text}}}}}"#)
            .await
    }
}

const RELOAD: &str = "mutation{Packages{reloadPackages{name version installed}}}";
const INSTALL: &str =
    r#"mutation{Packages{installPackage(name:"@team/notes"){package{version registryUrl}}}}"#;

#[tokio::test]
async fn an_administrator_installs_and_updates_it_without_a_restart() -> Result<()> {
    let mut registry = registry()?;
    let project = Project::new(&registry)?;
    let server = Server::start(&project)?;

    let answer = server.send(INSTALL).await?;
    let message = answer["errors"][0]["message"].as_str().context("error")?;
    ensure!(
        message.contains("ph-rs package add @team/notes"),
        "{message}"
    );
    ensure!(
        server.create().await?["errors"].is_array(),
        "not installed yet"
    );

    project.add(&["@team/notes"])?;
    let state = |version: &str, installed: bool| json!([{"name": "@team/notes", "version": version, "installed": installed}]);
    assert_eq!(
        server.ask(RELOAD).await?["reloadPackages"],
        state("1.0.0", false)
    );
    let installed = server.ask(INSTALL).await?;
    assert_eq!(installed["installPackage"]["package"]["version"], "1.0.0");
    let created = server.create().await?;
    let text = &created["data"]["Notes"]["createDocument"]["state"]["global"]["text"];
    ensure!(text == "first", "{created}");

    // A new version waits for the approval of the operator and for the
    // administrator. Then it replaces the old one.
    let folder = project.folder;
    registry.notes("1.1.0", "new")?;
    let project = Project {
        registry: &registry,
        folder,
    };
    assert_eq!(
        server.ask(RELOAD).await?["reloadPackages"],
        state("1.0.0", true)
    );
    project.add(&["@team/notes"])?;
    assert_eq!(
        server.ask(RELOAD).await?["reloadPackages"],
        state("1.1.0", false)
    );
    let installed = server.ask(INSTALL).await?;
    assert_eq!(installed["installPackage"]["package"]["version"], "1.1.0");
    ensure!(
        server.create().await?["errors"].is_null(),
        "no model after the update"
    );
    Ok(())
}

#[tokio::test]
async fn a_settings_file_keeps_its_other_settings_and_a_piece_loads_at_the_start() -> Result<()> {
    let mut registry = Registry::start()?;
    registry.publish(
        "@team/hello",
        "1.0.0",
        json!({"exports": "./index.ts"}),
        &[("index.ts", include_str!("fixtures/piece.ts"))],
    )?;
    let project = Project::new(&registry)?;
    // The file of the project wins over the one of the user, and neither can
    // turn off what the command needs.
    let user = fs::read_to_string(project.path("user.npmrc"))?;
    let right = format!("registry={}/", registry.url);
    let user = user.replace(&right, "registry=http://127.0.0.1:1/");
    project.save("user.npmrc", &user)?;
    let own = format!("{right}\npackage-lock=false\nsave=false\n");
    project.save(".npmrc", &own)?;
    let before = r#"{
  "server": { "port": 0,   "host": "127.0.0.1" },
  "node": {
    "dataDir": "data"
  },
  "authorization": { "policy": "ADMIN_ONLY", "admins": ["0x0000000000000000000000000000000000001234"] }
}"#;
    fs::write(project.path("settings.json"), before)?;
    let added = project.add(&[
        "--switchboard-config",
        "settings.json",
        "--piece",
        "default",
        "@team/hello",
    ])?;
    // A piece starts only with the server, so it cannot wait in the catalog.
    assert_eq!(added["atStart"], true);
    ensure!(
        added["next"]
            .as_str()
            .is_some_and(|v| v.contains("restart")),
        "{added}"
    );
    let after = fs::read_to_string(project.path("settings.json"))?;
    ensure!(
        after.contains(r#""server": { "port": 0,   "host": "127.0.0.1" }"#),
        "{after}"
    );
    let settings: Value = serde_json::from_str(&after)?;
    assert_eq!(settings["node"]["dataDir"], "data");
    let manifest = settings["node"]["packages"][0]
        .as_str()
        .context("packages")?;
    ensure!(project.path(manifest).is_file(), "{manifest}");
    ensure!(
        !project.path("ph-packages/catalog.json").exists(),
        "two lists"
    );
    #[cfg(unix)]
    {
        // The server can run as another user.
        use std::os::unix::fs::PermissionsExt;
        let folder = project.path(manifest);
        let folder = folder.parent().context("folder")?;
        for name in ["powerhouse.json", "server-0.mjs", "package-lock.json"] {
            let mode = fs::metadata(folder.join(name))?.permissions().mode();
            assert_eq!(mode & 0o444, 0o444, "{name}");
        }
    }

    // The server reads both files, so a second approval would stop its start.
    let args = ["package", "add", "--registry", &registry.url, "@team/hello"];
    let output = project
        .command(&args)
        .env("PH_SWITCHBOARD_CONFIG", "settings.json")
        .output()?;
    let message = String::from_utf8(output.stderr)?;
    ensure!(
        !project.path("ph-packages/catalog.json").exists(),
        "{message}"
    );
    ensure!(message.contains("already approved in"), "{message}");

    // The server starts with the piece.
    let server = Server::open(&project, "settings.json")?;
    let installed = server.ask("{Packages{installedPackages{name}}}").await?;
    assert_eq!(
        installed["installedPackages"],
        json!([{"name": "@team/hello"}])
    );
    Ok(())
}
