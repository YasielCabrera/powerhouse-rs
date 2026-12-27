//! `ph-rs install`, `ph-rs list` and `ph-rs uninstall` against a local
//! registry, up to a server that has the package and then lacks it.
use crate::registry;

use anyhow::{Context, Result, ensure};
use ph_identity::AuthorizationPolicy;
use ph_packages::Folder;
use ph_runtime::{AppKey, Claims, Models, Runtime, now};
use ph_store::MemoryStore;
use ph_switchboard::{Config, Embedded, Parts, Services};
use registry::{Project, Server, registry};
use serde_json::{Value, json};
use std::{
    fs,
    future::IntoFuture,
    io::Write,
    path::Path,
    process::{Output, Stdio},
    sync::Arc,
};

const CONFIG: &str = r#"{
  "name": "team",
  "studio": { "port": 3001,   "host": "127.0.0.1" }
}"#;

fn done(project: &Project, args: &[&str]) -> Result<Value> {
    let (ok, out, err) = project.run(args)?;
    ensure!(ok, "{args:?}: {err}");
    Ok(serde_json::from_str(&out)?)
}
fn fails(project: &Project, args: &[&str]) -> Result<String> {
    let (ok, out, err) = project.run(args)?;
    ensure!(!ok && out.is_empty(), "{args:?} works: {out}");
    Ok(err)
}
fn install(project: &Project, args: &[&str]) -> Result<Value> {
    let start = ["install", "--yes", "--registry", &project.registry.url];
    done(project, &[&start, args].concat())
}
fn config(project: &Project) -> Result<Value> {
    let text = fs::read(project.path("powerhouse.config.json"))?;
    Ok(serde_json::from_slice(&text)?)
}
/// Start the server of the project. Its settings do not name a package.
#[tokio::test]
async fn an_installed_package_is_in_the_server_until_it_is_uninstalled() -> Result<()> {
    let registry = registry()?;
    let project = Project::new(&registry)?;

    // A folder without a project does not change, and nothing is downloaded.
    let args = ["install", "-y", "--registry", &registry.url, "@team/notes"];
    let error = fails(&project, &args)?;
    ensure!(error.contains("ph-rs package add"), "{error}");
    ensure!(!project.path("ph-packages").exists(), "a download");

    project.save("powerhouse.config.json", CONFIG)?;
    let result = install(&project, &["@team/notes"])?;
    let added = &result["installed"][0];
    assert_eq!(added["version"], "1.0.0");
    assert_eq!(added["atStart"], true);
    let entry = json!({"packageName":"@team/notes","version":"1.0.0","provider":"registry"});
    let after = config(&project)?;
    assert_eq!(after["packages"], json!([entry]));
    assert_eq!(after["packageRegistryUrl"], registry.url);
    let text = fs::read_to_string(project.path("powerhouse.config.json"))?;
    ensure!(
        text.contains(r#"{ "port": 3001,   "host": "127.0.0.1" }"#),
        "{text}"
    );

    let list = done(&project, &["list"])?;
    assert_eq!(list.as_array().map(Vec::len), Some(1), "{list}");
    assert_eq!(list[0]["name"], "@team/notes");
    assert_eq!(list[0]["version"], "1.0.0");
    assert_eq!(list[0]["digest"], added["digest"]);
    assert_eq!(list[0]["approved"], true);
    ensure!(added["digest"].is_string(), "{added}");

    let server = Server::open_project(&project)?;
    let created = server.create().await?;
    let text = &created["data"]["Notes"]["createDocument"]["state"]["global"]["text"];
    ensure!(text == "first", "{created}");
    drop(server);

    let removed = done(&project, &["uninstall", "@team/notes"])?;
    let removed = &removed["removed"][0];
    assert_eq!(
        (&removed["approved"], &removed["configured"]),
        (&json!(true), &json!(true))
    );
    assert_eq!(config(&project)?["packages"], json!([]));
    assert_eq!(project.catalog()?["packages"], json!([]));
    assert_eq!(done(&project, &["l"])?, json!([]));
    // Each command loads the packages that a server loads at its start.
    let (ok, out, err) = project.run(&["models"])?;
    ensure!(ok && !out.contains("team/notes"), "{out}{err}");
    Ok(())
}

#[test]
fn a_package_is_approved_only_after_a_yes() -> Result<()> {
    let registry = registry()?;
    let project = Project::new(&registry)?;
    project.save("powerhouse.config.json", CONFIG)?;
    let answer = |answer: &str| -> Result<Output> {
        let args = ["add", "--registry", &registry.url, "@team/notes@latest"];
        let mut command = project.command(&args);
        command.stdin(Stdio::piped());
        command.stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut child = command.spawn()?;
        child
            .stdin
            .take()
            .context("stdin")?
            .write_all(answer.as_bytes())?;
        Ok(child.wait_with_output()?)
    };
    for (text, reason) in [("", "--yes"), ("\n", "nothing changed")] {
        let output = answer(text)?;
        let error = String::from_utf8(output.stderr)?;
        ensure!(
            !output.status.success() && error.contains(reason),
            "{text:?}: {error}"
        );
        assert_eq!(
            fs::read_to_string(project.path("powerhouse.config.json"))?,
            CONFIG
        );
        ensure!(
            !project.path("ph-packages/catalog.json").exists(),
            "{text:?}"
        );
    }
    let output = answer("y\n")?;
    let shown = String::from_utf8(output.stderr)?;
    ensure!(output.status.success(), "{shown}");
    for part in [
        "@team/notes",
        "1.0.0",
        "sha512-",
        "rights of the server",
        "[y/N]",
        "Entry points: ./document-models",
    ] {
        ensure!(shown.contains(part), "{part}: {shown}");
    }
    // The tools of TypeScript follow the tag. A version is always exact.
    assert_eq!(config(&project)?["packages"][0]["version"], "latest");
    let args = ["install", "--yes", "@team/notes@v1.0.0"];
    let registry_of_shell = |project: &Project, args: &[&str]| -> Result<Output> {
        let mut command = project.command(args);
        Ok(command.env("PH_REGISTRY_URL", &registry.url).output()?)
    };
    let other = config(&project)?.to_string();
    let other = other.replace(&registry.url, "https://other.test");
    project.save("powerhouse.config.json", &other)?;
    let output = registry_of_shell(&project, &args)?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let after = config(&project)?;
    assert_eq!(after["packages"][0]["version"], "1.0.0");
    // Only the option changes the registry of the project.
    assert_eq!(after["packageRegistryUrl"], "https://other.test");
    let args = [&args[..], &["--registry", &registry.url]].concat();
    ensure!(registry_of_shell(&project, &args)?.status.success());
    assert_eq!(config(&project)?["packageRegistryUrl"], registry.url);
    Ok(())
}

#[test]
fn a_version_with_other_files_is_refused() -> Result<()> {
    let mut registry = registry()?;
    let folder = {
        let project = Project::new(&registry)?;
        project.save("powerhouse.config.json", CONFIG)?;
        install(&project, &["@team/notes"])?;
        project.folder
    };
    registry.replace("@team/notes", "1.0.0", "changed")?;
    let project = Project {
        registry: &registry,
        folder,
    };
    let before = (project.catalog()?, config(&project)?);
    let args = ["install", "-y", "--registry", &registry.url, "@team/notes"];
    let error = fails(&project, &args)?;
    ensure!(error.contains("must not change"), "{error}");
    assert_eq!((project.catalog()?, config(&project)?), before);
    // Also after the project let go of it.
    done(&project, &["remove", "@team/notes"])?;
    let error = fails(&project, &args)?;
    ensure!(error.contains("must not change"), "{error}");
    fs::remove_dir_all(project.path("ph-packages/@team/notes"))?;
    install(&project, &["@team/notes"])?;
    Ok(())
}

#[test]
fn uninstall_changes_nothing_for_a_wrong_name() -> Result<()> {
    let registry = registry()?;
    let project = Project::new(&registry)?;
    let own = json!({"packages":[
        {"packageName":"@team/typescript","version":"2.0.0"},
        {"packageName":"@team/local","provider":"local"},
    ]});
    project.save("powerhouse.config.json", &own.to_string())?;
    project.add(&["@team/notes"])?;
    let before = project.catalog()?;
    let error = fails(&project, &["uninstall", "@team/notes", "@team/absent"])?;
    ensure!(error.contains("no package @team/absent"), "{error}");
    assert_eq!((project.catalog()?, config(&project)?), (before, own));

    // Only TypeScript has the first one, and only the catalog the second one,
    // whose files are gone.
    let result = done(&project, &["uninstall", "@team/typescript"])?;
    assert_eq!(result["removed"][0]["approved"], false);
    assert_eq!(
        config(&project)?["packages"].as_array().map(Vec::len),
        Some(1)
    );
    fs::remove_dir_all(project.path("ph-packages/@team"))?;
    let result = done(&project, &["uninstall", "@team/notes"])?;
    let next = result["removed"][0]["next"].as_str().context("next")?;
    ensure!(next.contains("uninstallPackage"), "{next}");
    assert_eq!(project.catalog()?["catalog"], json!([]));

    // A settings file of the server is the work of its operator.
    project.save("settings.json", "{}")?;
    project.add(&["--switchboard-config", "settings.json", "@team/notes"])?;
    let named = r#"{"packages":[{"packageName":"@team/notes"}]}"#;
    project.save("powerhouse.config.json", named)?;
    let output = project
        .command(&["uninstall", "@team/notes"])
        .env("PH_SWITCHBOARD_CONFIG", "settings.json")
        .output()?;
    let result: Value = serde_json::from_slice(&output.stdout)?;
    let next = result["removed"][0]["next"].as_str().context("next")?;
    ensure!(next.contains("settings file"), "{next}");
    Ok(())
}

/// A server without folders, as in a Worker.
struct Hosted {
    services: Embedded,
    runtime: Runtime,
    url: String,
    token: String,
}
impl Hosted {
    async fn start(files: &Path) -> Result<Self> {
        let mut config = Config::default();
        config.node.examples = false;
        config.authorization.policy = AuthorizationPolicy::DocumentPermissions;
        config.authorization.admins.push(registry::ADMIN.into());
        let models = Models {
            aside: Some(vec![]),
            files: Some(Arc::new(Folder::new(files))),
            ..Default::default()
        };
        let (store, key) = (Arc::new(MemoryStore::default()), AppKey::generate());
        let node = config.node.clone();
        let parts = ph_runtime::Parts::with_models(store, key, None, models, node).await?;
        let runtime = Runtime::assemble(parts).await?;
        let services = Services::build(Parts::new(config, &runtime)).await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        tokio::spawn(axum::serve(listener, services.router()).into_future());
        let mut hosted = Self {
            token: String::new(),
            services,
            runtime,
            url,
        };
        hosted.token = hosted.token(registry::ADMIN).await?;
        Ok(hosted)
    }
    async fn token(&self, address: &str) -> Result<String> {
        let key = AppKey::generate();
        let account = Claims {
            address: address.into(),
            chain_id: 1,
            network_id: "eip155".into(),
            app_key: key.did().into(),
            expires_at: None,
        };
        let credentials = &self.services.api.host.credentials;
        let grant = credentials.change(move |all| all.grant(&account, None));
        grant.await?;
        Ok(key.bearer(address, "eip155", 1, now(), 3600, None)?)
    }
    /// Run the command beside this server.
    async fn install(&self, project: &Project<'_>, token: &str, args: &[&str]) -> Result<Output> {
        let registry = &project.registry.url;
        let options = [
            "install",
            "--yes",
            "--registry",
            registry,
            "--url",
            &self.url,
            "--server-token-env",
            "SERVER_TOKEN",
        ];
        let command = project.command(&[&options, args].concat());
        let mut command = tokio::process::Command::from(command);
        let output = command.env("SERVER_TOKEN", token).output().await?;
        for text in [&output.stdout, &output.stderr] {
            ensure!(!String::from_utf8_lossy(text).contains(token), "the token");
        }
        Ok(output)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_package_goes_to_a_running_server_without_folders() -> Result<()> {
    let mut registry = registry()?;
    // The later version has a part that needs Node.
    let meta = json!({"exports": {"./document-models": "./models.js", "./pieces": "./pieces.js"},
        "dependencies": {"@team/words": "^1.0.0"}});
    let model = include_str!("fixtures/notes.js").replace("TITLE", "new");
    let pieces = "export const pieces = [{name:'mail',entry:'mail.js'}];";
    let mail = "import { spawn } from 'node:child_process'; export default { actions: () => ({ spawn }), triggers: () => ({}) };";
    let files = [
        ("models.js", model.as_str()),
        ("pieces.js", pieces),
        ("mail.js", mail),
    ];
    registry.publish("@team/notes", "1.1.0", meta, &files)?;
    let project = Project::new(&registry)?;
    project.save("models.json", r#"{"models":[{"export":""}]}"#)?;
    let files = tempfile::tempdir()?;
    let hosted = Hosted::start(files.path()).await?;
    let failed = |output: Output| -> Result<String> {
        ensure!(!output.status.success(), "it works");
        Ok(String::from_utf8(output.stderr)?)
    };

    // The rights come first, before anything is downloaded.
    let stranger = hosted
        .token("0x00000000000000000000000000000000000000bb")
        .await?;
    let absent = &["@team/absent"];
    let error = failed(hosted.install(&project, &stranger, absent).await?)?;
    ensure!(error.contains("one of the administrators"), "{error}");
    let error = failed(hosted.install(&project, "wrong-token", absent).await?)?;
    ensure!(error.contains("refused the token"), "{error}");
    let error = failed(
        hosted
            .install(&project, &hosted.token, &["@team/notes"])
            .await?,
    )?;
    ensure!(
        error.contains("the piece default needs Node (child_process)"),
        "{error}"
    );
    assert_eq!(fs::read_dir(files.path())?.count(), 0);

    // A second try after a lost answer changes nothing, and a later version
    // replaces the first one. A recipe leaves out the piece.
    let first: &[&str] = &["@team/notes@1.0.0"];
    for args in [first, first, &["@team/notes", "--recipe", "models.json"]] {
        let output = hosted.install(&project, &hosted.token, args).await?;
        let error = String::from_utf8_lossy(&output.stderr);
        ensure!(output.status.success(), "{args:?}: {error}");
        let report: Value = serde_json::from_slice(&output.stdout)?;
        let digest = report["installed"][0]["digest"]
            .as_str()
            .context("digest")?;
        let version = report["installed"][0]["version"].as_str();
        let runs = hosted
            .runtime
            .manager
            .get("@team/notes")
            .context("installed")?;
        assert_eq!(
            (runs.digest.as_str(), runs.version.as_deref()),
            (digest, version)
        );
        assert_eq!(runs.registry_url, registry.url);
    }
    let model = hosted.runtime.reactor().registry();
    let model = model.latest("team/notes").context("the model")?;
    assert_eq!(model.definition()["model"]["description"], "new");
    // The project of the caller has no part in this.
    ensure!(!project.path("ph-packages").exists());

    // Another server, such as a native one, has no such route.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(axum::serve(listener, axum::Router::new()).into_future());
    let args = [
        "install",
        "--url",
        &url,
        "--server-token-env",
        "SERVER_TOKEN",
        "x",
    ];
    let output = project.command(&args).env("SERVER_TOKEN", "x").output()?;
    let error = failed(output)?;
    ensure!(
        error.contains("takes no packages over the network"),
        "{error}"
    );
    hosted.services.close().await?;
    hosted.runtime.close().await
}
