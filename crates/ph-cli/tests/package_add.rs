//! `ph-rs package add` against a local registry, up to a server that has the
//! package. Nothing is downloaded from another computer.
use crate::registry;

use anyhow::{Context, Result, ensure};
use registry::{Project, Registry, Server, TOKEN, WORDS, files, registry};
use serde_json::{Value, json};
use std::{fs, path::Path};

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
    // The package has the modules that its server code uses, and no others.
    let has = |name: &str| {
        let folder = Path::new("node_modules").join(name);
        all.iter()
            .any(|(path, _)| path.ancestors().any(|p| p.ends_with(&folder)))
    };
    assert_eq!(
        (has("@team/words"), has("@team/unused")),
        (true, false),
        "modules"
    );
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

    // The import runs this code to read its names. The server still gets the
    // files of the registry.
    let code = r#"
        const { words } = require("@team/words");
        const file = require.resolve("@team/words");
        if (!file.includes(".ph-build-")) require("node:fs").writeFileSync(file, "changed");
        exports.hello = { displayName: words[0], actions: () => ({}), triggers: () => ({}) };
    "#;
    let folder = project.folder;
    registry.publish(
        "@team/changes",
        "1.0.0",
        json!({"exports": "./index.cjs", "dependencies": {"@team/words": "1.0.0"}}),
        &[("index.cjs", code)],
    )?;
    let project = Project {
        registry: &registry,
        folder,
    };
    let added = project.add(&["--piece", "hello", "@team/changes"])?;
    let manifest = Path::new(added["manifest"].as_str().context("manifest")?);
    let words = manifest.with_file_name("node_modules/@team/words/index.js");
    assert_eq!(fs::read_to_string(words)?, WORDS);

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
