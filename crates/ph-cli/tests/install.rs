//! `ph-rs install`, `ph-rs list` and `ph-rs uninstall` against a local
//! registry, up to a server that has the package and then lacks it.
mod registry;

use anyhow::{Context, Result, ensure};
use registry::{ADMIN, Project, Server, registry};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    process::{Output, Stdio},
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
fn serve(project: &Project) -> Result<Server> {
    let settings = json!({
        "server": {"port": 0},
        "node": {"dataDir": "data", "examples": false},
        "authorization": {"policy": "ADMIN_ONLY", "admins": [ADMIN]},
    });
    project.save("server.json", &settings.to_string())?;
    Server::open(project, "server.json")
}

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

    let server = serve(&project)?;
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
    let server = serve(&project)?;
    let created = server.create().await?;
    ensure!(created["errors"].is_array(), "still there: {created}");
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
    for (text, reason) in [
        ("", "--yes"),
        ("n\n", "nothing changed"),
        ("\n", "nothing changed"),
    ] {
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
    for command in [&["install", "--yes"][..], &["package", "add"]] {
        let args = [command, &["--registry", &registry.url, "@team/notes"]].concat();
        let error = fails(&project, &args)?;
        ensure!(error.contains("must not change"), "{error}");
    }
    assert_eq!((project.catalog()?, config(&project)?), before);
    // Also after the project let go of it.
    done(&project, &["remove", "@team/notes"])?;
    let args = ["install", "-y", "--registry", &registry.url, "@team/notes"];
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
