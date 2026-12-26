//! `ph-rs publish`, `ph-rs unpublish` and `ph-rs registry-login` with a
//! registry on this computer. npm has its own empty configuration here.
use crate::registry;

use anyhow::{Context, Result, ensure};
use ph_packages::{Artifact, ExtensionEntry, PackageManifest};
use ph_runtime::Wallet;
use registry::{Project, Registry};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    process::{Output, Stdio},
};

const NAME: &str = "@team/boards";

fn manifest() -> PackageManifest {
    let mut manifest = PackageManifest::new(NAME);
    manifest.extensions.push(ExtensionEntry {
        kind: "function".into(),
        path: "index.js".into(),
        export: "first".into(),
        options: Value::Null,
    });
    manifest
}
/// Write a package as `ph-rs build` does, for the version.
fn package(project: &Project, version: &str) -> Result<()> {
    let folder = project.path("dist/package");
    fs::create_dir_all(&folder)?;
    let text = |value: Value| value.to_string();
    let files = [
        ("index.js", "export const first = 1;\n".to_owned()),
        (
            "powerhouse.manifest.json",
            text(json!({"name":NAME,"version":version,"documentModels":[]})),
        ),
        (
            "package.json",
            text(json!({
                "name":NAME, "version":version, "type":"module",
                "files":["index.js","powerhouse.manifest.json","powerhouse.json"],
                "scripts":{"prepack":"node -e \"process.exit(1)\"","prepublishOnly":"node -e \"process.exit(1)\""},
            })),
        ),
    ];
    let mut manifest = manifest();
    for (name, text) in files {
        fs::write(folder.join(name), text)?;
        manifest.artifacts.push(Artifact::capture(&folder, name)?);
    }
    fs::write(folder.join("README.md"), "# Boards\n")?;
    fs::write(
        folder.join("powerhouse.json"),
        serde_json::to_vec(&manifest)?,
    )?;
    Ok(())
}
/// A project with an own data folder.
fn project(registry: &Registry) -> Result<Project<'_>> {
    let project = Project::new(registry)?;
    package(&project, "1.0.0")?;
    let config = json!({"packageRegistryUrl": registry.url});
    project.save("powerhouse.config.json", &config.to_string())?;
    Ok(project)
}
/// Run a command that must work, and read its JSON.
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
fn answer(project: &Project, args: &[&str], answer: &str) -> Result<Output> {
    let mut command = project.command(args);
    command.stdin(Stdio::piped());
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn()?;
    // The command can fail before it reads this.
    let _ = child
        .stdin
        .take()
        .context("stdin")?
        .write_all(answer.as_bytes());
    Ok(child.wait_with_output()?)
}
fn info(project: &Project) -> Result<Value> {
    done(project, &["registry", "info", NAME])
}

#[test]
fn a_built_package_is_published_and_found_in_the_registry() -> Result<()> {
    let registry = Registry::start()?;
    let project = project(&registry)?;

    // A trial changes nothing.
    let trial = done(&project, &["publish", "--dry-run"])?;
    assert_eq!(trial["published"], false);
    fails(&project, &["registry", "info", NAME])?;

    let published = done(&project, &["publish", "--access", "public"])?;
    assert_eq!(published["published"], true);
    assert_eq!(
        (&published["name"], &published["version"], &published["tag"]),
        (&json!(NAME), &json!("1.0.0"), &json!("latest"))
    );
    assert_eq!(published["integrity"], trial["integrity"], "one tarball");
    let found = info(&project)?;
    ensure!(found["latestVersion"] == "1.0.0", "{found}");
    // The registry has the checked files.
    let lock = done(&project, &["registry", "lock", NAME, "-o", "lock.json"]);
    let lock = match lock {
        Ok(lock) => lock,
        Err(_) => serde_json::from_slice(&fs::read(project.path("lock.json"))?)?,
    };
    ensure!(
        lock.to_string()
            .contains(published["integrity"].as_str().context("integrity")?),
        "{lock}"
    );
    let error = fails(&project, &["publish"])?;
    ensure!(
        error.contains("npm failed"),
        "the same version again: {error}"
    );

    // A prerelease never becomes the latest version by accident.
    package(&project, "1.1.0-dev.3")?;
    let error = fails(&project, &["publish"])?;
    ensure!(error.contains("--tag dev"), "{error}");
    let published = done(&project, &["publish", "--tag", "dev"])?;
    assert_eq!(published["tag"], "dev");
    let found = info(&project)?;
    assert_eq!(found["latestVersion"], "1.0.0", "{found}");
    assert_eq!(found["distTags"]["dev"], "1.1.0-dev.3", "{found}");
    Ok(())
}

#[test]
fn a_changed_file_stops_the_publication() -> Result<()> {
    let registry = Registry::start()?;
    let project = project(&registry)?;
    let file = project.path("dist/package/index.js");
    let text = fs::read(&file)?;
    fs::write(&file, "export const first = 2;\n")?;
    let error = fails(&project, &["publish"])?;
    ensure!(
        error.contains("not the package of the last build"),
        "{error}"
    );
    fs::write(&file, text)?;

    // npm also packs a file that package.json names and the manifest does not.
    fs::write(project.path("dist/package/LICENSE.js"), "license")?;
    fs::write(project.path("dist/package/.npmrc"), "")?;
    let meta = project.path("dist/package/package.json");
    let more = fs::read_to_string(&meta)?.replace("\"index.js\",", "\"index.js\",\"extra.js\",");
    fs::write(&meta, more)?;
    fs::write(project.path("dist/package/extra.js"), "extra")?;
    let folder = project.path("dist/package");
    let mut manifest = manifest();
    for name in ["index.js", "package.json", "powerhouse.manifest.json"] {
        manifest.artifacts.push(Artifact::capture(&folder, name)?);
    }
    fs::write(
        folder.join("powerhouse.json"),
        serde_json::to_vec(&manifest)?,
    )?;
    let error = fails(&project, &["publish"])?;
    ensure!(
        error.contains("extra.js, which the manifest does not pin"),
        "{error}"
    );
    fails(&project, &["registry", "info", NAME])?;
    Ok(())
}

/// A program with the name of npm sees what npm gets, and changes a file at the
/// worst moment.
#[cfg(unix)]
#[test]
fn npm_gets_the_checked_tarball_and_no_token_in_its_arguments() -> Result<()> {
    use registry::TOKEN;
    use std::os::unix::fs::PermissionsExt;
    let registry = Registry::start()?;
    let project = project(&registry)?;
    let bin = project.path("bin");
    fs::create_dir(&bin)?;
    let npm = bin.join("npm");
    let script = r#"#!/bin/sh
echo "$@" >> "$HOME/arguments"
if [ -f "$HOME/before-pack" ] && [ "$1" = pack ]; then
  echo "// late" >> "$HOME/dist/package/$(cat "$HOME/before-pack")"
fi
if [ "$1" = publish ]; then echo "// late" >> "$HOME/dist/package/index.js"; fi
PATH="${PATH#*:}" exec npm "$@"
"#;
    fs::write(&npm, script)?;
    fs::set_permissions(&npm, fs::Permissions::from_mode(0o755))?;
    let old = std::env::var("PATH")?;
    let publish = || -> Result<Output> {
        let args = [
            "publish",
            "--registry",
            &registry.url,
            "--token-env",
            "TEAM_TOKEN",
        ];
        let mut command = project.command(&args);
        command.env("PATH", format!("{}:{old}", bin.display()));
        Ok(command.output()?)
    };

    for name in ["index.js", "README.md"] {
        project.save("before-pack", name)?;
        let output = publish()?;
        let error = String::from_utf8(output.stderr)?;
        ensure!(!output.status.success(), "{name} changed");
        ensure!(error.contains("changed after the check"), "{error}");
        package(&project, "1.0.0")?;
    }
    fails(&project, &["registry", "info", NAME])?;
    fs::remove_file(project.path("before-pack"))?;

    // A change after the pack cannot reach the registry.
    let output = publish()?;
    let error = String::from_utf8(output.stderr)?;
    ensure!(output.status.success(), "{error}");
    let fetched = registry.path("published/@team-boards-1.0.0/package/index.js");
    assert_eq!(fs::read_to_string(fetched)?, "export const first = 1;\n");

    let arguments = fs::read_to_string(project.path("arguments"))?;
    ensure!(
        arguments.contains("publish ./") && !arguments.contains(TOKEN),
        "{arguments}"
    );
    for line in arguments.lines() {
        ensure!(line.contains("--ignore-scripts"), "{line}");
    }
    Ok(())
}

#[test]
fn without_a_token_the_error_says_how_to_log_in() -> Result<()> {
    let registry = Registry::start()?;
    let project = project(&registry)?;
    project.save("user.npmrc", "")?;
    for args in [&["publish"][..], &["unpublish", NAME, "--yes"]] {
        let error = fails(&project, args)?;
        for part in [
            "not authenticated",
            "ph-rs login",
            "npm login --registry",
            "--token-env",
        ] {
            ensure!(error.contains(part), "{part}: {error}");
        }
    }
    let error = fails(&project, &["registry-login"])?;
    ensure!(error.contains("ph-rs login"), "{error}");
    // A wrong token is the same mistake, and never in the output.
    let args = [
        "publish",
        "--registry",
        &registry.url,
        "--token-env",
        "OTHER",
    ];
    let output = project
        .command(&args)
        .env("OTHER", "wrong-secret")
        .output()?;
    let error = String::from_utf8(output.stderr)?;
    ensure!(
        !output.status.success() && error.contains("ph-rs login"),
        "{error}"
    );
    ensure!(!error.contains("wrong-secret"), "{error}");
    Ok(())
}

#[test]
fn a_version_that_npm_would_change_is_refused() -> Result<()> {
    let registry = Registry::start()?;
    let project = project(&registry)?;
    package(&project, "1.0.0+build.5")?;
    let error = fails(&project, &["publish"])?;
    ensure!(error.contains("after the plus sign"), "{error}");
    let args = ["unpublish", "@team/boards@1.0.0+build.5", "--yes"];
    let error = fails(&project, &args)?;
    ensure!(error.contains("exact version"), "{error}");

    // A package without the tag latest can still go.
    package(&project, "1.0.0-dev.1")?;
    done(&project, &["publish", "--tag", "dev"])?;
    done(&project, &["unpublish", NAME, "--yes"])?;
    fails(&project, &["registry", "info", NAME])?;
    Ok(())
}

/// The temporary folder of macOS is behind a link.
#[cfg(unix)]
#[test]
fn a_temporary_folder_behind_a_link_works() -> Result<()> {
    let registry = Registry::start()?;
    let project = project(&registry)?;
    fs::create_dir(project.path("real"))?;
    std::os::unix::fs::symlink(project.path("real"), project.path("link"))?;
    // npm finds its configuration from here, and runs in another folder.
    let output = project
        .command(&["publish"])
        .env("TMPDIR", project.path("link"))
        .env("NPM_CONFIG_USERCONFIG", "user.npmrc")
        .output()?;
    let error = String::from_utf8(output.stderr)?;
    ensure!(output.status.success(), "{error}");
    Ok(())
}

#[test]
fn a_version_is_removed_only_after_a_yes() -> Result<()> {
    let registry = Registry::start()?;
    let project = project(&registry)?;
    done(&project, &["publish"])?;
    package(&project, "1.1.0")?;
    done(&project, &["publish"])?;
    let current = info(&project)?;

    let silent = answer(&project, &["unpublish"], "")?;
    let error = String::from_utf8(silent.stderr)?;
    ensure!(
        !silent.status.success() && error.contains("--yes"),
        "{error}"
    );
    let refused = answer(&project, &["unpublish"], "n\n")?;
    let refused: Value = serde_json::from_slice(&refused.stdout)?;
    assert_eq!(refused["unpublished"], false);
    assert_eq!(info(&project)?, current);
    for wrong in ["@team/boards@^1.0.0", "@team/boards@latest"] {
        let error = fails(&project, &["unpublish", wrong, "--yes"])?;
        ensure!(error.contains("exact version"), "{error}");
    }
    fails(&project, &["unpublish", "@team/boards@9.0.0", "--yes"])?;

    // Without a name it is the version of the last build.
    let removed = answer(&project, &["unpublish"], "yes\n")?;
    let error = String::from_utf8(removed.stderr)?;
    ensure!(error.contains("@team/boards@1.1.0"), "{error}");
    let removed: Value = serde_json::from_slice(&removed.stdout)?;
    assert_eq!(removed["unpublished"], true);
    assert_eq!(info(&project)?["versions"], json!(["1.0.0"]));
    done(&project, &["unpublish", NAME, "--yes"])?;
    fails(&project, &["registry", "info", NAME])?;
    Ok(())
}

#[test]
fn the_account_of_a_sign_in_publishes_and_saves_a_token_for_npm() -> Result<()> {
    let registry = Registry::start()?;
    let project = project(&registry)?;
    let other = "//other.test/:_authToken=kept\n";
    project.save("user.npmrc", other)?;
    let status = done(&project, &["--data-dir", "data", "identity", "status"])?;
    let key = status["account"]["appKey"]
        .as_str()
        .context("key")?
        .to_owned();
    let wallet = Wallet::create(project.path("wallet.json"), "password")?;
    let proof = wallet.delegate(&key, "test", 1, 7)?;
    project.save("proof.json", &serde_json::to_string(&proof)?)?;
    done(
        &project,
        &["--data-dir", "data", "identity", "bind", "proof.json"],
    )?;

    // npm has no token here, so the registry accepts the one of the account.
    done(&project, &["--data-dir", "data", "publish"])?;
    assert_eq!(fs::read_to_string(project.path("user.npmrc"))?, other);
    package(&project, "1.1.0")?;
    // The token names this address, so for the registry it is a wrong one. A
    // new login would not help, and the error says what does.
    let address = format!("{}/", registry.url);
    let args = ["--data-dir", "data", "publish", "--registry", &address];
    let error = fails(&project, &args)?;
    ensure!(
        error.contains("ph-rs logout") && error.contains("--token-env"),
        "{error}"
    );

    let saved = done(
        &project,
        &["--data-dir", "data", "registry-login", "--expiry", "2h"],
    )?;
    assert_eq!(saved["expiresIn"], "2 hours");
    let settings = fs::read_to_string(project.path("user.npmrc"))?;
    let host = registry.url.trim_start_matches("http:");
    let token = settings
        .strip_prefix(other)
        .and_then(|line| line.strip_prefix(&format!("{host}/:_authToken=")))
        .with_context(|| settings.clone())?
        .trim_end();
    ensure!(!saved.to_string().contains(token), "token in the output");
    // Now npm knows it, also without the account.
    done(&project, &["--data-dir", "empty", "publish"])?;
    assert_eq!(info(&project)?["latestVersion"], "1.1.0");
    Ok(())
}
