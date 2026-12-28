use crate::notices::{Notices, RECORD, THIRD_PARTY, WASM};
use crate::{
    sdk,
    shared::{self, uses},
};
use anyhow::{Context, Result, ensure};
use clap::Subcommand;
use ph_connect::{Bundle, Shell, pack};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::Command as Process,
};

#[derive(Subcommand)]
pub enum Command {
    /// Prepare a reusable Connect shell from a trusted checkout.
    Shell {
        #[arg(long, env = "PH_TS_SOURCE")]
        source: PathBuf,
        #[arg(long)]
        sdk: Option<PathBuf>,
        #[arg(short, long)]
        output: PathBuf,
    },
    /// Compile a code-first project with the Connect UI and Rust worker.
    #[command(args = uses(shared::PACKAGES))]
    Build {
        /// App with web/Cargo.toml or app.tsx, a public configuration and code-first models.
        project: PathBuf,
        /// Prepared Powerhouse TypeScript checkout, opened read-only.
        #[arg(long, env = "PH_TS_SOURCE")]
        source: Option<PathBuf>,
        /// Reuse a trusted shell without reading a TypeScript checkout.
        #[arg(long, env = "PH_CONNECT_SHELL")]
        shell: Option<PathBuf>,
        /// Require an exact SHA-256 of the reusable shell archive.
        #[arg(long, requires = "shell", env = "PH_CONNECT_SHELL_SHA256")]
        shell_sha256: Option<String>,
        /// Rust SDK checkout with npm dependencies installed.
        #[arg(long)]
        sdk: Option<PathBuf>,
        /// Override the project's public powerhouse.config.json.
        #[arg(long)]
        settings: Option<PathBuf>,
        /// Use the existing browser Wasm artifacts.
        #[arg(long)]
        no_build: bool,
        /// Include a prebuilt code-first Rust model package. Repeat to compose packages.
        #[arg(long, value_name = "PACKAGE.wasm")]
        wasm: Vec<PathBuf>,
        /// A fresh Connect bundle, e.g. ./web.zip.
        #[arg(short, long)]
        output: PathBuf,
    },
    /// Pack a dedicated public web distribution without invoking Node.
    Pack {
        directory: PathBuf,
        #[arg(short, long)]
        output: PathBuf,
    },
    /// Validate a package without starting a server.
    Inspect {
        bundle: PathBuf,
        /// Inspect a reusable shell instead of a deployable site.
        #[arg(long)]
        shell: bool,
        #[arg(long)]
        sha256: Option<String>,
    },
}

pub(crate) const NO_SHELL: &str = "the browser app needs the Connect UI. Set PH_CONNECT_SHELL or --shell to an archive of `ph-rs connect shell`, or PH_TS_SOURCE or --source to a prepared Powerhouse TypeScript checkout";

/// The toolchain of this folder must be able to build for the browser.
pub(crate) fn wasm_target(folder: &Path) -> Result<()> {
    const TARGET: &str = "wasm32-unknown-unknown";
    let mut command = Process::new("rustc");
    command.args(["--print", "target-libdir", "--target", TARGET]);
    let output = command.current_dir(folder).output()?;
    let library = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    ensure!(
        Path::new(&library).is_dir(),
        "this build needs the Rust target {TARGET}. Run `rustup target add {TARGET}` in {}",
        folder.display()
    );
    Ok(())
}

/// Name each missing tool before the slow part of a build.
fn tools(sdk: &Path, project: &Path, compile: bool) -> Result<()> {
    let node = |script: &str| {
        let mut command = Process::new("node");
        command.args(["--input-type=module", "--eval", script]);
        let output = command.current_dir(sdk).output();
        output.context("the browser app needs Node 24. Install it, and add `node` to the PATH")
    };
    node("")?;
    ensure!(
        sdk.join("node_modules/esbuild").is_dir(),
        "the browser app needs the npm packages of the SDK. Run `npm ci --ignore-scripts` in {}",
        sdk.display()
    );
    if compile {
        wasm_target(sdk)?;
        wasm_target(project)?;
    }
    let found = node(
        "import { program } from './crates/ph-connect-worker/js/bindgen.mjs';
         try { program(); } catch (error) { console.error(error.message); process.exit(1); }",
    )?;
    ensure!(
        found.status.success(),
        "the browser app needs wasm-bindgen. {}",
        String::from_utf8_lossy(&found.stderr).trim()
    );
    Ok(())
}

fn compiler(
    sdk: &Path,
    source: Option<&Path>,
    shell: Option<&Path>,
    script: &str,
    arguments: &[&std::ffi::OsStr],
    licenses: &Path,
) -> Result<()> {
    let mut command = Process::new("node");
    command
        .arg(script)
        .args(arguments)
        .current_dir(sdk)
        .env("PH_LICENSE_INPUTS", licenses)
        .env_remove("PH_TS_SOURCE")
        .env_remove("PH_CONNECT_SHELL_DIRECTORY");
    if let Some(dir) = shell {
        command.env("PH_CONNECT_SHELL_DIRECTORY", dir);
    } else {
        let root = dunce::canonicalize(source.context(NO_SHELL)?)
            .context("missing Powerhouse source checkout")?;
        command.env("PH_TS_SOURCE", root);
    }
    let result = command
        .output()
        .with_context(|| format!("starting {script}"))?;
    ensure!(
        result.status.success(),
        "{script} failed\n{}\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    for line in String::from_utf8_lossy(&result.stderr).lines() {
        if line.starts_with("warning: ") {
            eprintln!("{line}");
        }
    }
    Ok(())
}

impl Command {
    pub fn run(&self, manifests: &[PathBuf]) -> Result<Value> {
        Ok(match self {
            Self::Pack { directory, output } => {
                if !directory.join(THIRD_PARTY).is_file() {
                    eprintln!("warning: the site has no {THIRD_PARTY}");
                }
                json!(pack(directory, output)?)
            }
            Self::Shell {
                source,
                sdk,
                output,
            } => {
                ensure!(!output.try_exists()?, "output file already exists");
                let tmp = tempfile::tempdir()?;
                let list = tempfile::NamedTempFile::new()?;
                compiler(
                    &sdk::with_packages(sdk.as_deref())?,
                    Some(source),
                    None,
                    "crates/ph-connect/js/shell.mjs",
                    &[tmp.path().as_os_str()],
                    list.path(),
                )?;
                let mut notices = Notices::default();
                notices.npm(list.path())?;
                notices.save(&tmp.path().join(RECORD))?;
                json!(Shell::pack(tmp.path(), output)?)
            }
            Self::Inspect {
                bundle,
                sha256,
                shell: true,
            } => {
                let artifact = Shell::open(bundle, sha256.as_deref())?;
                json!({"manifest":artifact.info,"inventory":artifact.inventory})
            }
            Self::Inspect {
                bundle,
                sha256,
                shell: false,
            } => {
                json!(Bundle::open(bundle, sha256.as_deref())?.inventory)
            }
            Self::Build {
                project,
                source,
                shell,
                shell_sha256,
                sdk,
                no_build,
                wasm,
                settings,
                output,
            } => {
                ensure!(!output.try_exists()?, "output file already exists");
                let project = dunce::canonicalize(project).context("missing Connect project")?;
                // Refuse a setting that this port lacks before the slow part.
                let config = settings
                    .clone()
                    .unwrap_or_else(|| project.join("powerhouse.config.json"));
                let (public, replay) = public_settings(&config)?;
                ensure!(shell.is_some() || source.is_some(), NO_SHELL);
                let sdk = sdk::root(sdk.as_deref())?;
                tools(&sdk, &project, !*no_build)?;
                let kit = shell
                    .as_ref()
                    .map(|p| Shell::open(p, shell_sha256.as_deref())?.materialize())
                    .transpose()?;
                let inputs = tempfile::tempdir()?;
                let list = inputs.path().join("npm.json");
                let step = |script: &str, arguments: &[&std::ffi::OsStr]| -> Result<()> {
                    compiler(
                        &sdk,
                        source.as_deref(),
                        kit.as_ref().map(|d| d.path()),
                        script,
                        arguments,
                        &list,
                    )
                };
                if !*no_build {
                    let mut worker = vec!["--runtime-only".as_ref()];
                    if public.pointer(WORKFLOWS) == Some(&json!(true)) {
                        worker.push("--workflows".as_ref());
                    }
                    step("crates/ph-connect-worker/js/build.mjs", &worker)?;
                    let result = Process::new("cargo")
                        .args([
                            "build",
                            "--locked",
                            "--target-dir",
                            "target",
                            "-p",
                            "ph-system-models",
                            "--examples",
                            "--features",
                            GUEST,
                            "--release",
                            "--target",
                            "wasm32-unknown-unknown",
                        ])
                        .current_dir(&sdk)
                        .status()?;
                    ensure!(result.success(), "platform model build failed");
                }
                let tmp = tempfile::tempdir()?;
                let mut packages = Vec::new();
                let mut notices = Notices::default();
                let model = ["--no-default-features".to_owned()];
                for part in ["ph-connect-worker", "ph-system-models"] {
                    notices.cargo(&sdk.join("crates").join(part), WASM, &[])?;
                }
                let web = project.join("web");
                let rust_ui = web.join("Cargo.toml").is_file();
                let mut root = project.join("models");
                if rust_ui && !root.join("Cargo.toml").is_file() {
                    root = project.clone();
                }
                if root.join("Cargo.toml").try_exists()? {
                    packages.push(model_wasm(&root, *no_build)?);
                    notices.cargo(&root, WASM, &model)?;
                }
                for path in wasm {
                    ensure!(
                        path.is_file() && path.extension().is_some_and(|ext| ext == "wasm"),
                        "expected a Wasm package at {}",
                        path.display()
                    );
                    packages.push(dunce::canonicalize(path)?);
                    let name = path.file_name().context("Wasm file name")?;
                    notices.prebuilt(&name.to_string_lossy());
                }
                let settings = inputs.path().join("settings.json");
                std::fs::write(&settings, serde_json::to_vec(&public)?)?;
                let approval =
                    crate::browser_packages::prepare(manifests, &packages, inputs.path())?;
                let mut args = vec![
                    project.as_os_str(),
                    tmp.path().as_os_str(),
                    settings.as_os_str(),
                    approval.path.as_os_str(),
                ];
                let editor;
                if rust_ui {
                    editor = project_wasm(&web, *no_build)?;
                    args.push(editor.as_os_str());
                    notices.cargo(&web, WASM, &model)?;
                }
                step("crates/ph-connect/js/build.mjs", &args)?;
                approval.check(tmp.path(), replay)?;
                for manifest in manifests {
                    notices.prebuilt(&ph_packages::verify(manifest)?.name);
                }
                notices.npm(&list)?;
                if let Some(kit) = &kit {
                    notices.merge(&kit.path().join(RECORD))?;
                }
                notices.write(tmp.path(), "LICENSE.txt")?;
                // For a server that cannot send the policy as a header.
                let page = tmp.path().join("index.html");
                std::fs::write(
                    &page,
                    ph_connect::protect(&std::fs::read_to_string(&page)?)?,
                )?;
                json!(pack(tmp.path(), output)?)
            }
        })
    }
}

/// The public setting that decides whether the page loads the workflow screens.
const WORKFLOWS: &str = "/connect/app/workflowsEnabled";

/// As in TypeScript, a composition decides alone. Without one, the setting of
/// Connect wins over the one of the whole project. The build does the work of
/// the plugin, because the worker of the site must also permit its drive.
fn workflow_screens(public: &mut Value) -> Result<bool> {
    if let Some(plugins) = public
        .pointer_mut("/connect/composition")
        .and_then(Value::as_array_mut)
    {
        let found = plugins
            .iter()
            .position(|p| p["module"] == ph_host::WORKFLOWS);
        let Some(index) = found else {
            return Ok(false);
        };
        let entry = plugins.remove(index);
        let config = entry["config"].as_object().cloned().unwrap_or_default();
        let mut drives = public
            .pointer("/connect/drives/defaultDrives")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        ph_host::open_workflows(&config, &mut drives).context("connect.composition")?;
        public["connect"]["drives"]["defaultDrives"] = json!(drives);
        return Ok(true);
    }
    let on = |pointer| public.pointer(pointer).and_then(Value::as_bool);
    if on(WORKFLOWS) == Some(false) && on("/workflows/enabled") == Some(true) {
        eprintln!(
            "warning: powerhouse.config.json sets workflows.enabled but also connect.app.workflowsEnabled: false, so the site has no workflow screens. Remove workflowsEnabled from connect.app to follow workflows.enabled"
        );
    }
    Ok(on(WORKFLOWS)
        .or_else(|| on("/workflows/enabled"))
        .unwrap_or(false))
}

/// Refuse what a build would otherwise drop in silence.
fn supported(public: &Value) -> Result<()> {
    let on = |pointer: &str| public.pointer(pointer) == Some(&json!(true));
    for (pointer, reason) in [
        (
            "/connect/app/studioMode",
            "Vetra Studio is not part of a Rust site, and TypeScript 6.4 removes it. Remove the setting. For Workflow Studio, set connect.app.workflowsEnabled to true",
        ),
        (
            "/connect/packages/liveReload",
            "the packages of a site are fixed when it is built. Remove the setting",
        ),
    ] {
        let key = pointer.trim_start_matches('/').replace('/', ".");
        ensure!(!on(pointer), "{key}: {reason}");
    }
    let plugins = public.pointer("/connect/composition");
    for plugin in plugins.and_then(Value::as_array).into_iter().flatten() {
        let name = plugin["module"].as_str().unwrap_or_default();
        ensure!(
            !name.contains("vetra-studio"),
            "connect.composition: a Rust site does not have {name}, and TypeScript 6.4 removes it. Remove the entry"
        );
    }
    Ok(())
}

/// Tell what a build accepts and the site never does.
fn no_effect(public: &Value) -> Option<&'static str> {
    let settings = &public["connect"]["openPanel"];
    let client = settings["clientId"].as_str().unwrap_or_default();
    (!client.is_empty() && settings["trackOperations"] != json!(false)).then_some(
        "connect.openPanel.trackOperations has no effect: a Rust site sends no events about operations to OpenPanel. Set it to false to remove this warning",
    )
}

/// Materialize all five booleans before the TS config builder can insert its
/// own defaults. The UI, Wasm owner and inventory all consume this single
/// normalization.
fn public_settings(path: &Path) -> Result<(Value, ph_sdk::ReplayOptions)> {
    let data = std::fs::read(path)
        .with_context(|| format!("missing public Connect config {}", path.display()))?;
    let mut public: Value = serde_json::from_slice(&data)?;
    supported(&public).with_context(|| {
        let name = path.display();
        format!("{name} has a setting that a Rust site does not support")
    })?;
    if let Some(text) = no_effect(&public) {
        eprintln!("warning: {text}");
    }
    let base = ph_connect::base_path(&public)?;
    let workflows = workflow_screens(&mut public)?;
    let connect = public
        .get_mut("connect")
        .and_then(Value::as_object_mut)
        .context("missing Connect settings")?;
    let refused = || format!("{} has a connect.reactor setting to change", path.display());
    let mut protocol = connect
        .get("reactor")
        .map(|v| serde_json::from_value::<ph_sdk::Protocol>(v.clone()))
        .transpose()
        .with_context(refused)?
        .unwrap_or_default();
    let replay = protocol.resolve().with_context(refused)?;
    protocol.feature_flags = Some(replay.into());
    connect.insert("reactor".into(), json!(protocol));
    let app = connect.entry("app").or_insert_with(|| json!({}));
    let app = app
        .as_object_mut()
        .context("expected settings in connect.app")?;
    app.insert("basePath".into(), json!(base));
    // The packaging scripts and the page read only this one.
    app.insert("workflowsEnabled".into(), json!(workflows));
    Ok((public, replay))
}

/// The feature with which a model exports its functions.
const GUEST: &str = "ph-model/guest";

/// The compiled models of a project, with the functions that a host calls.
pub(crate) fn model_wasm(root: &Path, skip: bool) -> Result<PathBuf> {
    // An earlier SDK always exports them, and does not know the feature.
    let known = !skip
        && crate::project::dependency(root, "ph-model")?
            .is_some_and(|model| model["features"].get("guest").is_some());
    compile_wasm(root, skip, known.then_some(GUEST))
}

pub(crate) fn project_wasm(root: &Path, skip: bool) -> Result<PathBuf> {
    compile_wasm(root, skip, None)
}

fn compile_wasm(root: &Path, skip: bool, feature: Option<&str>) -> Result<PathBuf> {
    let (package, target) = crate::project::package(root, true)?;
    let name = package["targets"]
        .as_array()
        .and_then(|targets| {
            targets.iter().find(|t| {
                t["crate_types"]
                    .as_array()
                    .is_some_and(|types| types.iter().any(|v| v == "cdylib"))
                    && !t["kind"]
                        .as_array()
                        .is_some_and(|k| k.iter().any(|v| v == "example"))
            })
        })
        .and_then(|lib| lib["name"].as_str())
        .with_context(|| format!("{} needs a cdylib library", root.display()))?;
    if !skip {
        let result = Process::new("cargo")
            .current_dir(root)
            .args([
                "build",
                "--locked",
                "--lib",
                "--no-default-features",
                "--release",
                "--target",
                "wasm32-unknown-unknown",
                "--target-dir",
            ])
            .arg(&target)
            .args(feature.iter().flat_map(|name| ["--features", name]))
            .status()?;
        ensure!(result.success(), "Wasm build failed in {}", root.display());
    }
    dunce::canonicalize(
        target
            .join("wasm32-unknown-unknown/release")
            .join(format!("{name}.wasm")),
    )
    .with_context(|| format!("missing {name}.wasm, run ph-rs connect build without --no-build"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_build_names_the_protocol_setting_that_this_port_lacks() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("powerhouse.config.json");
        for (key, value, supported) in [
            ("createSignaturePolicy", "legacy", "v2-required"),
            ("unsupportedStoredDocuments", "read-only", "refuse"),
        ] {
            for (value, accepted) in [(value, false), (supported, true)] {
                let config = json!({"connect":{"reactor":{key:value}}});
                std::fs::write(&path, config.to_string())?;
                // No compiler and no shell can run with this SDK path.
                let build = Command::Build {
                    project: tmp.path().into(),
                    output: tmp.path().join("site.zip"),
                    sdk: Some(tmp.path().into()),
                    settings: None,
                    source: None,
                    shell: None,
                    shell_sha256: None,
                    no_build: true,
                    wasm: vec![],
                };
                let text = format!("{:#}", build.run(&[]).unwrap_err());
                let named = text.contains("connect.reactor")
                    && text.contains(key)
                    && text.contains(supported);
                assert_eq!(named, !accepted, "{text}");
                assert_eq!(public_settings(&path).is_ok(), accepted);
            }
        }
        Ok(())
    }
    #[test]
    fn a_build_names_each_setting_that_it_cannot_apply() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("powerhouse.config.json");
        for (key, config, accepted) in [
            (
                "connect.app.studioMode",
                json!({"connect":{"app":{"studioMode":true}}}),
                false,
            ),
            (
                "connect.composition",
                json!({"connect":{"composition":[{"module":"@powerhousedao/vetra-studio/connect"}]}}),
                false,
            ),
            (
                "connect.packages.liveReload",
                json!({"connect":{"packages":{"liveReload":true}}}),
                false,
            ),
            (
                "connect.app.basePath",
                json!({"connect":{"app":{"basePath":"/graphql"}}}),
                false,
            ),
            (
                "defaults",
                json!({"connect":{"app":{"studioMode":false,"workflowsEnabled":false},
                    "packages":{"liveReload":false}},"workflows":{"enabled":true}}),
                true,
            ),
        ] {
            std::fs::write(&path, config.to_string())?;
            match public_settings(&path) {
                Ok(_) => assert!(accepted, "{key}"),
                Err(error) => {
                    let text = format!("{error:#}");
                    assert!(!accepted && text.contains(key), "{text}");
                }
            }
        }
        std::fs::write(&path, r#"{"connect":{"app":{"basePath":"connect"}}}"#)?;
        let (public, _) = public_settings(&path)?;
        assert_eq!(public["connect"]["app"]["basePath"], "/connect/");
        Ok(())
    }
    #[test]
    fn a_build_warns_about_the_operation_events_of_openpanel() {
        for (settings, warns) in [
            (json!({"clientId": "id"}), true),
            (json!({"clientId": "id", "trackOperations": true}), true),
            (json!({"clientId": "id", "trackOperations": false}), false),
            (json!({"clientId": "", "trackOperations": true}), false),
            (json!(null), false),
        ] {
            let public = json!({"connect": {"openPanel": settings}});
            assert_eq!(no_effect(&public).is_some(), warns, "{public}");
        }
    }
    #[test]
    fn the_workflow_screens_follow_the_settings_as_in_typescript() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("powerhouse.config.json");
        let plugin = json!([{"module":ph_host::WORKFLOWS}]);
        for (config, expected) in [
            (json!({"connect":{}}), false),
            (json!({"connect":{},"workflows":{"documents":true}}), false),
            (json!({"connect":{},"workflows":{"enabled":true}}), true),
            (json!({"connect":{"app":{"workflowsEnabled":true}}}), true),
            (
                json!({"connect":{"app":{"workflowsEnabled":false}},"workflows":{"enabled":true}}),
                false,
            ),
            (json!({"connect":{"composition":plugin}}), true),
            (
                json!({"connect":{"composition":[],"app":{"workflowsEnabled":true}}}),
                false,
            ),
        ] {
            std::fs::write(&path, config.to_string())?;
            let (public, _) = public_settings(&path)?;
            assert_eq!(
                public.pointer(WORKFLOWS),
                Some(&json!(expected)),
                "{config}"
            );
        }
        Ok(())
    }
    #[test]
    fn equal_crate_names_in_different_projects_never_share_a_guest() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        for label in ["alpha", "beta"] {
            let project = tmp.path().join(label).join("tiny");
            crate::scaffold::create(
                &project,
                &crate::sdk::Source::of_project(None)?,
                crate::scaffold::Template::Notes,
            )?;
            for (folder, stem) in [("", "tiny"), ("web", "tiny_web")] {
                let path = project
                    .join("target/wasm32-unknown-unknown/release")
                    .join(format!("{stem}.wasm"));
                std::fs::create_dir_all(path.parent().unwrap())?;
                std::fs::write(&path, label)?;
                let resolved = project_wasm(&project.join(folder), true)?;
                assert_eq!(std::fs::read_to_string(resolved)?, label);
            }
        }
        Ok(())
    }
}
