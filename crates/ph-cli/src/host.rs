use crate::shared::{self, uses};
use anyhow::{Context, Result, ensure};
use clap::{Args, Subcommand};
use ph_host::{Deployment, Export, Hidden, Running, Sources, Verb};
use ph_identity::AuthorizationPolicy;
use serde_json::{Value, json};
mod launch;
mod missing;
pub use launch::{Control, Dev, Launch, PACKAGING};
pub(crate) use launch::{connect_outputs, ready, wait};
use missing::{Supplied, missing};
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::Command as Process,
};

#[derive(Subcommand)]
pub enum Command {
    /// Run a trusted project's host.js using the original host-core exporter.
    Export {
        name: String,
        #[arg(long, default_value = ".")]
        project: PathBuf,
        /// Prepared TypeScript checkout, read-only. The default is the
        /// host-core package that is installed in the project.
        #[arg(long, env = "PH_TS_SOURCE")]
        source: Option<PathBuf>,
        #[arg(short, long, visible_alias = "out")]
        output: PathBuf,
    },
    /// Inspect one data-only ph-host-export file without loading a project module.
    #[command(args = uses(shared::PACKAGES))]
    Inspect(Input),
    /// Write standalone JSON configurations into a fresh directory.
    #[command(args = uses(shared::PACKAGES))]
    Import {
        #[command(flatten)]
        input: Input,
        #[arg(short, long)]
        output: PathBuf,
    },
    /// Resolve a JSON token template with only explicitly supplied sources.
    Resolve(Input),
    /// Validate host-core protocol JSON and print the fleet fingerprint.
    Protocol { file: PathBuf },
}

#[derive(Args)]
pub struct Input {
    /// JSON host export or expression, never executed as a module.
    file: PathBuf,
    /// Root for relative assets. Defaults to the export file's directory.
    #[arg(long)]
    project_root: Option<PathBuf>,
    /// Base for host data paths. Defaults to .powerhouse within the project.
    #[arg(long)]
    user_data: Option<PathBuf>,
    /// JSON name-to-string map for the $env values of the host. It wins over
    /// the environment.
    #[arg(long)]
    variables: Option<PathBuf>,
    /// JSON producer name to outputs map for standalone consumers.
    #[arg(long)]
    outputs: Option<PathBuf>,
}

// Match Node's path.resolve for projectDriveId. Resolving a symlink changes
// the string used in the slug hash even when it names the same directory.
fn project_path(path: &Path) -> Result<PathBuf> {
    let mut absolute = PathBuf::new();
    for component in std::path::absolute(path)?.components() {
        if component == std::path::Component::ParentDir {
            absolute.pop();
        } else {
            absolute.push(component.as_os_str());
        }
    }
    ensure!(absolute.is_dir(), "expected a project directory");
    Ok(absolute)
}

impl Input {
    /// The folder with the `.env` file of the host.
    fn folder(&self) -> &Path {
        let parent = self.file.parent().filter(|p| !p.as_os_str().is_empty());
        let root = self.project_root.as_deref().or(parent);
        root.unwrap_or(Path::new("."))
    }
    fn sources(&self) -> Result<Sources> {
        let root = project_path(self.folder())?;
        let data = match &self.user_data {
            Some(path) => std::path::absolute(path)?,
            None => root.join(".powerhouse"),
        };
        let mut sources = Sources {
            project_root: root
                .to_str()
                .context("expected UTF-8 project path")?
                .to_owned(),
            user_data: data
                .to_str()
                .context("expected UTF-8 profile path")?
                .to_owned(),
            ..Default::default()
        };
        if let Some(file) = &self.variables {
            // An error of the parser would repeat the value.
            let entries: Value = serde_json::from_slice(&fs::read(file)?)
                .ok()
                .context("the file of --variables is not valid JSON")?;
            let entries = entries.as_object();
            for (name, value) in entries.context("the file of --variables must be an object")? {
                let value = value.as_str();
                let value =
                    value.with_context(|| format!("{name} in --variables must be a string"))?;
                sources.env.insert(name.clone(), value.to_owned());
            }
        }
        if let Some(file) = &self.outputs {
            let entries: serde_json::Map<String, Value> = serde_json::from_slice(&fs::read(file)?)?;
            for (name, value) in entries {
                sources.outputs.insert((name.clone(), name), value);
            }
        }
        Ok(sources)
    }
    /// Resolve a host. The names of its variables take the place of their
    /// values in every message.
    fn deploy(
        &self,
        export: &Export,
        verb: Verb,
        running: Option<Running>,
    ) -> Result<(Deployment, Hidden)> {
        let mut sources = self.sources()?;
        sources.running = running;
        sources.verb = verb;
        sources.shell = Some(|name| std::env::var(name).ok());
        let hidden = sources.hidden.clone();
        let deployment = export.deploy(sources).map_err(|e| hidden.error(e))?;
        Ok((deployment, hidden))
    }
    /// The host and what a server of its project would not have.
    fn deployment(&self, packages: &[PathBuf]) -> Result<(Deployment, Hidden)> {
        let (mut deployment, hidden) =
            self.deploy(&Export::read(&fs::read(&self.file)?)?, Verb::Run, None)?;
        if let Some(server) = &deployment.switchboard {
            let project = self.folder();
            let found = Supplied::with_project(project, packages)
                .and_then(|supplied| missing(server, project, &supplied));
            deployment
                .notices
                .extend(found.map_err(|e| hidden.error(e))?);
        }
        Ok((deployment, hidden))
    }
}

fn save(target: &Path, body: &Value) -> Result<()> {
    let mut output = fs::File::create_new(target)?;
    serde_json::to_writer_pretty(&mut output, body)?;
    writeln!(output)?;
    Ok(())
}

fn config(s: &ph_host::Server, manifests: &[PathBuf]) -> Result<ph_switchboard::Config> {
    let mut server = ph_switchboard::Config {
        node: s.node.clone(),
        ..Default::default()
    };
    server.node.packages = manifests.to_owned();
    server.host_plugins = s.host_plugins.clone();
    server.server.host = s.host;
    server.server.port = s.port;
    server.mcp = s.mcp.then(Default::default);
    server.attachments.enabled = s.attachments;
    server.workflow_runtime = s.workflows.then_some(true);
    server.ai = s.ai.clone().map(serde_json::from_value).transpose()?;
    server.analytics = s.analytics.then_some(true);
    server.privacy = s.privacy.clone().map(serde_json::from_value).transpose()?;
    server.authorization.owner_claim = s.owner_claim == Some(true);
    server.authorization.offline_credentials = s.offline_credentials == Some(true);
    Ok(server)
}

/// The same with `config.switchboard`, for a server that starts without the
/// host file.
fn settled(
    s: &ph_host::Server,
    manifests: &[PathBuf],
) -> Result<(ph_switchboard::Config, Vec<String>)> {
    let mut server = config(s, manifests)?;
    let notices = server.environment_notices(|name| s.variable(name, &|_| None))?;
    Ok((server, notices))
}

/// A host file is code of a project. It cannot open this computer to the
/// network without a sign-in, and neither can a variable that somebody set for
/// another server.
fn signed_in(server: &ph_switchboard::Config, also: &str) -> Result<()> {
    let access = &server.authorization;
    ensure!(
        server.server.host.is_loopback()
            || access.policy != AuthorizationPolicy::Open
            || access.access.mode == ph_switchboard::AccessMode::Licensed,
        "this host listens on a network address, so it needs a sign-in. Set config.switchboard.auth.enabled in the host file{also}"
    );
    Ok(())
}

/// The settings file of a server for this host. It has only the access
/// settings that the host names, so that the project file and the environment
/// still decide the others. The host must be safe without them.
fn settings(
    s: &ph_host::Server,
    manifests: &[PathBuf],
    notices: &mut Vec<String>,
) -> Result<Value> {
    let (mut server, found) = settled(s, manifests)?;
    notices.extend(found);
    let mut value = json!(server);
    let named = |names: &[&str]| names.iter().any(|name| s.environment.contains_key(*name));
    let access = value["authorization"].as_object_mut().context("access")?;
    for (key, names) in [
        (
            "policy",
            &["AUTH_ENABLED", "DOCUMENT_PERMISSIONS_ENABLED"][..],
        ),
        ("admins", &["ADMINS"]),
        ("protectedByDefault", &["DEFAULT_PROTECTION"]),
        (
            "requireAuthenticatedCaller",
            &["REQUIRE_AUTHENTICATED_CALLER"],
        ),
        (
            "requireAuthenticatedCallerExemptPaths",
            &["REQUIRE_AUTHENTICATED_CALLER_EXEMPT_PATHS"],
        ),
        (
            "access",
            &[
                "ACCESS",
                "VETRA_GATE_URL",
                "VETRA_APP_ID",
                "ACCESS_GATE_GRACE_MS",
            ],
        ),
    ] {
        if !named(names) {
            access.remove(key);
        }
    }
    for (key, set) in [
        ("ownerClaim", s.owner_claim),
        ("offlineCredentials", s.offline_credentials),
    ] {
        if set.is_none() {
            access.remove(key);
        }
    }
    access.retain(|key, _| {
        !matches!(
            key.as_str(),
            "purgeAuthorities" | "audience" | "maxTokenSeconds"
        )
    });
    if access.is_empty() {
        value
            .as_object_mut()
            .context("settings")?
            .remove("authorization");
    }
    if !named(&["PH_KEYFRAMES"]) {
        value["node"]
            .as_object_mut()
            .context("node")?
            .remove("keyframes");
    }
    signed_in(&server, ". This command does not read AUTH_ENABLED")?;
    let auth = &mut server.authorization;
    if auth.admins.is_empty() && auth.policy == AuthorizationPolicy::AdminOnly && !auth.owner_claim
    {
        notices.push("This host has a sign-in and names no administrator. Set ADMINS before the start, or auth.admins in powerhouse.config.json.".into());
        auth.admins.push(format!("0x{:040}", 0));
    }
    server.validate()?;
    Ok(value)
}

fn configs(mut deployment: Deployment, root: &Path, packages: &[PathBuf]) -> Result<Value> {
    ensure!(!root.try_exists()?, "host output already exists");
    let parent = root
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let tmp = tempfile::tempdir_in(parent)?;
    let mut files = Vec::new();
    let mut put = |file: &str, value: Value| -> Result<()> {
        save(&tmp.path().join(file), &value)?;
        files.push(file.to_owned());
        Ok(())
    };
    let manifests = packages
        .iter()
        .map(dunce::canonicalize)
        .collect::<std::io::Result<Vec<_>>>()?;
    if let Some(s) = &deployment.switchboard {
        put(
            "switchboard.json",
            settings(s, &manifests, &mut deployment.notices)?,
        )?;
    }
    if let Some(mut desktop) = deployment.desktop {
        desktop.packages = manifests;
        put("desktop.json", json!(desktop))?;
    }
    if let Some(connect) = deployment.connect {
        put("connect.json", connect)?;
    }
    let summary = json!({"project":deployment.project,"name":deployment.name,"files":files,"notices":deployment.notices});
    save(&tmp.path().join("deployment.json"), &summary)?;
    ensure!(!root.try_exists()?, "host output already exists");
    ph_packages::archive::rename_folder(tmp.path(), root)?;
    Ok(summary)
}

/// Run the host file of a trusted project. Without a source, the exporter is
/// the one that the project has installed.
fn export_host(name: &str, project: &Path, source: Option<&Path>) -> Result<Export> {
    ensure!(
        name != "." && name != ".." && !name.contains(['/', '\\']) && !name.is_empty(),
        "expected a host folder name"
    );
    let entry = source
        .map(|source| dunce::canonicalize(source.join("packages/host-core/dist/index.mjs")))
        .transpose()
        .context("prepare the TypeScript host-core package")?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("host.json");
    let status = Process::new("node")
        .args([
            "--input-type=module",
            "--eval",
            const { ph_model_js::inline_script(include_str!("../js/host.mjs")) },
            "--",
        ])
        .arg(entry.unwrap_or_default())
        .arg(project_path(project)?)
        .arg(name)
        .arg(&path)
        .stdout(std::process::Stdio::null())
        .status()?;
    ensure!(status.success(), "TypeScript host export failed");
    let export = Export::read(&fs::read(path)?)?;
    Ok(export)
}

impl Command {
    /// The project of a command that reads the variables of a host.
    pub fn folder(&self) -> Option<&Path> {
        match self {
            Self::Inspect(input) | Self::Import { input, .. } => Some(input.folder()),
            _ => None,
        }
    }
    pub fn run(&self, packages: &[PathBuf]) -> Result<Value> {
        match self {
            Self::Export {
                name,
                project,
                source,
                output,
            } => {
                ensure!(!output.try_exists()?, "host export already exists");
                let export = export_host(name, project, source.as_deref())?;
                save(output, &json!(export))?;
                Ok(
                    json!({"host":name,"output":output,"members":export.members.keys().collect::<Vec<_>>()}),
                )
            }
            Self::Inspect(input) => {
                let (mut deployment, hidden) = input.deployment(packages)?;
                if let Some(server) = &deployment.switchboard {
                    let found = settings(server, &[], &mut deployment.notices);
                    found.map_err(|e| hidden.error(e))?;
                }
                Ok(hidden.json(&json!(deployment)))
            }
            Self::Import { input, output } => {
                let (deployment, hidden) = input.deployment(packages)?;
                let summary = configs(deployment, output, packages);
                summary
                    .map_err(|e| hidden.error(e))
                    .map(|v| hidden.json(&v))
            }
            Self::Resolve(input) => input
                .sources()?
                .resolve(&serde_json::from_slice(&fs::read(&input.file)?)?),
            Self::Protocol { file } => {
                let mut protocol: ph_runtime::Protocol = serde_json::from_slice(&fs::read(file)?)?;
                protocol.feature_flags.get_or_insert_default();
                let resolved = protocol.resolve()?;
                Ok(
                    json!({"featureFlags":ph_runtime::FeatureFlags::from(resolved),"fingerprint":resolved.fingerprint()}),
                )
            }
        }
    }
}
