use crate::shared::{self, uses};
use anyhow::{Context, Result, ensure};
use clap::{Args, Subcommand};
use ph_host::{Deployment, Export, Sources};
use serde_json::{Value, json};
mod launch;
pub use launch::{Build, Control, Dev, Run};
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
        /// Prepared TypeScript checkout, read-only.
        #[arg(long, env = "PH_TS_SOURCE")]
        source: PathBuf,
        #[arg(short, long)]
        output: PathBuf,
    },
    /// Inspect one data-only ph-host-export file without loading a project module.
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
    /// JSON name-to-string map of explicit settings. Public values only.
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
    fn sources(&self) -> Result<Sources> {
        let root = match &self.project_root {
            Some(root) => project_path(root)?,
            None => project_path(
                self.file
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new(".")),
            )?,
        };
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
            sources.env = serde_json::from_slice(&fs::read(file)?)?;
        }
        if let Some(file) = &self.outputs {
            let entries: serde_json::Map<String, Value> = serde_json::from_slice(&fs::read(file)?)?;
            for (name, value) in entries {
                sources.outputs.insert((name.clone(), name), value);
            }
        }
        Ok(sources)
    }
    fn deployment(&self) -> Result<Deployment> {
        Export::read(&fs::read(&self.file)?)?.deploy(self.sources()?)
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
    server.validate()?;
    Ok(server)
}

fn configs(deployment: Deployment, root: &Path, packages: &[PathBuf]) -> Result<Value> {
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
    if let Some(s) = deployment.switchboard {
        let server = config(&s, &manifests)?;
        // An export carries no access policy and no keyframe rules. Leave both
        // out, so that the project file and the environment still decide them.
        let mut settings = json!(server);
        settings.as_object_mut().unwrap().remove("authorization");
        settings["node"]
            .as_object_mut()
            .unwrap()
            .remove("keyframes");
        put("switchboard.json", settings)?;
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
    fs::rename(tmp.path(), root)?;
    Ok(summary)
}

fn export_host(name: &str, project: &Path, source: &Path) -> Result<Export> {
    ensure!(
        name != "." && name != ".." && !name.contains(['/', '\\']) && !name.is_empty(),
        "expected a host folder name"
    );
    let entry = dunce::canonicalize(source.join("packages/host-core/dist/index.mjs"))
        .context("prepare the TypeScript host-core package")?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("host.json");
    let status = Process::new("node")
        .args([
            "--input-type=module",
            "--eval",
            include_str!("../js/host.mjs"),
            "--",
        ])
        .arg(entry)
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
    pub fn run(&self, packages: &[PathBuf]) -> Result<Value> {
        match self {
            Self::Export {
                name,
                project,
                source,
                output,
            } => {
                ensure!(!output.try_exists()?, "host export already exists");
                let export = export_host(name, project, source)?;
                save(output, &json!(export))?;
                Ok(
                    json!({"host":name,"output":output,"members":export.members.keys().collect::<Vec<_>>()}),
                )
            }
            Self::Inspect(input) => Ok(json!(input.deployment()?)),
            Self::Import { input, output } => configs(input.deployment()?, output, packages),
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
