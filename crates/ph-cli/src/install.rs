//! `ph-rs install` and `ph-rs uninstall`: the packages of a project. The file
//! `powerhouse.config.json` names them for the tools of TypeScript, and the
//! approved manifests are the ones that a server in Rust loads. With `--url`,
//! the package goes to a server without folders instead.
use crate::{
    approve::{self, List, Object, Source, Task},
    guest,
    upload::Uploads,
};
use anyhow::{Context, Result, ensure};
use ph_registry::Request;
use ph_switchboard::project_catalog;
use serde_json::{Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(clap::Args)]
pub struct Install {
    /// The npm names, each with a version or a tag. The default is latest.
    #[arg(value_name = "NAME[@VERSION]", required = true)]
    packages: Vec<String>,
    #[command(flatten)]
    source: Source,
    /// Approve the packages without a question, for a script.
    #[arg(long, short)]
    yes: bool,
    /// The folder of the project.
    #[arg(long, default_value = ".")]
    project: PathBuf,
    /// Upload the packages to this running server and install them there, such
    /// as https://docs.example.org. The server must have no folders, like one
    /// in a Worker. The project does not change.
    #[arg(long, value_name = "URL")]
    url: Option<String>,
    /// Name of an environment variable with the token of an administrator of
    /// the server in --url. `ph-rs access-token` prints one.
    #[arg(long = "server-token-env", value_name = "VARIABLE", requires = "url")]
    admin_token_env: Option<String>,
}
impl Install {
    pub async fn run(&self) -> Result<Value> {
        let project = guest::home(&self.project)?;
        if let Some(url) = &self.url {
            let server = Uploads::open(url, self.admin_token_env.as_deref()).await?;
            let task = Task {
                source: &self.source,
                project: &project,
                settings: None,
                at_start: false,
                ask: !self.yes,
                online: Some(url),
            };
            let mut installed = vec![];
            for package in &self.packages {
                let install = async {
                    let (release, archive) = Box::pin(task.archive(package)).await?;
                    server.install(release, archive).await
                };
                let result = install.await;
                installed.push(result.with_context(|| match installed.len() {
                    0 => package.clone(),
                    done => format!(
                        "{package}. Installed before it: {}",
                        self.packages[..done].join(", ")
                    ),
                })?);
            }
            return Ok(json!({"installed":installed,"server":url}));
        }
        let file = ProjectFile::at(&project);
        // A project that this command cannot change must fail before the download.
        file.read()?;
        let registry = self.source.registry(&project)?;
        // PH_REGISTRY_URL is a choice for this shell and not for the project.
        let explicit = std::env::args_os()
            .map(|arg| arg.to_string_lossy().into_owned())
            .take_while(|arg| arg != "--")
            .any(|arg| arg == "--registry" || arg.starts_with("--registry="));
        let folder = project_catalog(&project);
        let folder = folder.parent().context("missing folder")?;
        let task = Task {
            source: &self.source,
            project: &project,
            settings: None,
            at_start: true,
            ask: !self.yes,
            online: None,
        };
        let mut installed = vec![];
        for package in &self.packages {
            let request: Request = package.parse()?;
            let added = task.run(package).await?;
            let version = added["version"].as_str().context("missing version")?;
            // As in TypeScript, a tag stays, so that Connect follows it.
            let selector = request.selector.trim_start_matches('v');
            let tag = request.name != *package && semver::Version::parse(selector).is_err();
            let version = if tag { &request.selector } else { version };
            let _lock = approve::exclusive(folder)?;
            file.install(&request.name, version, &registry, explicit)?;
            installed.push(added);
        }
        Ok(json!({"installed":installed,"config":file.0}))
    }
}

#[derive(clap::Args)]
pub struct Uninstall {
    /// The npm names.
    #[arg(value_name = "NAME", required = true)]
    packages: Vec<String>,
    /// The folder of the project.
    #[arg(long, default_value = ".")]
    project: PathBuf,
}
impl Uninstall {
    pub fn run(&self) -> Result<Value> {
        let project = guest::home(&self.project)?;
        let file = ProjectFile::at(&project);
        let catalog = std::path::absolute(project_catalog(&project))?;
        let list = List::of(&catalog, true);
        let folder = catalog.parent().context("missing folder")?;
        let _lock = match folder.is_dir() {
            true => Some(approve::exclusive(folder)?),
            false => None,
        };
        // The server can also read a settings file, which only its operator changes.
        let other = List::settings()?;
        // Change nothing if one of the names is wrong.
        let mut names = vec![];
        for package in &self.packages {
            let name = package.parse::<Request>()?.name;
            if !list.has(&name)? && !file.has(&name)? {
                let other = match &other {
                    Some(other) if other.has(&name)? => {
                        format!(
                            ". {} approves it, so remove its entry there",
                            other.file.display()
                        )
                    }
                    _ => String::new(),
                };
                anyhow::bail!(
                    "the project in {} has no package {name}{other}",
                    project.display()
                );
            }
            names.push(name);
        }
        let mut removed = vec![];
        for name in names {
            // The server decides what runs, so its list comes first.
            let approved = list.remove(&name)?;
            let elsewhere = match &other {
                Some(other) if other.has(&name)? => Some(other.file.display()),
                _ => None,
            };
            let next = match approved {
                _ if elsewhere.is_some() => {
                    "remove its entry in the settings file, which also approves it. Then restart the server"
                }
                Some("catalog") => {
                    "call uninstallPackage as an administrator if the package is installed in a server, and then reloadPackages. A server does not start without the approval of a package that is installed in it"
                }
                Some(_) => {
                    "restart the server. The documents of its models stay, and are read only without the package"
                }
                None => "nothing, because no server in Rust had the package",
            };
            let configured = file.uninstall(&name)?;
            removed.push(json!({"name":name,"approved":approved.is_some(),"configured":configured,"settings":elsewhere.map(|file| file.to_string()),"next":next}));
        }
        Ok(json!({ "removed": removed }))
    }
}

/// `powerhouse.config.json` of a project. A change keeps the other settings.
struct ProjectFile(PathBuf);
impl ProjectFile {
    fn at(project: &Path) -> Self {
        Self(project.join("powerhouse.config.json"))
    }
    fn read(&self) -> Result<Object> {
        let name = self.0.display();
        ensure!(
            self.0.is_file(),
            "{name} does not exist, so this is not a project. `ph-rs package add` approves a package for a server without one"
        );
        serde_json::from_slice(&fs::read(&self.0)?)
            .with_context(|| format!("{name} must hold a JSON object"))
    }
    /// The entries, without the ones of this package.
    fn others(&self, config: &Object, name: &str) -> Result<(approve::Entries, bool)> {
        let mut kept = approve::entries(config, "packages")
            .with_context(|| format!("packages in {} must be a list", self.0.display()))?;
        let before = kept.len();
        kept.retain(|entry| {
            let entry = serde_json::from_str::<Value>(entry.get());
            entry.is_ok_and(|entry| entry["packageName"] != name)
        });
        let found = kept.len() < before;
        Ok((kept, found))
    }
    fn has(&self, name: &str) -> Result<bool> {
        Ok(self.0.is_file() && self.others(&self.read()?, name)?.1)
    }
    fn install(&self, name: &str, version: &str, registry: &str, explicit: bool) -> Result<()> {
        let mut config = self.read()?;
        let (mut packages, _) = self.others(&config, name)?;
        packages.push(approve::raw(
            &json!({"packageName":name,"version":version,"provider":"registry"}),
        )?);
        config.insert("packages".into(), approve::raw(&packages)?);
        let current = config.get("packageRegistryUrl").map(|value| value.get());
        if explicit || matches!(current, None | Some("null" | "\"\"")) {
            config.insert("packageRegistryUrl".into(), approve::raw(&registry)?);
        }
        self.write(&config)
    }
    fn uninstall(&self, name: &str) -> Result<bool> {
        if !self.has(name)? {
            return Ok(false);
        }
        let mut config = self.read()?;
        let (packages, _) = self.others(&config, name)?;
        config.insert("packages".into(), approve::raw(&packages)?);
        self.write(&config)?;
        Ok(true)
    }
    fn write(&self, config: &Object) -> Result<()> {
        approve::replace(&self.0, approve::pretty(config, 0)?.get().as_bytes())
    }
}
