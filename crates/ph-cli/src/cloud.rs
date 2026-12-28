//! `ph-rs cloud`: a Switchboard in a Cloudflare Durable Object. The project has
//! only settings. The server comes from an npm package, and `wrangler`, the
//! tool of the platform, runs and deploys it. `containers` has the platforms
//! that run the container image.
mod containers;
mod deploy;
mod files;
mod history;
mod jsonc;
mod moving;
mod rollback;
mod serve;
mod site;

use crate::{
    Options, backup, npm,
    release::confirm,
    shared::{self, uses},
};
use anyhow::{Context, Result, bail, ensure};
use ph_identity::{AppKey, private};
use ph_switchboard::{Config, dotenv};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    fs,
    io::{IsTerminal, Write},
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::process::Command as Process;

const CONFIG: &str = "wrangler.jsonc";
/// The secrets of `cloud dev`, which `wrangler` reads, and of `cloud deploy`.
/// A key of this computer must not be the one of the public server.
const LOCAL_SECRETS: &str = ".dev.vars";
const SECRETS: &str = ".prod.vars";
const KEY: &str = "PH_RENOWN_PRIVATE_KEY";
/// The entry of the Worker.
const ENTRY: &str = "src/worker.js";
const ADDRESS: &str = "PH_SWITCHBOARD_PUBLIC_URL";

#[derive(clap::Subcommand)]
pub enum Command {
    /// Write the files of a deployment into a folder: the configuration of the
    /// platform, the settings of the server, and the secrets.
    ///
    /// A second run writes only what is missing.
    Init(Box<files::Init>),
    /// Run the server on this computer, without an account. Only this computer
    /// reaches it. Its data is in the folder `.wrangler` of the project.
    Dev(Dev),
    /// Run the server on this computer for other people, without an account. This
    /// is an experiment: use `ph-rs switchboard` for documents that matter.
    ///
    /// The documents and files are in the folder of --data-dir. The server only
    /// answers on 127.0.0.1, so other people need a proxy with TLS. It starts
    /// again when it ends by itself. The secrets are in `.prod.vars` of the
    /// project or in the environment.
    Serve(serve::Serve),
    /// Check the settings, and deploy the server to your account.
    ///
    /// The command shows what it will do and asks before it creates something
    /// or stores a secret. You can interrupt it and run it again. It never
    /// deletes anything.
    Deploy(deploy::Deploy),
    /// Deploy the version before the present one again, from `deployments.json`.
    ///
    /// If that server cannot read the store any more, the store goes back to the
    /// moment before the change. All later edits are then lost, so the command
    /// asks for that apart.
    Rollback(rollback::Rollback),
    /// Write the files of the Connect site in `server.connect` into the
    /// project, for `wrangler` without `ph-rs`. The other commands do it too.
    ///
    /// The command refuses a site with other models or replay settings than the
    /// server has.
    Site(site::Site),
    /// Move the store of a server to a new server: from this computer to a Worker,
    /// or back. The settings options are for the one that is a folder.
    ///
    /// The command compares both servers, closes the old one for changes, copies
    /// its store and compares the copy. The old server stays readable, and never
    /// takes a change again unless you give the move up. You can interrupt the
    /// command and run it again. It deletes nothing.
    #[command(args = uses(shared::REPLACE))]
    Move(Box<moving::Move>),
}
impl Command {
    /// The report of the command, or nothing.
    pub async fn run(&self, options: &Options) -> Result<Value> {
        match self {
            Self::Init(init) => init.run(),
            Self::Dev(dev) => dev.run().await,
            Self::Serve(serve) => serve.run(options).await,
            Self::Deploy(deploy) => deploy.run().await,
            Self::Rollback(rollback) => rollback.run().await,
            Self::Site(site) => site.run(),
            Self::Move(own) => own.run(options).await,
        }
    }
}

#[derive(clap::Args)]
pub struct Dev {
    /// The folder of the deployment.
    #[arg(default_value = ".")]
    folder: PathBuf,
    #[arg(long, default_value_t = 4001)]
    port: u16,
}
impl Dev {
    async fn run(&self) -> Result<Value> {
        let project = Project::open(&self.folder)?;
        let address = format!("http://127.0.0.1:{}", self.port);
        // The server refuses requests for another address than its own.
        let own = |name: &str| (name == ADDRESS).then(|| address.clone());
        let settings = project.settings(own)?;
        project.check_files()?;
        project.site(&settings)?;
        files::local_secrets(&project.folder)?;
        let wrangler = project.wrangler().await?;
        eprintln!("The server will answer at {address}/explorer");
        let port = self.port.to_string();
        let variable = format!("{ADDRESS}:{address}");
        let mut dev = wrangler.command(&["dev", "--ip", "127.0.0.1", "--port", &port]);
        dev.args(["--var", &variable])
            // It would ask the platform where this computer is.
            .env("CLOUDFLARE_CF_FETCH_ENABLED", "false");
        let mut child = dev.spawn().context("wrangler did not start")?;
        // Ctrl-C also reaches wrangler, which then ends the runtime.
        let mut stopped = false;
        let status = loop {
            tokio::select! {
                status = child.wait() => break status?,
                _ = tokio::signal::ctrl_c() => stopped = true,
            }
        };
        ensure!(stopped || status.success(), "wrangler ended with {status}");
        Ok(Value::Null)
    }
}

/// The npm package with the built server, from its manifest in this repository.
struct Package {
    name: String,
    /// Until then, only a file that somebody built can bring it.
    published: bool,
}
impl Package {
    /// The settings are checked by the code of the same version.
    const VERSION: &str = env!("CARGO_PKG_VERSION");

    fn read() -> Result<Self> {
        #[derive(Deserialize)]
        struct Manifest {
            name: String,
            #[serde(default)]
            private: bool,
        }
        let manifest = include_str!("../../ph-worker/npm/package.json");
        let Manifest { name, private } = serde_json::from_str(manifest)?;
        Ok(Self {
            name,
            published: !private,
        })
    }
}

/// The part of `wrangler.jsonc` that these commands use.
#[derive(Deserialize)]
struct Worker {
    name: String,
    #[serde(default)]
    main: String,
    #[serde(default)]
    compatibility_date: String,
    #[serde(default)]
    compatibility_flags: Vec<String>,
    #[serde(default)]
    vars: BTreeMap<String, Value>,
    #[serde(default)]
    durable_objects: Objects,
    #[serde(default)]
    migrations: Vec<Migration>,
    #[serde(default)]
    r2_buckets: Vec<Bucket>,
    #[serde(default)]
    hyperdrive: Vec<Database>,
    #[serde(default)]
    containers: Vec<Container>,
    #[serde(default)]
    services: Vec<Service>,
    #[serde(default)]
    assets: site::Assets,
    #[serde(default)]
    build: site::Build,
    route: Option<Value>,
    routes: Option<Vec<Value>>,
}
#[derive(Default, Deserialize)]
struct Objects {
    #[serde(default)]
    bindings: Vec<Object>,
}
#[derive(Deserialize)]
struct Object {
    name: String,
    class_name: String,
}
#[derive(Deserialize)]
struct Container {
    class_name: Option<String>,
}
#[derive(Deserialize)]
struct Database {
    binding: String,
    #[serde(default)]
    id: String,
}
#[derive(Deserialize)]
struct Service {
    binding: String,
}
#[derive(Deserialize)]
struct Migration {
    #[serde(default)]
    new_sqlite_classes: Vec<String>,
    #[serde(default)]
    deleted_classes: Vec<Value>,
    #[serde(default)]
    renamed_classes: Vec<Value>,
}
#[derive(Deserialize)]
struct Bucket {
    binding: String,
    bucket_name: Option<String>,
    /// The part of the world that the bucket stays in. Each has its own names.
    jurisdiction: Option<String>,
}
impl Worker {
    /// How many objects are the server.
    fn objects(&self) -> u32 {
        let number = self.vars.get("PH_SWITCHBOARD_OBJECTS").map(|value| {
            let text = value.as_str().map(str::to_owned);
            text.unwrap_or_else(|| value.to_string())
        });
        // The server refuses to start with anything else.
        number.and_then(|text| text.parse().ok()).unwrap_or(1)
    }
    fn bucket(&self) -> Option<&Bucket> {
        let mut all = self.r2_buckets.iter();
        let own = all.find(|bucket| bucket.binding == "PH_ATTACHMENTS")?;
        own.bucket_name.is_some().then_some(own)
    }
    fn has_object(&self, name: &str, class: &str) -> bool {
        let mut all = self.durable_objects.bindings.iter();
        all.any(|object| object.name == name && object.class_name == class)
    }
    fn creates(&self, class: &str) -> bool {
        let mut all = self.migrations.iter().flat_map(|m| &m.new_sqlite_classes);
        all.any(|own| own == class)
    }
    /// Whether another program than a container runs the code for Node.
    fn has_program(&self) -> bool {
        self.services.iter().any(|own| own.binding == "COMPANION")
    }
    /// Look at the databases for the tables of packages. `stored` tells whether
    /// a secret has a value. Its URL has a password.
    fn check_databases(&self, settings: &Config, stored: impl Fn(&str) -> bool) -> Result<()> {
        for name in settings.database_bindings() {
            ensure!(
                !self.vars.contains_key(name),
                "{CONFIG} has the database {name} in `vars`, where everybody who sees the deployment can read its password. Remove it there, and give it as a secret or as a \"hyperdrive\" binding"
            );
            let pool = self.hyperdrive.iter().find(|pool| pool.binding == name);
            ensure!(
                pool.map_or_else(|| stored(name), |pool| !pool.id.is_empty()),
                "the settings name {name} as the database for the tables of packages, but {CONFIG} has no binding for it. `npx wrangler hyperdrive create {name_of} --connection-string=\"postgres://…\" --caching-disabled` makes one and prints its ID. Then add \"hyperdrive\": [{{ \"binding\": \"{name}\", \"id\": \"<ID>\" }}] there. Without the pool of the platform, write {name} with the URL into {SECRETS}",
                name_of = name.to_ascii_lowercase().replace('_', "-"),
            );
        }
        Ok(())
    }
    /// What the file needs for a container of the companion.
    fn lacks_companion(&self) -> Vec<&'static str> {
        let mut containers = self.containers.iter();
        let own = |c: &Container| c.class_name.as_deref() == Some("Companion");
        [
            (
                self.has_object("COMPANION", "Companion"),
                r#"{ "name": "COMPANION", "class_name": "Companion" } in "durable_objects""#,
            ),
            (
                self.creates("Companion"),
                r#"a new last entry { "tag": "v2", "new_sqlite_classes": ["Companion"] } in "migrations""#,
            ),
            (
                containers.any(own),
                r#""containers": [{ "class_name": "Companion", "image": "./companion/Dockerfile", "instance_type": "basic", "max_instances": 1 }]"#,
            ),
        ]
        .into_iter()
        .filter_map(|(there, part)| (!there).then_some(part))
        .collect()
    }
    /// The domains in the routes of the file.
    fn domains(&self) -> impl Iterator<Item = &str> {
        let all = self.route.iter().chain(self.routes.iter().flatten());
        all.filter(|route| route["custom_domain"] == true)
            .filter_map(|route| route["pattern"].as_str())
    }
}

struct Project {
    folder: PathBuf,
    worker: Worker,
}
impl Project {
    fn open(folder: &Path) -> Result<Self> {
        let path = folder.join(CONFIG);
        ensure!(
            path.exists() || !folder.join(containers::PROJECT).exists(),
            "this command is only for a project on Cloudflare. For another platform there are `ph-rs cloud init` and `ph-rs cloud deploy`"
        );
        let text = fs::read_to_string(&path).with_context(|| {
            format!(
                "could not read {}. `ph-rs cloud init` makes the files of a deployment",
                path.display()
            )
        })?;
        // The message of the parser has the line and the column.
        let worker = serde_json::from_str(&jsonc::plain(&text))
            .with_context(|| format!("{} is not valid", path.display()))?;
        Ok(Self {
            folder: dunce::canonicalize(folder)?,
            worker,
        })
    }
    /// The settings as the server reads them. `own` wins over the file.
    fn settings(&self, own: impl Fn(&str) -> Option<String>) -> Result<Config> {
        let vars = &self.worker.vars;
        let text = |name: &str| vars.get(name)?.as_str().map(str::to_owned);
        let settings = vars.get("PH_CONFIG").cloned().unwrap_or_else(|| json!({}));
        let settings = Config::for_worker(&settings.to_string(), |name| {
            own(name).or_else(|| text(name))
        })
        .with_context(|| format!("the settings in {CONFIG} do not work"))?;
        for warning in settings.warnings {
            eprintln!("warning: {warning}");
        }
        let lacks = self.worker.lacks_companion();
        ensure!(
            !settings.config.extensions.companion.on()
                || self.worker.has_program()
                || lacks.is_empty(),
            "extensions.companion is on, but {CONFIG} has no container for it. Add there: {}. {ENTRY} also has to export the class Companion",
            lacks.join("; ")
        );
        Ok(settings.config)
    }
    /// The variables that need a value, with the signing key.
    fn needed(&self, settings: &Config) -> BTreeSet<String> {
        let needed = settings.needed_variables().into_iter();
        needed.chain([KEY]).map(str::to_owned).collect()
    }
    /// The secrets that somebody gave, with the place of each. The file wins: it
    /// is the copy that somebody keeps.
    fn secrets<'a>(
        &self,
        needed: impl Iterator<Item = &'a str>,
        settings: &'a Config,
    ) -> Result<BTreeMap<String, (String, &'static str)>> {
        let vars = &self.worker.vars;
        ensure!(
            !vars.contains_key(KEY),
            "{CONFIG} has the signing key in `vars`, where everybody who sees the deployment can read it. Remove it there, and use a new key as a secret"
        );
        let mut values: BTreeMap<_, _> = secrets(&self.folder.join(SECRETS))?
            .into_iter()
            .map(|(name, value)| (name, (value, SECRETS)))
            .collect();
        for name in needed.filter(|name| !vars.contains_key(*name)) {
            if !values.contains_key(name)
                && let Some(value) = dotenv::variable(name)
            {
                values.insert(name.into(), (value, "the environment"));
            }
        }
        for name in settings.database_bindings() {
            if !values.contains_key(name)
                && let Some(value) = dotenv::variable(name)
            {
                values.insert(name.into(), (value, "the environment"));
            }
        }
        Ok(values)
    }
    /// The package of the server in the project: its folder and its manifest.
    fn installed(&self) -> Result<(PathBuf, Value)> {
        let folder = self.folder.join("node_modules").join(Package::read()?.name);
        let manifest = fs::read(folder.join("package.json")).with_context(|| {
            format!(
                "the project does not have its server in {}. Run `npm ci` in the project",
                folder.display()
            )
        })?;
        let installed: Value = serde_json::from_slice(&manifest)?;
        if installed["version"] != Package::VERSION {
            eprintln!(
                "warning: the project has the server {}, and this program checks its settings as {}",
                installed["version"].as_str().unwrap_or("without a version"),
                Package::VERSION
            );
        }
        Ok((folder, installed))
    }
    /// The tool of the platform. The first call installs the packages of the
    /// project, in the versions of its lock file.
    async fn wrangler(&self) -> Result<Wrangler> {
        let modules = self.folder.join("node_modules");
        let package = Package::read()?;
        if !modules.join(&package.name).join("package.json").is_file() {
            eprintln!("Installing the packages of the project");
            let mut npm = npm::plain();
            npm.args(["ci", "--ignore-scripts", "--no-audit", "--no-fund"])
                .current_dir(&self.folder)
                .stdout(Stdio::from(std::io::stderr()));
            let status = npm.status().await.context("this command needs npm")?;
            ensure!(
                status.success(),
                "npm could not install the packages of {}",
                self.folder.display()
            );
        }
        let (_, installed) = self.installed()?;
        let name = if cfg!(windows) {
            "wrangler.cmd"
        } else {
            "wrangler"
        };
        let own = modules.join(".bin").join(name);
        Ok(Wrangler {
            // Without its own one, the project uses the one of the PATH.
            program: if own.exists() {
                own.into()
            } else {
                name.into()
            },
            folder: self.folder.clone(),
            server: Server::read(&installed)?,
        })
    }
}

/// The server that the project deploys.
#[derive(Clone)]
struct Server {
    version: String,
    form: Option<history::Form>,
}
impl Server {
    /// From the manifest of its package.
    fn read(installed: &Value) -> Result<Self> {
        let version = installed["version"].as_str().unwrap_or("without a version");
        let form = match installed.get("store") {
            Some(form) => {
                Some(Deserialize::deserialize(form).context("the package of the server")?)
            }
            None => (version == Package::VERSION).then(history::Form::own),
        };
        Ok(Self {
            version: version.into(),
            form,
        })
    }
}

struct Wrangler {
    program: OsString,
    folder: PathBuf,
    server: Server,
}
impl Wrangler {
    /// What it prints goes to the error output, because the output of `ph-rs`
    /// is JSON. No argument may have a secret, because every program of this
    /// computer can read it.
    fn command(&self, args: &[&str]) -> Process {
        let mut command = Process::new(&self.program);
        command
            .args(args)
            // Another environment is another Worker, with an empty database. A
            // variable or a file `.env` can name one, and only this wins.
            .arg("--env=")
            .current_dir(&self.folder)
            .stdout(Stdio::from(std::io::stderr()))
            .kill_on_drop(true);
        if std::env::var_os("WRANGLER_SEND_METRICS").is_none() {
            command.env("WRANGLER_SEND_METRICS", "false");
        }
        command
    }
    /// Ask for something, and give what it prints on both of its outputs.
    async fn ask(&self, args: &[&str]) -> Result<Result<String, String>> {
        answer(self.command(args)).await.context(MISSING)
    }
    async fn run(&self, args: &[&str]) -> Result<()> {
        let status = self.command(args).status().await.context(MISSING)?;
        ensure!(status.success(), "`wrangler {}` failed", args.join(" "));
        Ok(())
    }
}
/// What this command prints. After a failure, it is on both of its outputs.
async fn answer(mut command: Process) -> std::io::Result<Result<String, String>> {
    let output = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .await?;
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    if output.status.success() {
        return Ok(Ok(text));
    }
    text += &String::from_utf8_lossy(&output.stderr);
    text.retain(|c| c == '\n' || npm::visible(c));
    Ok(Err(text))
}
const MISSING: &str = "wrangler did not start. Run `npm ci` in the project";

/// The secrets of this file, by their names.
fn secrets(path: &Path) -> Result<BTreeMap<String, String>> {
    match fs::read_to_string(path) {
        Ok(text) => {
            let mut all = dotenv::parse(&text);
            all.retain(|_, value| !value.is_empty());
            Ok(all)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
        Err(error) => Err(error).with_context(|| format!("could not read {}", path.display())),
    }
}
/// A new signing key as a line of such a file.
fn new_key(comment: &str) -> zeroize::Zeroizing<String> {
    let key = AppKey::generate().key_pair();
    format!("# {comment}\n{KEY}='{}'\n", key.as_str()).into()
}

/// Write a file with secrets, which only this account can read. An interrupted
/// command can leave the temporary file, so Git must ignore that name too.
fn write_secrets(folder: &Path, name: &str, text: &str) -> Result<()> {
    files::ignore_secrets(folder)?;
    let mut file = temporary(folder, name)?;
    file.write_all(text.as_bytes())?;
    file.as_file().sync_all()?;
    file.persist(folder.join(name))?;
    Ok(())
}
fn temporary(folder: &Path, name: &str) -> std::io::Result<tempfile::NamedTempFile> {
    let prefix = format!("{name}.");
    private::temporary(tempfile::Builder::new().prefix(&prefix), folder)
}

/// Whether a person can answer.
fn terminal() -> bool {
    std::io::stdin().is_terminal() && std::io::stderr().is_terminal()
}
