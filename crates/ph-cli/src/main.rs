//! JSON-first application and administration commands. All mutation commands
//! use the same client and admission path as the graphical application.
mod access;
mod app;
mod approve;
mod assemble;
mod backup;
mod bindings;
mod browser_packages;
mod bundle;
mod connect;
mod desktop_import;
mod generate;
mod host;
mod hypercore;
mod identity;
mod mcp;
mod notices;
mod npmrc;
mod online;
mod packages;
mod processors;
mod project;
mod registry;
mod scaffold;
mod server_import;
mod shared;
mod typescript_store;
mod watch;
mod worker;
mod workflow;
use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use ph_runtime::{Config, Peer, Runtime};
use ph_sdk::{Action, Creation, DocumentKey, Filter, OperationFilter, Propagation, Reactor};
use ph_store::Reclaim;
use ph_sync::SyncManager;
use serde_json::{Value, json};
use shared::{Shared, uses, within};
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Parser)]
#[command(
    name = "ph-rs",
    about = "Powerhouse development and Reactor administration",
    version
)]
struct Options {
    #[command(flatten)]
    shared: Shared,
    #[command(subcommand)]
    command: Command,
    /// The variables that the project's `.env` file set.
    #[arg(skip)]
    dotenv: Vec<String>,
}
#[derive(Subcommand)]
enum Command {
    /// Start or package an app of a Rust project, or a host: a .json export,
    /// or a folder in hosts/ of a TypeScript project. The words after the name
    /// of an app go to the app.
    #[command(args = uses(shared::HOST))]
    Run(Box<host::Launch>),
    /// `run` with the name of an app.
    #[command(skip)]
    App(Box<app::Launch>),
    /// Open a host's Connect interface in a native window, or reload a package
    /// that you edit with --watch.
    #[command(args = uses(shared::HOST), mut_arg("host", |host| host.required(false).required_unless_present("watch")))]
    Dev(host::Dev),
    /// List v2 project run records, including TypeScript hosts.
    Ps(host::Control),
    /// Ask an active Rust host to drain and quit.
    Stop {
        name: String,
        #[command(flatten)]
        control: host::Control,
    },
    /// Export a trusted TS host or turn an export into native and browser settings.
    #[command(subcommand, args = within(shared::PACKAGES))]
    Host(host::Command),
    /// Build a native desktop distributable with cargo-packager.
    #[command(args = uses(shared::INSTALLER))]
    Bundle(bundle::Options),
    /// Write the license notices of a Cargo project. The Tauri build uses it.
    #[command(hide = true)]
    Licenses {
        /// The packages of the other programs in the installer.
        record: PathBuf,
        project: PathBuf,
        output: PathBuf,
    },
    /// Build the Connect-compatible Rust WebAssembly worker and its browser assets.
    Worker(worker::Options),
    /// Build, package or inspect a browser application for Switchboard.
    #[command(subcommand, args = within(shared::PACKAGES))]
    Connect(connect::Command),
    /// Generate a code-first model, SDK app, GraphQL server and native editor.
    New {
        path: PathBuf,
        #[arg(long)]
        sdk: Option<PathBuf>,
        /// Start from a small note editor or a multi-user project tracker.
        #[arg(long, value_enum, default_value = "notes")]
        template: scaffold::Template,
    },
    /// Add a model, editor, subgraph or processor to a Rust project.
    Generate(generate::Generate),
    /// Manage the app DID, local wallet and signed Renown credentials.
    #[command(subcommand, args = shared::identity())]
    Identity(identity::Command),
    /// Maintain the workflow data of a stopped server.
    #[command(subcommand, args = uses(shared::STORE))]
    Workflow(workflow::Command),
    /// Add, build, verify and inspect packages.
    #[command(subcommand)]
    Package(packages::Package),
    /// Discover packages, pin npm releases and retrieve workflow pieces.
    Registry(registry::Options),
    /// Verify portable code-first behavior cases or serve the JSON Lines protocol.
    #[command(args = uses(shared::CATALOG))]
    Cases {
        #[arg(required_unless_present = "stdio", conflicts_with = "stdio")]
        paths: Vec<PathBuf>,
        #[arg(long)]
        stdio: bool,
    },
    /// Move a quiescent TypeScript operation log to a fresh Rust profile.
    #[command(subcommand, args = within(shared::RUNTIME))]
    Hypercore(hypercore::Command),
    /// Move the documents of a TypeScript desktop app to its Rust version.
    #[command(args = uses(shared::REPLACE))]
    ImportDesktop(desktop_import::Options),
    /// Move the documents of a stopped TypeScript server to the store of this one.
    #[command(args = uses(shared::PERSISTENT))]
    ImportServer(server_import::Options),
    /// Open, migrate, recover and verify projections against a fresh replay.
    #[command(args = uses(shared::RUNTIME))]
    Doctor,
    /// Show model IDs and pinned versions.
    #[command(args = uses(shared::CATALOG))]
    Models,
    /// Generate a typed Rust consumer of a registered code-first model.
    #[command(args = uses(shared::CATALOG))]
    Bindings(bindings::Options),
    /// Print a model's code-first definition or generated GraphQL schema.
    #[command(args = uses(shared::CATALOG))]
    Inspect {
        model: String,
        #[arg(long)]
        version: Option<u32>,
        #[arg(long)]
        sdl: bool,
    },
    /// Start Switchboard over the selected runtime.
    #[command(args = uses(shared::SERVER))]
    Serve {
        #[arg(long)]
        port: Option<u16>,
        #[arg(long)]
        connect: Option<PathBuf>,
        #[arg(long, requires = "connect")]
        connect_sha256: Option<String>,
    },
    #[command(args = uses(shared::ONLINE))]
    Create {
        model: String,
        name: String,
        /// Sign with a creator-only policy from the first revision.
        #[arg(long)]
        protected: bool,
        /// Pin the initial model version. Defaults to the latest installed version.
        #[arg(long)]
        version: Option<u32>,
        #[arg(long)]
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        drive: Option<String>,
        #[arg(long, requires = "drive")]
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        folder: Option<String>,
    },
    #[command(args = uses(shared::ONLINE))]
    List {
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        parent: Option<String>,
        #[arg(long)]
        deleted: bool,
    },
    #[command(args = uses(shared::ONLINE))]
    Get {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
    },
    /// Send an action or send a JSON array with --actions.
    #[command(args = uses(shared::ONLINE))]
    Apply {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(required_unless_present = "actions")]
        kind: Option<String>,
        #[arg(requires = "kind",value_parser=crate::json_arg)]
        input: Option<Value>,
        #[arg(long, default_value = "global")]
        scope: String,
        #[arg(long, conflicts_with = "kind",value_parser=crate::json_arg)]
        actions: Option<Value>,
        #[arg(long)]
        group: bool,
    },
    #[command(args = uses(shared::ONLINE))]
    Undo {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(long, default_value = "global")]
        scope: String,
    },
    #[command(args = uses(shared::ONLINE))]
    Redo {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(long, default_value = "global")]
        scope: String,
    },
    #[command(args = uses(shared::ONLINE))]
    History {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(long)]
        scope: Option<String>,
        #[arg(long)]
        effective: bool,
    },
    #[command(args = uses(shared::ONLINE))]
    Upgrade {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        version: u32,
    },
    #[command(args = uses(shared::ONLINE))]
    Rename {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        name: String,
    },
    #[command(args = uses(shared::DOCUMENTS))]
    Duplicate {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        name: String,
    },
    #[command(args = uses(shared::ONLINE))]
    Delete {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        /// Also delete child documents with no other incoming references.
        #[arg(long)]
        cascade: bool,
        /// Also follow drive/child placements, preserving files with other references.
        #[arg(long, conflicts_with = "cascade")]
        cascade_files: bool,
        /// Reserve this document's slug even after deleting it.
        #[arg(long)]
        keep_slug: bool,
    },
    #[command(subcommand, args = uses(shared::ONLINE))]
    Drive(Drive),
    /// Manage document grants, access and group membership.
    #[command(args = uses(shared::DOCUMENTS))]
    Access(access::Access),
    /// Connect an MCP client over stdio to the running server of --url.
    #[command(args = uses(shared::REMOTE))]
    Mcp,
    /// Export a signed document archive to a new file.
    #[command(args = uses(shared::DOCUMENTS))]
    Export {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        path: PathBuf,
    },
    /// Verify and import a signed document archive.
    #[command(args = uses(shared::RUNTIME))]
    Import { path: PathBuf },
    /// Save a consistent store backup and the local attachment cache. Keys stay separate.
    #[command(args = uses(shared::RUNTIME))]
    Backup { path: PathBuf },
    /// Restore a backup into an empty store after checking integrity and required models.
    #[command(args = uses(shared::PERSISTENT))]
    Restore { path: PathBuf },
    /// Sync a collection in both directions and report the durable positions.
    #[command(args = uses(shared::DOCUMENTS))]
    Sync {
        /// Shared /d/ link or GraphQL Reactor URL.
        url: String,
        /// Canonical drive ID. Inferred when a drive link is given.
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        drive: Option<String>,
        #[arg(long)]
        channel: Option<String>,
        #[arg(long)]
        authenticated: bool,
        #[arg(long)]
        audience: Option<String>,
        /// Permit an http:// address outside this computer. Everybody on the
        /// network can read the documents and the token.
        #[arg(long)]
        allow_insecure_http: bool,
        #[arg(long, default_value_t = 30)]
        timeout: u64,
        #[arg(long)]
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        document: Vec<String>,
        /// Include operations for this scope. Repeat to select several.
        #[arg(long)]
        scope: Vec<String>,
    },
    #[command(args = uses(shared::RUNTIME))]
    Channels,
    #[command(args = uses(shared::RUNTIME))]
    Rebuild,
    /// Make the store smaller: convert the records of earlier versions and
    /// delete expired job receipts. You can stop it and run it again.
    #[command(args = uses(shared::RUNTIME))]
    Compact,
    /// Inspect, retry or replay the processors of a stopped server.
    #[command(subcommand, args = uses(shared::RUNTIME))]
    Processors(processors::Processors),
    /// Print a short-lived Authorization header value (including Bearer).
    #[command(args = uses(shared::RUNTIME))]
    Token {
        #[arg(long)]
        audience: Option<String>,
        #[arg(long, default_value_t = 60)]
        seconds: u64,
        /// The lifetime, such as 7d, 24h or 3600s. A plain number is seconds.
        #[arg(long, value_name = "TIME", value_parser = lifetime, conflicts_with = "seconds")]
        expiry: Option<u64>,
        /// Print only the token, for a header that already has `Bearer`.
        #[arg(long)]
        raw: bool,
    },
}
/// The durations of `ph access-token --expiry`.
fn lifetime(text: &str) -> Result<u64, String> {
    let digits = text.trim_end_matches(['d', 'h', 's']);
    let unit = match &text[digits.len()..] {
        "d" => 24 * 60 * 60,
        "h" => 60 * 60,
        "s" | "" => 1,
        _ => 0,
    };
    let count = digits.bytes().all(|b| b.is_ascii_digit()).then_some(digits);
    count
        .and_then(|digits| digits.parse::<u64>().ok()?.checked_mul(unit))
        .filter(|seconds| *seconds > 0)
        .ok_or_else(|| "use a whole number with d, h or s, such as 7d, 24h or 3600s".into())
}
impl Command {
    /// These find the store of a server in the same places as the server.
    fn acts_on_server(&self) -> bool {
        if let Self::Dev(dev) = self {
            return dev.serves_project();
        }
        matches!(
            self,
            Self::Serve { .. }
                | Self::ImportServer(_)
                | Self::Identity(identity::Command::Rotate { .. })
                | Self::Workflow(_)
        )
    }
}
#[derive(Subcommand)]
enum Drive {
    Create {
        name: String,
        /// Restrict this drive from its first revision.
        #[arg(long)]
        protected: bool,
    },
    List {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        drive: String,
        #[arg(long)]
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        folder: Option<String>,
    },
    Mkdir {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        drive: String,
        name: String,
        #[arg(long)]
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        parent: Option<String>,
    },
    Add {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        drive: String,
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(long)]
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        folder: Option<String>,
    },
    Move {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        drive: String,
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(long)]
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        folder: Option<String>,
    },
    Rename {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        drive: String,
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        name: String,
    },
    Copy {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        drive: String,
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(long)]
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        folder: Option<String>,
        #[arg(long)]
        name: Option<String>,
    },
    Remove {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        drive: String,
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(long)]
        delete_files: bool,
    },
}
// Signed PHIDs are base64url. A leading minus sign can occur even in
// the first position. Avoid interpreting a missing flag value as a slug.
fn document_arg(value: &str) -> std::result::Result<String, String> {
    if value.starts_with('-')
        && !(value.len() == 43
            && value
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_'))
    {
        return Err("expected a document identifier".into());
    }
    Ok(value.to_owned())
}
impl Options {
    /// The project folder of a command that uses the settings of a server.
    fn server_folder(&self) -> Option<&Path> {
        match &self.command {
            Command::Run(run) => run.served(),
            Command::Dev(dev) => Some(dev.project()),
            Command::Host(host) => host.folder(),
            _ if self.command.acts_on_server() => Some(Path::new(".")),
            _ => self
                .shared
                .switchboard_config
                .as_ref()
                .map(|_| Path::new(".")),
        }
    }
    fn config(&self) -> Result<ph_switchboard::Config> {
        use ph_switchboard::ConfigFile;
        let mut settings = if let Some(folder) = self.server_folder() {
            // The variable names the same file for `ph-switchboard`.
            let named = self.command.acts_on_server() && self.shared.config.is_none();
            let named = named
                .then(|| ph_switchboard::dotenv::variable("PH_SWITCHBOARD_CONFIG"))
                .flatten()
                .map(PathBuf::from);
            let file = match (
                self.shared.switchboard_config.as_ref().or(named.as_ref()),
                &self.shared.config,
            ) {
                (Some(path), _) => Some(ConfigFile::read(path)?),
                (None, Some(path)) => Some(ConfigFile::read_node(path)?),
                (None, None) => None,
            };
            ph_switchboard::Config::resolve(folder, file, ph_switchboard::dotenv::variable)?
        } else {
            let mut node = Config::default();
            if let Some(path) = &self.shared.config {
                node = serde_json::from_slice(&fs::read(path)?)?;
                node.resolve_paths(path.parent().unwrap_or(Path::new(".")));
            }
            let mut settings = ph_switchboard::Config {
                node,
                ..Default::default()
            };
            settings.approve_project(Path::new("."))?;
            settings
        };
        self.override_config(&mut settings)?;
        Ok(settings)
    }
    fn override_config(&self, settings: &mut ph_switchboard::Config) -> Result<()> {
        settings.authorization.confirm_open |= self.shared.confirm_open;
        let cfg = &mut settings.node;
        if let Some(dir) = &self.shared.data_dir {
            cfg.data_dir = dir.clone();
        }
        if let Some(name) = &self.shared.postgres_env {
            cfg.postgres_env = Some(name.clone());
        }
        if let Some(path) = &self.shared.hypercore {
            cfg.hypercore = Some(path.clone());
        }
        cfg.examples = (cfg.examples || self.shared.examples) && !self.shared.no_examples;
        if self.shared.memory {
            cfg.memory = true;
            cfg.postgres_env = None;
            cfg.hypercore = None;
        }
        cfg.packages.extend(self.shared.package.iter().cloned());
        settings.validate()
    }
}
fn print(value: &Value) -> Result<()> {
    if !value.is_null() {
        println!("{}", serde_json::to_string_pretty(value)?);
    }
    Ok(())
}
fn main() -> Result<()> {
    let read = || Options::read(std::env::args_os()).unwrap_or_else(|e| e.exit());
    let mut options = read();
    if let Some(folder) = options.server_folder().map(Path::to_owned) {
        // SAFETY: the runtime below starts the first threads.
        let names = unsafe { ph_switchboard::dotenv::load(&folder)? };
        // Options such as PH_DATA_DIR can come from the file.
        let data_dir = options.shared.data_dir.take();
        options = read();
        if matches!(options.command, Command::Run(_) | Command::Dev(_))
            && !options.command.acts_on_server()
        {
            // A host file names its own storage. Only a flag or the shell moves it.
            options.shared.data_dir = data_dir;
        }
        options.dotenv = names;
        // The author of a package needs its output.
        ph_switchboard::log("warn,package=info");
    }
    execute(options)
}
#[tokio::main]
async fn execute(options: Options) -> Result<()> {
    match &options.command {
        Command::New {
            path,
            sdk,
            template,
        } => return print(&scaffold::create(path, sdk.as_deref(), *template)?),
        Command::Generate(generate) => return print(&generate.run()?),
        Command::Bundle(bundle) => {
            return print(&bundle.build(&options.shared.package, options.shared.no_examples)?);
        }
        Command::Licenses {
            record,
            project,
            output,
        } => {
            let mut notices = notices::Notices::default();
            notices.merge(record)?;
            notices.cargo(project, &notices::compiler()?.0, &[])?;
            return notices.write(output, bundle::LICENSE);
        }
        Command::Worker(worker) => return print(&worker.build()?),
        Command::Connect(command) => return print(&command.run(&options.shared.package)?),
        Command::Run(run) => return run.start(&options).await,
        Command::App(app) => return app.start().await,
        Command::Dev(dev) => return dev.start(&options).await,
        Command::Ps(control) => return print(&json!(control.records()?.list()?)),
        Command::Stop { name, control } => {
            return print(
                &control
                    .records()?
                    .stop(name, Duration::from_secs(60))
                    .await?,
            );
        }
        Command::Host(command) => return print(&command.run(&options.shared.package)?),
        Command::Package(pkg) => return print(&pkg.run().await?),
        Command::Registry(options) => return print(&options.run().await?),
        _ => {}
    }
    if let Command::Mcp = options.command {
        return mcp::run(online::Server::for_mcp(&options.shared)?).await;
    }
    if let Some(server) = online::Server::selected(&options.shared)? {
        let run = online::run(&server, options.command, &options.shared.branch);
        return print(&run.await?);
    }
    let mut settings = options.config()?;
    let config = settings.node.clone();
    match &options.command {
        Command::Bindings(args) => return args.generate(config),
        Command::Cases { paths, stdio } => {
            let catalog = ph_runtime::Builder::new(config).catalog()?;
            if *stdio {
                return Ok(ph_model::cases::drive(&catalog.registry)?);
            }
            let results = paths
                .iter()
                .map(|path| -> Result<_> {
                    let bytes =
                        fs::read(path).with_context(|| format!("read {}", path.display()))?;
                    Ok(ph_model::cases::verify(&catalog.registry, &bytes)?)
                })
                .collect::<Result<Vec<_>>>()?;
            return print(&json!(results));
        }
        Command::Identity(command) => return print(&command.run(&config).await?),
        Command::Workflow(command) => return print(&command.run(&config).await?),
        Command::Token {
            seconds,
            expiry,
            audience,
            raw,
        } => {
            let seconds = expiry.unwrap_or(*seconds);
            let limit = settings.authorization.max_token_seconds;
            ensure!(
                seconds <= limit.into(),
                "a token can last {limit} seconds at most, and servers refuse a longer one. If your server accepts more, set authorization.maxTokenSeconds or PH_TOKEN_MAX_SECONDS here too"
            );
            let token = config.bearer(seconds, audience.as_deref())?;
            if *raw {
                println!("{}", token.strip_prefix("Bearer ").unwrap_or(&token));
                return Ok(());
            }
            return print(&json!({ "token": token }));
        }
        Command::Serve {
            port,
            connect,
            connect_sha256,
        } => {
            if let Some(bundle) = connect {
                settings
                    .server
                    .select_site(bundle.clone(), connect_sha256.clone());
            }
            if let Some(port) = port {
                settings.server.port = *port;
            }
            let mut signal = std::pin::pin!(ph_switchboard::shutdown_signal());
            let server = tokio::select! {
                server = ph_switchboard::Switchboard::start(settings) => server?,
                stop = &mut signal => return stop,
            };
            print(&json!({"url":server.url(),"status":server.app.status()}))?;
            let lost = server.lost();
            let result = tokio::select! {_=lost.cancelled()=>Err(anyhow::anyhow!(ph_runtime::LOST)),s=signal=>s};
            return result.and(server.stop().await);
        }
        Command::Models | Command::Inspect { .. } => {
            let catalog = ph_runtime::Builder::new(config).catalog()?;
            if let Command::Inspect {
                model,
                version,
                sdl,
            } = &options.command
            {
                let m = match version {
                    Some(v) => catalog.registry.get(model, *v),
                    None => catalog.registry.latest(model),
                }
                .context("model or version unavailable")?;
                if *sdl {
                    use ph_api::Subgraph;
                    println!("{}", ph_api::ModelGraph::new(m)?.sdl());
                    return Ok(());
                }
                return print(m.definition());
            }
            return print(&Value::Array(catalog.registry.iter().map(|m|json!({"type":m.id(),"version":m.version(),"name":m.definition()["model"]["name"]})).collect()));
        }
        Command::Restore { path } => {
            return print(&backup::restore(config, &settings.attachments, path).await?);
        }
        Command::Hypercore(command) => return print(&command.run(config).await?),
        Command::ImportDesktop(import) => {
            let shared = &options.shared;
            let settings = shared.config.is_some() || shared.switchboard_config.is_some();
            return print(&import.run(settings, config).await?);
        }
        Command::ImportServer(import) => return print(&import.run(&settings).await?),
        _ => {}
    }
    let online = online::check(&options.command, &options.shared.branch).is_ok();
    let runtime = Runtime::open(config).await.map_err(|error| {
        if !error.is::<ph_runtime::StoreInUse>() {
            return error;
        }
        error.context(if online {
            "another process uses this store. If it is a server, add `--url` with its address, such as `--url http://localhost:4001`, to send this command to it"
        } else {
            "another process uses this store, and this command needs the store for itself. Stop that process first. Commands such as `ph-rs list` can use a running server with `--url`"
        })
    })?;
    let result = run(
        &runtime,
        options.command,
        &options.shared.branch,
        &settings.attachments,
    )
    .await;
    let closed = runtime.close().await;
    let value = result?;
    closed?;
    print(&value)
}
fn json_arg(input: &str) -> serde_json::Result<Value> {
    serde_json::from_str(input)
}
fn action(v: Value, scope: &str) -> Result<Action> {
    let mut action = Action::scoped(
        v["scope"].as_str().unwrap_or(scope),
        v["type"].as_str().context("missing action type")?,
        v["input"].clone(),
    );
    if let Some(id) = v["id"].as_str() {
        action.id = id.into();
    }
    if let Some(time) = v["timestampUtcMs"].as_str() {
        action.timestamp_utc_ms = time.into();
    }
    action.validate()?;
    Ok(action)
}
/// The actions of `ph-rs apply`: the array, or the one that the arguments name.
fn batch(
    kind: Option<String>,
    input: Option<Value>,
    scope: &str,
    actions: Option<Value>,
) -> Result<Vec<Action>> {
    let Some(actions) = actions else {
        let kind = kind.context("missing action type")?;
        let input = input.unwrap_or_else(|| json!({}));
        return Ok(vec![Action::scoped(scope, &kind, input)]);
    };
    let actions = actions.as_array().context("expected an array of actions")?;
    let actions = actions.iter().cloned();
    actions.map(|value| action(value, scope)).collect()
}
async fn run(
    runtime: &Runtime,
    command: Command,
    branch: &str,
    attachments: &ph_switchboard::Attachments,
) -> Result<Value> {
    let c = &runtime.client;
    let r = c.reactor();
    let key = |id: &str| DocumentKey::new(id, branch);
    let sync = SyncManager::new(r.clone());
    let drive = |id: &str| c.drive(&key(id));
    let value = match command {
        Command::Doctor => {
            let check = r.check().await?;
            for problem in &check.uncertain {
                eprintln!("Warning: {problem}. An earlier version could have written this hash.");
            }
            check.passed()?;
            let verified = check.documents;
            let channels = sync.channels().await?;
            json!({"head":r.store().head().await?,"key":runtime.key.did(),"address":runtime.account.address,"verifiedDocuments":verified,"models":r.registry().iter().count(),"channels":channels.len(),"held":channels.iter().map(|c|c.holds.len()).sum::<usize>(),"drives":runtime.drives,"replayFingerprint":r.config().replay.fingerprint(),"featureFlags":ph_sdk::FeatureFlags::from(r.config().replay)})
        }
        Command::Create {
            model,
            name,
            protected,
            version,
            drive: parent,
            folder,
        } => {
            let doc = if let Some(parent) = parent {
                let drive = drive(&parent);
                if protected {
                    drive
                        .create_protected_at(&model, version, &name, folder.as_deref())
                        .await?
                } else {
                    drive
                        .create_at(&model, version, &name, folder.as_deref())
                        .await?
                }
            } else {
                let options = Creation {
                    name,
                    branch: branch.into(),
                    ..Default::default()
                };
                let write = if protected {
                    c.create_protected_at(&model, version, options).await?
                } else {
                    c.create_at(&model, version, options).await?
                };
                write.document().await?
            };
            doc.as_ph_document()
        }
        Command::Access(access) => access.run(c, branch).await?,
        Command::Get { id } => c.read().require(&key(&id)).await?.as_ph_document(),
        Command::List {
            model,
            parent,
            deleted,
        } => json!(
            c.read()
                .find(&Filter {
                    document_type: model,
                    branch: Some(branch.into()),
                    parent_id: parent,
                    include_deleted: deleted,
                    ..Default::default()
                })
                .await?
                .into_iter()
                .map(|d| d.as_ph_document()["header"].clone())
                .collect::<Vec<_>>()
        ),
        Command::Apply {
            id,
            kind,
            input,
            scope,
            actions,
            group,
        } => {
            let actions = batch(kind, input, &scope, actions)?;
            let handle = if group {
                c.group(&key(&id), actions).await?
            } else {
                c.execute(&key(&id), actions).await?
            };
            handle.document().await?.as_ph_document()
        }
        Command::Undo { id, scope } => c.undo(&key(&id), &scope).await?.as_ph_document(),
        Command::Redo { id, scope } => c.redo(&key(&id), &scope).await?.as_ph_document(),
        Command::History {
            id,
            scope,
            effective,
        } => json!(
            c.read()
                .operations(
                    &key(&id),
                    &OperationFilter {
                        scopes: scope.map(|s| vec![s]),
                        effective,
                        ..Default::default()
                    }
                )
                .await?
        ),
        Command::Upgrade { id, version } => c.upgrade(&key(&id), version).await?.as_ph_document(),
        Command::Rename { id, name } => c.rename(&key(&id), &name).await?.as_ph_document(),
        Command::Duplicate { id, name } => c.duplicate(&key(&id), &name).await?.as_ph_document(),
        Command::Delete {
            id,
            cascade,
            cascade_files,
            keep_slug,
        } => {
            let mode = if cascade_files {
                Propagation::CascadeFiles
            } else if cascade {
                Propagation::Cascade
            } else {
                Propagation::Orphan
            };
            json!({"deleted":c.delete_with_options(&key(&id),mode,keep_slug).await?})
        }
        Command::Drive(cmd) => match cmd {
            Drive::Create { name, protected } => {
                let options = Creation {
                    name,
                    branch: branch.into(),
                    ..Default::default()
                };
                let model = ph_sdk::system_models::DRIVE;
                let write = if protected {
                    c.create_protected(model, options).await?
                } else {
                    c.create(model, options).await?
                };
                write.document().await?.as_ph_document()
            }
            Drive::List { drive: id, folder } => json!(
                drive(&id)
                    .listing()
                    .await?
                    .list(folder.as_deref().map(Some), None)
            ),
            Drive::Mkdir {
                drive: id,
                name,
                parent,
            } => json!(drive(&id).mkdir(&name, parent.as_deref()).await?),
            Drive::Add {
                drive: parent,
                id,
                folder,
            } => json!(
                drive(&parent)
                    .add(&c.read().require(&key(&id)).await?, folder.as_deref())
                    .await?
            ),
            Drive::Move {
                drive: parent,
                id,
                folder,
            } => json!(drive(&parent).move_node(&id, folder.as_deref()).await?),
            Drive::Rename {
                drive: parent,
                id,
                name,
            } => json!(drive(&parent).rename(&id, &name).await?),
            Drive::Copy {
                drive: parent,
                id,
                folder,
                name,
            } => json!(
                drive(&parent)
                    .copy(&id, folder.as_deref(), name.as_deref())
                    .await?
            ),
            Drive::Remove {
                drive: parent,
                id,
                delete_files,
            } => json!({"removed":drive(&parent).remove(&id,delete_files).await?}),
        },
        Command::Export { id, path } => {
            let data = c.export(&key(&id)).await?.encode()?;
            backup::write(&path, &data)?;
            json!({"path":path,"bytes":data.len()})
        }
        Command::Import { path } => {
            ensure!(
                fs::metadata(&path)?.len() <= ph_sdk::MAX_ARCHIVE_BYTES,
                "archive too large"
            );
            let imported = c.import_bytes(&fs::read(path)?).await?;
            let mut value = imported.document.as_ph_document();
            value["rejectedOperations"] = json!(imported.rejected);
            value
        }
        Command::Sync {
            url,
            drive,
            channel,
            authenticated,
            audience,
            allow_insecure_http,
            timeout,
            document,
            scope,
        } => {
            sync.recover().await?;
            let target = Peer {
                authenticated,
                audience,
                allow_insecure_http,
                ..Peer::new("", &url, drive.as_deref().unwrap_or_default())
            }
            .resolve_link(runtime)
            .await?;
            let url = &target.url;
            let drive = &target.drive;
            let name = channel.unwrap_or_else(|| {
                format!(
                    "cli-{}",
                    &ph_packages::sha256(
                        format!(
                            "{}\n{url}\n{drive}\n{branch}\n{document:?}{}",
                            runtime.key.did(),
                            if scope.is_empty() {
                                String::new()
                            } else {
                                format!("\n{scope:?}")
                            }
                        )
                        .as_bytes()
                    )[..24]
                )
            });
            let peer = Peer {
                branch: branch.into(),
                id: name.clone(),
                documents: document,
                scopes: scope,
                ..target
            };
            let content = attachments
                .enabled
                .then(|| attachments.service(runtime))
                .transpose()?;
            let session = peer.session(runtime, &sync, content.as_ref())?;
            let result = session.sync(Duration::from_secs(timeout)).await?;
            json!({"channel":name,"result":result,"heldByServer":session.held_by_server().await})
        }
        Command::Channels => json!(sync.channels().await?),
        Command::Backup { path } => backup::save(runtime, attachments, &path).await?,
        Command::Processors(command) => command.run(r).await?,
        Command::Rebuild => json!({"rebuilt":r.rebuild_all().await?}),
        Command::Compact => compact(r).await?,
        _ => anyhow::bail!("command requires a different runtime"),
    };
    Ok(value)
}

async fn compact(reactor: &Reactor) -> Result<Value> {
    let changed = reactor.compact(|| false).await?;
    // The database gives free space back in steps of limited length.
    let mut size: Option<(u64, u64)> = None;
    let mut message = "";
    let mut busy = 0;
    loop {
        match reactor.store().reclaim(10_000).await? {
            Reclaim::Busy if busy < 5 => {
                busy += 1;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Reclaim::Busy => {
                message = "The database was busy, so its files may still hold free space. Run the command again.";
                break;
            }
            Reclaim::Unsupported(reason) => {
                message = reason;
                break;
            }
            Reclaim::Done { before, after, .. } => {
                size = Some((size.map_or(before, |(first, _)| first), after));
                if after >= before {
                    break;
                }
            }
        }
    }
    let mut result = json!(changed);
    if let Some((before, after)) = size {
        result["bytes"] = json!({"before":before,"after":after});
    }
    if !message.is_empty() {
        result["message"] = json!(message);
    }
    Ok(result)
}

#[cfg(test)]
mod parser_tests {
    use super::*;
    #[test]
    fn phids_with_leading_minus_work_as_options_and_positionals() {
        let drive = "-6B3PlG-wLmnNsnTl9uyx_mDEXP3hC-tvfOM7ZR_pQk";
        let id = "--B3PlG-wLmnNsnTl9uyx_mDEXP3hC-tvfOM7ZR_pQk";
        for args in [
            vec![
                "ph-rs",
                "create",
                "lab/sprint",
                "Field notes",
                "--drive",
                drive,
            ],
            vec!["ph-rs", "get", id],
            vec!["ph-rs", "apply", drive, "SET_NAME", "{}"],
            vec!["ph-rs", "drive", "move", drive, id, "--folder", drive],
            vec!["ph-rs", "access", id, "show"],
            vec![
                "ph-rs",
                "sync",
                "https://example.test/graphql/r",
                drive,
                "--document",
                id,
            ],
            vec!["ph-rs", "history", "--effective", "notes"],
        ] {
            Options::read(&args).unwrap_or_else(|e| panic!("{args:?}: {e}"));
        }
        assert!(
            Options::read([
                "ph-rs",
                "create",
                "lab/sprint",
                "n",
                "--drive",
                "--protected"
            ])
            .is_err()
        );
    }
}
