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
mod check;
mod cloud;
mod connect;
mod desktop_import;
mod generate;
mod guest;
mod host;
mod hypercore;
mod identity;
mod import_folder;
mod install;
mod keyframes;
mod maintenance;
mod mcp;
mod names;
mod notices;
mod npm;
mod npmrc;
mod online;
mod outline;
mod packages;
mod processors;
mod project;
mod registry;
mod release;
mod scaffold;
mod sdk;
mod server_import;
mod shared;
mod transfer;
mod typescript_store;
mod upload;
mod watch;
mod worker;
mod workflow;
use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};
use ph_runtime::{Config, Peer, Runtime};
use ph_sdk::{Action, Creation, DocumentKey, Filter, OperationFilter, Propagation};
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
    /// Sign an app before it becomes a part of a disk image.
    #[command(hide = true)]
    SignApp {
        app: PathBuf,
        #[arg(long)]
        debug: bool,
    },
    /// End the app of `ph-rs run` when that command was killed.
    #[command(hide = true)]
    GuardApp {
        /// The seconds that the app has to end by itself.
        grace: u64,
    },
    /// Write the license notices of a Cargo project. The Tauri build uses it.
    #[command(hide = true)]
    Licenses {
        /// The packages of the other programs in the installer.
        record: PathBuf,
        project: PathBuf,
        output: PathBuf,
        /// Another system than this one, such as wasm32-unknown-unknown.
        #[arg(long)]
        target: Option<String>,
        /// Another Cargo project whose code is in the same files.
        #[arg(long)]
        also: Vec<PathBuf>,
    },
    /// Build the Connect-compatible Rust WebAssembly worker and its browser assets.
    Worker(worker::Options),
    /// Build, package or inspect a browser application for Switchboard.
    #[command(subcommand, args = within(shared::PACKAGES))]
    Connect(connect::Command),
    /// Run a Switchboard as a Cloudflare Worker: make its files, start it on
    /// this computer, and deploy it.
    #[command(subcommand)]
    Cloud(cloud::Command),
    /// Create a Rust project with a model, editors and a server.
    Init {
        #[command(flatten)]
        name: names::Name,
        /// Take the SDK crates from this checkout. Without it, they come from
        /// where this program comes from: the revision that `cargo install`
        /// got, or the checkout that built it.
        #[arg(long)]
        sdk: Option<PathBuf>,
        /// Start from a small note editor or a multi-user project tracker.
        #[arg(long, value_enum, default_value = "notes")]
        template: scaffold::Template,
    },
    /// Take the SDK crates of a project from a tag or commit of the public Git
    /// repository of this SDK.
    Use(sdk::Use),
    /// Take the SDK crates of a project from a checkout on this computer.
    UseLocal(sdk::UseLocal),
    /// Add a model, editor, app, subgraph, processor or piece to a Rust project.
    Generate(generate::Generate),
    /// Print the modules of a Rust project with their files, as JSON.
    Outline(outline::Options),
    /// Sign in with a wallet on the console page of Renown.
    #[command(args = uses(shared::IDENTITY))]
    Login(identity::Login),
    /// End the session of `login` on this device. Keeps the app key.
    #[command(args = uses(shared::IDENTITY))]
    Logout,
    /// Print a token of the signed-in account for the API of a server.
    #[command(args = uses(shared::IDENTITY))]
    AccessToken(identity::Token),
    /// Report on and clean up the keyframes of a running server.
    #[command(args = uses(shared::ADMIN))]
    Keyframes(keyframes::Keyframes),
    /// Manage the app DID, local wallet and signed Renown credentials.
    #[command(subcommand, args = shared::identity())]
    Identity(identity::Command),
    /// Maintain the workflow data of a server.
    #[command(subcommand, args = uses(shared::ONLINE_STORE))]
    Workflow(workflow::Command),
    /// Compile the models of this project and write them as an npm package.
    Build(guest::Build),
    /// Check or print document models.
    #[command(subcommand, args = within(shared::CATALOG))]
    Model(guest::Model),
    /// List the packages of the project.
    #[command(visible_alias = "l")]
    List {
        /// The folder of the project.
        #[arg(long, default_value = ".")]
        project: PathBuf,
    },
    /// Print the models, editors and other parts of a package of the project.
    #[command(visible_alias = "is")]
    Inspect {
        name: String,
        /// The folder of the project.
        #[arg(long, default_value = ".")]
        project: PathBuf,
    },
    /// Add, verify and archive packages.
    #[command(subcommand)]
    Package(packages::Package),
    /// Add published packages to the project and to its server.
    ///
    /// The command shows what a package brings and asks before the code runs.
    /// Then it prepares the exact version with its dependencies, approves it
    /// for each start of the server, and names it in powerhouse.config.json.
    /// With --url, it bundles the package and installs it in a running server
    /// without folders, such as a Worker.
    #[command(visible_aliases = ["add", "i"])]
    Install(Box<install::Install>),
    /// Remove packages from the project and from its server.
    #[command(visible_alias = "remove")]
    Uninstall(install::Uninstall),
    /// Publish the package of `ph-rs build` to a registry.
    ///
    /// The command checks every file of the package, packs it once, and gives
    /// exactly this tarball to npm. No lifecycle script runs.
    #[command(args = uses(shared::IDENTITY))]
    Publish(release::Publish),
    /// Remove a version of a package, or all of them, from a registry.
    #[command(args = uses(shared::IDENTITY))]
    Unpublish(release::Unpublish),
    /// Save a token of the signed-in account for a registry in the npm
    /// configuration of the user, for npm itself.
    #[command(args = uses(shared::IDENTITY))]
    RegistryLogin(release::Login),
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
    /// Print the schema version of a store, and check its documents against a
    /// fresh replay. It runs no migration.
    #[command(args = uses(shared::MAINTENANCE))]
    Doctor {
        /// Also read every attachment, and compare its contents with its hash.
        #[arg(long)]
        attachments: bool,
    },
    /// Show model IDs and pinned versions.
    #[command(args = uses(shared::CATALOG))]
    Models,
    /// Generate a typed Rust consumer of a registered code-first model.
    #[command(args = uses(shared::CATALOG))]
    Bindings(bindings::Options),
    /// Start Switchboard over the selected runtime.
    #[command(visible_alias = "reactor", args = uses(shared::SERVER))]
    Switchboard {
        /// The port to listen on. The default is 4001, or the one in the settings
        #[arg(long)]
        port: Option<u16>,
        #[arg(long)]
        connect: Option<PathBuf>,
        #[arg(long, requires = "connect")]
        connect_sha256: Option<String>,
    },
    /// Create, change, export and share documents.
    #[command(subcommand, args = within(shared::ONLINE))]
    Document(Document),
    /// Manage the folders and files of a drive.
    #[command(subcommand, args = uses(shared::ONLINE))]
    Drive(Drive),
    /// Connect an MCP client over stdio to the running server of --url.
    #[command(args = uses(shared::REMOTE))]
    Mcp,
    /// Save the store at one moment and its attachments in a new folder. Keys stay separate.
    /// With --url, save the store of a running server in a new file.
    #[command(args = uses(shared::SAVED))]
    Backup { path: PathBuf },
    /// Restore a backup, an archive or the database file of a Durable Object into an empty
    /// store, after checking integrity and required models. With --url, fill a new server in a
    /// Durable Object. Run the command again to go on after a stop.
    #[command(args = uses(shared::RESTORED))]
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
        /// Seconds without progress of the operations. Attached files can take
        /// any time, and one that stands still fails after a minute.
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
    /// Calculate the documents again from their operations.
    #[command(args = uses(shared::MAINTENANCE))]
    Rebuild,
    /// Make the store smaller: convert the records of earlier versions and
    /// delete expired job receipts. You can stop it and run it again.
    #[command(args = uses(shared::MAINTENANCE))]
    Compact,
    /// Inspect, retry or replay the processors of a server.
    #[command(subcommand, args = uses(shared::MAINTENANCE))]
    Processors(processors::Processors),
    /// Show or stop the work of doctor, compact or rebuild on a running server.
    #[command(subcommand, args = uses(shared::REMOTE))]
    Maintenance(maintenance::Maintenance),
}
impl Command {
    /// These find the store of a server in the same places as the server.
    fn acts_on_server(&self) -> bool {
        if let Self::Dev(dev) = self {
            return dev.serves_project();
        }
        // They use the identity of the server, or open its store.
        let its_own = matches!(
            self,
            Self::Identity(_)
                | Self::Login(_)
                | Self::Logout
                | Self::AccessToken(_)
                | Self::Keyframes(_)
                | Self::RegistryLogin(_)
                | Self::Publish(_)
                | Self::Unpublish(_)
                | Self::Doctor { .. }
                | Self::Document(_)
                | Self::Drive(_)
                | Self::Sync { .. }
                | Self::Backup { .. }
                | Self::Restore { .. }
                | Self::Cloud(cloud::Command::Move(_))
                | Self::Channels
                | Self::Rebuild
                | Self::Compact
                | Self::Processors(_)
        );
        if its_own && identity::stored_here() {
            return true;
        }
        matches!(
            self,
            Self::Switchboard { .. }
                | Self::ImportServer(_)
                | Self::Identity(identity::Command::Rotate { .. })
                | Self::Workflow(_)
        )
    }
}
/// The commands for documents. `list` and `inspect` alone are about packages, as
/// in the TypeScript CLI.
#[derive(Subcommand)]
enum Document {
    /// Create a document, alone or in a drive.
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
    /// List the headers of the documents.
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
    /// Print a document.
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
    /// Undo the last change of a scope.
    #[command(args = uses(shared::ONLINE))]
    Undo {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(long, default_value = "global")]
        scope: String,
    },
    /// Redo the last undone change of a scope.
    #[command(args = uses(shared::ONLINE))]
    Redo {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(long, default_value = "global")]
        scope: String,
    },
    /// Print the operations of a document.
    #[command(args = uses(shared::ONLINE))]
    History {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        #[arg(long)]
        scope: Option<String>,
        #[arg(long)]
        effective: bool,
    },
    /// Move a document to a later version of its model.
    #[command(args = uses(shared::ONLINE))]
    Upgrade {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        version: u32,
    },
    /// Change the name of a document.
    #[command(args = uses(shared::ONLINE))]
    Rename {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        name: String,
    },
    /// Copy a document.
    #[command(args = uses(shared::DOCUMENTS))]
    Duplicate {
        #[arg(allow_hyphen_values=true,value_parser=crate::document_arg)]
        id: String,
        name: String,
    },
    /// Delete a document.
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
    /// Manage document grants, access and group membership.
    #[command(args = uses(shared::DOCUMENTS))]
    Access(access::Access),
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
            let mut node = Config {
                place: "",
                ..Config::default()
            };
            if let Some(path) = &self.shared.config {
                node = Config::from_file(&fs::read(path)?)?;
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
#[global_allocator]
static MEMORY: ph_switchboard::Memory = ph_switchboard::Memory;

fn main() -> Result<()> {
    let read = || Options::read(std::env::args_os()).unwrap_or_else(|e| e.exit());
    let mut options = read();
    if let Some(folder) = options.server_folder().map(Path::to_owned) {
        // SAFETY: the runtime below starts the first threads that read variables.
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
    execute(options).map_err(ph_sdk::reactor::explained)
}
#[tokio::main]
async fn execute(options: Options) -> Result<()> {
    match &options.command {
        Command::Init {
            name,
            sdk,
            template,
        } => {
            let path = Path::new(name.get());
            return print(&scaffold::create(
                path,
                &sdk::Source::of_project(sdk.as_deref())?,
                *template,
            )?);
        }
        Command::Use(revision) => return print(&revision.run().await?),
        Command::UseLocal(checkout) => return print(&checkout.run().await?),
        Command::Build(build) => return print(&build.run()?),
        Command::Model(guest::Model::Check(check)) => return Box::pin(check.run()).await,
        Command::List { project } => return print(&guest::packages(project)?),
        Command::Inspect { name, project } => return print(&guest::package(name, project)?),
        Command::Generate(generate) => return print(&generate.run()?),
        Command::Outline(outline) => return print(&outline.run()?),
        Command::Bundle(bundle) => {
            return print(&bundle.build(&options.shared.package, options.shared.no_examples)?);
        }
        Command::SignApp { app, debug } => {
            let signer = bundle::Signer::from_env(*debug)?;
            return signer.context("missing certificate")?.app(app);
        }
        Command::GuardApp { grace } => {
            app::guard::run(*grace);
            return Ok(());
        }
        Command::Licenses {
            record,
            project,
            output,
            target,
            also,
        } => {
            let mut notices = notices::Notices::default();
            notices.merge(record)?;
            let target = match target {
                Some(target) => target.clone(),
                None => notices::compiler()?.0,
            };
            for project in [project].into_iter().chain(also) {
                notices.cargo(project, &target, &[])?;
            }
            return notices.write(output, bundle::LICENSE);
        }
        Command::Worker(worker) => return print(&worker.build()?),
        Command::Cloud(command) => return print(&Box::pin(command.run(&options)).await?),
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
        Command::Install(install) => return print(&Box::pin(install.run()).await?),
        Command::Uninstall(uninstall) => return print(&uninstall.run()?),
        Command::Registry(options) => return print(&options.run().await?),
        _ => {}
    }
    if let Command::Mcp = options.command {
        return mcp::run(online::Server::for_mcp(&options.shared)?).await;
    }
    if let Command::Keyframes(keyframes) = &options.command {
        return match keyframes.run(&options.config()?, &options.shared).await? {
            0 => Ok(()),
            code => std::process::exit(code.into()),
        };
    }
    if let Some(server) = online::Server::selected(&options.shared)? {
        if let Command::Identity(command) = &options.command {
            return print(&command.online(&server, &options.config()?.node).await?);
        }
        match &options.command {
            Command::Backup { path } => return print(&transfer::save(server, path).await?),
            Command::Restore { path } => return print(&transfer::restore(server, path).await?),
            Command::Maintenance(command) => return print(&command.run(&server).await?),
            _ => {}
        }
        if let Some(report) = maintenance::online(&server, &options.command).await? {
            return print(&report);
        }
        let run = online::run(&server, options.command, &options.shared.branch);
        return print(&run.await?);
    }
    if let Command::Maintenance(_) = options.command {
        anyhow::bail!(
            "name the running server with `--url`, such as `ph-rs maintenance status --url http://localhost:4001`"
        );
    }
    let mut settings = options.config()?;
    let mut config = settings.node.clone();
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
        Command::Identity(identity::Command::Token(token)) => {
            return token.print(&settings, false).await;
        }
        Command::Identity(command) => return print(&command.run(&config).await?),
        Command::Workflow(command) => return print(&command.run(&config).await?),
        Command::Login(login) => return print(&login.run(&config).await?),
        Command::Publish(publish) => return print(&Box::pin(publish.run(&config)).await?),
        Command::Unpublish(unpublish) => return print(&Box::pin(unpublish.run(&config)).await?),
        Command::RegistryLogin(login) => return print(&login.run(&config).await?),
        Command::Logout => return print(&identity::logout(&config).await?),
        Command::AccessToken(token) => return token.print(&settings, true).await,
        Command::Switchboard {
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
            if let Some(project) = project::enclosing(&std::env::current_dir()?)
                && fs::read_to_string(project.join("Cargo.toml"))?
                    .contains("metadata.powerhouse.switchboard]")
            {
                eprintln!(
                    "This server does not have the models of the project in {}. `ph-rs run switchboard` starts the one of the project",
                    project.display()
                );
            }
            let mut signal = std::pin::pin!(ph_switchboard::shutdown_signal());
            let start = ph_switchboard::Switchboard::start(settings);
            let start = ph_switchboard::unless_stopped(start, signal.as_mut());
            let Some(server) = start.await? else {
                return Ok(());
            };
            print(&json!({"url":server.url(),"status":server.app.status()}))?;
            let lost = server.lost();
            let result = tokio::select! {_=lost.cancelled()=>Err(anyhow::anyhow!(ph_runtime::LOST)),s=signal=>s};
            return result.and(server.stop().await);
        }
        Command::Models => {
            let catalog = ph_runtime::Builder::new(config).catalog()?;
            return print(&guest::summary(&catalog.registry));
        }
        Command::Model(guest::Model::Inspect(inspect)) => return inspect.run(config),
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
    let schema = match options.command {
        Command::Doctor { .. } => config.schema().await?,
        _ => None,
    };
    if let Some(found) = schema.filter(|found| !found.pending.is_empty()) {
        print(&json!({"schemaVersion":found.version,"pendingMigrations":found.pending}))?;
        let pending = found.pending.len();
        anyhow::bail!(
            "the documents were not checked. The store needs {pending} migration{}. The next start of the server runs what is missing, and this command does not",
            if pending == 1 { "" } else { "s" }
        );
    }
    let online = online::check(&options.command, &options.shared.branch).is_ok();
    if let (Command::Backup { .. }, Some(count)) =
        (&options.command, &mut config.postgres_connections)
    {
        // The export keeps one connection, and the lease needs another one.
        *count = (*count).max(2);
    }
    let runtime = Runtime::open(config).await.map_err(|error| {
        if !error.is::<ph_runtime::StoreInUse>() {
            return error;
        }
        error.context(if online {
            "another process uses this store. If it is a server, add `--url` with its address, such as `--url http://localhost:4001`, to send this command to it"
        } else {
            "another process uses this store, and this command needs the store for itself. Stop that process first. Commands such as `ph-rs document list` can use a running server with `--url`"
        })
    })?;
    let repairs = !matches!(options.command, Command::Doctor { .. });
    // The settings of a server name the keys that may erase its documents.
    let trusted = options
        .server_folder()
        .map(|_| settings.authorization.purge_authorities.clone());
    let result = run(
        &runtime,
        options.command,
        &options.shared.branch,
        &settings.attachments,
        trusted,
    )
    .await;
    // No server goes on with this after the command.
    if repairs && let Err(error) = runtime.reactor().refresh_groups().await {
        eprintln!("Note: a changed group still waits for its documents: {error:#}");
    }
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
/// The actions of `ph-rs document apply`: the array, or the one that the arguments name.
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
    trusted: Option<Vec<String>>,
) -> Result<Value> {
    if let Some(report) = maintenance::offline(runtime, &command, attachments).await? {
        return Ok(report);
    }
    let c = &runtime.client;
    let r = c.reactor();
    let key = |id: &str| DocumentKey::new(id, branch);
    let sync = SyncManager::new(r.clone());
    let drive = |id: &str| c.drive(&key(id));
    let value = match command {
        Command::Document(Document::Create {
            model,
            name,
            protected,
            version,
            drive: parent,
            folder,
        }) => {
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
        Command::Document(Document::Access(access)) => access.run(c, branch).await?,
        Command::Document(Document::Get { id }) => {
            c.read().require(&key(&id)).await?.as_ph_document()
        }
        Command::Document(Document::List {
            model,
            parent,
            deleted,
        }) => json!(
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
        Command::Document(Document::Apply {
            id,
            kind,
            input,
            scope,
            actions,
            group,
        }) => {
            let actions = batch(kind, input, &scope, actions)?;
            let handle = if group {
                c.group(&key(&id), actions).await?
            } else {
                c.execute(&key(&id), actions).await?
            };
            handle.document().await?.as_ph_document()
        }
        Command::Document(Document::Undo { id, scope }) => {
            c.undo(&key(&id), &scope).await?.as_ph_document()
        }
        Command::Document(Document::Redo { id, scope }) => {
            c.redo(&key(&id), &scope).await?.as_ph_document()
        }
        Command::Document(Document::History {
            id,
            scope,
            effective,
        }) => json!(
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
        Command::Document(Document::Upgrade { id, version }) => {
            c.upgrade(&key(&id), version).await?.as_ph_document()
        }
        Command::Document(Document::Rename { id, name }) => {
            c.rename(&key(&id), &name).await?.as_ph_document()
        }
        Command::Document(Document::Duplicate { id, name }) => {
            c.duplicate(&key(&id), &name).await?.as_ph_document()
        }
        Command::Document(Document::Delete {
            id,
            cascade,
            cascade_files,
            keep_slug,
        }) => {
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
        Command::Document(Document::Export { id, path }) => {
            let data = c.export(&key(&id)).await?.encode()?;
            backup::write_private(&path, &data)?;
            json!({"path":path,"bytes":data.len()})
        }
        Command::Document(Document::Import { path }) => {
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
            // As in Connect, the server decides about the documents that it
            // shares. A server follows only the keys in its settings.
            let follows = trusted.is_none();
            let sync = match trusted {
                Some(keys) => sync.with_purge_authorities(keys)?,
                None => sync.follow_erasures(),
            };
            let content = attachments
                .enabled
                .then(|| attachments.service(runtime))
                .transpose()?;
            // Other servers can share a bucket, and this one does not know what
            // they use.
            let own = follows && attachments.bucket.is_none();
            let own = content.as_ref().filter(|_| own);
            if let Some(files) = own {
                files.follow_erasures();
            }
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
            let session = peer.session(runtime, &sync, content.as_ref())?;
            let result = tokio::select! {
                result = session.sync(Duration::from_secs(timeout)) => result?,
                // The end of the runtime gives the lease back.
                stop = ph_runtime::shutdown_signal() => {
                    stop?;
                    session.stop().await;
                    anyhow::bail!("the sync was stopped. Run the command again to go on")
                }
            };
            if let Some(files) = own {
                files.remove_unused().await?;
            }
            json!({"channel":name,"result":result,"heldByServer":session.held_by_server().await})
        }
        Command::Channels => json!(sync.channels().await?),
        Command::Backup { path } => backup::save(runtime, attachments, &path).await?,
        Command::Processors(command) => command.run(r).await?,
        _ => anyhow::bail!("command requires a different runtime"),
    };
    Ok(value)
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
                "document",
                "create",
                "lab/sprint",
                "Field notes",
                "--drive",
                drive,
            ],
            vec!["ph-rs", "document", "get", id],
            vec!["ph-rs", "document", "apply", drive, "SET_NAME", "{}"],
            vec!["ph-rs", "drive", "move", drive, id, "--folder", drive],
            vec!["ph-rs", "document", "access", id, "show"],
            vec![
                "ph-rs",
                "sync",
                "https://example.test/graphql/r",
                drive,
                "--document",
                id,
            ],
            vec!["ph-rs", "document", "history", "--effective", "notes"],
        ] {
            Options::read(&args).unwrap_or_else(|e| panic!("{args:?}: {e}"));
        }
        assert!(
            Options::read([
                "ph-rs",
                "document",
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
