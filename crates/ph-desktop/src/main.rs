// Windows opens a console next to a program without this.
#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]
use anyhow::Result;
use clap::Parser;
use ph_desktop::{
    Config, Desktop, Fill,
    start::{self, Report},
};
use std::{path::PathBuf, process::ExitCode, time::Duration};

#[derive(Parser)]
#[command(version, about = "Powerhouse desktop • local-first document workspace")]
struct Options {
    /// Run package subgraphs, processors and tasks without binding a port.
    #[cfg(feature = "embedded")]
    #[arg(long)]
    embedded: bool,
    /// Switchboard JSON for the in-process services, including the node profile.
    #[cfg(feature = "embedded")]
    #[arg(long, conflicts_with = "config")]
    services: Option<PathBuf>,
    #[arg(long, env = "PH_USER_DATA_DIR")]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    package: Vec<PathBuf>,
    /// Seed a real project in an empty workspace.
    #[arg(long)]
    demo: bool,
    #[arg(long)]
    memory: bool,
    #[arg(long)]
    no_examples: bool,
    /// Use a disposable store, drive egui and write a screenshot after undo and redo.
    #[arg(long, value_name = "PNG")]
    smoke_test: Option<PathBuf>,
    /// Check the native account controls in a fresh disposable workspace.
    #[arg(long, requires = "smoke_test")]
    smoke_account: bool,
    /// Exercise a real private policy and wallet grant in a disposable workspace.
    #[arg(long, requires = "smoke_test", conflicts_with = "smoke_account")]
    smoke_sharing: bool,
    /// Export a changed Sprint two times to the same file in this folder.
    #[arg(
        long,
        value_name = "FOLDER",
        requires = "smoke_test",
        conflicts_with_all = ["smoke_account", "smoke_sharing"]
    )]
    smoke_export: Option<PathBuf>,
    /// Print what the window uses as JSON lines, with this number of seconds
    /// without input, then close it. scripts/desktop-measure.mjs reads them.
    #[arg(long, value_name = "SECONDS", conflicts_with = "smoke_test")]
    measure: Option<u64>,
    /// Store a drive with this number of documents and end, without a window.
    #[arg(long, value_name = "DOCUMENTS", conflicts_with_all = ["smoke_test", "measure"])]
    measure_data: Option<usize>,
    /// The same for one document with this number of operations.
    #[arg(long, value_name = "OPERATIONS", conflicts_with_all = ["smoke_test", "measure", "measure_data"])]
    measure_history: Option<usize>,
    /// Runtime JSON, with paths resolved relative to the file.
    #[arg(long)]
    config: Option<PathBuf>,
    /// The address of the Renown service for the sign-in.
    #[arg(
        long,
        value_name = "URL",
        env = "PH_CONNECT_RENOWN_URL",
        default_value = ph_identity::RENOWN
    )]
    renown_url: String,
    #[arg(long, default_value_t = 1200)]
    width: u16,
    #[arg(long, default_value_t = 780)]
    height: u16,
    /// Import these .phd, .phdm, .zip or .phdoc files.
    files: Vec<PathBuf>,
}
fn main() -> ExitCode {
    start::console();
    let args = Options::parse();
    let report = if args.smoke_test.is_some()
        || args.measure.is_some()
        || args.measure_data.is_some()
        || args.measure_history.is_some()
        || args.memory
    {
        Report::Print
    } else {
        Report::Dialog
    };
    start::run("Powerhouse", report, || run(args))
}
/// Only a build with the embedded server reads a profile of services.
#[cfg(not(feature = "embedded"))]
fn no_services() -> Option<Config> {
    None
}
fn run(args: Options) -> Result<()> {
    #[cfg(feature = "embedded")]
    let services = args
        .services
        .as_deref()
        .map(ph_desktop::switchboard::Config::load)
        .transpose()?;
    #[cfg(feature = "embedded")]
    let service_profile = services.as_ref().map(|cfg| cfg.node.clone());
    #[cfg(not(feature = "embedded"))]
    let service_profile = no_services();
    let explicit_profile = args.config.is_some() || service_profile.is_some();
    let config = if let Some(path) = args.config {
        let mut config: Config = Config::from_file(&std::fs::read(&path)?)?;
        config.resolve_paths(path.parent().unwrap_or(std::path::Path::new(".")));
        config
    } else {
        service_profile.unwrap_or_else(|| Config {
            place: "",
            ..Config::at(".powerhouse-desktop")
        })
    };
    let data_dir = args
        .data_dir
        .or_else(|| explicit_profile.then(|| config.data_dir.clone()));
    let (mut config, title) = ph_desktop::launch(
        config,
        "Powerhouse",
        data_dir,
        option_env!("PH_DESKTOP_BUNDLE"),
    )?;
    config.memory |= args.memory;
    config.examples &= !args.no_examples;
    config.packages.extend(args.package);
    let disposable = args.smoke_account.then(tempfile::tempdir).transpose()?;
    let mut app = Desktop::new(config)
        .title(title)
        .renown(args.renown_url)
        .demo(args.demo)
        .open(args.files)
        .window_size(args.width.into(), args.height.into());
    let drive = args.measure_data.map(Fill::Drive);
    if let Some(fill) = drive.or(args.measure_history.map(Fill::History)) {
        return app.fill(fill);
    }
    if let Some(seconds) = args.measure {
        app = app.measure(Duration::from_secs(seconds));
    }
    #[cfg(feature = "embedded")]
    if args.embedded || services.is_some() {
        let config = services.unwrap_or_default();
        app = app.embedded(move |_| Ok(ph_desktop::switchboard::Builder::new(config.clone())));
    }
    if let Some(output) = args.smoke_test {
        app = app.smoke_test(output);
        if args.smoke_sharing {
            app = app.smoke_sharing();
        }
        if let Some(folder) = args.smoke_export {
            app = app.smoke_export(folder);
        }
        if let Some(dir) = &disposable {
            app.runtime.config = Config::at(dir.path());
        }
    }
    app.run()
}
