//! Desktop Connect host. The OS event loop lives on the main thread while
//! the HTTP service, including any local Reactor, runs on Tokio workers.
// Windows opens a console next to a program without this.
#![cfg_attr(all(windows, not(debug_assertions)), windows_subsystem = "windows")]
use anyhow::{Context, Result, bail, ensure};
use clap::Parser;
use ph_desktop::{
    Config,
    start::{self, Instance, Report, Shown},
    window::{Probe, WebWindow, Window},
};
use ph_packages::archive::{Application, file_digest};
use ph_switchboard::runtime::{self as ph_runtime, CancellationToken};
use ph_window::{EarlierStore, Service};
use std::{
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

const INSTALLED: Option<&str> = option_env!("PH_DESKTOP_BUNDLE");

#[derive(Debug, Parser)]
#[command(about = "Open a Connect application in its own desktop window")]
struct Options {
    /// A complete, trusted Connect site.
    #[arg(long, conflicts_with = "url")]
    connect: Option<PathBuf>,
    /// Also run the local Reactor and its API.
    #[arg(long, requires = "connect")]
    services: Option<PathBuf>,
    /// Attach to an already running loopback host.
    #[arg(long)]
    url: Option<String>,
    /// Exit when the owning ph-rs process closes stdin.
    #[arg(long, requires = "url")]
    parent: bool,
    /// Choose an address on first launch. Reopens use that same port.
    #[arg(long, conflicts_with = "url")]
    port: Option<u16>,
    #[arg(long)]
    data_dir: Option<PathBuf>,
    #[arg(long)]
    window: Option<PathBuf>,
    /// Open an isolated test profile, wait for Connect and exit.
    #[arg(long, requires = "data_dir")]
    probe: bool,
    #[arg(long, requires = "probe", conflicts_with = "probe_read")]
    probe_create: Option<String>,
    #[arg(long, requires = "probe", allow_hyphen_values = true)]
    probe_read: Option<String>,
    /// Capture the rendered child on macOS.
    #[arg(long, requires = "probe")]
    capture: Option<PathBuf>,
    /// Run the steps in this JavaScript file after Connect is ready.
    #[arg(long, requires = "probe")]
    probe_script: Option<PathBuf>,
    /// Save each file in this folder. Without it, each save dialog is
    /// cancelled.
    #[arg(long, requires = "probe")]
    probe_save: Option<PathBuf>,
    /// Import these .phd or .phdm files.
    files: Vec<PathBuf>,
}

#[derive(Debug)]
struct Assets {
    site: Option<PathBuf>,
    digest: Option<String>,
    settings: Window,
    services: Option<ph_switchboard::Config>,
    services_file: Option<PathBuf>,
}
impl Assets {
    fn read(args: &Options, title: String) -> Result<Self> {
        let (site, digest, window, services, services_file) = if let Some(data) = INSTALLED {
            ensure!(
                args.connect.is_none()
                    && args.url.is_none()
                    && args.services.is_none()
                    && args.window.is_none(),
                "installed applications use only their compiled assets"
            );
            let bundle: Application = serde_json::from_str(data)?;
            let resources = ph_desktop::resource_directory(&bundle)?;
            for (name, hash) in &bundle.resources {
                ensure!(
                    file_digest(&resources.join(name))? == *hash,
                    "installed asset changed: {name}"
                );
            }
            let asset = |name: &str| {
                bundle
                    .resources
                    .contains_key(name)
                    .then(|| resources.join(name))
            };
            let digest = bundle
                .resources
                .get("connect.zip")
                .context("missing embedded site")?
                .clone();
            let services = asset("services.json")
                .map(|p| -> Result<_> {
                    let config: ph_switchboard::Config = serde_json::from_slice(&fs::read(p)?)?;
                    config.desktop_distribution()
                })
                .transpose()?;
            (
                asset("connect.zip"),
                Some(digest),
                asset("window.json"),
                services,
                asset("services.json"),
            )
        } else {
            ensure!(
                args.url.is_some() || args.connect.is_some(),
                "supply --connect or --url"
            );
            (
                args.connect.clone(),
                None,
                args.window.clone(),
                args.services
                    .as_deref()
                    .map(ph_switchboard::Config::load)
                    .transpose()?,
                args.services.clone(),
            )
        };
        let mut settings: Window = match window {
            Some(path) => serde_json::from_slice(&fs::read(path)?)?,
            None => Window::default(),
        };
        settings.title.get_or_insert(title);
        settings.validate()?;
        Ok(Self {
            site,
            digest,
            settings,
            services,
            services_file,
        })
    }
}

// Web storage belongs to an origin. Select an ephemeral port only on first
// launch, then reopen it exclusively. Never substitute an empty database
// if the saved port happens to be occupied.
fn selected_port(root: &Path, requested: Option<u16>) -> Result<u16> {
    let explicit = requested.filter(|p| *p != 0);
    match fs::read_to_string(root.join("port")) {
        Ok(saved) => {
            let port = saved
                .trim()
                .parse::<u16>()
                .context("invalid desktop port record")?;
            ensure!(
                port != 0 && explicit.is_none_or(|p| p == port),
                "profile already has a different origin"
            );
            Ok(port)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(explicit.unwrap_or(0)),
        Err(e) => Err(e.into()),
    }
}
fn remember(root: &Path, port: u16) -> Result<()> {
    if selected_port(root, Some(port))? == port && root.join("port").try_exists()? {
        return Ok(());
    }
    let mut temp = tempfile::NamedTempFile::new_in(root)?;
    writeln!(&mut temp, "{port}")?;
    temp.as_file().sync_all()?;
    temp.persist_noclobber(root.join("port"))?;
    Ok(())
}

fn run(args: Options) -> Result<()> {
    let (node, title) = ph_desktop::launch(
        Config::at(".powerhouse-window"),
        "Powerhouse Connect",
        args.data_dir.clone(),
        INSTALLED,
    )?;
    let mut assets = Assets::read(&args, title)?;
    if let Some(settings) = &assets.services_file {
        let database = node.data_dir.join("switchboard");
        if let Some(earlier) = EarlierStore::find(&node.data_dir, &database, settings) {
            return refuse(&earlier, assets.settings);
        }
    }
    node.directory()?;
    let root = dunce::canonicalize(&node.data_dir)?;
    let Some(mut instance) = Instance::claim(&root, args.files)? else {
        return Ok(());
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(3)
        .build()?;
    let stop = CancellationToken::new();
    let signal = stop.clone();
    runtime.spawn(async move {
        if ph_switchboard::shutdown_signal().await.is_ok() {
            signal.cancel();
        }
    });
    if args.parent {
        let parent = stop.clone();
        std::thread::spawn(move || {
            let _ = std::io::stdin().lock().read(&mut [0u8]);
            parent.cancel();
        });
    }
    let script = args.probe_script.map(fs::read_to_string).transpose()?;
    let mut service = None;
    let url = if let Some(url) = args.url {
        url
    } else {
        let port = selected_port(&root, args.port)?;
        let site = assets.site.take().context("missing site")?;
        let base = ph_connect::Bundle::open(&site, assets.digest.as_deref())?
            .base()
            .to_owned();
        let server = runtime
            .block_on(Box::pin(Service::start(
                site,
                assets.digest.take(),
                assets.services.take(),
                &node,
                port,
                None,
            )))
            .with_context(|| format!("open Connect on 127.0.0.1:{port}"))?;
        let address = server.address();
        if let Err(error) = remember(&root, address.port()) {
            runtime.block_on(server.stop())?;
            return Err(error);
        }
        if let Service::Node(s) = &server {
            let lost = s.lost();
            let shutdown = stop.clone();
            runtime.spawn(async move {
                lost.cancelled().await;
                shutdown.cancel()
            });
        }
        service = Some(server);
        format!("http://{address}{base}")
    };
    eprintln!(
        "{} listening at {url}",
        assets.settings.title.as_deref().unwrap_or("Connect")
    );
    let result = WebWindow {
        url,
        profile: root.join("webview"),
        settings: assets.settings,
        probe: args.probe.then_some(Probe {
            create: args.probe_create,
            read: args.probe_read,
            capture: args.capture,
            script,
            save: args.probe_save,
        }),
    }
    .run(runtime.handle(), stop, Some(&instance));
    instance.close();
    if let Some(server) = service {
        let lost = matches!(&server,Service::Node(s) if s.lost().is_cancelled());
        let ended = runtime.block_on(server.stop());
        if lost {
            // These follow from it and tell less.
            for error in [ended.err(), result.err()].into_iter().flatten() {
                tracing::warn!("the end without a store: {error:#}");
            }
            bail!(ph_runtime::LOST);
        }
        ended?;
    }
    if let Some(report) = result? {
        println!("{report}");
    }
    Ok(())
}
/// Show why the app does not start, without a change to its folder.
fn refuse(earlier: &EarlierStore, settings: Window) -> Result<()> {
    eprintln!("{}", earlier.message());
    let runtime = tokio::runtime::Runtime::new()?;
    let page = runtime.block_on(earlier.serve(0))?;
    let profile = tempfile::tempdir()?;
    let result = WebWindow {
        url: format!("http://{}", page.address),
        profile: profile.path().join("webview"),
        settings,
        probe: None,
    }
    .run(runtime.handle(), CancellationToken::new(), None);
    runtime.block_on(page.stop())?;
    result?;
    Err(Shown("documents of an earlier version need an import".into()).into())
}
fn main() -> ExitCode {
    start::console();
    let args = Options::parse();
    let report = if args.probe {
        Report::Probe
    } else if args.parent {
        Report::Print
    } else {
        Report::Dialog
    };
    start::run("Powerhouse Connect", report, || run(args))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn installed_site_must_keep_its_origin() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        assert_eq!(selected_port(path, None).unwrap(), 0);
        remember(path, 4212).unwrap();
        assert_eq!(selected_port(path, Some(0)).unwrap(), 4212);
        assert!(remember(path, 4213).is_err());
        assert!(selected_port(path, Some(4213)).is_err());
        fs::write(path.join("port"), "0").unwrap();
        assert!(selected_port(path, None).is_err());
    }
}
