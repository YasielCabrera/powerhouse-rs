//! Rust service process for the stock Powerhouse desktop shell. Run only
//! from a staged, receipt-pinned installation. stdout carries no secrets.
use anyhow::{Context, Result, bail, ensure};
use ph_packages::archive::{Application, file_digest};
use ph_switchboard::{
    Config,
    runtime::{self, CancellationToken},
};
use ph_window::{EarlierStore, Gate, Service};
use serde_json::Value;
use std::{
    env, fs,
    io::Read,
    path::{Path, PathBuf},
};

fn staged() -> Result<(Application, PathBuf, u16, bool)> {
    let app: Application = serde_json::from_str(
        option_env!("PH_DESKTOP_BUNDLE").context("ph-stack requires ph-rs build --tauri")?,
    )?;
    app.validate()?;
    let root = dunce::canonicalize(env::current_dir()?)?;
    for (name, digest) in &app.resources {
        let path = root.join(name);
        ensure!(
            fs::symlink_metadata(&path)?.is_file() && file_digest(&path)? == *digest,
            "installed asset changed: {name}"
        );
    }
    ensure!(
        app.resources.contains_key("shell.json") && app.resources.contains_key("connect.zip"),
        "missing desktop stack assets"
    );
    let settings: Value = serde_json::from_slice(&fs::read(root.join("shell.json"))?)?;
    let port = u16::try_from(
        settings["connectPort"]
            .as_u64()
            .context("missing desktop port")?,
    )?;
    ensure!(port > 0, "desktop needs a stable origin");
    if let Ok(expected) = env::var("PH_WIN_CONNECT_PORT") {
        ensure!(
            expected == port.to_string(),
            "shell and service origins differ"
        );
    }
    let gated = settings["signIn"]
        .as_bool()
        .context("missing desktop identity policy")?;
    Ok((app, root, port, gated))
}

fn install(root: &Path, resources: &Path, app: &Application) -> Result<runtime::Config> {
    let mut node = runtime::Config::at(root.join(".ph"));
    node.app_name = app.product_name.clone();
    node.examples &= !app.no_examples;
    node.directory()?;
    let cache = node.data_dir.join("installed");
    for receipt in &app.packages {
        node.packages
            .push(receipt.install(&resources.join(receipt.filename()), &cache)?);
    }
    // Tauri signs both sidecars when assembling the final installer.
    let name = format!("node{}", env::consts::EXE_SUFFIX);
    let node_path = env::current_exe()?.with_file_name(name);
    ensure!(node_path.is_file(), "missing packaged node sidecar");
    node.node_binary = Some(node_path);
    Ok(node)
}

#[tokio::main(worker_threads = 3)]
async fn main() -> Result<()> {
    let (app, resources, port, gated) = staged()?;
    let root =
        PathBuf::from(env::var_os("PH_USER_DATA_DIR").context("missing identity directory")?);
    ensure!(root.is_absolute(), "expected absolute profile directory");
    let signal = CancellationToken::new();
    let stop = signal.clone();
    std::thread::spawn(move || {
        // Both the shell's "stop\n" and an unexpected parent exit end the
        // service. Do not retain its writer lease after closing a window.
        let _ = std::io::stdin().lock().read(&mut [0u8]);
        stop.cancel();
    });
    // Nothing may write to the folder before this check. An app without local
    // services has no database that could hold the documents.
    let database = root.join(".ph").join("switchboard");
    if app.resources.contains_key("services.json")
        && let Some(earlier) =
            EarlierStore::find(&root, &database, &resources.join("services.json"))
    {
        eprintln!("{}", earlier.message());
        let page = earlier.serve(port).await?;
        tokio::select! {
            _=signal.cancelled()=>{},
            result=ph_switchboard::shutdown_signal()=>result?,
        }
        page.stop().await?;
        bail!("documents of an earlier version need an import");
    }
    let gate = if gated {
        Some(Gate::from_shell(
            &root,
            env::var("ADMINS").context("missing desktop account")?,
            env::var("RENOWN_SOURCE").is_ok_and(|s| s == "kept"),
        )?)
    } else {
        None
    };
    let node = install(&root, &resources, &app)?;
    let services = if app.resources.contains_key("services.json") {
        let settings: Config = serde_json::from_slice(&fs::read(resources.join("services.json"))?)?;
        Some(settings.desktop_distribution()?)
    } else {
        None
    };
    let server = Service::start(
        resources.join("connect.zip"),
        app.resources.get("connect.zip").cloned(),
        services,
        &node,
        port,
        gate,
    )
    .await?;
    let lost = match &server {
        Service::Node(service) => service.lost(),
        Service::Site(_) => CancellationToken::new(),
    };
    println!("Powerhouse desktop ready on {}", server.address());
    let result = tokio::select! {
        _=signal.cancelled()=>Ok(()),
        _=lost.cancelled()=>Err(anyhow::anyhow!("desktop writer lease lost")),
        result=ph_switchboard::shutdown_signal()=>result,
    };
    server.stop().await?;
    result
}
