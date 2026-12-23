//! Rust service process for the stock Powerhouse desktop shell. Run only
//! from a staged, receipt-pinned installation. stdout carries no secrets.
use anyhow::{Context, Result, bail, ensure};
use ph_packages::archive::Application;
use ph_switchboard::{dotenv::variable, runtime::CancellationToken};
use ph_window::{EarlierStore, Service, Stack};
use std::{env, io::Read, path::PathBuf};

fn staged() -> Result<Stack> {
    let app: Application = serde_json::from_str(
        option_env!("PH_DESKTOP_BUNDLE")
            .context("ph-stack requires ph-rs run HOST build --tauri")?,
    )?;
    let stack = Stack::open(app, dunce::canonicalize(env::current_dir()?)?)?;
    if let Some(expected) = variable("PH_WIN_CONNECT_PORT") {
        ensure!(
            expected == stack.port.to_string(),
            "shell and service origins differ"
        );
    }
    Ok(stack)
}

#[tokio::main(worker_threads = 3)]
async fn main() -> Result<()> {
    // The shell copies this output into its log file.
    ph_switchboard::log("info");
    let stack = staged()?;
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
    // Nothing may write to the folder before this check.
    let database = root.join(".ph").join("switchboard");
    if let Some(settings) = stack.services()
        && let Some(earlier) = EarlierStore::find(&root, &database, &settings)
    {
        eprintln!("{}", earlier.message());
        let page = earlier.serve(stack.port).await?;
        tokio::select! {
            _=signal.cancelled()=>{},
            result=ph_switchboard::shutdown_signal()=>result?,
        }
        page.stop().await?;
        bail!("documents of an earlier version need an import");
    }
    // Tauri signs both sidecars when assembling the final installer.
    let node = format!("node{}", env::consts::EXE_SUFFIX);
    let node = env::current_exe()?.with_file_name(node);
    let server = Box::pin(stack.start(&root, node, &variable)).await?;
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
