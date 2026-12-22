use anyhow::Result;
use clap::Parser;
use ph_switchboard::{Builder, Options};
use std::io::Write;
use tracing_subscriber::EnvFilter;

/// `RUST_LOG` selects levels per module. `LOG_LEVEL` is the TypeScript name.
fn log_filter() -> EnvFilter {
    EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        match std::env::var("LOG_LEVEL").as_deref() {
            Ok("verbose") => "trace",
            Ok(level @ ("debug" | "warn" | "error")) => level,
            _ => "info",
        }
        .into()
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let options = Options::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(log_filter())
        .init();
    let app = Builder::new(options.resolve()?).prepare().await?;
    if options.check {
        println!("{}", serde_json::to_string_pretty(&app.status())?);
        return app.close().await;
    }
    let sb = app.start().await?;
    println!(
        "{}",
        serde_json::json!({"url":sb.url(),"status":sb.app.status()})
    );
    std::io::stdout().flush()?;
    let lost = sb.lost();
    let result = tokio::select! {
        _=lost.cancelled()=>Err(anyhow::anyhow!("writer lease lost")),
        signal=ph_switchboard::shutdown_signal()=>signal
    };
    result.and(sb.stop().await)
}
