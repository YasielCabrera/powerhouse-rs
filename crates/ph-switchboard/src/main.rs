use anyhow::Result;
use clap::Parser;
use ph_switchboard::{Builder, Options, dotenv};
use std::{io::Write, path::Path};

fn main() -> Result<()> {
    // SAFETY: the runtime below starts the first threads. The options can
    // come from the environment, so the file must load before they are read.
    unsafe { dotenv::load(Path::new("."))? };
    serve(Options::parse())
}

#[tokio::main]
async fn serve(options: Options) -> Result<()> {
    ph_switchboard::log("info");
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
