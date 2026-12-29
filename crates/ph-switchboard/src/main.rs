use anyhow::Result;
use clap::Parser;
use ph_switchboard::{Builder, Options, dotenv, runtime::LOST};
use std::{io::Write, path::Path, pin::pin};

#[global_allocator]
static MEMORY: ph_switchboard::Memory = ph_switchboard::Memory;

fn main() -> Result<()> {
    // SAFETY: the runtime below starts the first threads that read variables.
    // The options can come from the environment, so the file must load before
    // they are read.
    unsafe { dotenv::load(Path::new("."))? };
    serve(Options::parse()).map_err(ph_sdk::reactor::explained)
}

#[tokio::main]
async fn serve(options: Options) -> Result<()> {
    ph_switchboard::log("info");
    let builder = Builder::new(options.resolve()?);
    if options.check {
        let app = builder.prepare().await?;
        println!("{}", serde_json::to_string_pretty(&app.status())?);
        return app.close().await;
    }
    // The start can wait for another server, so it also obeys a stop request.
    let mut signal = pin!(ph_switchboard::shutdown_signal());
    let start = ph_switchboard::unless_stopped(builder.start(), signal.as_mut());
    let Some(sb) = start.await? else {
        return Ok(());
    };
    println!(
        "{}",
        serde_json::json!({"url":sb.url(),"metricsAddress":sb.metrics_address(),"status":sb.app.status()})
    );
    std::io::stdout().flush()?;
    let lost = sb.lost();
    let result = tokio::select! {
        _=lost.cancelled()=>Err(anyhow::anyhow!(LOST)),
        signal=signal=>signal
    };
    result.and(sb.stop().await)
}
