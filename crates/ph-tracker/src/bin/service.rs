use anyhow::Result;
use clap::Parser;
use ph_switchboard::{Options, runtime::LOST};
use ph_tracker::service::{service, starter};
use std::pin::pin;
#[derive(Parser)]
struct Args {
    #[command(flatten)]
    server: Options,
    /// Prepare a sample drive and print the desktop join command.
    #[arg(long, conflicts_with = "check")]
    starter: bool,
}

fn main() -> Result<()> {
    // SAFETY: the runtime below starts the first threads that read variables.
    unsafe { ph_switchboard::dotenv::load(std::path::Path::new("."))? };
    ph_switchboard::log("warn");
    serve(Args::parse())
}

#[tokio::main]
async fn serve(args: Args) -> Result<()> {
    let options = args.server;
    let config = options.resolve()?;
    let builder = service(config)?;
    if options.check {
        let app = builder.prepare().await?;
        println!("{}", app.status());
        return app.close().await;
    }
    // A request to stop also ends a start that is not done.
    let mut stop = pin!(ph_switchboard::shutdown_signal());
    let start = async {
        let app = builder.prepare().await?;
        let drive = if args.starter {
            match starter(&app).await {
                Ok(id) => Some(id),
                Err(error) => {
                    app.close().await?;
                    return Err(error);
                }
            }
        } else {
            None
        };
        Ok((app.start().await?, drive))
    };
    let started = ph_switchboard::unless_stopped(Box::pin(start), stop.as_mut());
    let Some((server, drive)) = started.await? else {
        return Ok(());
    };
    if let Some(id) = drive {
        println!(
            "cargo run -p ph-tracker --bin tracker -- --url {}/graphql/r --drive {id}",
            server.url()
        );
    }
    println!(
        "Open {}/graphql and run {{ searchCards {{ total results {{ board card {{ title }} }} }} }}",
        server.url()
    );
    let result = tokio::select! {
        _=server.lost().cancelled_owned()=>Err(anyhow::anyhow!(LOST)),
        result=stop=>result
    };
    result.and(server.stop().await)
}
