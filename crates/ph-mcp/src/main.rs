use anyhow::Result;
use clap::Parser;
use ph_api::Host;
use ph_mcp::{
    Options, Tools,
    rmcp::{self, ServiceExt},
};
use ph_runtime::{Config, Runtime};
use std::path::PathBuf;

/// Expose the local Reactor to a single trusted MCP client over stdio.
#[derive(Parser)]
struct Args {
    #[arg(long, default_value = ".powerhouse")]
    data_dir: PathBuf,
    #[arg(long)]
    memory: bool,
    #[arg(long)]
    allow_writes: bool,
    #[arg(long, requires = "allow_writes")]
    allow_delete: bool,
    #[arg(long, requires = "allow_writes", value_delimiter = ',')]
    allow_action: Vec<String>,
    #[arg(long)]
    package: Vec<PathBuf>,
    #[arg(long)]
    no_examples: bool,
}
#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    // Standard output has the protocol.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
        .init();
    // A request to stop also ends a start that is not done.
    let mut stop = std::pin::pin!(ph_runtime::shutdown_signal());
    let open = Runtime::open(Config {
        memory: args.memory,
        examples: !args.no_examples,
        packages: args.package,
        ..Config::at(args.data_dir)
    });
    let opened = ph_runtime::unless_stopped(open, stop.as_mut()).await;
    let opened = opened.map_err(|error| {
        if !error.is::<ph_runtime::StoreInUse>() {
            return error;
        }
        error.context("another process uses this store. If it is a server, connect this client to it with `ph-rs mcp --url`, such as `ph-rs mcp --url http://localhost:4001`")
    })?;
    let Some(runtime) = opened else {
        return Ok(());
    };
    let options = Options {
        allow_writes: Some(args.allow_writes),
        allow_delete: Some(args.allow_delete),
        allowed_action_types: (!args.allow_action.is_empty())
            .then(|| args.allow_action.into_iter().collect()),
        ..Options::default()
    };
    let host = Host::open(runtime.reactor().clone());
    let tools = Tools::local(host, Default::default(), options);
    let service = async {
        let server = tools.serve(rmcp::transport::stdio()).await?;
        server.waiting().await?;
        Ok::<(), anyhow::Error>(())
    };
    let stopped = tokio::select! {
        result = service => return runtime.close().await.and(result),
        stopped = stop => stopped,
    };
    runtime.close().await.and(stopped)?;
    // A read of standard input still waits, and it would keep the process.
    std::process::exit(0)
}
