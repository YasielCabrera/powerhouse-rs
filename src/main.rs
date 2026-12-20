use anyhow::{Result, bail, ensure};
use clap::{Args, Parser, Subcommand};
use powerhouse_rs::{Action, Model, Peer, Replica, Store, signing::Identity, state_hash};
use serde_json::json;
use std::path::PathBuf;

#[derive(Parser)]
#[command(about = "Powerhouse single-document lab peer")]
struct Cli {
    #[command(flatten)]
    host: Host,
    /// Checkpoint file. The signed journal is stored here, no private keys.
    file: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct Host {
    /// Run a trusted, prebuilt model with QuickJS.
    #[arg(long, conflicts_with = "module")]
    bundle: Option<PathBuf>,
    /// Load a trusted package or file in Node. Pass --export with the named module.
    #[arg(long, requires = "export")]
    module: Option<String>,
    /// Name of the materialized code-first model export.
    #[arg(long, requires = "module", value_name = "NAME")]
    export: Option<String>,
}

#[derive(Subcommand)]
enum Command {
    /// Prepare to pull an existing child document.
    Follow {
        #[arg(allow_hyphen_values = true)]
        drive: String,
        #[arg(allow_hyphen_values = true)]
        document: String,
        /// Expected model id. Defaults to lab/points-ledger or the supplied host's model.
        model: Option<String>,
    },
    /// Create a signed, offline document. Link it on the TS host after pushing it.
    Create {
        #[arg(allow_hyphen_values = true)]
        drive: String,
        /// Expected model id. Defaults to lab/points-ledger or the supplied host's model.
        model: Option<String>,
    },
    /// Apply an offline action, passing its UPPER_SNAKE_CASE type and JSON input.
    Edit { kind: String, input: String },
    /// Poll and push over a real GraphQL sync channel.
    Sync { url: String },
    /// Verify and replay the saved journal without connecting.
    Show,
}

impl Host {
    fn load(&self, expected: Option<&str>) -> Result<Model> {
        let model = if let Some(path) = &self.bundle {
            #[cfg(not(feature = "embedded"))]
            bail!("build with --features embedded to run {}", path.display());
            #[cfg(feature = "embedded")]
            Model::embedded(&std::fs::read_to_string(path)?)?
        } else if let (Some(module), Some(name)) = (&self.module, &self.export) {
            Model::mount(module, name)?
        } else {
            match expected.unwrap_or(ledger::ID) {
                ledger::ID => Model::new(
                    ledger::ID,
                    ledger::VERSION,
                    json!(ledger::Ledger::default()),
                    |state, action| {
                        ledger::reduce(state, &action.kind, &action.input)
                            .map_err(anyhow::Error::msg)
                    },
                ),
                id => {
                    bail!("no registered model for {id}, supply --module and --export or --bundle")
                }
            }
        };
        if let Some(id) = expected {
            ensure!(id == model.id, "expected model {id}, got {}", model.id);
        }
        Ok(model)
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let store = Store::open(&cli.file)?;
    let mut exchange = None;
    let (replica, mut model) = match cli.command {
        Command::Follow {
            drive,
            document,
            model,
        } => {
            let model = cli.host.load(model.as_deref())?;
            let r = Replica::follow(&drive, &document, &model)?;
            store.create(&r)?;
            (r, model)
        }
        Command::Create { drive, model } => {
            let model = cli.host.load(model.as_deref())?;
            let r = Replica::create(&drive, &model, &Identity::ephemeral())?;
            store.create(&r)?;
            (r, model)
        }
        command => {
            let mut r = store.load()?;
            let mut model = cli.host.load(Some(r.model_id()))?;
            match command {
                Command::Edit { kind, input } => {
                    r.validate(&mut model)?;
                    r.edit(
                        &mut model,
                        Action::new(&kind, serde_json::from_str(&input)?),
                        &Identity::ephemeral(),
                    )?;
                    store.save(&r)?;
                }
                Command::Sync { url } => {
                    exchange = Some(
                        Peer::loopback(&url)?.sync(&mut r, &mut model, |next| store.save(next))?,
                    );
                }
                Command::Show => r.validate(&mut model)?,
                _ => unreachable!(),
            }
            (r, model)
        }
    };
    let global = replica
        .is_ready()
        .then(|| replica.state(&mut model))
        .transpose()?;
    let hash = global.as_ref().map(state_hash).transpose()?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "document": replica.document_id(), "model": model.id,
            "pending": replica.pending(), "operations": replica.operations().count(),
            "operationIds": replica.operations().map(|op| &op.id).collect::<Vec<_>>(),
            "global": global, "hash": hash, "exchange": exchange,
        }))?
    );
    Ok(())
}
