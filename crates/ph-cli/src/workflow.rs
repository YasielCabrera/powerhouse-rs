//! Maintenance of the workflow data of a server.
use anyhow::Result;
use clap::Subcommand;
use ph_runtime::Config;
use ph_switchboard::secrets::{HostKeys, Vault};
use serde_json::{Value, json};

#[derive(Subcommand)]
pub enum Command {
    /// The encrypted credentials of workflows and of the AI gateway.
    #[command(subcommand)]
    Secrets(Secrets),
}
#[derive(Subcommand)]
pub enum Secrets {
    /// Replace the master key and encrypt every value again. A running server
    /// needs the new key in PH_WORKFLOWS_SECRETS_NEW_MASTER_KEY.
    Rotate,
}
impl Command {
    pub async fn run(&self, config: &Config) -> Result<Value> {
        let Self::Secrets(Secrets::Rotate) = self;
        let keys = HostKeys::environment()?;
        let stopped = config.stopped_store().await?;
        let result = Vault::rotate(stopped.store(), config.local_keys(), keys).await;
        let store = stopped.name.clone();
        let closed = stopped.close().await;
        let rotation = result?;
        closed?;
        Ok(json!({"rotated":rotation,"store":store}))
    }
}
