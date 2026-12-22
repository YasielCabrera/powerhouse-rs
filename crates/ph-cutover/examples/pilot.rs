//! Each invocation deliberately exits. Only the public peer endpoints and a
//! durable SQLite journal survive across traffic and coordinator processes.
use anyhow::{Context, Result, bail, ensure};
use ph_cutover::{Evidence, Gate};
use ph_remote::{Action, Client, DocumentKey};
use ph_store_sqlite::SqliteStore;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Value = serde_json::from_reader(std::io::stdin())?;
    let text = |key: &str| args[key].as_str().context("missing field");
    let client = |key: &str| -> Result<Client> {
        let url = text(key)?;
        ensure!(
            url.starts_with("http://127.0.0.1:"),
            "disposable nodes only"
        );
        Client::new(url)
    };
    let gate = Gate::open(
        Arc::new(SqliteStore::open(text("journal")?).await?),
        serde_json::from_value(args["scope"].clone())?,
        client("primary")?,
        client("candidate")?,
    )
    .await?;
    let epoch = || args["epoch"].as_u64().context("missing epoch");
    let out = match text("op")? {
        "status" => json!(gate.state().await?),
        "compare" => json!(gate.compare().await?),
        "freeze" => json!(gate.freeze(epoch()?).await?),
        "switch" => {
            let evidence: Evidence = serde_json::from_value(args["evidence"].clone())?;
            json!(gate.switch(epoch()?, evidence).await?)
        }
        "write" => {
            let key = DocumentKey::main(text("id")?);
            let identity = ph_signing::Identity::ephemeral();
            let mut action = Action::new(text("kind")?, args["input"].clone());
            identity.sign(&key.document_id, &mut action, "")?;
            let ticket = gate.admit(&ph_wire::digest(&json!(action))?).await?;
            let peer = gate.client(ticket.route);
            let result = if args["async"] == true {
                let receipt = peer.submit(&key, &[action]).await?;
                let ready = peer.wait(&receipt.id, Duration::from_secs(6)).await?;
                ensure!(ready.error.is_none(), "failed async job");
                peer.read(&key, None, Some(&ready.consistency_token))
                    .await?
                    .document
            } else {
                peer.execute(&key, &[action]).await?
            };
            let digest = ph_wire::digest(&json!(result))?;
            gate.settle(&ticket, &digest).await?;
            json!({"digest":digest,"route":ticket.route,"global":result.state["global"]})
        }
        _ => bail!("unknown pilot command"),
    };
    println!("{out}");
    Ok(())
}
