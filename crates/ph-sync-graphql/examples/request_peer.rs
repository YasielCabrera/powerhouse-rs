//! Live process boundary used by interop/request-peer.ts.
use anyhow::{Context, Result, bail};
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, OperationFilter, Reactor};
use ph_store_sqlite::SqliteStore;
use ph_sync::{Remote, SyncManager};
use ph_sync_graphql::Graphql;
use serde_json::json;
use std::{sync::Arc, time::Duration};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [db, url, drive, id, mode, file]: [String; 6] = args
        .try_into()
        .map_err(|_| anyhow::anyhow!("expected store url drive document mode archive"))?;
    let r = Reactor::builder(ph_examples::registry()?)
        .store(Arc::new(SqliteStore::open(db).await?))
        .build()?;
    let client = Client::new(r.clone());
    let manager = SyncManager::new(r).with_page_size(4);
    manager.recover().await?;
    let remote = Remote::drive("native-requester", &drive);
    let mut key = DocumentKey::main(&id);
    let peer = Graphql::new(&url)?;
    match mode.as_str() {
        "pull" => (),
        "complete" => {
            client
                .apply(&key, Action::new("COMPLETE_TASK", json!({"id":"a"})))
                .await?;
        }
        "create" => {
            let doc = client
                .drive(&DocumentKey::main(drive))
                .create(ph_examples::SPRINT, "Native Sprint", None)
                .await?;
            key = doc.key();
            client
                .apply(
                    &key,
                    Action::new("SET_GOAL", json!({"goal":"native creation"})),
                )
                .await?;
        }
        "import" => {
            key = client
                .import_bytes(&std::fs::read(&file)?)
                .await?
                .document
                .key();
        }
        _ => bail!("invalid mode"),
    }
    let result = manager
        .sync(&remote, &peer, Duration::from_secs(10))
        .await?;
    let doc = client
        .read()
        .get(&key)
        .await?
        .context("no document after sync")?;
    let ops = client
        .read()
        .operations(
            &key,
            &OperationFilter {
                effective: true,
                ..Default::default()
            },
        )
        .await?;
    std::fs::write(&file, client.export(&key).await?.encode()?)?;
    println!(
        "{}",
        json!({"id":key.document_id,"state":doc.state[GLOBAL],"hash":doc.hash(GLOBAL),
        "sync":result,"operations":ops.iter().map(|r|&r.operation.id).collect::<Vec<_>>()})
    );
    Ok(())
}
