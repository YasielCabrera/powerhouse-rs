//! What a tool says about a write after the server lost its store.
use crate::outage::{Ended, Outage};
use anyhow::{Context, Result};
use ph_api::{Host, Identity};
use ph_mcp::{Options, Tools};
use ph_sdk::{Client, DocumentKey, Reactor};
use serde_json::json;
use std::{sync::atomic::Ordering::SeqCst, time::Duration};

/// A model that sends the actions again writes twice.
#[tokio::test]
async fn a_write_whose_end_nobody_knows_names_its_job() -> Result<()> {
    let store = Outage::new();
    let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
    let client: Client = reactor.build()?.into();
    let options = Options {
        allow_writes: Some(true),
        ..Options::default()
    };
    let host = Host::open(client.reactor().clone());
    let tools = Tools::local(host, Identity::default(), options);
    for accepted in [false, true] {
        let sprint = client.create_named(ph_examples::SPRINT, "Team").await?;
        let id = sprint.header.id;
        if accepted {
            *store.ended.lock().unwrap() = Ended::Unread;
        } else {
            store.leaves.store(true, SeqCst);
            store.lose("reactor.job");
        }
        let task = json!({"id":"1","title":"Once"});
        let action = json!({"type":"ADD_TASK","scope":"global","input":task});
        let args = json!({"documentId":id,"actions":[action]});
        let answer = tools.call(Identity::default(), "addActions", args).await;
        *store.ended.lock().unwrap() = Ended::Stored;
        store.leaves.store(false, SeqCst);
        store.down.store(false, SeqCst);
        let error = answer.err().context("an answer without a store")?;
        assert_eq!(error.code.name(), "WRITE_UNCONFIRMED", "{error}");
        let answer = json!(error.result());
        let known = &answer["_meta"]["error"];
        assert_eq!(known["code"], "WRITE_UNCONFIRMED");
        let job = known["jobId"].as_str().context("no job")?;
        assert!(error.message.contains(job), "{error}");
        // The store had the write.
        let handle = client.reactor().handle(job).await?;
        let written = tokio::time::timeout(Duration::from_secs(20), handle.document());
        written.await??;
        let key = DocumentKey::main(&id);
        let document = client.read().require(&key).await?;
        assert_eq!(document.revision("global"), 1);
    }
    Ok(())
}
