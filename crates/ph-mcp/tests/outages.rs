//! What a tool says about a write after the server lost its store.
use crate::outage::{Ended, Fate, Outage};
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

/// A model that creates the document again has two of them.
#[tokio::test]
async fn a_new_document_is_named_after_an_outage() -> Result<()> {
    let store = Outage::new();
    let mut registry = ph_sdk::system_models::registry()?;
    registry.register(ph_examples::sprint()?)?;
    let reactor = Reactor::builder(registry).store(store.clone());
    let client: Client = reactor.build()?.into();
    let options = Options {
        allow_writes: Some(true),
        ..Options::default()
    };
    let host = Host::open(client.reactor().clone());
    let tools = Tools::local(host, Identity::default(), options);
    let drive = ph_sdk::system_models::DRIVE;
    let drive = client.create_named(drive, "Drive").await?.header.id;
    let plain = json!({"documentType":ph_examples::SPRINT,"name":"Team"});
    let filed = json!({"documentType":ph_examples::SPRINT,"name":"Team","driveId":drive});
    // Whether the error names a job, and how many new documents.
    for (args, text, fate, named) in [
        (&plain, "CREATE_DOCUMENT", Fate::Last, (true, 0)),
        (&filed, "ADD_RELATIONSHIP", Fate::Refused, (false, 1)),
        (&filed, "ADD_RELATIONSHIP", Fate::Last, (true, 1)),
    ] {
        store.judge(text, fate);
        let answer = tools.call(Identity::default(), "createDocument", args.clone());
        let answer = answer.await;
        store.heal();
        let error = answer.err().context("an answer without a store")?;
        let answer = json!(error.result());
        let known = &answer["_meta"]["error"];
        assert_eq!(known["code"], "WRITE_UNCONFIRMED", "{error}");
        let new = known["documentIds"].as_array().map_or(0, Vec::len);
        assert_eq!((known["jobId"].is_string(), new), named, "{known}");
        if let Some(id) = known["documentIds"][0].as_str() {
            assert!(error.message.contains(id), "{error}");
            client.read().require(&DocumentKey::main(id)).await?;
        }
    }
    Ok(())
}
