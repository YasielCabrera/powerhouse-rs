use anyhow::Result;
use ph_sdk::{Client, Creation, DocumentKey, Reactor};
use serde_json::json;

#[tokio::test]
async fn editable_draft_preserves_identity_and_commits_final_values_once() -> Result<()> {
    let c = Client::new(Reactor::memory(ph_examples::registry()?)?);
    let mut draft = c.new_document(ph_examples::SPRINT, None, Creation::default())?;
    let id = draft["header"]["id"].as_str().unwrap().to_owned();
    let key = DocumentKey::main(&id);
    assert!(!c.is_document_id_taken(&id).await?);
    let seeds = &draft["operations"]["document"];
    assert_eq!(seeds.as_array().unwrap().len(), 2);
    for (index, kind) in ["CREATE_DOCUMENT", "UPGRADE_DOCUMENT"].iter().enumerate() {
        assert_eq!(seeds[index]["type"], *kind);
        assert!(seeds[index]["action"]["context"].is_null());
    }
    draft["header"]["name"] = json!("Saved after a rename");
    draft["header"]["slug"] = json!("after-rename");
    draft["state"]["global"]["goal"] = json!("Edited before creation");
    let doc = c.create_document(&draft).await?.document().await?;
    assert_eq!(doc.key(), key);
    assert_eq!(doc.header.name, draft["header"]["name"]);
    assert_eq!(doc.header.slug, draft["header"]["slug"]);
    assert_eq!(doc.state["global"], draft["state"]["global"]);
    let head = c.reactor().store().head().await?;
    assert!(c.create_document(&draft).await.is_err());
    assert_eq!(c.reactor().store().head().await?, head);
    Ok(())
}

#[tokio::test]
async fn malformed_seeds_are_never_admitted_as_new_documents() -> Result<()> {
    let c = Client::new(Reactor::memory(ph_examples::registry()?)?);
    let initial = c.new_document(ph_examples::SPRINT, None, Creation::default())?;
    let head = c.reactor().store().head().await?;
    for (path, bad) in [
        ("/header/id", json!("bogus")),
        ("/header/sig/nonce", json!("forged")),
        ("/header/sig/publicKey", json!({})),
        ("/header/documentType", json!(ph_examples::DRIVE)),
        ("/header/protocolVersions/base-reducer", json!(2)),
        ("/state/document/version", json!(55)),
        ("/operations/document/0/action/id", json!("changed")),
        ("/operations/document/1/id", json!("foreign")),
        ("/operations/document/1/hash", json!("nonempty")),
        ("/operations/document/1/skip", json!(1)),
        ("/operations/global", json!([{"type":"EDIT"}])),
        ("/operations/local", json!({})),
        ("/operations", json!("invalid")),
    ] {
        let mut draft = initial.clone();
        *draft.pointer_mut(path).unwrap() = bad;
        assert!(c.create_document(&draft).await.is_err(), "{path}");
    }
    let mut signed = initial.clone();
    signed["operations"]["document"][0]["action"]["context"] =
        json!({"signer":{"app":{"key":"not-a-signer"}}});
    assert!(c.create_document(&signed).await.is_err());
    assert_eq!(c.reactor().store().head().await?, head);
    assert!(
        !c.is_document_id_taken(initial["header"]["id"].as_str().unwrap())
            .await?
    );
    Ok(())
}
