use anyhow::Result;
use ph_attachment_core::{Options, hash, reference};
use ph_connect_worker::{Service, attachments::MAX_BYTES};
use ph_sdk::{Action, Client, GLOBAL, Reactor, Registry};
use serde_json::json;

#[tokio::test]
async fn binary_requests_observe_port_ownership_checksums_and_retractions() -> Result<()> {
    let mut registry = Registry::new();
    registry.register(ph_examples::files::model()?)?;
    let c = Client::new(Reactor::memory(registry)?);
    let f = c.create_named(ph_examples::files::ID, "Files").await?.key();
    let other = c
        .create_named(ph_examples::files::ID, "Different")
        .await?
        .key();
    let service = Service::new(c.clone());
    let data = b"sample";
    let digest = hash(data);
    let file = reference(&digest)?;
    let options = Options::new("photo.raw", "image/x-raw");
    let huge = options.clone().hash_first(&digest, MAX_BYTES + 1);
    assert!(
        service
            .attachment("a", "reserve", &json!(huge), &[])
            .await
            .is_err()
    );
    let opts = json!(options.hash_first(&digest, 6));
    let r = service.attachment("a", "reserve", &opts, &[]).await?;
    assert_eq!(r["ref"], file);
    assert!(service.attachment("b", "send", &r, data).await.is_err());
    let size = service.attachment("a", "send", &r, b"bad").await?;
    assert_eq!(size["error"], "SizeMismatch");
    let wrong = service.attachment("a", "send", &r, b"broken").await?;
    assert_eq!(wrong["error"], "HashMismatch");
    let query = json!({"documentId":f.document_id,"ref":file});
    c.apply(
        &f,
        Action::new("SET_DESCRIPTION", json!({"description":file})),
    )
    .await?;
    assert!(service.attachment("b", "read", &query, &[]).await.is_err());
    c.apply(
        &f,
        Action::new("ADD_FILE", json!({"name":"violet","attachment":file})),
    )
    .await?;
    let pending = service.attachment("b", "read", &query, &[]).await?;
    assert_eq!(pending["reservation"]["expiresAtUtc"], r["expiresAtUtc"]);
    let upload = service.attachment("a", "send", &r, data).await?;
    assert_eq!(upload["hash"], digest);
    service.attachment("a", "finish", &r, &[]).await?;
    assert!(service.attachment("a", "send", &r, data).await.is_err());
    let readable = service.attachment("b", "read", &query, &[]).await?;
    assert!(readable["reservation"].is_null());
    assert!(
        service
            .attachment("b", "verify", &readable, b"broken")
            .await
            .is_err()
    );
    service.attachment("b", "verify", &readable, data).await?;
    let foreign = json!({"documentId":other.document_id,"ref":file});
    assert!(
        service
            .attachment("b", "read", &foreign, &[])
            .await
            .is_err()
    );
    c.undo(&f, GLOBAL).await?;
    assert!(service.attachment("a", "read", &query, &[]).await.is_err());
    c.redo(&f, GLOBAL).await?;
    service.attachment("a", "read", &query, &[]).await?;
    let r = service.attachment("a", "reserve", &opts, &[]).await?;
    service.forget("a");
    assert!(service.attachment("a", "send", &r, data).await.is_err());
    Ok(())
}
