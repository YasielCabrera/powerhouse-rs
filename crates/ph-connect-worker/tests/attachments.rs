use anyhow::Result;
use ph_attachment_core::{Files, Options, hash, reference};
use ph_connect_worker::{Service, attachments::MAX_BYTES};
use ph_reactor::Admission;
use ph_sdk::{Action, Client, DocumentKey, GLOBAL, Propagation, Reactor, Registry};
use serde_json::{Value, json};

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
    service.attachment("a", "read", &query, &[]).await?;
    let r = service.attachment("a", "reserve", &opts, &[]).await?;
    service.forget("a");
    assert!(service.attachment("a", "send", &r, data).await.is_err());
    Ok(())
}

#[tokio::test]
async fn an_erasure_names_the_files_that_no_other_document_uses() -> Result<()> {
    let mut registry = Registry::new();
    registry.register(ph_examples::files::model()?)?;
    let client = Client::new(Reactor::memory(registry)?);
    let service = Service::new(client.clone());
    let own = hash(b"own");
    let shared = hash(b"shared");
    let mut documents = vec![];
    for (name, files) in [("First", vec![&own, &shared]), ("Second", vec![&shared])] {
        let key = client
            .create_named(ph_examples::files::ID, name)
            .await?
            .key();
        for file in files {
            let input = json!({"name":"film","attachment":reference(file)?});
            client.apply(&key, Action::new("ADD_FILE", input)).await?;
        }
        documents.push(key);
    }
    let erase = async |key: &DocumentKey| {
        client.delete(key, Propagation::Orphan).await?;
        client.reactor().purge(&key.document_id).await
    };
    // No erasure, so nobody reads the log.
    assert!(!service.index_files().await?);
    let index = Files::new(client.reactor().clone());
    assert_eq!(index.position().await?, 0);
    let unused = async |service: &Service| -> Result<Vec<String>> {
        let found = service.erased_files().await?;
        assert!(!found.waits);
        Ok(found.unused)
    };
    assert_eq!(unused(&service).await?, [""; 0]);
    erase(&documents[0]).await?;
    while service.index_files().await? {}
    let head = client.reactor().store().head().await?;
    assert!(index.position().await? > 0 && index.position().await? <= head);
    // The next worker finds it too, until the bytes are gone.
    assert_eq!(unused(&service).await?, std::slice::from_ref(&own));
    let service = Service::new(client.clone());
    assert_eq!(unused(&service).await?, std::slice::from_ref(&own));

    // Somebody attaches the file again.
    let options = json!(Options::new("film.raw", "video/raw").hash_first(&own, 3));
    let reserved = service.attachment("a", "reserve", &options, &[]).await?;
    service.attachment("a", "send", &reserved, b"own").await?;
    assert_eq!(unused(&service).await?, [""; 0]);

    erase(&documents[1]).await?;
    assert_eq!(unused(&service).await?, std::slice::from_ref(&shared));

    // An operation of another document names it and did not run yet.
    let last = client.create_named(ph_examples::files::ID, "Last").await?;
    let input = json!({"name":"film","attachment":reference(&shared)?});
    let edit = vec![Action::new("ADD_FILE", input)];
    let reactor = client.reactor();
    drop(reactor.accept(&last.key(), edit, Admission::Local).await?);
    let found = service.erased_files().await?;
    assert!(found.waits && found.unused.is_empty());
    assert_eq!(reactor.run(&last.key()).await?, 1);
    // Then the document uses it, and the note goes.
    assert_eq!(unused(&service).await?, [""; 0]);
    erase(&last.key()).await?;
    assert_eq!(unused(&service).await?, std::slice::from_ref(&shared));
    service.forget_erased(&[shared]).await?;
    assert_eq!(unused(&service).await?, [""; 0]);
    Ok(())
}

#[tokio::test]
async fn an_erasure_keeps_a_file_that_somebody_attaches_now() -> Result<()> {
    let mut registry = Registry::new();
    registry.register(ph_examples::files::model()?)?;
    let client = Client::new(Reactor::memory(registry)?);
    let service = Service::new(client.clone());
    let film = hash(b"film");
    let options = json!(Options::new("film.raw", "video/raw").hash_first(&film, 4));
    let document = async |name: &str| -> Result<DocumentKey> {
        let document = client.create_named(ph_examples::files::ID, name).await?;
        Ok(document.key())
    };
    let attach = async |key: &DocumentKey| {
        let input = json!({"name":"film","attachment":reference(&film)?});
        client.apply(key, Action::new("ADD_FILE", input)).await?;
        anyhow::Ok(())
    };
    let erase = async |key: &DocumentKey| {
        client.delete(key, Propagation::Orphan).await?;
        client.reactor().purge(&key.document_id).await
    };
    // The reservation can come before the edit, and the bytes after it.
    let first = document("First").await?;
    let reserved = service.attachment("a", "reserve", &options, &[]).await?;
    attach(&first).await?;
    service.attachment("a", "send", &reserved, b"film").await?;
    service.attachment("a", "finish", &reserved, &[]).await?;

    // The worker has the file, so nobody sends it for the second document.
    let reserved = service.attachment("a", "reserve", &options, &[]).await?;
    erase(&first).await?;
    let found = service.erased_files().await?;
    assert!(found.waits && found.unused.is_empty());
    service.attachment("a", "finish", &reserved, &[]).await?;
    // This erasure has no note any more, and a later one does not count either.
    assert_eq!(service.erased_files().await?, Default::default());
    let other = document("Other").await?;
    attach(&other).await?;
    service.attachment("b", "reserve", &options, &[]).await?;
    erase(&other).await?;
    let found = service.erased_files().await?;
    assert!(found.waits && found.unused.is_empty());

    let second = document("Second").await?;
    attach(&second).await?;
    assert_eq!(service.erased_files().await?, Default::default());
    // The edit came, so the file goes with its last document at once.
    erase(&second).await?;
    let found = service.erased_files().await?;
    assert!(!found.waits);
    assert_eq!(found.unused, [film]);
    Ok(())
}

/// Opens a port on both sides and carries messages until neither has any more.
async fn link(left: &Service, right: &Service, config: &Value) -> Result<()> {
    let id = &config["id"];
    let open = json!([config]);
    let mut hello = left.call("ports", "sync.port.open", open.clone()).await?;
    // An earlier version sees one more field in this message.
    hello[0]["attachments"] = json!("ph-files/v1");
    right.call("ports", "sync.port.open", open).await?;
    let sides = [left, right];
    let mut queues = [hello.as_array().cloned().unwrap_or_default(), Vec::new()];
    while let Some(from) = queues.iter().position(|queue| !queue.is_empty()) {
        let message = queues[from].remove(0);
        let sent = sides[1 - from]
            .call("ports", "sync.port.receive", json!([id, message]))
            .await?;
        queues[1 - from].extend(sent.as_array().cloned().unwrap_or_default());
    }
    Ok(())
}

#[tokio::test]
async fn a_local_peer_reads_the_files_of_the_documents_that_its_port_carries() -> Result<()> {
    let open = || -> Result<_> {
        let mut registry = Registry::new();
        registry.register(ph_examples::files::model()?)?;
        registry.register(ph_sdk::system_models::drive()?)?;
        let client = Client::new(Reactor::memory(registry)?);
        Ok((client.clone(), Service::new(client)))
    };
    let (owner, left) = open()?;
    let (guest, right) = open()?;
    let digest = hash(b"film");
    let mut drives = Vec::new();
    let mut files = Vec::new();
    for name in ["Shared", "Other"] {
        let drive = owner.create_named(ph_drive::DRIVE, name).await?.key();
        let file = owner
            .drive(&drive)
            .create(ph_examples::files::ID, "Files", None)
            .await?
            .key();
        let input = json!({"name":"film","attachment":reference(&digest)?});
        owner.apply(&file, Action::new("ADD_FILE", input)).await?;
        drives.push(drive.document_id);
        files.push(file);
    }
    let port = |id: &str, scope: &[&str]| {
        json!({"id":id,"name":id,"collectionId":format!("drive.main.{}", drives[0]),
            "filter":{"branch":"","documentId":[],"scope":scope},
            "local":{"peerId":"peer","channelName":id}})
    };
    link(&left, &right, &port("files", &[])).await?;
    guest.read().require(&files[0]).await?;

    let ask = async |service: &Service, channel: &str, document: &str, hash: &str| {
        let file = json!({"channel":channel,"documentId":document,"hash":hash});
        service.attachment("network", "grant", &file, &[]).await
    };
    let [shared, other] = [&files[0].document_id, &files[1].document_id];
    ask(&left, "files", shared, &digest).await?;
    ask(&right, "files", shared, &digest).await?;
    let absent = hash(b"another film");
    assert!(ask(&left, "files", other, &digest).await.is_err());
    assert!(ask(&left, "files", shared, &absent).await.is_err());
    let query = json!({"channel":"files","documentId":shared,"hash":digest,"url":""});
    let server = left.attachment("network", "grant", &query, &[]).await;
    assert!(server.is_err(), "a local port has no address");

    // A port that leaves out the scope with the reference has no file either.
    link(&left, &right, &port("narrow", &["document", "local"])).await?;
    assert!(ask(&left, "narrow", shared, &digest).await.is_err());

    // The hash of what arrives decides, not what the peer says about it.
    let header = json!({"hash":digest,"fileName":"film.mp4","mimeType":"video/mp4",
        "sizeBytes":4,"extension":null,"source":"local","status":"available",
        "createdAtUtc":"2026-01-01T00:00:00.000Z",
        "lastAccessedAtUtc":"2026-01-01T00:00:00.000Z"});
    let file = json!({"hash":digest,"header":header});
    right
        .attachment("network", "receive", &file, b"film")
        .await?;
    let fake = right.attachment("network", "receive", &file, b"fake").await;
    assert!(fake.is_err());

    // The right to read ends, then also the port.
    let reader = json!({"id":"read","effect":"allow","description":"",
        "capability":{"can":"read"},
        "principal":{"address":"0x0000000000000000000000000000000000000001"}});
    let protect = json!({"version":1,"grants":[reader]});
    let protect = Action::scoped(ph_sdk::AUTH, "INITIALIZE_AUTH", protect);
    let job = owner.reactor().execute(&files[0], vec![protect]).await?;
    job.ensure_applied()?;
    assert!(ask(&left, "files", shared, &digest).await.is_err());
    ask(&right, "files", shared, &digest).await?;
    right
        .call("ports", "sync.port.close", json!(["files"]))
        .await?;
    assert!(ask(&right, "files", shared, &digest).await.is_err());
    Ok(())
}
