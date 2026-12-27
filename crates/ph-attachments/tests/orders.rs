//! Uploads and downloads that a host in front does for the service, and the
//! files that leave a storage with names of its own.
use crate::store;
use anyhow::Result;
use bytes::Bytes;
use ph_attachments::*;
use ph_examples::files;
use ph_rt::duty::{Budget, Next};
use ph_sdk::{Action, Client, Propagation, Reactor, Registry, Subject};
use ph_store::Store;
use serde_json::json;
use std::{sync::Arc, time::Duration};
use store::TestStore;

const STALL: Duration = Duration::from_secs(60);
const DAYS: u32 = 35;

struct Server {
    store: Arc<TestStore>,
    client: Client,
    files: Arc<Memory>,
    service: Service,
}
fn open() -> Result<Server> {
    let store = Arc::new(TestStore::default());
    let mut models = Registry::new();
    models.register(files::model()?)?;
    let reactor = Reactor::builder(models).store(store.clone()).build()?;
    let files = Arc::new(Memory::default());
    let mut service = Service::over(reactor.clone(), files.clone());
    service.kept_days = DAYS;
    Ok(Server {
        store,
        client: Client::new(reactor),
        files,
        service,
    })
}
fn user() -> Subject {
    Subject {
        address: Some("0xa".into()),
        key: None,
    }
}
impl Server {
    /// The number of files in the storage.
    async fn stored(&self) -> Result<usize> {
        Ok(self.files.list(None).await?.files.len())
    }
    async fn reserve(&self, text: &str) -> Result<String> {
        let options = Options::new("note.txt", "text/plain");
        let options = options.hash_first(&hash(text.as_bytes()), text.len() as u64);
        let reservation = self.service.reserve(&user(), options).await?;
        Ok(reservation.reservation_id)
    }
    async fn order(&self, id: &str) -> Result<String> {
        match self.service.order_upload(&user(), id, None, STALL).await? {
            Order::Store { name, .. } => Ok(name),
            order => anyhow::bail!("unexpected {order:?}"),
        }
    }
    /// What the host in front does with the body of a request.
    async fn write(&self, name: &str, text: &str) -> Result<()> {
        let data = Bytes::copy_from_slice(text.as_bytes());
        self.files.insert(name, data);
        Ok(())
    }
    async fn put(&self, text: &str) -> Result<String> {
        let id = self.reserve(text).await?;
        let name = self.order(&id).await?;
        self.write(&name, text).await?;
        let (hash, size) = (hash(text.as_bytes()), text.len() as u64);
        let done = self.service.settle_order(&id, &name, size, &hash, true);
        Ok(done.await?.hash)
    }
    async fn text(&self, hash: &str) -> Option<String> {
        let (_, file) = self.service.get(hash).await.ok()?;
        let bytes = file.bytes().await.ok()?;
        Some(String::from_utf8_lossy(&bytes).into_owned())
    }
    async fn rows(&self) -> Result<Vec<String>> {
        let mut rows = vec![];
        for name in ["orders", "places", "leaving", "claims", "reservations"] {
            let space = format!("attachments.{name}");
            let page = self.store.scan(&space, "", None, 99).await?;
            rows.extend(page.into_iter().map(|row| format!("{name}/{}", row.key)));
        }
        Ok(rows)
    }
    async fn pass(&self, name: &str) -> Result<()> {
        let mut duties = self.service.duties().into_iter();
        let duty = duties.find(|duty| duty.name() == name).unwrap();
        while duty.pass(&Budget::new(1, 1)).await? == Next::Now {}
        Ok(())
    }
    async fn document(&self, name: &str, hash: &str) -> Result<ph_sdk::DocumentKey> {
        let key = self.client.create_named(files::ID, name).await?.key();
        let input = json!({"name":"Note","attachment":reference(hash)?});
        self.client
            .apply(&key, Action::new("ADD_FILE", input))
            .await?;
        Ok(key)
    }
    async fn erase(&self, key: &ph_sdk::DocumentKey) -> Result<()> {
        self.client.delete(key, Propagation::Orphan).await?;
        self.client.reactor().purge(&key.document_id).await
    }
}
fn reason(error: &anyhow::Error) -> &Error {
    error.downcast_ref().unwrap()
}

#[tokio::test]
async fn an_order_counts_for_one_upload() -> Result<()> {
    let server = open()?;
    let id = server.reserve("note").await?;
    let order = server
        .service
        .order_upload(&user(), &id, Some(4), STALL)
        .await?;
    let Order::Store {
        name,
        size,
        hash: expected,
        limit,
        ..
    } = order
    else {
        anyhow::bail!("unexpected {order:?}")
    };
    let digest = hash(b"note");
    assert_eq!((size, limit), (Some(4), server.service.max_bytes));
    assert_eq!(expected.as_ref(), Some(&digest));
    server.write(&name, "note").await?;
    let settle = |id: &str, name: &str| {
        let (id, name, digest) = (id.to_owned(), name.to_owned(), digest.clone());
        let service = server.service.clone();
        async move { service.settle_order(&id, &name, 4, &digest, true).await }
    };
    // A name that nobody ordered, and an order of another reservation.
    let other = server.reserve("other").await?;
    for (id, name) in [(&id, "invented"), (&other, &*name)] {
        let error = settle(id, name).await.unwrap_err();
        assert!(matches!(reason(&error), Error::Missing));
    }
    let upload = settle(&id, &name).await?;
    assert_eq!(server.text(&digest).await.as_deref(), Some("note"));
    // The host did not get the answer and asks again.
    assert_eq!(settle(&id, &name).await?.hash, upload.hash);
    assert_eq!(server.text(&digest).await.as_deref(), Some("note"));
    let (header, order) = server.service.order_download(&digest).await?;
    assert_eq!(header.size_bytes, 4);
    assert_eq!(order, Order::Send { name, size: 4 });
    Ok(())
}

#[tokio::test]
async fn a_repeated_report_about_a_file_that_exists_gets_the_same_answer() -> Result<()> {
    let server = open()?;
    let digest = hash(b"note");
    let (first, second) = (server.reserve("note").await?, server.reserve("note").await?);
    let spare = server.order(&second).await?;
    let name = server.order(&first).await?;
    for (id, name) in [(&first, &name), (&second, &spare)] {
        server.write(name, "note").await?;
        for _ in 0..2 {
            let done = server.service.settle_order(id, name, 4, &digest, true);
            assert_eq!(done.await?.hash, digest);
            assert_eq!(server.stored().await?, 1);
        }
    }
    assert_eq!(server.text(&digest).await.as_deref(), Some("note"));
    Ok(())
}

#[tokio::test]
async fn an_order_that_ends_cannot_become_a_file() -> Result<()> {
    let server = open()?;
    let id = server.reserve("note").await?;
    let name = server.order(&id).await?;
    server.write(&name, "note").await?;
    // The bytes are about to go when the report about the last one comes.
    let ended = server.store.stop_after(|batch| {
        let mut values = batch.changes.iter().filter_map(|change| change.2.as_ref());
        values.any(|value| value["ended"] == true)
    });
    let (service, order) = (server.service.clone(), (id.clone(), name.clone()));
    let end = tokio::spawn(async move { service.drop_order(&order.0, &order.1).await });
    ended.wait().await;
    let digest = hash(b"note");
    let late = server.service.settle_order(&id, &name, 4, &digest, true);
    assert!(matches!(reason(&late.await.unwrap_err()), Error::Missing));
    ended.wait().await;
    end.await??;
    assert_eq!(server.stored().await?, 0);
    // The client can try again.
    server.put("note").await?;
    assert_eq!(server.text(&digest).await.as_deref(), Some("note"));
    Ok(())
}

#[tokio::test]
async fn a_wrong_upload_leaves_no_bytes_and_no_order() -> Result<()> {
    let server = open()?;
    let id = server.reserve("note").await?;
    let service = &server.service;
    let too_long = service.order_upload(&user(), &id, Some(9), STALL).await;
    assert!(matches!(
        reason(&too_long.unwrap_err()),
        Error::SizeMismatch {
            declared: 4,
            actual: 9
        }
    ));
    let stranger = Subject {
        address: Some("0xb".into()),
        key: None,
    };
    let strange = service.order_upload(&stranger, &id, None, STALL).await;
    assert!(matches!(reason(&strange.unwrap_err()), Error::Missing));
    let before = server.rows().await?;
    for (text, stored) in [("nope", true), ("nope", false), ("longer", true)] {
        let name = server.order(&id).await?;
        if stored {
            server.write(&name, text).await?;
        }
        let digest = hash(text.as_bytes());
        let size = text.len() as u64;
        let result = service.settle_order(&id, &name, size, &digest, stored);
        let error = result.await.unwrap_err();
        assert!(matches!(
            reason(&error),
            Error::HashMismatch { .. } | Error::SizeMismatch { .. }
        ));
        assert_eq!(server.stored().await?, 0);
        assert_eq!(server.rows().await?, before);
    }
    // The client can send the right bytes, as with a native server.
    let name = server.order(&id).await?;
    server.write(&name, "note").await?;
    let digest = hash(b"note");
    service.settle_order(&id, &name, 4, &digest, true).await?;
    assert_eq!(server.stored().await?, 1);
    Ok(())
}

#[tokio::test]
async fn open_orders_count_for_the_limits() -> Result<()> {
    let mut server = open()?;
    server.service.max_account_bytes = 10;
    let first = server.reserve("123456").await?;
    let second = server.reserve("abcdef").await?;
    let name = server.order(&first).await?;
    let error = server.order(&second).await.unwrap_err();
    assert!(matches!(reason(&error), Error::StorageFull { .. }));
    server.service.drop_order(&first, &name).await?;
    server.order(&second).await?;
    // A body without a length can use what is left.
    let options = Options::new("note.txt", "text/plain");
    let open = server.service.reserve(&user(), options).await?;
    let id = open.reservation_id;
    let user = user();
    let order = server.service.order_upload(&user, &id, None, STALL);
    assert!(matches!(order.await?, Order::Store { limit: 4, .. }));
    Ok(())
}

#[tokio::test]
async fn the_sweeper_removes_an_upload_that_ended_in_the_middle() -> Result<()> {
    let mut server = open()?;
    server.service.ttl_seconds = 0;
    let options = Options::new("note.txt", "text/plain");
    let id = server.service.reserve(&user(), options.clone()).await?;
    let refused = server.order(&id.reservation_id).await.unwrap_err();
    assert!(matches!(reason(&refused), Error::Missing));

    server.service.ttl_seconds = 1000;
    let id = server.service.reserve(&user(), options).await?;
    let id = id.reservation_id;
    let name = server.order(&id).await?;
    server.write(&name, "half").await?;
    // An upload that still moves keeps its time.
    server.store.pass_seconds(700);
    server.service.keep_order(&id, &name).await?;
    server.store.pass_seconds(600);
    server.pass("powerhouse/attachments").await?;
    assert_eq!(server.stored().await?, 1);
    server.store.pass_seconds(500);
    server.pass("powerhouse/attachments").await?;
    assert_eq!(server.stored().await?, 0);
    assert_eq!(server.rows().await?, [""; 0]);
    // The end of it comes too late, and brings nothing back.
    server.write(&name, "half").await?;
    let digest = hash(b"half");
    let late = server.service.settle_order(&id, &name, 4, &digest, true);
    assert!(matches!(reason(&late.await.unwrap_err()), Error::Missing));
    assert_eq!(server.stored().await?, 0);
    Ok(())
}

#[tokio::test]
async fn the_bytes_of_a_removed_file_stay_for_a_while() -> Result<()> {
    let mut server = open()?;
    server.service.unused_days = 1;
    let hash = server.put("note").await?;
    server.service.remove_unused().await?;
    server.store.pass_days(2);
    assert_eq!(server.service.remove_unused().await?, Some(1));
    assert!(server.text(&hash).await.is_none());
    server.store.pass_days(u64::from(DAYS) - 1);
    server.service.sweep().await?;
    assert_eq!(server.stored().await?, 1);
    server.store.pass_days(1);
    server.service.sweep().await?;
    assert_eq!(server.stored().await?, 0);
    assert_eq!(server.rows().await?, [""; 0]);
    Ok(())
}

#[tokio::test]
async fn a_file_that_is_stored_again_during_its_removal_replaces_the_old_one() -> Result<()> {
    let mut server = open()?;
    server.service.unused_days = 1;
    let hash = server.put("note").await?;
    server.service.remove_unused().await?;
    server.store.pass_days(2);
    let closed = server.store.stop_after(|batch| {
        let mut values = batch.changes.iter().filter_map(|change| change.2.as_ref());
        values.any(|value| value["status"] == "evicted")
    });
    let running = server.service.clone();
    let removal = tokio::spawn(async move { running.remove_unused().await });
    closed.wait().await;
    server.put("note").await?;
    closed.wait().await;
    assert_eq!(removal.await??, Some(0));
    assert_eq!(server.stored().await?, 2);
    server.store.pass_days(u64::from(DAYS));
    server.service.sweep().await?;
    assert_eq!(server.stored().await?, 1);
    assert_eq!(server.text(&hash).await.as_deref(), Some("note"));
    Ok(())
}

#[tokio::test]
async fn an_erasure_deletes_the_files_of_the_document_at_once() -> Result<()> {
    let server = open()?;
    server.service.follow_erasures();
    let own = server.put("own").await?;
    let shared = server.put("shared").await?;
    let first = server.document("First", &own).await?;
    let second = server.document("Second", &shared).await?;
    let input = json!({"name":"Note","attachment":reference(&shared)?});
    let action = Action::new("ADD_FILE", input);
    server.client.apply(&first, action).await?;
    // The bytes of this copy wait for the end of their time.
    server.service.evict(&own).await?;
    server.put("own").await?;
    assert_eq!(server.stored().await?, 3);

    server.erase(&first).await?;
    server.pass("powerhouse/attachments").await?;
    server.pass("powerhouse/attachments/unused").await?;
    assert_eq!(server.stored().await?, 1);
    assert_eq!(server.text(&shared).await.as_deref(), Some("shared"));
    server.erase(&second).await?;
    server.pass("powerhouse/attachments/unused").await?;
    assert_eq!(server.stored().await?, 0);
    assert_eq!(server.rows().await?, [""; 0]);
    // The other files stay, because the option is off.
    let kept = server.put("kept").await?;
    server.store.pass_days(1000);
    server.pass("powerhouse/attachments/unused").await?;
    assert!(server.text(&kept).await.is_some());
    Ok(())
}

#[tokio::test]
async fn an_erasure_during_a_pass_waits_for_the_next_one() -> Result<()> {
    let server = open()?;
    server.service.follow_erasures();
    let mut files = [server.put("one").await?, server.put("two").await?];
    files.sort();
    let mut last = vec![];
    for hash in &files {
        let first = server.document("First", hash).await?;
        last.push(server.document("Second", hash).await?);
        server.erase(&first).await?;
    }
    // The pass knows by now that both files still have a document.
    let kept = server.store.stop_after(|batch| {
        let mut notes = batch.changes.iter().filter(|c| c.0 == "attachments.unused");
        notes.any(|note| note.2.is_none())
    });
    let service = server.service.clone();
    let pass = tokio::spawn(async move { service.remove_unused().await });
    kept.wait().await;
    server.erase(&last[1]).await?;
    kept.wait().await;
    pass.await??;
    server.pass("powerhouse/attachments/unused").await?;
    assert!(server.text(&files[0]).await.is_some());
    assert!(server.text(&files[1]).await.is_none());
    assert_eq!(server.stored().await?, 1);
    Ok(())
}

#[tokio::test]
async fn files_that_the_store_does_not_know_go_after_their_time() -> Result<()> {
    let server = open()?;
    let strays = "powerhouse/attachments/strays";
    let hash = server.put("note").await?;
    server.write("stray", "half").await?;
    server.pass(strays).await?;
    assert_eq!(server.stored().await?, 2);
    server.store.pass_days(u64::from(DAYS) - 1);
    server.pass(strays).await?;
    assert_eq!(server.stored().await?, 2);
    server.store.pass_days(1);
    server.pass(strays).await?;
    assert_eq!(server.stored().await?, 1);
    assert_eq!(server.text(&hash).await.as_deref(), Some("note"));
    Ok(())
}

/// The store came from another server, and a person copied its files.
#[tokio::test]
async fn a_file_can_have_the_name_of_its_content() -> Result<()> {
    let server = open()?;
    server.service.follow_erasures();
    let texts = ["first", "second", "third"];
    let mut hashes = vec![];
    for text in texts {
        let hash = server.put(text).await?;
        let mut batch = ph_store::Commit::default();
        for row in server.store.scan(NAMES[0], "", None, 99).await? {
            if let Some(name) = row.key.strip_prefix("name/") {
                server.files.delete(name).await?;
            }
            batch.delete(NAMES[0], row.key);
        }
        server.store.commit(batch).await?;
        // The second form is the one of a bucket of a native server.
        let name = match text {
            "third" => format!("{}/{}/{hash}", &hash[..2], &hash[2..4]),
            _ => format!("content/{}/{hash}", &hash[..2]),
        };
        server.write(&name, text).await?;
        hashes.push(hash);
    }
    // They are no strays, also after their time.
    server.store.pass_days(u64::from(DAYS) + 2);
    server.pass("powerhouse/attachments/strays").await?;
    server.store.pass_days(u64::from(DAYS) + 2);
    server.pass("powerhouse/attachments/strays").await?;
    for (hash, text) in hashes.iter().zip(texts) {
        assert_eq!(server.text(hash).await.as_deref(), Some(text));
    }
    // It leaves like every other file, and the same content can come again.
    server.service.evict(&hashes[0]).await?;
    assert!(server.text(&hashes[0]).await.is_none());
    server.put("first").await?;
    assert_eq!(server.text(&hashes[0]).await.as_deref(), Some("first"));
    // An erasure deletes it like every other file.
    let key = server.document("Erased", &hashes[1]).await?;
    server.erase(&key).await?;
    server.pass("powerhouse/attachments").await?;
    server.pass("powerhouse/attachments/unused").await?;
    assert!(server.text(&hashes[1]).await.is_none());
    let name = format!("content/{}/{}", &hashes[1][..2], hashes[1]);
    assert!(!server.files.exists(&name).await?);
    Ok(())
}

#[tokio::test]
async fn an_upload_brings_back_a_file_that_nobody_copied() -> Result<()> {
    let server = open()?;
    for first in [true, false] {
        let hash = server.put("note").await?;
        for (name, _) in server.files.list(None).await?.files {
            server.files.delete(&name).await?;
        }
        assert!(server.text(&hash).await.is_none());
        // A client can announce the digest or not.
        match first {
            true => _ = server.put("note").await?,
            false => {
                let options = Options::new("note.txt", "text/plain");
                let reserved = server.service.reserve(&user(), options).await?;
                let id = reserved.reservation_id;
                server.service.put(&user(), &id, "note".into()).await?;
            }
        }
        assert_eq!(server.text(&hash).await.as_deref(), Some("note"));
        server.service.evict(&hash).await?;
    }
    Ok(())
}
