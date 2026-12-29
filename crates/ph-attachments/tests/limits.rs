use crate::store::{self, over_all_forms};
use anyhow::{Context, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures::{StreamExt, stream};
use ph_api::{Host, serve_router};
use ph_attachments::*;
use ph_examples::files;
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::{Action, Client, Creation, GLOBAL, Propagation, Reactor, Registry, Subject};
use ph_store::{Commit, Store};
use reqwest::StatusCode;
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use store::{Form, TestStore};
use tokio::time::{Instant, sleep};

fn open(form: Form) -> Result<(Arc<TestStore>, Client, Service)> {
    let store = Arc::new(TestStore::default());
    let mut models = Registry::new();
    models.register(files::model()?)?;
    let reactor = Reactor::builder(models).store(store.clone()).build()?;
    let service = form.open(reactor.clone());
    Ok((store, Client::new(reactor), service))
}
fn user(name: &str) -> Subject {
    Subject {
        address: Some(name.into()),
        key: None,
    }
}
async fn put(service: &Service, user: &Subject, contents: &str) -> Result<String> {
    let options = Options::new("note.txt", "text/plain");
    let id = service.reserve(user, options).await?.reservation_id;
    let upload = service.put(user, &id, contents.to_owned().into()).await?;
    Ok(upload.hash)
}
fn add(hash: &str) -> Result<Action> {
    let input = json!({"name":"Note","attachment":reference(hash)?});
    Ok(Action::new("ADD_FILE", input))
}
async fn contents(service: &Service, hash: &str) -> Option<String> {
    let (_, object) = service.get(hash).await.ok()?;
    let bytes = object.bytes().await.ok()?;
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

/// Uploads over HTTP with a signed bearer token.
struct Http {
    _server: ph_api::Server,
    url: String,
    token: String,
}
impl Http {
    async fn serve(
        client: &Client,
        service: &Service,
        policy: AuthorizationPolicy,
    ) -> Result<(Self, Subject)> {
        let key = AppKey::generate();
        let claims = Claims {
            address: "0x0000000000000000000000000000000000000001".into(),
            app_key: key.did().into(),
            chain_id: 1,
            network_id: "eip155".into(),
            expires_at: None,
        };
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let token = key.bearer(&claims.address, "eip155", 1, now, 60, None)?;
        let authorization = Authorization::new(policy, [], false);
        let reactor = client.reactor().clone();
        let host = Host::new(reactor, authorization, Credentials::default());
        host.credentials.grant(&claims, None)?;
        let routes = router(Routes::new(host, service.clone()));
        let _server = serve_router(routes, "127.0.0.1:0".parse()?).await?;
        let url = format!("http://{}/attachments/reservations", _server.address);
        let http = Self {
            _server,
            url,
            token,
        };
        Ok((http, claims.subject()))
    }
    async fn reserve(&self) -> Result<reqwest::Response> {
        let options = json!({"fileName":"note.txt","mimeType":"text/plain"});
        let request = reqwest::Client::new().post(&self.url).json(&options);
        let request = request.header("authorization", &self.token);
        Ok(request.send().await?)
    }
    async fn upload(&self, id: &str, contents: &'static str) -> Result<reqwest::Response> {
        let url = format!("{}/{id}", self.url);
        let request = reqwest::Client::new().put(url).body(contents);
        let request = request.header("authorization", &self.token);
        Ok(request.send().await?)
    }
}

#[tokio::test]
async fn only_an_account_that_can_write_may_upload() -> Result<()> {
    let policies = [
        (AuthorizationPolicy::Open, true),
        (AuthorizationPolicy::DocumentPermissions, true),
        (AuthorizationPolicy::AdminOnly, false),
    ];
    for (policy, allowed) in policies {
        let (_, client, service) = open(Form::Contents)?;
        let (http, user) = Http::serve(&client, &service, policy).await?;
        // This account could upload when it reserved.
        let earlier = Options::new("note.txt", "text/plain");
        let earlier = service.reserve(&user, earlier).await?;
        let reserve = http.reserve().await?;
        let upload = http.upload(&earlier.reservation_id, "note").await?;
        if allowed {
            assert_eq!(
                (reserve.status(), upload.status()),
                (StatusCode::CREATED, StatusCode::OK)
            );
            continue;
        }
        for refused in [reserve, upload] {
            assert_eq!(refused.status(), 403);
            let answer: Value = refused.json().await?;
            assert!(answer["error"].as_str().unwrap().contains("cannot create"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_client_learns_which_limit_it_reached() -> Result<()> {
    let (_, client, mut service) = open(Form::Contents)?;
    service.max_open_reservations = 1;
    service.max_account_bytes = 4;
    let (http, _) = Http::serve(&client, &service, AuthorizationPolicy::Open).await?;
    let first: Value = http.reserve().await?.json().await?;
    assert_eq!(http.reserve().await?.status(), 429);
    let id = first["reservationId"].as_str().unwrap();
    let refused = http.upload(id, "large").await?;
    assert_eq!(refused.status(), 507);
    assert_eq!(refused.json::<Value>().await?["limit"], 4);
    assert_eq!(http.upload(id, "note").await?.status(), 200);
    assert_eq!(http.reserve().await?.status(), 507);
    Ok(())
}

/// Sends the contents, and cancels the reservation before their end.
async fn put_and_cancel(service: &Service, user: &Subject, contents: &str) -> Result<()> {
    let options = Options::new("note.txt", "text/plain");
    let id = service.reserve(user, options).await?.reservation_id;
    let (start, end) = contents.split_at(1);
    let start = stream::iter([Ok(Bytes::from(start.to_owned()))]);
    let end = stream::once(async {
        service.cancel(user, &id).await?;
        Ok(Bytes::from(end.to_owned()))
    });
    let upload = service.upload(user, &id, start.chain(end)).await;
    assert!(matches!(
        upload.unwrap_err().downcast_ref(),
        Some(Error::Missing)
    ));
    Ok(())
}

#[tokio::test]
async fn an_upload_that_is_cancelled_leaves_no_bytes() -> Result<()> {
    let (_, client, _) = open(Form::Contents)?;
    let folder = tempfile::tempdir()?;
    let service = Service::filesystem(client.reactor().clone(), folder.path())?;
    let files = || -> Result<usize> {
        let mut folders = vec![folder.path().to_owned()];
        let mut files = 0;
        while let Some(folder) = folders.pop() {
            for entry in std::fs::read_dir(folder)? {
                let entry = entry?;
                match entry.file_type()?.is_dir() {
                    true => folders.push(entry.path()),
                    false => files += 1,
                }
            }
        }
        Ok(files)
    };
    let user = user("0xa");
    put_and_cancel(&service, &user, "note").await?;
    assert_eq!(files()?, 0);
    let hash = put(&service, &user, "note").await?;
    put_and_cancel(&service, &user, "note").await?;
    assert_eq!(contents(&service, &hash).await.as_deref(), Some("note"));
    // An evicted file keeps its metadata.
    service.evict(&hash).await?;
    put_and_cancel(&service, &user, "note").await?;
    assert_eq!(files()?, 0);
    assert_eq!(service.stat(&hash).await?.status, Status::Evicted);
    Ok(())
}

async fn accounts_and_the_server_have_a_number_of_bytes(form: Form) -> Result<()> {
    let (_, client, service) = open(form)?;
    // These files are older than the limits.
    let old = put(&service, &user("0xa"), "1234").await?;
    let mut service = service;
    service.max_account_bytes = 10;
    service.max_total_bytes = 16;
    let of = |error: anyhow::Error| match error.downcast_ref() {
        Some(Error::StorageFull { of, .. }) => Some(*of),
        _ => None,
    };
    let refused = async |name: &str, contents: &str| {
        let error = put(&service, &user(name), contents).await.unwrap_err();
        of(error)
    };
    let account = Some(Room::Account);
    assert_eq!(refused("0xA", "1234567").await, account);
    // The bytes of an announced file count before the upload.
    let large = Options::new("a", "text/plain").hash_first(&hash(b"large"), 7);
    let error = service.reserve(&user("0xa"), large).await.unwrap_err();
    assert_eq!(of(error), account);
    let second = put(&service, &user("0xa"), "123456").await?;
    assert_eq!(refused("0xa", "x").await, account);

    // Uploads at the same time do not share the last bytes.
    let uploads = ["abc", "def", "ghi", "jkl"].map(|text| {
        let service = service.clone();
        async move { put(&service, &user(text), text).await }
    });
    let results = futures::future::join_all(uploads).await;
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 2);
    for error in results.into_iter().filter_map(Result::err) {
        assert_eq!(of(error), Some(Room::Server));
    }

    // A refused file leaves nothing behind, and a removed file makes room.
    service.evict(&second).await?;
    let third = put(&service, &user("0xa"), "654321").await?;
    assert_eq!(contents(&service, &third).await.as_deref(), Some("654321"));
    assert_eq!(contents(&service, &old).await.as_deref(), Some("1234"));

    // Another process counts the same.
    let mut other = form.open(client.reactor().clone());
    other.max_account_bytes = 10;
    assert!(put(&other, &user("0xa"), "x").await.is_err());
    put(&other, &user("0xb"), "0123456789").await?;
    Ok(())
}

async fn a_start_does_not_count_the_files_again(form: Form) -> Result<()> {
    let (store, client, service) = open(form)?;
    let nobody = Subject::default();
    // What the first upload after a start reads.
    let first = async |contents: &str| {
        let service = form.open(client.reactor().clone());
        store.take();
        put(&service, &nobody, contents).await?;
        anyhow::Ok(store.take())
    };
    first("a").await?;
    let expected = first("b").await?;
    for n in 0..600 {
        put(&service, &nobody, &n.to_string()).await?;
        put(&service, &user("0xa"), &format!("{n} of an account")).await?;
    }
    assert_eq!(first("c").await?, expected);
    Ok(())
}

async fn a_server_with_limits_counts_what_one_without_them_did(form: Form) -> Result<()> {
    let (_, client, _) = open(form)?;
    let start = |bytes: u64| {
        let mut service = form.open(client.reactor().clone());
        service.max_anonymous_bytes = bytes;
        service.max_account_bytes = bytes;
        service
    };
    let everybody = [Subject::default(), user("0xa")];
    let mut old = vec![];
    for (user, contents) in everybody.iter().zip(["12", "34"]) {
        put(&start(10), user, contents).await?;
        let without = start(0);
        old.push((put(&without, user, &contents.repeat(3)).await?, without));
        let service = start(10);
        assert!(put(&service, user, "abc").await.is_err());
    }
    for (user, (hash, without)) in everybody.iter().zip(&old) {
        without.evict(hash).await?;
        let contents = user.address.as_deref().unwrap_or("nobody");
        put(&start(10), user, &format!("{contents:.<8}")).await?;
        assert!(put(&start(10), user, "abc").await.is_err());
    }
    Ok(())
}

async fn files_without_a_document_are_removed_after_their_time(form: Form) -> Result<()> {
    let (store, client, mut service) = open(form)?;
    let user = user("0xa");
    let document = client.create_named(files::ID, "Notes").await?.key();
    let erased = client.create_named(files::ID, "Old notes").await?.key();
    let used = put(&service, &user, "used").await?;
    client.apply(&document, add(&used)?).await?;
    let undone = put(&service, &user, "undone").await?;
    client.apply(&document, add(&undone)?).await?;
    client.undo(&document, GLOBAL).await?;
    let drafted = put(&service, &user, "drafted").await?;
    let options = Creation {
        name: "Draft".into(),
        branch: "draft".into(),
        ..Default::default()
    };
    let draft = client.reactor().create(files::ID, options).await?;
    let draft = draft.document().await?.key();
    client.apply(&draft, add(&drafted)?).await?;
    let gone = put(&service, &user, "gone").await?;
    client.apply(&erased, add(&gone)?).await?;
    let unused = put(&service, &user, "unused").await?;

    // The removal is off by default.
    store.pass_days(1000);
    assert_eq!(service.remove_unused().await?, Some(0));
    service.unused_days = 30;
    // The time starts when the server first looks, not with the upload.
    assert_eq!(service.remove_unused().await?, Some(0));
    store.pass_days(29);
    let late = put(&service, &user, "late").await?;
    let again = put(&service, &user, "again").await?;
    assert_eq!(service.remove_unused().await?, Some(0));
    assert_eq!(contents(&service, &unused).await.as_deref(), Some("unused"));
    store.pass_days(1);
    // The answer that a file exists promises it to a new document.
    let known = Options::new("a", "text/plain").hash_first(&again, 5);
    assert!(service.reserve(&user, known).await.is_err());
    client.delete(&erased, Propagation::Orphan).await?;
    assert_eq!(service.remove_unused().await?, Some(1));
    assert!(contents(&service, &unused).await.is_none());

    // A deleted document can return, an erased one cannot.
    client.reactor().purge(&erased.document_id).await?;
    assert_eq!(service.remove_unused().await?, Some(0));
    store.pass_days(29);
    assert_eq!(service.remove_unused().await?, Some(1));
    assert!(contents(&service, &late).await.is_none());
    assert_eq!(contents(&service, &again).await.as_deref(), Some("again"));
    assert_eq!(contents(&service, &gone).await.as_deref(), Some("gone"));
    store.pass_days(1000);
    assert_eq!(service.remove_unused().await?, Some(2));
    for (hash, text) in [(used, "used"), (undone, "undone"), (drafted, "drafted")] {
        assert_eq!(contents(&service, &hash).await.as_deref(), Some(text));
    }
    // The file can be stored again.
    put(&service, &user, "unused").await?;
    assert_eq!(contents(&service, &unused).await.as_deref(), Some("unused"));
    Ok(())
}

async fn a_file_that_is_used_or_stored_during_its_removal_stays(form: Form) -> Result<()> {
    for (used, refused) in [(true, false), (false, false), (true, true)] {
        let (store, client, mut service) = open(form)?;
        service.unused_days = 1;
        service.max_total_bytes = 1000;
        let user = user("0xa");
        let document = client.create_named(files::ID, "Notes").await?.key();
        let hash = put(&service, &user, "note").await?;
        service.remove_unused().await?;
        store.pass_days(2);
        let closed = store.stop_after(closes);
        let running = service.clone();
        let removal = tokio::spawn(async move { running.remove_unused().await });
        closed.wait().await;
        assert!(contents(&service, &hash).await.is_none());
        if refused {
            put_and_cancel(&service, &user, "note").await?;
        }
        if used {
            client.apply(&document, add(&hash)?).await?;
        } else {
            put(&service, &user, "note").await?;
        }
        closed.wait().await;
        assert_eq!(removal.await??, Some(0));
        assert_eq!(contents(&service, &hash).await.as_deref(), Some("note"));
        assert_eq!(service.remove_unused().await?, Some(0));
        assert_eq!(contents(&service, &hash).await.as_deref(), Some("note"));
    }
    Ok(())
}

/// The commit that takes a file out of use before its bytes go.
fn closes(batch: &ph_store::Commit) -> bool {
    let mut values = batch.changes.iter().filter_map(|change| change.2.as_ref());
    values.any(|value| value["status"] == "evicted")
}

async fn an_interrupted_removal_returns_the_files_without_the_option(form: Form) -> Result<()> {
    let (store, _, _) = open(form)?;
    let folder = tempfile::tempdir()?;
    let files = Arc::new(Memory::default());
    let start = |store: Arc<TestStore>| -> Result<_> {
        let reactor = Reactor::builder(Registry::new()).store(store).build()?;
        match form {
            Form::Names => Ok(Service::over(reactor, files.clone())),
            Form::Contents => Service::filesystem(reactor, folder.path()),
        }
    };
    let mut service = start(store.clone())?;
    service.unused_days = 1;
    let hash = put(&service, &user("0xa"), "note").await?;
    service.remove_unused().await?;
    store.pass_days(2);
    let closed = store.stop_after(closes);
    let running = service.clone();
    let removal = tokio::spawn(async move { running.remove_unused().await });
    closed.wait().await;
    removal.abort();
    assert!(removal.await.unwrap_err().is_cancelled());
    service.unused_days = 0;
    // The server that stopped still has the lease.
    assert_eq!(service.remove_unused().await?, None);
    assert!(contents(&service, &hash).await.is_none());
    let mut service = start(store.restart().await?)?;
    service.unused_days = 0;
    assert_eq!(service.remove_unused().await?, Some(0));
    assert_eq!(contents(&service, &hash).await.as_deref(), Some("note"));
    Ok(())
}

over_all_forms!(
    accounts_and_the_server_have_a_number_of_bytes,
    a_start_does_not_count_the_files_again,
    a_server_with_limits_counts_what_one_without_them_did,
    files_without_a_document_are_removed_after_their_time,
    a_file_that_is_used_or_stored_during_its_removal_stays,
    an_interrupted_removal_returns_the_files_without_the_option,
);

#[tokio::test]
async fn many_downloads_write_the_time_of_the_last_use_once() -> Result<()> {
    const HEADER: &str = "attachments.metadata";
    let (store, _, service) = open(Form::Contents)?;
    let hash = put(&service, &user("0xa"), "used").await?;
    let record = store.get(HEADER, &hash).await?;
    let read = async || {
        for _ in 0..100 {
            assert_eq!(contents(&service, &hash).await.as_deref(), Some("used"));
        }
        store.get(HEADER, &hash).await
    };
    // The upload was a moment ago.
    assert_eq!(read().await?.revision, record.revision);
    let mut header = record.value.context("no file")?;
    // An import copies the times as they are.
    for old in ["2026-01-01T00:00:00.000Z", "yesterday"] {
        header["lastAccessedAtUtc"] = json!(old);
        let mut batch = Commit::default();
        batch.put(HEADER, &hash, header.clone());
        store.commit(batch).await?;
        let before = store.get(HEADER, &hash).await?.revision;
        let record = read().await?;
        assert_eq!(record.revision, before + 1);
        assert_ne!(record.value.context("no file")?["lastAccessedAtUtc"], old);
    }
    Ok(())
}

/// The code of a package uploads for an account.
struct Package {
    service: Service,
    streams: Streams,
}
impl Package {
    fn new() -> Result<Self> {
        Ok(Self {
            service: open(Form::Contents)?.2,
            streams: Streams::of_accounts(),
        })
    }
    async fn call(&self, user: &Subject, method: &str, input: Value) -> Result<Value> {
        self.streams.write(&self.service, user, method, input).await
    }
    async fn begin(&self, user: &Subject) -> Result<Value> {
        let options = json!({"fileName":"note.txt","mimeType":"text/plain"});
        let id = self.call(user, "reserve", options).await?["reservationId"].clone();
        self.call(user, "begin", json!({ "id": id })).await?;
        Ok(id)
    }
    async fn send(&self, user: &Subject, id: &Value, bytes: usize) -> Result<Value> {
        let data = STANDARD.encode(vec![b'x'; bytes]);
        self.call(user, "chunk", json!({"id":id,"data":data})).await
    }
}

#[tokio::test(start_paused = true)]
async fn one_account_leaves_places_for_another() -> Result<()> {
    let package = Package::new()?;
    let (first, second) = (user("0x01"), user("0x02"));
    let mut open = vec![];
    for _ in 0..4 {
        open.push(package.begin(&first).await?);
    }
    let error = package.begin(&first).await.unwrap_err();
    assert_eq!(error.to_string(), "attachment transfer busy");
    let began = Instant::now();
    package.begin(&second).await?;
    assert_eq!(began.elapsed(), Duration::ZERO);
    // The next one takes the place of an upload that ends.
    let end = async {
        sleep(Duration::from_secs(1)).await;
        package.call(&first, "abort", json!({"id":open[0]})).await
    };
    let (next, end) = tokio::join!(package.begin(&first), end);
    end?;
    next?;
    assert!(began.elapsed() < Duration::from_secs(2));
    // Those without an account are no single person.
    for _ in 0..8 {
        package.begin(&Subject::default()).await?;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_upload_of_a_package_has_a_pace() -> Result<()> {
    let package = Package::new()?;
    let user = user("0x01");
    let slow = package.begin(&user).await?;
    let mut sent = 0;
    while sent < 10 && package.send(&user, &slow, 1).await.is_ok() {
        sent += 1;
        sleep(Duration::from_secs(29)).await;
    }
    assert!(sent <= 3, "{sent}");
    let end = package.call(&user, "finish", json!({ "id": slow })).await;
    assert!(end.is_err());

    // A slow line, for more than five minutes.
    let steady = package.begin(&user).await?;
    for _ in 0..6 {
        sleep(Duration::from_secs(55)).await;
        package.send(&user, &steady, 256 * 1024).await?;
    }
    let upload = package.call(&user, "finish", json!({ "id": steady }));
    assert!(upload.await?["ref"].is_string());
    Ok(())
}
