//! What two servers with one store show of the documents of each other. The
//! second one works at an exact moment of a read of the first one.
use crate::common;
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use futures::{FutureExt, SinkExt, StreamExt, future::BoxFuture};
use ph_api::{Api, Host, Identity, Right, serve};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::{Action, Admission, Client, Creation, DOCUMENT, DocumentKey, JobStatus, Plan};
use ph_store::{
    Commit, Entry, Event, Keys, MemoryStore, Receipt, Record, Snapshot, Store, Stream, Visitor,
};
use ph_sync::Remote;
use serde_json::json;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::{sleep, timeout},
};
use tokio_tungstenite::{connect_async, tungstenite};
use tungstenite::{Message, client::IntoClientRequest};

const OWNER: &str = "0x000000000000000000000000000000000000aaaa";
const HEADS: &str = "reactor.head";
/// The last record that a start reads before it stores the settings.
const CALLERS: &str = "callers";

type Work = BoxFuture<'static, Result<()>>;

/// The store of one server. The other server has the same `inner`.
struct Member {
    inner: Arc<MemoryStore>,
    /// What happens after the next read of this namespace or key.
    after: Mutex<Option<(&'static str, Work)>>,
    /// What happens before the store gets a new document.
    before_document: Mutex<Option<Work>>,
    /// What happens before the store gets its owner.
    before_owner: Mutex<Option<Work>>,
    /// No other server has the same store.
    alone: bool,
    /// The only connection, if the test counts them. A read has it until its
    /// end.
    connection: Option<Arc<Semaphore>>,
    /// How many checks of a credential wait for the connection.
    checks: Arc<AtomicUsize>,
}
impl Member {
    fn of(inner: &Arc<MemoryStore>) -> Arc<Self> {
        Arc::new(Self {
            inner: inner.clone(),
            after: Mutex::default(),
            before_document: Mutex::default(),
            before_owner: Mutex::default(),
            alone: false,
            connection: None,
            checks: Arc::default(),
        })
    }
    fn after_read(&self, name: &'static str, work: Work) {
        *self.after.lock().unwrap() = Some((name, work));
    }
    async fn connection(&self, key: &str) -> Option<SemaphorePermit<'_>> {
        let one = self.connection.as_ref()?;
        // Each check first looks for news in the store.
        let checks = usize::from(key == ph_reactor::PARENTS);
        self.checks.fetch_add(checks, Ordering::SeqCst);
        let permit = one.acquire().await.unwrap();
        self.checks.fetch_sub(checks, Ordering::SeqCst);
        Some(permit)
    }
    async fn passed(&self, names: &[&str]) {
        let work = {
            let mut after = self.after.lock().unwrap();
            after.take_if(|(name, _)| names.contains(name))
        };
        if let Some((_, work)) = work {
            work.await.unwrap();
        }
    }
}
#[async_trait]
impl Store for Member {
    fn takes_many(&self) -> bool {
        true
    }
    fn shared(&self) -> Option<u64> {
        (!self.alone).then_some(1)
    }
    async fn get(&self, namespace: &str, key: &str) -> ph_store::Result<Record> {
        let _connection = self.connection(key).await;
        let row = self.inner.get(namespace, key).await;
        self.passed(&[namespace, key]).await;
        row
    }
    async fn scan(
        &self,
        namespace: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> ph_store::Result<Vec<Entry>> {
        let _connection = self.connection("").await;
        let rows = self.inner.scan(namespace, prefix, after, limit).await;
        self.passed(&[namespace]).await;
        rows
    }
    async fn visit(&self, ranges: &[Keys<'_>], each: Visitor<'_>) -> ph_store::Result<()> {
        self.inner.visit(ranges, each).await
    }
    async fn stream(&self, stream: &Stream, from: u64, limit: u32) -> ph_store::Result<Vec<Event>> {
        self.inner.stream(stream, from, limit).await
    }
    async fn document(
        &self,
        id: &str,
        branch: &str,
        after: u64,
        limit: u32,
    ) -> ph_store::Result<Vec<Event>> {
        self.inner.document(id, branch, after, limit).await
    }
    async fn feed(&self, after: u64, limit: u32) -> ph_store::Result<Vec<Event>> {
        self.inner.feed(after, limit).await
    }
    async fn head(&self) -> ph_store::Result<u64> {
        self.inner.head().await
    }
    async fn is_purged(&self, document_id: &str) -> ph_store::Result<bool> {
        self.inner.is_purged(document_id).await
    }
    async fn commit(&self, batch: Commit) -> ph_store::Result<Receipt> {
        let mut changes = batch.changes.iter();
        if let Some((.., value)) = changes.find(|(space, ..)| space == ph_reactor::CREATED) {
            let work = match value {
                Some(_) => &self.before_document,
                None => &self.before_owner,
            };
            let work = work.lock().unwrap().take();
            if let Some(work) = work {
                work.await.unwrap();
            }
        }
        self.inner.commit(batch).await
    }
    async fn export(&self) -> ph_store::Result<Snapshot> {
        self.inner.export().await
    }
    async fn restore(&self, snapshot: Snapshot) -> ph_store::Result<()> {
        self.inner.restore(snapshot).await
    }
    async fn now_ms(&self) -> ph_store::Result<u64> {
        self.inner.now_ms().await
    }
}

fn host(store: Arc<Member>, protected: bool) -> Result<Host> {
    let reactor = common::builder(ph_examples::registry()?).store(store);
    let auth = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], protected);
    Ok(Host::new(reactor.build()?, auth, Credentials::default()))
}
fn login(host: &Host, app: &AppKey) -> Result<Identity> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: OWNER.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    host.authenticate(Some(&app.bearer(OWNER, "eip155", 1, now, 120, None)?))
}
fn signer(app: &AppKey) -> ph_signing::Identity {
    let user = ph_signing::User {
        address: OWNER.into(),
        network_id: "eip155".into(),
        chain_id: 1,
    };
    ph_signing::Identity::from_key(app.signing_key(), "test", user)
}
/// A job that creates a sprint below the parent, and the ID of the sprint.
fn child_of(app: &AppKey, parent: &str) -> Result<(String, Plan)> {
    let signer = signer(app);
    let draft = Creation::default().prepare(&ph_examples::sprint()?, &signer)?;
    let id = draft.key.document_id;
    let link = json!({"sourceId":parent,"targetId":id,"relationshipType":"child"});
    let mut actions = draft.actions;
    let mut link = Action::scoped(DOCUMENT, "ADD_RELATIONSHIP", link);
    signer.sign_for(parent, "main", &mut link, "")?;
    actions.push(link);
    let plan = Plan {
        key: "new".into(),
        document_id_or_slug: id.clone(),
        scope: DOCUMENT.into(),
        branch: None,
        actions,
        depends_on: vec![],
    };
    Ok((id, plan))
}
async fn create(host: &Host, user: Identity, plan: Plan) -> Result<()> {
    let made = host.request(user).submit_batch(vec![plan]).await?;
    made.jobs[0].1.readable().await?.ensure_applied()
}
async fn protect(host: &Host, id: &str) -> Result<()> {
    host.edit_permissions(|all| all.set_protected(id, true))
        .await
}
async fn is_open(host: &Host, id: &str) -> Result<bool> {
    let stranger = host.request(Identity::default());
    stranger.authorize(id, Right::Read).await
}

/// Only the parent protects the new document, so the other server must know the
/// parent before anybody there can see it.
#[tokio::test]
async fn a_new_document_is_hidden_until_the_other_server_knows_its_parent() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let first = host(Member::of(&store), false)?;
    let second = host(Member::of(&store), false)?;
    first.recover().await?;
    second.recover().await?;
    let app = AppKey::generate();
    let (here, there) = (login(&first, &app)?, login(&second, &app)?);
    let owner = first.request(here.clone());
    let parent = owner.create(ph_examples::DRIVE, Creation::default());
    let parent = parent.await?.header.id;
    second.reactor.renew().await?;

    let open = owner.create(ph_examples::SPRINT, Creation::default());
    let open = open.await?.header.id;
    let (child, plan) = child_of(&app, &parent)?;
    protect(&first, &parent).await?;
    create(&first, here, plan).await?;
    assert!(is_open(&first, &open).await?);
    assert!(!is_open(&first, &child).await?);

    // The other server has read nothing since.
    assert!(!is_open(&second, &child).await?);
    second.reactor.renew().await?;
    assert!(is_open(&second, &open).await?);
    assert!(!is_open(&second, &child).await?);
    let owner = second.request(there);
    assert!(owner.authorize(&child, Right::Read).await?);
    Ok(())
}

/// The write of a new document is news before the store has its owner.
#[tokio::test]
async fn a_subscriber_hears_of_a_new_document_after_it_has_an_owner() -> Result<()> {
    for alone in [true, false] {
        let store = Arc::new(MemoryStore::default());
        let mut member = Member::of(&store);
        Arc::get_mut(&mut member).context("shared")?.alone = alone;
        let mut hosts = vec![host(member.clone(), true)?];
        if !alone {
            hosts.push(host(Member::of(&store), true)?);
        }
        let app = AppKey::generate();
        let (heard, strange) = (Arc::new(Mutex::new(vec![])), Arc::new(Mutex::new(vec![])));
        let mut listeners = tokio::task::JoinSet::new();
        for (n, host) in hosts.iter().enumerate() {
            host.recover().await?;
            host.reactor.report_news(Some(store.head().await?)).await?;
            for (who, list) in [
                (login(host, &app)?, &heard),
                (Identity::default(), &strange),
            ] {
                let mut feed = host.request(who).changes(Default::default())?;
                let list = list.clone();
                listeners.spawn(async move {
                    while let Some(change) = feed.next().await {
                        let change = change.unwrap();
                        let ids = change.documents.iter().map(|doc| doc.header.id.clone());
                        let ids = ids.collect::<Vec<_>>();
                        list.lock()
                            .unwrap()
                            .push((n, format!("{:?}", change.kind), ids));
                    }
                });
            }
        }
        let news = {
            let hosts = hosts.clone();
            async move || -> Result<()> {
                for host in &hosts {
                    host.reactor.report_news(None).await?;
                }
                // The listeners take all that is there.
                for _ in 0..100 {
                    tokio::task::yield_now().await;
                }
                Ok(())
            }
        };
        let early = news.clone();
        *member.before_owner.lock().unwrap() = Some(async move { early().await }.boxed());
        let owner = hosts[0].request(login(&hosts[0], &app)?);
        let sprint = owner.create(ph_examples::SPRINT, Creation::default());
        let made = sprint.await?.header.id;
        ensure!(member.before_owner.lock().unwrap().is_none(), "no commit");
        news().await?;

        // The server that accepted this one ended before it stored the owner.
        let first = &hosts[0].reactor;
        let draft = Creation::default().prepare(&ph_examples::sprint()?, first.identity())?;
        let left = draft.key.document_id.clone();
        let receipt = Some(json!({"creator":OWNER,"parents":[]}));
        let accepted = first.accept_creation(&draft.key, draft.actions, Admission::Local, receipt);
        accepted.await?;
        first.run(&draft.key).await?;
        news().await?;
        if !alone {
            let known = heard
                .lock()
                .unwrap()
                .iter()
                .any(|(_, _, ids)| ids.contains(&left));
            ensure!(!known, "it has no owner");
            // A later change does not wait for it.
            Client::new(first.clone())
                .rename(&DocumentKey::main(&made), "Later")
                .await?;
            news().await?;
            ensure!(
                heard
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(_, kind, _)| kind == "Updated")
            );
            let _ = hosts[1].reactor.take_over(&mut Default::default()).await?;
        }
        news().await?;
        news().await?;
        let mut created = heard.lock().unwrap().clone();
        created.retain(|(_, kind, _)| kind == "Created");
        for n in 0..hosts.len() {
            let ids = created
                .iter()
                .filter(|(at, ..)| *at == n)
                .map(|(_, _, ids)| ids.concat());
            assert_eq!(
                ids.collect::<Vec<_>>(),
                [made.clone(), left.clone()],
                "alone: {alone}"
            );
        }

        // The stranger listens, and hears only this.
        ensure!(strange.lock().unwrap().is_empty(), "alone: {alone}");
        hosts[0]
            .edit_permissions(|all| all.set_protected(&made, false))
            .await?;
        Client::new(first.clone())
            .rename(&DocumentKey::main(&made), "Open")
            .await?;
        news().await?;
        let known = strange.lock().unwrap().clone();
        let all = (0..hosts.len()).map(|n| (n, "Updated".to_owned(), vec![made.clone()]));
        assert_eq!(
            known.into_iter().collect::<std::collections::BTreeSet<_>>(),
            all.collect()
        );
    }
    Ok(())
}

/// The request gives up while the job runs, and the job stores the owner in a
/// second commit after the document.
#[tokio::test]
async fn a_document_without_its_request_is_hidden_until_it_has_an_owner() -> Result<()> {
    let mut member = Member::of(&Arc::default());
    Arc::get_mut(&mut member).context("shared")?.alone = true;
    let config = ph_reactor::Config {
        read_timeout: Duration::from_millis(300),
        ..common::config()
    };
    let reactor = common::builder(ph_examples::registry()?).store(member.clone());
    // Everybody reads a document without an owner.
    let auth = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], false);
    let host = Host::new(
        reactor.config(config).build()?,
        auth,
        Credentials::default(),
    );
    let app = AppKey::generate();
    let owner = login(&host, &app)?;
    let draft = Creation::default().prepare(&ph_examples::sprint()?, &signer(&app))?;
    let key = draft.key.clone();
    let given_up = Arc::new(Semaphore::new(0));
    let wait = given_up.clone();
    *member.before_document.lock().unwrap() = Some(
        async move {
            wait.acquire().await?.forget();
            Ok(())
        }
        .boxed(),
    );
    let seen = Arc::new(Mutex::new(None));
    let (look, stranger, id) = (seen.clone(), host.request(Identity::default()), key.clone());
    *member.before_owner.lock().unwrap() = Some(
        async move {
            let found = stranger.require(&id).await.is_ok();
            *look.lock().unwrap() = Some(found);
            Ok(())
        }
        .boxed(),
    );
    let plan = Plan {
        key: "new".into(),
        document_id_or_slug: key.document_id.clone(),
        scope: DOCUMENT.into(),
        branch: None,
        actions: draft.actions,
        depends_on: vec![],
    };
    // The queue runs the job, and the request only waits for it.
    host.reactor.pause_queue();
    let (late, ran) = tokio::join!(
        async {
            let late = create(&host, owner.clone(), plan).await;
            given_up.add_permits(1);
            late
        },
        async {
            sleep(Duration::from_millis(100)).await;
            host.reactor.resume_queue().await
        }
    );
    ran?;
    let late = late.err().context("it did not wait")?;
    ensure!(format!("{late:#}").contains("is not finished"), "{late:#}");
    let owner = host.request(owner);
    timeout(Duration::from_secs(20), async {
        while owner.require(&key).await.is_err() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    assert_eq!(*seen.lock().unwrap(), Some(false));
    Ok(())
}

/// As on a server with a store of its own.
#[tokio::test]
async fn a_change_of_a_missing_document_is_no_refusal() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let host = host(Member::of(&store), false)?;
    host.recover().await?;
    let user = host.request(login(&host, &AppKey::generate())?);
    let rename = Action::new("SET_NAME", json!({"name":"Plan"}));
    let key = DocumentKey::main("nothing");
    let answer = user.submit(&key, vec![rename]).await;
    let error = answer.err().context("it was accepted")?;
    assert!(
        ph_wire::Fault::DOCUMENT_NOT_FOUND.caused(&error),
        "{error:#}"
    );
    Ok(())
}

/// The heads of many documents come in pages. A document of a later page can be
/// newer than the page with its parent.
#[tokio::test]
async fn a_document_that_comes_during_a_start_has_its_parent() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let first = host(Member::of(&store), false)?;
    first.recover().await?;
    let app = AppKey::generate();
    let user = login(&first, &app)?;
    let owner = first.request(user.clone());
    let mut drives = vec![];
    for _ in 0..12 {
        let drive = owner.create(ph_examples::DRIVE, Creation::default());
        drives.push(drive.await?.header.id);
    }
    for _ in 0..300 {
        let sprint = first
            .reactor
            .create(ph_examples::SPRINT, Creation::default());
        sprint.await?.readable().await?.ensure_applied()?;
    }
    let page = store.scan(HEADS, "", None, 256).await?;
    let key = |id: &str| DocumentKey::main(id).storage_key();
    let is_in_page = |id: &str| page.iter().any(|row| row.key == key(id));
    let parent = drives.into_iter().find(|id| is_in_page(id));
    let parent = parent.context("no drive in the first page")?;
    protect(&first, &parent).await?;
    let last = &page.last().context("no page")?.key;
    let (child, plan) = loop {
        let (id, plan) = child_of(&app, &parent)?;
        if key(&id) > *last {
            break (id, plan);
        }
    };

    let member = Member::of(&store);
    let second = host(member.clone(), false)?;
    let other = first.clone();
    let work = async move { create(&other, user, plan).await };
    member.after_read(HEADS, Box::pin(work));
    second.recover().await?;
    ensure!(member.after.lock().unwrap().is_none(), "nothing happened");
    assert!(!is_open(&second, &child).await?);
    second.reactor.renew().await?;
    assert!(!is_open(&second, &child).await?);
    Ok(())
}

#[tokio::test]
async fn servers_that_start_at_once_agree_on_the_permissions() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let member = Member::of(&store);
    let first = host(member.clone(), true)?;
    let second = host(Member::of(&store), true)?;
    let other = second.clone();
    let work = async move { other.recover().await };
    member.after_read(CALLERS, Box::pin(work));
    first.recover().await?;
    ensure!(member.after.lock().unwrap().is_none(), "nothing happened");
    assert_eq!(first.authorization()?, second.authorization()?);
    let app = AppKey::generate();
    let (here, there) = (login(&first, &app)?, login(&second, &app)?);
    let made = first.request(here);
    let made = made.create(ph_examples::SPRINT, Creation::default());
    let id = made.await?.header.id;
    second.reactor.renew().await?;
    assert!(second.request(there).authorize(&id, Right::Write).await?);
    assert!(!is_open(&second, &id).await?);
    Ok(())
}

/// During an update only some servers have the new package.
#[tokio::test]
async fn a_server_without_the_model_leaves_the_write_to_the_others() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let first = host(Member::of(&store), true)?;
    let second = common::builder(Default::default()).store(Member::of(&store));
    let second = second.build()?;
    let made = first
        .reactor
        .create(ph_examples::SPRINT, Creation::default());
    let key = made.await?.document().await?.key();
    let edit = Action::new("SET_GOAL", json!({"goal":"Ship"}));
    let accepted = first.reactor.accept(&key, vec![edit], Admission::Local);
    let job = accepted.await?;
    second.run(&key).await?;
    let left = second.job(&job.id).await?.context("no job")?;
    assert_eq!(left.status, JobStatus::Pending);
    first.reactor.run(&key).await?;
    job.readable().await?.ensure_applied()
}

/// A WebSocket leaves the check of its subscription without a poll while it
/// waits for a check of its own.
#[tokio::test]
async fn a_request_does_not_wait_for_one_that_nobody_polls() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let first = host(Member::of(&store), true)?;
    let member = Member::of(&store);
    let second = host(member.clone(), true)?;
    first.recover().await?;
    second.recover().await?;
    protect(&first, "a").await?;
    let entered = Arc::new(tokio::sync::Notify::new());
    let entering = entered.clone();
    let work = async move {
        entering.notify_one();
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(())
    };
    member.after_read("runtime.changes.items", Box::pin(work));
    let left = second.renew();
    tokio::pin!(left);
    tokio::select! {
        done = &mut left => done.context("it read nothing")?,
        () = entered.notified() => {}
    }
    let next = tokio::time::timeout(Duration::from_secs(20), second.renew());
    next.await.context("it waits forever")??;
    left.await
}

/// Each start of either version would else be news for all peers, and a peer
/// that reaches both in turns would negotiate without an end.
#[tokio::test]
async fn two_versions_with_one_store_announce_the_same_manifest() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let key = common::memory(ph_examples::registry()?)?.identity().clone();
    let start = async |models| {
        tokio::time::sleep(Duration::from_millis(3)).await;
        let reactor = common::builder(models).store(Member::of(&store));
        let reactor = reactor.identity(key.clone()).build()?;
        let auth = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], false);
        let host = Host::new(reactor, auth, Credentials::default());
        host.sync.join().await?;
        anyhow::Ok(host.sync.manifest().clone())
    };
    let old = start(ph_examples::registry()?).await?;
    let new = start(ph_sdk::Registry::new()).await?;
    ensure!(old == new, "the upgrade is news");
    ensure!(start(ph_examples::registry()?).await? == old);
    Ok(())
}

/// A subscriber in the middle of a read has the last connection, and the check
/// of its credential needs one. Nobody else is there to give one back.
#[tokio::test]
async fn a_check_of_a_subscriber_does_not_stop_its_reads() -> Result<()> {
    let mut store = Member::of(&Arc::new(MemoryStore::default()));
    Arc::get_mut(&mut store).context("shared")?.connection = Some(Arc::new(Semaphore::new(1)));
    let host = host(store.clone(), false)?;
    host.recover().await?;
    let app = AppKey::generate();
    login(&host, &app)?;
    let reactor = host.reactor.clone();
    let client = Client::new(reactor.clone());
    let sprint = client.create_named("lab/sprint", "Plan").await?;
    // The news begin here.
    reactor.report_news(Some(store.head().await?)).await?;
    let server = serve(Api::new(host)?, "127.0.0.1:0".parse()?).await?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let token = app.bearer(OWNER, "eip155", 1, now, 600, None)?;
    let query = "subscription{documentChanges{type}}";

    let url = format!("{}/graphql", server.address);
    let socket = async {
        let mut request = format!("ws://{url}/subscriptions").into_client_request()?;
        let protocol = "graphql-transport-ws".parse()?;
        let headers = request.headers_mut();
        headers.insert("sec-websocket-protocol", protocol);
        let (mut socket, _) = connect_async(request).await?;
        let init = json!({"type":"connection_init","payload":{"authorization":token}});
        socket.send(Message::text(init.to_string())).await?;
        socket.next().await.context("no answer")??;
        let subscribe = json!({"id":"1","type":"subscribe","payload":{"query":query}});
        socket.send(Message::text(subscribe.to_string())).await?;
        let messages = socket.map(|message| anyhow::Ok(message?.to_string()));
        anyhow::Ok(messages.boxed())
    };
    let stream = async {
        let request = reqwest::Client::new().post(format!("http://{url}/stream"));
        let request = request.header("authorization", &token);
        let request = request.header("accept", "text/event-stream");
        let events = request.json(&json!({"query":query})).send().await?;
        let events = events.error_for_status()?.bytes_stream();
        let parts = events.map(|part| anyhow::Ok(String::from_utf8(part?.to_vec())?));
        anyhow::Ok(parts.boxed())
    };
    let subscribers = [("socket", socket.boxed()), ("stream", stream.boxed())];
    for (name, subscriber) in subscribers {
        let mut heard = subscriber.await?;
        let mut heard = async || -> Result<()> {
            while !heard.next().await.context("ended")??.contains("UPDATED") {}
            Ok(())
        };
        let mut listens = false;
        for n in 0..200 {
            client.rename(&sprint.key(), &format!("Before {n}")).await?;
            reactor.report_news(None).await?;
            listens = timeout(Duration::from_millis(100), heard()).await.is_ok();
            if listens {
                break;
            }
        }
        ensure!(listens, "the {name} never listened");
        client.rename(&sprint.key(), "After").await?;
        let checks = store.checks.clone();
        let check = async move {
            while checks.load(Ordering::SeqCst) == 0 {
                sleep(Duration::from_millis(1)).await;
            }
            Ok(())
        };
        store.after_read("reactor.view", Box::pin(check));
        reactor.report_news(None).await?;
        let event = timeout(Duration::from_secs(20), heard()).await;
        event.with_context(|| format!("the {name} stands still"))??;
    }
    server.stop().await?;
    Ok(())
}

/// Servers with the same settings follow the same peers, and can store the
/// channel of one at the same moment.
#[tokio::test]
async fn two_servers_register_the_same_peer_at_once() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let member = Member::of(&store);
    let first = host(member.clone(), false)?;
    let second = host(Member::of(&store), false)?;
    let remote = Remote::drive("office", "drive");
    let other = remote.clone();
    let work = async move {
        second.sync.register(&other, None).await?;
        Ok(())
    };
    member.after_read("sync.channel", Box::pin(work));
    first.sync.register(&remote, None).await?;
    ensure!(member.after.lock().unwrap().is_none(), "nobody was faster");
    Ok(())
}
