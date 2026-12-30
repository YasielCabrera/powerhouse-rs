//! What two servers with one store show of the documents of each other. The
//! second one works at an exact moment of a read of the first one.
use crate::common;
use anyhow::{Context, Result, bail, ensure};
use async_graphql::Variables;
use async_trait::async_trait;
use futures::{FutureExt, SinkExt, StreamExt, future::BoxFuture};
use ph_api::{
    Api, Host, Identity, Request, RequestContext, Right, Value, guard_stored_permissions, serve,
};
use ph_identity::{AppKey, Authorization, AuthorizationPolicy, Claims, Credentials};
use ph_sdk::{
    Action, Admission, Change, Client, Creation, DOCUMENT, DocumentKey, JobStatus, Plan,
    Propagation, Registry,
    system_models::{self, DRIVE as REACTOR_DRIVE, document_drive},
};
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
const RIGHTS: &str = "switchboard.permissions";
const POLICY: &str = "switchboard.authorization";
/// The last record that a start reads before it stores the settings.
const CALLERS: &str = "callers";

type Work = BoxFuture<'static, Result<()>>;
type Look = Arc<dyn Fn() -> Work + Send + Sync>;

/// The store of one server. The other server has the same `inner`.
struct Member {
    inner: Arc<MemoryStore>,
    /// What happens after the next read of this namespace or key.
    after: Mutex<Option<(&'static str, Work)>>,
    /// What happens before the store gets a new document.
    before_document: Mutex<Option<Work>>,
    /// What happens before the store gets its owner.
    before_owner: Mutex<Option<Work>>,
    /// What happens before and after each commit.
    each: Mutex<Option<Look>>,
    /// What happens after each read of a namespace.
    each_read: Mutex<Option<Look>>,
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
            each: Mutex::default(),
            each_read: Mutex::default(),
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
        let look = self.each_read.lock().unwrap().clone();
        if let Some(look) = look {
            look().await.unwrap();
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
        let each = self.each.lock().unwrap().clone();
        if let Some(look) = &each {
            look().await.unwrap();
        }
        let receipt = self.inner.commit(batch).await;
        if let Some(look) = &each {
            look().await.unwrap();
        }
        receipt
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
    host_with(ph_examples::registry()?, store, protected)
}
fn host_with(models: Registry, store: Arc<Member>, protected: bool) -> Result<Host> {
    let reactor = common::builder(models).store(store);
    let auth = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], protected);
    Ok(Host::new(reactor.build()?, auth, Credentials::default()))
}
/// The models of a server that has this kind of drive.
fn models(drive: &str) -> Result<Registry> {
    let mut models = if drive == ph_examples::DRIVE {
        ph_examples::registry()?
    } else {
        // An example has a type with the name of one of these drives.
        let mut models = Registry::new();
        models.register_all([ph_examples::sprint()?, document_drive::model()?])?;
        models
    };
    system_models::register(&mut models)?;
    Ok(models)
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

/// A draft of the server, or one that its author signed.
fn draft_of(ctx: &RequestContext, app: &AppKey, signed: bool) -> Result<(String, Value)> {
    let mut draft = ctx.draft(ph_examples::SPRINT, None, Creation::default())?;
    if signed {
        let made = Creation::default().prepare(&ph_examples::sprint()?, &signer(app))?;
        let actions = made
            .actions
            .iter()
            .map(|action| json!({ "action": action }));
        draft["operations"] = json!({ "document": actions.collect::<Vec<_>>() });
        draft["header"]["id"] = json!(made.key.document_id);
    }
    let id = draft["header"]["id"].as_str().context("no ID")?;
    Ok((id.to_owned(), draft))
}
/// Whether the document is there for everybody, and whether the drive has it.
async fn appears(host: &Host, drive: &DocumentKey, id: &str) -> Result<(bool, bool)> {
    let anyone = host.request(Identity::default());
    let open = anyone.require(&DocumentKey::main(id)).await.is_ok();
    let links = Client::new(host.reactor.clone());
    let links = links.reactor().local().edges(drive, false, None).await?;
    Ok((open, links.iter().any(|edge| edge.target_id == id)))
}

const CREATE: &str = "mutation($document:JSONObject!,$drive:String!){createDocument(document:$document,parentIdOrSlug:$drive){id}}";
fn create_in(drive: &DocumentKey, draft: Value) -> Request {
    let variables = json!({"document":draft,"drive":drive.document_id});
    Request::new(CREATE).variables(Variables::from_json(variables))
}

/// The document and its link are two writes, and the server can end after each
/// one.
#[tokio::test]
async fn a_new_document_appears_together_with_its_place_in_the_drive() -> Result<()> {
    let kinds = [ph_examples::DRIVE, REACTOR_DRIVE, document_drive::ID];
    // Each bit is one choice.
    let cases = kinds.map(|kind| (0..8).map(move |n| (kind, n & 1 == 0, n & 2 == 0, n & 4 == 0)));
    for (kind, alone, signed, protected) in cases.into_iter().flatten() {
        let case = format!("{kind}, alone: {alone}, signed: {signed}, protected: {protected}");
        // The links of the other drives do not pass on the protection.
        let protects = protected && kind == ph_examples::DRIVE;
        let mut member = Member::of(&Arc::default());
        Arc::get_mut(&mut member).context("shared")?.alone = alone;
        let host = host_with(models(kind)?, member.clone(), false)?;
        host.recover().await?;
        let app = AppKey::generate();
        let owner = login(&host, &app)?;
        let ctx = host.request(owner.clone());
        let drive = ctx.create(kind, Creation::default());
        let drive = drive.await?.key();
        if protected {
            protect(&host, &drive.document_id).await?;
        }
        let (id, draft) = draft_of(&ctx, &app, signed)?;
        let looks = Arc::new(AtomicUsize::new(0));
        let look = {
            let (host, drive, id) = (host.clone(), drive.clone(), id.clone());
            let (inner, looks, case) = (member.inner.clone(), looks.clone(), case.clone());
            move || {
                let (host, drive, id) = (host.clone(), drive.clone(), id.clone());
                let (inner, looks, case) = (inner.clone(), looks.clone(), case.clone());
                async move {
                    let (open, placed) = appears(&host, &drive, &id).await?;
                    ensure!(!open || placed && !protects, "{case}");
                    // The next start, if the server ends now.
                    let left = Arc::new(MemoryStore::default());
                    left.restore(inner.export().await?).await?;
                    let mut next = Member::of(&left);
                    Arc::get_mut(&mut next).context("shared")?.alone = true;
                    let next = host_with(models(kind)?, next, false)?;
                    next.recover().await?;
                    let (open, placed) = appears(&next, &drive, &id).await?;
                    let may = !protected || placed && !protects;
                    ensure!(!open || may, "{case}, after a start");
                    looks.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                }
                .boxed()
            }
        };
        *member.each.lock().unwrap() = Some(Arc::new(look));
        let api = Api::new(host.clone())?;
        let answer = api.execute("", owner, create_in(&drive, draft)).await?;
        ensure!(answer.errors.is_empty(), "{case}: {:?}", answer.errors);
        *member.each.lock().unwrap() = None;
        // The document, and the link with the owner, each before and after.
        ensure!(looks.load(Ordering::SeqCst) >= 4, "{case}");
        assert_eq!(
            appears(&host, &drive, &id).await?,
            (!protects, true),
            "{case}"
        );
        let row = host.authorization()?;
        let row = row.permissions(&id).context("no permissions")?;
        assert_eq!(row.owner.as_deref(), Some(OWNER), "{case}");
        assert_eq!(row.protected, Some(false), "{case}");
        let left = member.inner.get(ph_reactor::CREATED, &id).await?;
        ensure!(left.value.is_none(), "{case}");
    }
    Ok(())
}

/// The creator loses the right to the drive after the document is stored.
#[tokio::test]
async fn a_document_without_its_place_stays_with_its_creator() -> Result<()> {
    for kind in [ph_examples::DRIVE, REACTOR_DRIVE] {
        let member = Member::of(&Arc::default());
        let host = host_with(models(kind)?, member.clone(), false)?;
        host.recover().await?;
        let app = AppKey::generate();
        let user = login(&host, &app)?;
        let owner = host.request(user.clone());
        let drive = owner.create(kind, Creation::default());
        let drive = drive.await?.key();
        protect(&host, &drive.document_id).await?;
        let (id, draft) = draft_of(&owner, &app, false)?;
        let (other, place) = (host.clone(), drive.document_id.clone());
        let taken = async move {
            let taken = other.edit_permissions(|all| {
                all.set_owner(&place, "0xbbbb");
                all.revoke(&place, OWNER);
            });
            taken.await
        };
        *member.before_document.lock().unwrap() = Some(taken.boxed());
        let api = Api::new(host.clone())?;
        let answer = api.execute("", user, create_in(&drive, draft)).await?;
        assert_eq!(answer.errors.len(), 1, "{kind}: {:?}", answer.errors);
        assert_eq!(appears(&host, &drive, &id).await?, (false, false), "{kind}");
        assert!(owner.require(&DocumentKey::main(&id)).await.is_ok());
    }
    Ok(())
}

/// The other server learns of the document, its link and its owner one after
/// the other.
#[tokio::test]
async fn another_server_shows_a_new_document_with_its_place() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let (one, two) = (Member::of(&store), Member::of(&store));
    let (first, second) = (host(one.clone(), false)?, host(two.clone(), false)?);
    first.recover().await?;
    second.recover().await?;
    let app = AppKey::generate();
    let (here, there) = (login(&first, &app)?, login(&second, &app)?);
    let owner = first.request(here.clone());
    let drive = owner.create(ph_examples::DRIVE, Creation::default());
    let drive = drive.await?.key();
    protect(&first, &drive.document_id).await?;
    second.reactor.renew().await?;
    second
        .reactor
        .report_news(Some(store.head().await?))
        .await?;
    let mut feed = second.request(there).changes(Default::default())?;

    let (id, draft) = draft_of(&owner, &app, false)?;
    let news = second.clone();
    *one.before_owner.lock().unwrap() =
        Some(async move { news.reactor.report_news(None).await }.boxed());
    let api = Api::new(first)?;
    let answer = api.execute("", here, create_in(&drive, draft)).await?;
    ensure!(answer.errors.is_empty(), "{:?}", answer.errors);
    let looks = Arc::new(AtomicUsize::new(0));
    let look: Look = {
        let (second, id, looks) = (second.clone(), id.clone(), looks.clone());
        Arc::new(move || {
            let open = second.request(Identity::default()).can_read(&id);
            looks.fetch_add(1, Ordering::SeqCst);
            async move {
                ensure!(!open, "the other server shows it");
                Ok(())
            }
            .boxed()
        })
    };
    *two.each_read.lock().unwrap() = Some(look);
    second.reactor.renew().await?;
    *two.each_read.lock().unwrap() = None;
    ensure!(looks.load(Ordering::SeqCst) > 1, "it read nothing");
    assert_eq!(appears(&second, &drive, &id).await?, (false, true));

    second.reactor.report_news(None).await?;
    let added = async {
        while let Some(change) = feed.next().await {
            if change?.kind == Change::ChildAdded {
                return Ok(());
            }
        }
        bail!("no more changes")
    };
    // Without the change, the feed only waits.
    timeout(Duration::from_secs(60), added).await?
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

/// The marker of another server removes a document that is still there. A
/// subscriber hears of it after the permissions are gone.
#[tokio::test]
async fn whoever_could_read_an_erased_document_hears_of_its_end() -> Result<()> {
    // What protects the document: the settings, the document or its drive.
    for (alone, by) in [true, false]
        .into_iter()
        .flat_map(|alone| ["settings", "document", "drive"].map(|by| (alone, by)))
    {
        let store = Arc::new(MemoryStore::default());
        let open = || {
            let mut member = Member::of(&store);
            Arc::get_mut(&mut member).context("shared")?.alone = alone;
            host(member, by == "settings")
        };
        let mut hosts = vec![open()?];
        if !alone {
            hosts.push(open()?);
        }
        let app = AppKey::generate();
        let doomed = Doomed::new(&hosts[0], &app).await?;
        let (id, drive) = (&doomed.id, &doomed.drive);
        hosts[0]
            .edit_permissions(|all| {
                all.set_owner(id, OWNER);
                match by {
                    "document" => all.set_protected(id, true),
                    "drive" => all.set_protected(drive, true),
                    _ => {}
                }
            })
            .await?;
        let mut feeds = vec![];
        for host in &hosts {
            host.reactor.renew().await?;
            host.reactor.report_news(Some(store.head().await?)).await?;
            assert!(!is_open(host, id).await?);
            // Several servers keep nothing about the readers.
            for (who, hears) in [(login(host, &app)?, alone), (Identity::default(), false)] {
                feeds.push((host.request(who).changes(Default::default())?, hears));
            }
            // The news for these two begin here.
            host.reactor.report_news(None).await?;
        }

        doomed.erase(&hosts[0]).await?;
        let record = store.get(RIGHTS, id).await?;
        assert!(record.value.is_none(), "the same commit removes them");
        for host in &hosts {
            host.reactor.renew().await?;
            host.reactor.report_news(None).await?;
            // The drive still names it.
            let auth = host.authorization()?;
            let row = auth.permissions(id).cloned().unwrap_or_default();
            assert_eq!((row.owner, row.protected), (None, None));
        }
        for (n, (feed, hears)) in feeds.iter_mut().enumerate() {
            let mut ends = 0;
            while let Some(Some(change)) = feed.next().now_or_never() {
                let change = change?;
                let context = change.context.as_ref();
                ends += usize::from(context.is_some_and(|c| c.purged && c.child_id == *id));
            }
            assert_eq!(ends, usize::from(*hears), "{by} alone={alone} feed {n}");
        }
    }
    Ok(())
}

/// A document of a drive here that another server erased.
struct Doomed {
    id: String,
    drive: String,
    marker: ph_sdk::reactor::PurgeRecord,
}
impl Doomed {
    async fn new(host: &Host, app: &AppKey) -> Result<Self> {
        let owner = host.request(login(host, app)?);
        let drive = owner.create(ph_examples::DRIVE, Creation::default());
        let drive = drive.await?.header.id;
        let (id, plan) = child_of(app, &drive)?;
        let key = DocumentKey::main(&id);
        let origin = Client::new(common::memory(ph_examples::registry()?)?);
        let mut actions = plan.actions.clone();
        actions.pop();
        origin.reactor().execute(&key, actions).await?;
        create(host, login(host, app)?, plan).await?;
        origin.delete(&key, Propagation::Orphan).await?;
        origin.reactor().purge(&id).await?;
        let marker = origin.reactor().marker(&id).await?.context("marker")?;
        Ok(Self { id, drive, marker })
    }
    async fn erase(&self, host: &Host) -> Result<bool> {
        let marker = &self.marker.marker;
        let key = marker.action.signer_key().context("signer")?;
        let done = host
            .reactor
            .accept_marker(&self.id, marker, "a", &self.drive, &[key.to_owned()].into())
            .await?;
        Ok(done.hidden)
    }
}

/// The erasure finds no record, and then an administrator grants a right.
#[tokio::test]
async fn a_right_that_comes_during_an_erasure_goes_with_it() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let member = Member::of(&store);
    let (first, second) = (
        host(member.clone(), false)?,
        host(Member::of(&store), false)?,
    );
    let doomed = Doomed::new(&first, &AppKey::generate()).await?;
    let id = doomed.id.clone();
    first.forget_permissions(&id).await?;
    first.reactor.renew().await?;
    let row = store.get(RIGHTS, &id).await?;
    let owner = row.value.as_ref().map(|row| row["owner"].is_string());
    assert_ne!(owner, Some(true));
    let granted = Arc::new(AtomicUsize::new(0));
    let (grant, count) = (second.clone(), granted.clone());
    let work = async move {
        grant.reactor.renew().await?;
        grant
            .edit_permissions(|all| all.set_owner(&id, OWNER))
            .await?;
        count.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    member.after_read(RIGHTS, Box::pin(work));
    doomed.erase(&first).await?;
    assert_eq!(granted.load(Ordering::SeqCst), 1);
    assert!(store.get(RIGHTS, &doomed.id).await?.value.is_none());
    Ok(())
}

#[tokio::test]
async fn an_erasure_sees_that_another_server_just_protected_the_document() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let (first, second) = (
        host(Member::of(&store), false)?,
        host(Member::of(&store), false)?,
    );
    let doomed = Doomed::new(&first, &AppKey::generate()).await?;
    second.reactor.renew().await?;
    assert!(is_open(&second, &doomed.id).await?);
    protect(&first, &doomed.drive).await?;
    assert!(doomed.erase(&second).await?);
    Ok(())
}

/// The caller is gone after the commit, before the memory changes.
#[tokio::test]
async fn a_repeated_erasure_also_removes_the_permissions_from_memory() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let mut member = Member::of(&store);
    Arc::get_mut(&mut member).context("shared")?.alone = true;
    let host = host(member.clone(), false)?;
    let doomed = Doomed::new(&host, &AppKey::generate()).await?;
    host.edit_permissions(|all| all.set_owner(&doomed.id, OWNER))
        .await?;
    let owned = || {
        let auth = host.authorization()?;
        let row = auth.permissions(&doomed.id);
        anyhow::Ok(row.is_some_and(|row| row.owner.is_some()))
    };
    let committed = Arc::new(Semaphore::new(0));
    let (inner, id, done) = (store.clone(), doomed.id.clone(), committed.clone());
    let look: Look = Arc::new(move || {
        let (inner, id, done) = (inner.clone(), id.clone(), done.clone());
        Box::pin(async move {
            if inner.is_purged(&id).await? {
                done.add_permits(1);
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    });
    *member.each.lock().unwrap() = Some(look);
    tokio::select! {
        _ = doomed.erase(&host) => bail!("the commit has no answer"),
        permit = committed.acquire() => permit?.forget(),
    }
    *member.each.lock().unwrap() = None;
    assert!(owned()?);
    doomed.erase(&host).await?;
    assert!(!owned()?);
    Ok(())
}

/// An import writes to the store of a server that does not run.
#[tokio::test]
async fn an_imported_erasure_also_removes_the_stored_permissions() -> Result<()> {
    let store = Arc::new(MemoryStore::default());
    let mut member = Member::of(&store);
    Arc::get_mut(&mut member).context("shared")?.alone = true;
    let server = host(member.clone(), false)?;
    server.recover().await?;
    let doomed = Doomed::new(&server, &AppKey::generate()).await?;
    let id = &doomed.id;
    protect(&server, id).await?;
    let policy = store.scan(POLICY, "", None, 9).await?;
    drop(server);

    let reactor = common::builder(ph_examples::registry()?).store(member);
    let reactor = reactor.build()?;
    // Other settings than those of the last start.
    let settings = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], true);
    guard_stored_permissions(&reactor, settings).await?;
    let drives = [doomed.drive.clone()].into();
    let record = reactor
        .import_marker(id, &doomed.marker.marker, drives, false)
        .await?;
    assert!(record.hidden);
    assert!(store.get(RIGHTS, id).await?.value.is_none());
    let after = store.scan(POLICY, "", None, 9).await?;
    let revisions = |rows: &[Entry]| rows.iter().map(|row| row.revision).collect::<Vec<_>>();
    assert_eq!(revisions(&after), revisions(&policy));
    Ok(())
}
