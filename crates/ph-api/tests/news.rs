//! A new document is news once, for everybody who can read it, and never
//! before they can.
use crate::common;
use crate::outage::Outage;
use anyhow::{Context, Result, ensure};
use async_graphql::Variables;
use futures::StreamExt;
use ph_api::{Api, Host, Identity, Request, json};
use ph_identity::{
    AppKey, Authorization, AuthorizationPolicy, Claims, Credentials, PermissionLevel,
};
use ph_reactor::{CREATED, Change};
use ph_sdk::Creation;
use ph_store::Store;
use ph_wire::Fault;
use std::{
    future::poll_fn,
    sync::{Arc, Mutex, MutexGuard, atomic::Ordering::SeqCst},
    task::{Context as Cx, Poll, Wake, Waker},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const OWNER: &str = "0x000000000000000000000000000000000000aaaa";
const GUEST: &str = "0x000000000000000000000000000000000000bbbb";
const QUEUE: &str = "reactor.queue";
const NEW: &str = "mutation($type:String!,$id:String){
    new:createEmptyDocument(documentType:$type,parentIdentifier:$id){id}}";

fn login(host: &Host, address: &str) -> Result<Identity> {
    let app = AppKey::generate();
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let claims = Claims {
        address: address.into(),
        app_key: app.did().into(),
        chain_id: 1,
        network_id: "eip155".into(),
        expires_at: None,
    };
    host.credentials.grant(&claims, None)?;
    host.authenticate(Some(&app.bearer(address, "eip155", 1, now, 600, None)?))
}

/// Holds up the server that has an event, so that the subscriber looks at it
/// before the server does the next step.
struct Fast(Waker);
impl Wake for Fast {
    fn wake(self: Arc<Self>) {
        self.0.wake_by_ref();
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[derive(Default)]
struct Heard {
    waits: bool,
    created: Vec<String>,
    /// A document that the test makes itself.
    asks: Option<String>,
    /// The subscriber was told to subscribe again and to read everything. Did it
    /// find that document then?
    found: Option<bool>,
}
/// A subscriber with a thread of its own.
#[derive(Clone, Default)]
struct Ear(Arc<Mutex<Heard>>);
impl Ear {
    fn heard(&self) -> MutexGuard<'_, Heard> {
        self.0.lock().unwrap()
    }
    fn listen(host: &Host, who: Identity) -> Result<Self> {
        let ear = Self::default();
        let ctx = host.request(who);
        let mut feed = ctx.changes(Default::default())?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let its = ear.clone();
        std::thread::spawn(move || {
            runtime.block_on(async {
                while let Some(change) = poll_fn(|cx| {
                    let fast = Waker::from(Arc::new(Fast(cx.waker().clone())));
                    let next = feed.poll_next_unpin(&mut Cx::from_waker(&fast));
                    its.heard().waits = matches!(next, Poll::Pending);
                    next
                })
                .await
                {
                    let mut heard = its.heard();
                    match change {
                        Ok(change) if change.kind == Change::Created => {
                            let ids = change.documents.into_iter().map(|doc| doc.header.id);
                            heard.created.extend(ids);
                        }
                        Ok(_) => {}
                        Err(error) => {
                            assert!(Fault::SUBSCRIPTION_LAGGED.caused(&error), "{error:#}");
                            let found = heard.asks.as_ref().map(|id| ctx.can_read(id));
                            heard.found = Some(found.unwrap_or_default());
                        }
                    }
                }
            });
        });
        Ok(ear)
    }
    async fn until(&self, what: &str, is: impl Fn(&Heard) -> bool) -> Result<()> {
        let done = async {
            while !is(&self.heard()) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let done = tokio::time::timeout(Duration::from_secs(20), done).await;
        done.with_context(|| format!("never: {what}, but {:?}", self.heard().created))
    }
}

struct Server {
    api: Api,
    store: Arc<Outage>,
    owner: Identity,
    drive: String,
    /// Of the owner, of a guest who can read the drive, and of a stranger. All of
    /// them can read what is outside of the drive.
    ears: [Ear; 3],
}
impl Server {
    async fn start() -> Result<Self> {
        let store = Outage::new();
        let reactor = common::builder(ph_examples::registry()?);
        let auth = Authorization::new(AuthorizationPolicy::DocumentPermissions, [], false);
        let reactor = reactor.store(store.clone()).build()?;
        let api = Api::new(Host::new(reactor, auth, Credentials::default()))?;
        let host = &api.host;
        let (owner, guest) = (login(host, OWNER)?, login(host, GUEST)?);
        let ctx = host.request(owner.clone());
        // Its links pass on the protection.
        let drive = ctx.create(ph_examples::DRIVE, Creation::default());
        let drive = drive.await?.header.id;
        ctx.grant(&drive, GUEST, PermissionLevel::Read).await?;
        let closed = host.edit_permissions(|all| all.set_protected(&drive, true));
        closed.await?;
        let ears = [
            Ear::listen(host, owner.clone())?,
            Ear::listen(host, guest)?,
            Ear::listen(host, Identity::default())?,
        ];
        for ear in &ears {
            ear.until("it listens", |heard| heard.waits).await?;
        }
        Ok(Self {
            api,
            store,
            owner,
            drive,
            ears,
        })
    }
    async fn create(&self, parent: Option<&str>) -> Result<String> {
        let vars = json!({"type":ph_examples::SPRINT,"id":parent});
        let new = Request::new(NEW).variables(Variables::from_json(vars));
        let answer = self.api.execute("", self.owner.clone(), new).await?;
        ensure!(answer.errors.is_empty(), "{:?}", answer.errors);
        let new = answer.data.into_json()?;
        Ok(new["new"]["id"].as_str().context("no ID")?.to_owned())
    }
}

/// Each subscriber looks at an event before the server goes on.
#[tokio::test]
async fn a_fast_subscriber_hears_of_each_new_document_once() -> Result<()> {
    for path in ["at once", "queue"] {
        let server = Server::start().await?;
        let (mut all, mut open) = (vec![], vec![]);
        for parent in [Some(&*server.drive), None, Some(&*server.drive), None] {
            let reactor = &server.api.host.reactor;
            if path == "queue" {
                reactor.pause_queue();
            }
            let later = async {
                while reactor.queue_paused()
                    && server
                        .store
                        .inner
                        .scan(QUEUE, "", None, 1)
                        .await?
                        .is_empty()
                {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                reactor.resume_queue().await
            };
            let (id, _) = tokio::try_join!(server.create(parent), later)?;
            all.push(id.clone());
            open.extend(parent.is_none().then_some(id));
        }
        let last = all.last().context("none")?;
        for (n, ear) in server.ears.iter().enumerate() {
            let what = format!("the last one for subscriber {n} ({path})");
            let last = |heard: &Heard| heard.created.contains(last);
            ear.until(&what, last).await?;
        }
        let [owner, guest, stranger] = &server.ears;
        assert_eq!(owner.heard().created, all, "{path}");
        assert_eq!(guest.heard().created, all, "{path}");
        assert_eq!(stranger.heard().created, open, "{path}");
    }
    Ok(())
}

/// The store has the document, and its answer is lost. Nobody knows what the
/// commit did, so a subscriber can also be told to read everything again. It then
/// has to find the document.
#[tokio::test]
async fn a_document_whose_creation_had_no_answer_is_news_too() -> Result<()> {
    for away in [false, true] {
        let server = Server::start().await?;
        let ctx = server.api.host.request(server.owner.clone());
        let draft = ctx.draft(ph_examples::SPRINT, None, Creation::default())?;
        let id = draft["header"]["id"].as_str().context("no ID")?.to_owned();
        for ear in &server.ears {
            ear.heard().asks = Some(id.clone());
        }
        server.store.lose(CREATED);
        server.store.leaves.store(away, SeqCst);
        let made = ctx.create_draft(&draft).await;
        server.store.leaves.store(false, SeqCst);
        server.store.heal();
        ensure!(made.is_err() || !away, "the store was not away");
        let done = |heard: &Heard| heard.found.is_some() || !heard.created.is_empty();
        for ear in &server.ears {
            ear.until("the document", done).await?;
            let heard = ear.heard();
            assert!(heard.found.unwrap_or(true), "it came later, away: {away}");
            assert!(heard.created.iter().all(|other| *other == id));
            assert!(heard.created.len() <= 1, "away: {away}");
        }
    }
    Ok(())
}
