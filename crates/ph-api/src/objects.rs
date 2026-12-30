//! Several objects that are one server. Each drive lives with its documents in
//! one of them. The first one is the home: it also has the documents without a
//! drive, and the accounts, groups and packages of all.
//!
//! No object believes another one who a caller is. It gets the credential of
//! the caller and checks it again. Only [`Question`] asks without a caller, and
//! only a host can carry it, over a way that no client has.
use crate::{Host, http::failure};
use anyhow::{Context, Result, anyhow, ensure};
use async_trait::async_trait;
use axum::{
    http::{HeaderMap, StatusCode, header},
    response::Response,
};
use futures::future::join_all;
use ph_reactor::{
    Document, DocumentKey, Filter, GroupHome, GroupPage, GroupPlace, NewNames, Reactor, Reserve,
    Subject, WeakReactor, unless_closed,
};
use ph_rt::time::Instant;
use ph_sync::Access as _;
use ph_wire::{Fault, Operation, Weight};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock},
    time::Duration,
};

mod moves;
mod names;
mod values;
pub(crate) use moves::MOVING;
pub use moves::{Moving, Visit};
pub(crate) use names::{Asked, asked};
pub(crate) use values::{Argument, Known};

/// The object with the accounts, groups and packages.
pub const HOME: usize = 0;
/// So many objects can be one server.
pub const MOST_OBJECTS: usize = 32;
/// How long an object decides with what the home told it. A member that is
/// removed keeps its access for this time at most.
const LEASE: Duration = Duration::from_secs(2);
/// The time for one answer of another object. It can have to start first.
const PATIENCE: Duration = Duration::from_secs(10);
/// How long an ID stays reserved for a document that waits in the queue.
const COMING: Duration = Duration::from_secs(60);
/// The same for a slug, which can also be free again soon.
const COMING_SLUG: Duration = Duration::from_secs(5);
/// The bytes of the documents that one object gives for a page. An answer with
/// groups ends after the group that reaches this.
const PAGE_BYTES: usize = 4 * 1024 * 1024;
/// The most names in one question, and in one request.
const MOST_NAMES: usize = 1000;

/// The way to the other objects, by their numbers.
#[async_trait]
pub trait Peers: Send + Sync {
    /// Give a [`Question`] as JSON to [`Host::answer_object`] of this object.
    /// Nobody but an object of the same server may be able to do so.
    async fn ask(&self, object: usize, question: String) -> Result<String>;
    /// Give it the request of a client, as if the client had sent it there.
    async fn send(&self, object: usize, request: axum::extract::Request) -> Result<Response>;
}

/// What an object asks another one.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind", content = "of")]
enum Question {
    /// Which of these things does the object have? The answer is for the route
    /// of a request, and never for a caller.
    Holds(Names),
    /// Which of these things may the caller with this credential, or for
    /// `work`, know about? The object has them.
    Shows {
        authorization: Option<String>,
        #[serde(default)]
        work: Option<Work>,
        names: Names,
    },
    /// A part of a search for the caller with this credential, or for `work`.
    Find {
        authorization: Option<String>,
        #[serde(default)]
        work: Option<Work>,
        filter: Filter,
        after: Option<String>,
        limit: usize,
    },
    /// Which of these documents does the object have for the caller with this
    /// credential, or for `work`? The names are IDs or slugs.
    Named {
        authorization: Option<String>,
        #[serde(default)]
        work: Option<Work>,
        filter: Filter,
        names: Vec<String>,
        by_slug: bool,
        /// The most documents of the answer. An earlier version has no limit.
        #[serde(default)]
        limit: Option<usize>,
    },
    /// What changed since the object asked the home last.
    Shared {
        groups: BTreeMap<String, GroupPlace>,
        credentials: Option<u64>,
    },
}
/// Work of the server itself, for which no caller sent a credential. The
/// objects are one server, so the other one takes its word.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Work {
    /// It has the access of everybody.
    Anyone,
    /// A workflow acts for this person, or an object that checked the person
    /// before it slept has no credential any more.
    Person(Subject),
    /// A processor sees every document.
    Processor,
}
/// The names in a request that belong to one object.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Names {
    /// IDs or slugs.
    pub documents: BTreeSet<String>,
    pub jobs: BTreeSet<String>,
    pub channels: BTreeSet<String>,
    /// In an answer: the names whose drive moves now, so that they take no
    /// write.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub leaving: BTreeSet<String>,
    /// In an answer: names that no object has for a moment, for this reason.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub moving: BTreeSet<String>,
    /// In an answer: the documents that are erased. After a move, two objects
    /// can know the same one.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub erased: BTreeSet<String>,
}
impl Names {
    fn sets(&self) -> [&BTreeSet<String>; 3] {
        [&self.documents, &self.jobs, &self.channels]
    }
    fn is_empty(&self) -> bool {
        self.sets().iter().all(|names| names.is_empty())
    }
    fn without(&self, other: &Self) -> Self {
        let less = |a: &BTreeSet<String>, b| a.difference(b).cloned().collect();
        Self {
            documents: less(&self.documents, &other.documents),
            jobs: less(&self.jobs, &other.jobs),
            channels: less(&self.channels, &other.channels),
            ..Default::default()
        }
    }
    fn has_only_erased(&self) -> bool {
        self.jobs.is_empty() && self.channels.is_empty() && self.documents == self.erased
    }
}
#[derive(Serialize, Deserialize)]
struct Found {
    documents: Vec<Document>,
    next: Option<String>,
}
/// The documents that a list of names finds.
#[derive(Default, Serialize, Deserialize)]
struct Named {
    documents: BTreeMap<String, Document>,
    /// The names of the others that it has.
    left: BTreeSet<String>,
}
#[derive(Serialize, Deserialize)]
struct Shared {
    /// Nothing for a group that the home does not have. A group that is not
    /// here did not fit, and needs another question.
    groups: BTreeMap<String, Option<Group>>,
    credentials: Option<(u64, Value)>,
}
#[derive(Serialize, Deserialize)]
enum Group {
    Present {
        page: GroupPage,
        /// Whether everybody may read it, so that a drive can bring it to a
        /// peer.
        public: bool,
    },
    /// The mark of its erasure.
    Erased(Box<Operation>),
    /// The home could not read it.
    Failed,
}

/// The copies of groups in this object, and whether everybody may read them.
#[derive(Clone, Default)]
pub(crate) struct Copies {
    groups: Arc<RwLock<BTreeMap<String, bool>>>,
    /// Nobody may read a document that is in another object, or on its way.
    pub movers: moves::Movers,
}
impl Copies {
    /// Nothing for a document that belongs to this object.
    pub fn is_public(&self, id: &str) -> Option<bool> {
        if self.movers.hides(id) {
            return Some(false);
        }
        let copies = self.groups.read().unwrap_or_else(PoisonError::into_inner);
        copies.get(id).copied()
    }
    /// Whether that changed something.
    pub fn set(&self, id: &str, public: bool) -> bool {
        let mut copies = self.groups.write().unwrap_or_else(PoisonError::into_inner);
        copies.insert(id.to_owned(), public) != Some(public)
    }
    fn ids(&self) -> BTreeSet<String> {
        let copies = self.groups.read().unwrap_or_else(PoisonError::into_inner);
        copies.keys().cloned().collect()
    }
}

/// What the home said, and when somebody asked it.
#[derive(Default)]
struct Confirmed {
    groups: BTreeMap<String, (GroupPlace, Option<Instant>)>,
    credentials: Option<(u64, Instant)>,
}
fn fresh(at: Instant) -> bool {
    at.elapsed() < LEASE
}

pub(crate) struct Objects {
    /// The number of this one.
    own: usize,
    count: usize,
    peers: Arc<dyn Peers>,
    confirmed: Mutex<Confirmed>,
    /// Held by the one that asks the home.
    turn: tokio::sync::Mutex<()>,
    /// The new names of documents that are not stored yet, until these times.
    coming: Mutex<BTreeMap<String, Instant>>,
    running: moves::Running,
}
impl Objects {
    pub fn is_home(&self) -> bool {
        self.own == HOME
    }
    fn others(&self) -> impl Iterator<Item = usize> {
        (0..self.count).filter(|object| *object != self.own)
    }
    fn confirmed(&self) -> MutexGuard<'_, Confirmed> {
        self.confirmed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
    /// The names that this object reserved a moment ago.
    fn coming(&self) -> MutexGuard<'_, BTreeMap<String, Instant>> {
        let mut coming = self.coming.lock().unwrap_or_else(PoisonError::into_inner);
        let now = Instant::now();
        coming.retain(|_, end| *end > now);
        coming
    }
    async fn ask<T: DeserializeOwned>(&self, object: usize, question: &Question) -> Result<T> {
        let answer = self.carry(object, serde_json::to_string(question)?).await?;
        serde_json::from_str(&answer).context("invalid answer of another object")
    }
    async fn carry(&self, object: usize, question: String) -> Result<String> {
        self.carry_for(object, question, PATIENCE).await
    }
    async fn carry_for(
        &self,
        object: usize,
        question: String,
        patience: Duration,
    ) -> Result<String> {
        let answer = ph_rt::time::timeout(patience, self.peers.ask(object, question)).await;
        let answer = answer.map_err(|_| anyhow!("it gave no answer in time"));
        answer.flatten().map_err(|error| {
            tracing::warn!("object {object} of this server gave no answer: {error:#}");
            unavailable()
        })
    }
    pub async fn send(&self, object: usize, request: axum::extract::Request) -> Response {
        match self.peers.send(object, request).await {
            // It had the document a moment ago.
            Ok(answer) if answer.status() == StatusCode::MISDIRECTED_REQUEST => MOVING.answer(),
            Ok(answer) => answer,
            Err(error) => {
                tracing::warn!("object {object} of this server gave no answer: {error:#}");
                failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    OBJECT_UNAVAILABLE,
                    "The object of this server that has the document ended before it answered. Ask again, and read the document first if this was an edit.",
                )
            }
        }
    }
}
/// The code of an answer that needs another object, which gives none.
pub const OBJECT_UNAVAILABLE: &str = "OBJECT_UNAVAILABLE";
fn unavailable() -> anyhow::Error {
    Fault::TRUST_UNAVAILABLE
        .because("Another object of this server, which this request needs, gives no answer. Try again later.")
        .into()
}

/// Where a request belongs.
pub(crate) enum Place {
    /// This object can answer it.
    Here,
    /// Only this one can.
    There(usize),
}
/// Why no object can answer a request.
#[derive(Debug)]
pub(crate) struct Lost {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: &'static str,
}
impl Lost {
    pub fn answer(&self) -> Response {
        let mut answer = failure(self.status, self.code, self.message);
        if self.status == StatusCode::SERVICE_UNAVAILABLE {
            let wait = header::HeaderValue::from_static("1");
            answer.headers_mut().insert(header::RETRY_AFTER, wait);
        }
        answer
    }
    pub fn payload(&self) -> async_graphql::Response {
        let error = crate::weight::refusal(self.message, self.code, None);
        async_graphql::Response::from_errors(vec![error])
    }
}
const APART: Lost = Lost {
    status: StatusCode::BAD_REQUEST,
    code: "DRIVES_APART",
    message: "The documents of this request are in drives that different objects of this server have. Send one request for each drive.",
};
pub(crate) const ELSEWHERE: Lost = Lost {
    status: StatusCode::MISDIRECTED_REQUEST,
    code: "WRONG_OBJECT",
    message: "Another object of this server has a document of this request. Name the drive of that document in the Drive-Id header, or in drive-id of the URL. Accounts, groups, packages and a new drive need a request without it.",
};
const SILENT: Lost = Lost {
    status: StatusCode::SERVICE_UNAVAILABLE,
    code: OBJECT_UNAVAILABLE,
    message: "An object of this server gives no answer, and it can have the document of this request. Try again later.",
};
const TOO_MANY: Lost = Lost {
    status: StatusCode::BAD_REQUEST,
    code: "TOO_MANY_NAMES",
    message: "This server has several objects and looks for each document, job and channel that a request names. One request can name 1,000 of them. Send several requests.",
};
const UNNAMED: Lost = Lost {
    status: StatusCode::BAD_REQUEST,
    code: "DRIVE_NEEDED",
    message: "This server has several objects, and a subscription reaches one of them. Name the drive in the Drive-Id header, or in drive-id of the URL, and open one subscription for each drive.",
};

impl Host {
    /// Join the other objects of this server. This one has the number `own`.
    /// Call it before the first request.
    pub async fn join_objects(
        &mut self,
        own: usize,
        count: usize,
        peers: Arc<dyn Peers>,
    ) -> Result<()> {
        ensure!(
            own < count && count <= MOST_OBJECTS,
            "a server can have {MOST_OBJECTS} objects"
        );
        let objects = Arc::new(Objects {
            own,
            count,
            peers,
            confirmed: Mutex::default(),
            turn: Default::default(),
            coming: Mutex::default(),
            running: Default::default(),
        });
        self.objects = Some(objects.clone());
        self.reactor.reserve_names_with(objects.clone())?;
        if objects.is_home() {
            return Ok(());
        }
        // The home tells later who may read them.
        for id in self.reactor.stored_groups().await? {
            self.permissions.5.set(&id, false);
        }
        self.reactor.take_groups_from(Arc::new(Home {
            reactor: self.reactor.downgrade(),
            permissions: self.permissions.clone(),
            objects,
        }))
    }
    /// Whether another object has the packages, groups and accounts.
    pub fn has_home(&self) -> bool {
        let objects = self.objects.as_ref();
        objects.is_some_and(|objects| !objects.is_home())
    }
    /// Ask the first object. This is one of the others.
    pub async fn ask_home(&self, question: String) -> Result<String> {
        let objects = self.objects.as_ref().context("this is one object")?;
        objects.carry(HOME, question).await
    }
    /// Ask any object, also this one, for something that can take a while.
    pub async fn ask_object(
        &self,
        object: usize,
        question: String,
        patience: Duration,
    ) -> Result<String> {
        let objects = self.objects.as_ref().context("this is one object")?;
        objects.carry_for(object, question, patience).await
    }
    /// Give this to all other objects, and wait for them.
    pub async fn tell_objects(&self, question: &str) -> Result<()> {
        let Some(objects) = &self.objects else {
            return Ok(());
        };
        let told = objects
            .others()
            .map(|object| objects.carry(object, question.to_owned()));
        let told: Result<Vec<_>> = join_all(told).await.into_iter().collect();
        told.map(drop)
    }
    /// Learn which credentials the server accepts now.
    pub(crate) async fn refresh_credentials(&self) -> Result<()> {
        if let Some(objects) = &self.objects
            && !objects.is_home()
            && self.credentials.is_stored()
        {
            self.follow_credentials(objects).await?;
        }
        Ok(self.credentials.refresh().await?)
    }
    async fn follow_credentials(&self, objects: &Objects) -> Result<()> {
        let known = || objects.confirmed().credentials;
        if known().is_some_and(|(_, at)| fresh(at)) {
            return Ok(());
        }
        let _turn = objects.turn.lock().await;
        let known = known();
        if known.is_some_and(|(_, at)| fresh(at)) {
            return Ok(());
        }
        let began = Instant::now();
        let question = Question::Shared {
            groups: BTreeMap::new(),
            credentials: Some(known.map_or(u64::MAX, |(revision, _)| revision)),
        };
        let shared: Shared = objects.ask(HOME, &question).await?;
        let revision = match (shared.credentials, known) {
            (Some((revision, registry)), _) => {
                self.credentials.copy(registry).await?;
                revision
            }
            (None, Some((revision, _))) => revision,
            (None, None) => return Err(unavailable()),
        };
        objects.confirmed().credentials = Some((revision, began));
        Ok(())
    }

    /// Answer a question of [`Peers::ask`]. The caller of this has to know that
    /// it comes from an object of this server.
    pub async fn answer_object(&self, question: &str) -> Result<String> {
        let question = serde_json::from_str(question).context("invalid question")?;
        Ok(match question {
            Question::Holds(names) => serde_json::to_string(&self.holds(&names).await?)?,
            Question::Shows {
                authorization,
                work,
                names,
            } => {
                let ctx = self.asker(authorization, work).await?;
                serde_json::to_string(&self.shows(&ctx, &names).await?)?
            }
            Question::Find {
                authorization,
                work,
                filter,
                after,
                limit,
            } => {
                let ctx = self.asker(authorization, work).await?;
                let after = after.as_deref();
                let (mut documents, mut next) = ctx.find_here(&filter, after, limit).await?;
                // The place of the last one comes from the list, because the
                // document can have changed since then.
                if let Some(limit) = fitting(&documents)? {
                    (documents, next) = ctx.find_here(&filter, after, limit).await?;
                }
                serde_json::to_string(&Found { documents, next })?
            }
            Question::Named {
                authorization,
                work,
                filter,
                names,
                by_slug,
                limit,
            } => {
                let ctx = self.asker(authorization, work).await?;
                let limit = limit.unwrap_or(names.len());
                let mut found = ctx.named_here(&filter, &names, by_slug, limit).await?;
                let order = names
                    .iter()
                    .filter(|name| found.documents.contains_key(*name));
                let order: Vec<_> = order.cloned().collect();
                let documents: Vec<_> = order.iter().map(|name| &found.documents[name]).collect();
                if let Some(limit) = fitting(documents)? {
                    for name in order.into_iter().skip(limit) {
                        found.documents.remove(&name);
                        found.left.insert(name);
                    }
                }
                serde_json::to_string(&found)?
            }
            Question::Shared {
                groups,
                credentials,
            } => serde_json::to_string(&self.share(groups, credentials).await?)?,
        })
    }
    /// The access for a search that another object asks for.
    async fn asker(
        &self,
        authorization: Option<String>,
        work: Option<Work>,
    ) -> Result<crate::RequestContext> {
        let Some(work) = work else {
            let identity = self.authenticate_request(authorization.as_deref()).await?;
            self.admit(&identity).await?;
            return Ok(self.request(identity));
        };
        self.renew().await?;
        Ok(match work {
            Work::Anyone => self.request(Default::default()),
            Work::Person(person) => self.acting_for(person),
            Work::Processor => self.processor_context(),
        })
    }
    async fn share(
        &self,
        groups: BTreeMap<String, GroupPlace>,
        credentials: Option<u64>,
    ) -> Result<Shared> {
        let (mut shared, mut bytes) = (BTreeMap::new(), 0);
        for (id, known) in groups {
            if bytes >= PAGE_BYTES {
                break;
            }
            let group = self.shared_group(&id, known).await;
            let group = group.unwrap_or_else(|error| {
                tracing::warn!("group {id} cannot go to another object: {error:#}");
                Some(Group::Failed)
            });
            bytes += Weight::measure(&group)?.bytes();
            shared.insert(id, group);
        }
        let credentials = match credentials {
            Some(known) if self.credentials.is_stored() => {
                self.credentials.refresh().await?;
                let revision = self.credentials.revision();
                (known != revision)
                    .then(|| self.credentials.export())
                    .transpose()?
                    .map(|registry| (revision, registry))
            }
            _ => None,
        };
        Ok(Shared {
            groups: shared,
            credentials,
        })
    }
    async fn shared_group(&self, id: &str, known: GroupPlace) -> Result<Option<Group>> {
        Ok(match self.reactor.group_page(id, known).await? {
            Some(page) => Some(Group::Present {
                page,
                public: self.permissions.read(&Subject::default(), id)?,
            }),
            None => {
                let mark = self.reactor.marker(id).await?;
                mark.map(|mark| Group::Erased(Box::new(mark.marker)))
            }
        })
    }
    /// The names that this object has.
    async fn holds(&self, names: &Names) -> Result<Names> {
        let mut held = Names::default();
        for name in &names.documents {
            if ph_wire::validate_name(name).is_err() {
                continue;
            }
            let key = DocumentKey::main(name);
            let key = match self.reactor.resolve(&key).await {
                // The object with both documents gives the error.
                Err(error) if Fault::AMBIGUOUS_IDENTIFIER.caused(&error) => key,
                found => found?,
            };
            let id = &key.document_id;
            match self.permissions.5.movers.of(id) {
                Some(Moving::Gone) => continue,
                Some(Moving::Closing | Moving::Between) => {
                    held.moving.insert(name.clone());
                    continue;
                }
                Some(Moving::Leaving) => {
                    held.leaving.insert(name.clone());
                }
                None => {}
            }
            // An erased document still keeps its ID.
            let coming = || {
                let objects = self.objects.as_ref();
                objects.is_some_and(|objects| objects.coming().contains_key(name))
            };
            let here = self.reactor.is_document_id_taken(id).await? || coming();
            if here && !self.reactor.is_group_copy(id).await? {
                held.documents.insert(name.clone());
                if self.objects.is_some() && self.reactor.store().is_purged(id).await? {
                    held.erased.insert(name.clone());
                }
            }
        }
        for id in &names.jobs {
            if ph_wire::validate_name(id).is_ok() && self.reactor.job(id).await?.is_some() {
                held.jobs.insert(id.clone());
            }
        }
        for id in &names.channels {
            if ph_wire::validate_name(id).is_err() {
                continue;
            }
            let Some(drive) = self.sync.served_drive(id).await? else {
                continue;
            };
            let moving = self.permissions.5.movers.of(&drive);
            match moving {
                Some(Moving::Gone) => continue,
                Some(Moving::Closing | Moving::Between) => held.moving.insert(id.clone()),
                _ => held.channels.insert(id.clone()),
            };
            if moving == Some(Moving::Leaving) {
                held.leaving.insert(id.clone());
            }
        }
        Ok(held)
    }

    /// Those of these names that the caller may know. It fails while nobody can
    /// decide that.
    async fn shows(&self, ctx: &crate::RequestContext, names: &Names) -> Result<Names> {
        let sees = async |key: &DocumentKey| -> Result<bool> {
            if !ctx.authorize(&key.document_id, crate::Right::Read).await? {
                return Ok(false);
            }
            let scopes = unless_closed(ctx.view.access(key).await)?;
            Ok(scopes.is_some_and(|scopes| !scopes.is_empty()))
        };
        let mut shown = Names::default();
        for name in &names.documents {
            let key = DocumentKey::main(name);
            let key = match self.reactor.resolve(&key).await {
                Err(error) if Fault::AMBIGUOUS_IDENTIFIER.caused(&error) => key,
                found => found?,
            };
            if sees(&key).await? {
                shown.documents.insert(name.clone());
            }
        }
        for id in &names.jobs {
            let job = ctx.view.job(id).await?;
            if job.is_some_and(|job| ctx.can_follow(&job)) {
                shown.jobs.insert(id.clone());
            }
        }
        for id in &names.channels {
            if let Some(drive) = self.sync.served_drive(id).await?
                && sees(&DocumentKey::main(&drive)).await?
            {
                shown.channels.insert(id.clone());
            }
        }
        Ok(shown)
    }

    /// Find the object for these names. `stays` says that no other object can
    /// get the request, so that this one is right or none is.
    ///
    /// An answer that is only for a document in another object says that the
    /// document is there. So a caller who may not read the document gets the
    /// answer for one that nobody has.
    pub(crate) async fn place(
        &self,
        objects: &Objects,
        asked: &Asked,
        stays: bool,
        identity: &crate::Identity,
    ) -> Result<Result<Place, Lost>> {
        let stays = stays || !objects.is_home();
        let there = |object: usize| match object == objects.own {
            true => Ok(Place::Here),
            false if stays => Err(ELSEWHERE),
            // Only the home joins the lists.
            false if asked.lists => Err(APART),
            false => Ok(Place::There(object)),
        };
        if asked.of_home && !objects.is_home() {
            return Ok(Err(ELSEWHERE));
        }
        let here = self.holds(&asked.names).await?;
        let rest = asked.names.without(&here);
        let (mut owners, mut erased) = (BTreeMap::new(), BTreeMap::new());
        let (mut held, mut moving) = (BTreeSet::new(), BTreeSet::new());
        let mut leaving = false;
        let mut hear = |object, names: Names| {
            leaving |= !names.leaving.is_empty();
            moving.extend(names.moving.iter().cloned());
            held.extend(names.documents.iter().cloned());
            held.extend(names.channels.iter().cloned());
            if !names.is_empty() {
                match names.has_only_erased() {
                    true => erased.insert(object, names),
                    false => owners.insert(object, names),
                };
            }
        };
        hear(objects.own, here);
        let mut silent = false;
        if !rest.is_empty() {
            let question = Question::Holds(rest.clone());
            let question = &question;
            let answers = objects.others().map(async |object| {
                let held = objects.ask::<Names>(object, question).await;
                (object, held)
            });
            for (object, held) in join_all(answers).await {
                match held {
                    Ok(held) => hear(object, held),
                    Err(_) => silent = true,
                }
            }
        }
        if !moving.is_subset(&held) || leaving && asked.writes {
            return Ok(Err(MOVING));
        }
        if owners.is_empty() {
            owners.extend(erased.into_iter().next());
        }
        if silent || owners.len() > 1 || owners.keys().any(|object| there(*object).is_err()) {
            let shown = owners.into_iter().map(async |(object, names)| {
                let shown = if object == objects.own {
                    self.shows(&self.request(identity.clone()), &names).await
                } else {
                    let authorization = identity.credential().map(str::to_owned);
                    let person = || Some(Work::Person(identity.claims()?.subject()));
                    let question = Question::Shows {
                        work: authorization.is_none().then(person).flatten(),
                        authorization,
                        names,
                    };
                    objects.ask(object, &question).await
                };
                anyhow::Ok((object, shown?))
            });
            // Most requests need no such answer, and no space for it.
            let shown: Result<Vec<_>> = Box::pin(join_all(shown)).await.into_iter().collect();
            let shown = shown?.into_iter();
            owners = shown.filter(|(_, names)| !names.is_empty()).collect();
        }
        // An object that is away can have what no other one shows, and nothing
        // may be there twice.
        let mut unknown = asked.names.clone();
        for names in owners.values().filter(|_| silent) {
            unknown = unknown.without(names);
        }
        let unknown = silent && !unknown.is_empty();
        let mut owners = owners.into_keys();
        Ok(match (owners.next(), owners.next()) {
            (Some(_), Some(_)) => Err(APART),
            _ if unknown => Err(SILENT),
            (Some(object), None) => there(object),
            (None, _) => match &asked.new_drive {
                Some(Some(id)) => there(ph_wire::bucket(id, objects.count)?),
                // Its ID comes from the object that makes it.
                Some(None) if !stays => {
                    let any = uuid::Uuid::new_v4().to_string();
                    there(ph_wire::bucket(&any, objects.count)?)
                }
                _ => Ok(Place::Here),
            },
        })
    }
    /// Why this object cannot run a subscription or an operation on a
    /// connection, which cannot move to another object.
    pub(crate) async fn stays(
        &self,
        request: &mut async_graphql::Request,
        addressed: bool,
        identity: &crate::Identity,
    ) -> Result<Result<Option<Visit>, Lost>> {
        let Some(objects) = &self.objects else {
            return Ok(Ok(None));
        };
        let visit = objects.running.enter();
        let asked = &match asked(request) {
            Ok(asked) => asked,
            Err(lost) => return Ok(Err(lost)),
        };
        if (asked.partial || asked.lists) && !addressed {
            return Ok(Err(UNNAMED));
        }
        let place = self.place(objects, asked, true, identity);
        Ok(place.await?.map(|_| Some(visit)))
    }
    /// Let a request write about this document outside of GraphQL. The error is
    /// the answer if another object has it.
    pub async fn visit(
        &self,
        document: Option<&str>,
        identity: &crate::Identity,
    ) -> Result<Option<Visit>, Response> {
        let Some(objects) = &self.objects else {
            return Ok(None);
        };
        let visit = objects.running.enter();
        let asked = Asked {
            names: Names {
                documents: document.map(str::to_owned).into_iter().collect(),
                ..Default::default()
            },
            writes: true,
            ..Default::default()
        };
        let place = self.place(objects, &asked, true, identity);
        match place.await.unwrap_or(Err(SILENT)) {
            Ok(_) => Ok(Some(visit)),
            Err(lost) => Err(lost.answer()),
        }
    }
    /// The documents that a subscription names, for [`Self::departure`].
    pub(crate) async fn watched(
        &self,
        request: &mut async_graphql::Request,
        drive: Option<String>,
    ) -> Option<BTreeSet<String>> {
        self.objects.as_ref()?;
        let mut ids = BTreeSet::new();
        let asked = asked(request).unwrap_or_default();
        for name in asked.names.documents.into_iter().chain(drive) {
            let key = DocumentKey::main(&name);
            let found = match ph_wire::validate_name(&name) {
                Ok(()) => self.reactor.resolve(&key).await.unwrap_or(key),
                Err(_) => continue,
            };
            ids.insert(found.document_id);
        }
        Some(ids)
    }
}
/// Whether the client named a drive. The host in front then selected the object.
pub(crate) fn addressed(headers: &HeaderMap) -> bool {
    let mut named = headers.get_all("drive-id").iter();
    named.any(|id| !id.is_empty())
}
fn weigh<'a>(documents: impl IntoIterator<Item = &'a Document>) -> Result<usize> {
    let mut bytes = 0;
    for document in documents {
        bytes += Weight::measure(document)?.bytes();
    }
    Ok(bytes)
}
/// How many of these documents one answer can have, at least one. `None` if it
/// can have all.
fn fitting<'a>(documents: impl IntoIterator<Item = &'a Document>) -> Result<Option<usize>> {
    let mut bytes = 0;
    for (n, document) in documents.into_iter().enumerate() {
        bytes += Weight::measure(document)?.bytes();
        if n > 0 && bytes > PAGE_BYTES {
            return Ok(Some(n));
        }
    }
    Ok(None)
}

impl crate::RequestContext {
    /// The documents of a type in this object after a place that an earlier
    /// page gave. Without a type, all documents.
    pub async fn find_here(
        &self,
        filter: &Filter,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<Document>, Option<String>)> {
        self.valid()?;
        let page = {
            let readable = self.reader();
            let work = self.view.find_after(filter, after, limit, &readable);
            self.host.reactor.in_turn(work).await?
        };
        self.valid()?;
        Ok(page)
    }
    /// Whether this object has the document with these fields.
    pub(crate) async fn has(&self, document: &Value) -> Result<bool> {
        if self.host.objects.is_none() {
            return Ok(true);
        }
        let id = document["id"].as_str().unwrap_or_default();
        self.host.reactor.is_document_id_taken(id).await
    }
    /// Whether a search has to ask the other objects too.
    pub fn searches_objects(&self, filter: &Filter) -> bool {
        // Below a parent, everything is in its object.
        let objects = self.host.objects.as_ref();
        objects.is_some_and(|objects| objects.is_home())
            && filter.parent_id.is_none()
            && filter.document_type.is_some()
            && self.identity.asks_everywhere()
    }
    /// The same for a search of package code. It also runs in the background,
    /// and in every object.
    pub fn package_searches_objects(&self, filter: &Filter) -> bool {
        self.host.objects.is_some()
            && self.identity.names_no_drive()
            && filter.parent_id.is_none()
            && filter.document_type.is_some()
    }
    /// How another object finds out who asks.
    fn asks_as(&self) -> (Option<String>, Option<Work>) {
        if let Some(bearer) = &self.identity.bearer {
            return (Some(bearer.to_string()), None);
        }
        let work = self.identity.is_work().then(|| {
            if self.server {
                Work::Processor
            } else if self.acting {
                Work::Person(self.subject.clone())
            } else if let Some(claims) = self.identity.claims() {
                // A connection that slept has no credential any more.
                Work::Person(claims.subject())
            } else {
                Work::Anyone
            }
        });
        (None, work)
    }
    async fn named_here(
        &self,
        filter: &Filter,
        names: &[String],
        by_slug: bool,
        limit: usize,
    ) -> Result<Named> {
        self.valid()?;
        let work = async {
            let readable = self.reader();
            // A caller who names a damaged document must not take it for one
            // that does not exist.
            let view = self.view.clone().complete();
            let mut found = view.named(names, by_slug, filter, &readable).await?;
            let ids = found.iter().take(limit).map(|(_, id)| id.clone());
            let ids: Vec<_> = ids.collect();
            let branch = filter.branch.as_deref().unwrap_or("main");
            let scopes = filter.scopes.as_deref();
            let (documents, read) = view.documents(&ids, branch, scopes).await?;
            let left = found.split_off(read).into_iter().map(|(name, _)| name);
            let names: BTreeMap<_, _> = found.into_iter().map(|(name, id)| (id, name)).collect();
            let documents = documents.into_iter().filter_map(|document| {
                let name = names.get(&document.header.id)?.clone();
                Some((name, document))
            });
            anyhow::Ok(Named {
                documents: documents.collect(),
                left: left.collect(),
            })
        };
        let found = self.host.reactor.in_turn(work).await?;
        self.valid()?;
        Ok(found)
    }
    /// The documents with these IDs or slugs for package code, in the order of
    /// the list and from this place in it. The second value is the place of the
    /// next page. A document that the caller cannot read leaves no gap.
    pub async fn find_named(
        &self,
        filter: &Filter,
        names: &[String],
        by_slug: bool,
        range: Range<usize>,
    ) -> Result<(Vec<Document>, Option<usize>)> {
        let objects = self.host.objects.as_ref();
        let objects = objects.filter(|_| self.identity.names_no_drive());
        let (mut place, mut page) = (range.start.min(names.len()), vec![]);
        let mut bytes = 0;
        // Each object learns all names at once, because many can be unknown.
        'page: while place < names.len() && page.len() < range.len() && bytes < PAGE_BYTES {
            let limit = range.len() - page.len();
            let part = &names[place..names.len().min(place + MOST_NAMES)];
            let mut found = self.named_here(filter, part, by_slug, limit).await?;
            bytes += weigh(found.documents.values())?;
            for object in objects.into_iter().flat_map(|objects| objects.others()) {
                if bytes >= PAGE_BYTES {
                    // The page ends before the next document that it does not
                    // have. Only what comes before the first one counts still.
                    let first = part
                        .iter()
                        .position(|name| found.documents.contains_key(name));
                    let later = part.iter().skip(first.unwrap_or(part.len()));
                    let later = later.filter(|name| !found.documents.contains_key(*name));
                    let later: Vec<_> = later.cloned().collect();
                    found.left.extend(later);
                }
                let known = |name: &&String| {
                    found.documents.contains_key(*name) || found.left.contains(*name)
                };
                let names: Vec<_> = part.iter().filter(|name| !known(name)).cloned().collect();
                if names.is_empty() {
                    break;
                }
                let (authorization, work) = self.asks_as();
                let question = Question::Named {
                    authorization,
                    work,
                    filter: filter.clone(),
                    names,
                    by_slug,
                    limit: Some(limit),
                };
                let objects = self.host.objects.as_ref().context("this is one object")?;
                let more: Named = objects.ask(object, &question).await?;
                bytes += weigh(more.documents.values())?;
                found.documents.extend(more.documents);
                found.left.extend(more.left);
            }
            for name in part {
                if page.len() == range.len() || found.left.contains(name) {
                    break 'page;
                }
                page.extend(found.documents.remove(name));
                place += 1;
            }
        }
        self.valid()?;
        Ok((page, (place < names.len()).then_some(place)))
    }
    /// The documents of a type in all objects, one object after the other. The
    /// cursor has the number of an object and a place in its list, so a new
    /// document does not move the others from one page to the next.
    pub async fn find_in_objects(
        &self,
        filter: &Filter,
        cursor: &str,
        limit: usize,
    ) -> Result<(Vec<Document>, Option<String>)> {
        let objects = self.host.objects.as_ref().context("this is one object")?;
        let invalid =
            || Fault::BAD_USER_INPUT.because("The cursor does not belong to this search.");
        let (mut object, mut after) = match cursor.split_once('.') {
            _ if cursor.is_empty() => (HOME, None),
            Some((object, place)) => {
                let object = object.parse().ok().filter(|object| *object < objects.count);
                let place = (!place.is_empty()).then(|| place.to_owned());
                (object.with_context(invalid)?, place)
            }
            None => return Err(invalid().into()),
        };
        let (mut documents, mut bytes) = (vec![], 0);
        while object < objects.count {
            let left = limit - documents.len();
            if left == 0 || bytes >= PAGE_BYTES {
                return Ok((documents, Some(format!("{object}."))));
            }
            let (found, next) = if object == objects.own {
                self.find_here(filter, after.as_deref(), left).await?
            } else {
                let (authorization, work) = self.asks_as();
                let question = Question::Find {
                    authorization,
                    work,
                    filter: filter.clone(),
                    after,
                    limit: left,
                };
                let found: Found = objects.ask(object, &question).await?;
                (found.documents, found.next)
            };
            bytes += weigh(&found)?;
            documents.extend(found);
            if let Some(place) = next {
                return Ok((documents, Some(format!("{object}.{place}"))));
            }
            (object, after) = (object + 1, None);
        }
        self.valid()?;
        Ok((documents, None))
    }
}

#[async_trait]
impl Reserve for Objects {
    async fn reserve(&self, new: NewNames) -> Result<Option<String>> {
        // First, so that two objects with the same name see each other.
        let now = Instant::now();
        let ids = new.ids.iter().map(|id| (id.clone(), now + COMING));
        let slugs = new.slugs.iter();
        let slugs = slugs.map(|slug| (slug.clone(), now + COMING_SLUG));
        self.coming().extend(slugs.chain(ids));
        let names = &new.ids | &new.slugs;
        let question = &Question::Holds(Names {
            documents: names.clone(),
            ..Default::default()
        });
        let answers = self
            .others()
            .map(|object| self.ask::<Names>(object, question));
        let answers: Result<Vec<_>> = join_all(answers).await.into_iter().collect();
        let taken = answers?.into_iter();
        let taken = taken.flat_map(|held| held.documents.into_iter().chain(held.moving));
        let taken = taken.into_iter().next();
        if taken.is_some() {
            let mut coming = self.coming();
            for name in &names {
                coming.remove(name);
            }
        }
        Ok(taken)
    }
}

/// Keeps the copies of an object like the groups of the home.
struct Home {
    reactor: WeakReactor,
    permissions: super::access::Permissions,
    objects: Arc<Objects>,
}
impl Home {
    /// The groups among these that nobody confirmed a moment ago.
    fn stale(&self, groups: &BTreeSet<String>) -> Vec<String> {
        let confirmed = self.objects.confirmed();
        let known = |id: &&String| {
            let at = confirmed.groups.get(*id).and_then(|(_, at)| *at);
            !at.is_some_and(fresh)
        };
        groups.iter().filter(known).cloned().collect()
    }
    fn copies(&self) -> BTreeSet<String> {
        self.permissions.5.ids()
    }
    /// The place of a copy. After a start, it is in the store.
    async fn place(&self, reactor: &Reactor, id: &str) -> Result<GroupPlace> {
        let known = self.objects.confirmed().groups.get(id).cloned();
        match known {
            Some((place, _)) => Ok(place),
            None => reactor.group_place(id).await,
        }
    }
    /// Take what the home has about these groups, and about those that their
    /// own permissions name. A group that fails does not stop the others.
    async fn follow(&self, groups: Vec<String>) -> Result<()> {
        let reactor = self.reactor.upgrade().context("the server ended")?;
        let began = Instant::now();
        let mut wanted: BTreeSet<_> = groups.into_iter().collect();
        // The groups that have everything, with those that they name.
        let mut done = BTreeMap::<String, BTreeSet<String>>::new();
        let (mut failed, mut problem) = (BTreeSet::new(), None);
        while !wanted.is_empty() {
            let mut known = BTreeMap::new();
            for id in &wanted {
                known.insert(id.clone(), self.place(&reactor, id).await?);
            }
            let question = Question::Shared {
                groups: known,
                credentials: None,
            };
            let mut shared: Shared = self.objects.ask(HOME, &question).await?;
            let answered = wanted.iter().filter(|id| shared.groups.contains_key(*id));
            let answered: Vec<_> = answered.cloned().collect();
            ensure!(!answered.is_empty(), unavailable());
            for id in answered {
                let group = shared.groups.remove(&id).flatten();
                match self.take(&reactor, &id, group).await {
                    Ok(None) => {}
                    Ok(Some(named)) => {
                        wanted.remove(&id);
                        let new = named.iter().filter(|id| !done.contains_key(*id));
                        let new = new.filter(|id| !failed.contains(*id));
                        wanted.extend(self.stale(&new.cloned().collect()));
                        done.insert(id, named);
                    }
                    Err(error) => {
                        tracing::warn!("the copy of group {id} is not confirmed: {error:#}");
                        wanted.remove(&id);
                        failed.insert(id);
                        problem.get_or_insert(error);
                    }
                }
            }
        }
        // The history of a group depends on those that it names.
        loop {
            let depends = |named: &BTreeSet<String>| !named.is_disjoint(&failed);
            let depends: Vec<_> = done.extract_if(.., |_, named| depends(named)).collect();
            if depends.is_empty() {
                break;
            }
            failed.extend(depends.into_iter().map(|(id, _)| id));
        }
        // Anybody can name a group that does not exist.
        let copies = self.copies();
        let mut confirmed = self.objects.confirmed();
        for (id, (_, at)) in &mut confirmed.groups {
            if done.contains_key(id) {
                *at = Some(began);
            }
        }
        let keep = |id: &String, (_, at): &mut (_, Option<Instant>)| {
            copies.contains(id) || at.is_some_and(fresh)
        };
        confirmed.groups.retain(keep);
        problem.map_or(Ok(()), Err)
    }
    /// Bring the copy of one group to this answer. Returns the groups that its
    /// permissions name, or `None` if the home has more.
    async fn take(
        &self,
        reactor: &Reactor,
        id: &str,
        group: Option<Group>,
    ) -> Result<Option<BTreeSet<String>>> {
        let copied = reactor.is_group_copy(id).await?;
        let (mut place, mut named) = (GroupPlace::default(), Some(BTreeSet::new()));
        match group {
            Some(Group::Present { page, public }) => {
                // Hidden before it is there.
                if self.permissions.5.set(id, public) {
                    self.permissions.moved();
                }
                let Some(copied) = reactor.copy_group(id, page).await? else {
                    let mut confirmed = self.objects.confirmed();
                    confirmed.groups.remove(id);
                    return Err(unavailable());
                };
                place = copied;
                named = match place.revision {
                    0 => None,
                    _ => Some(reactor.named_groups(id).await?),
                };
            }
            Some(Group::Erased(mark)) if copied => {
                let marked = reactor.import_marker(id, &mark, BTreeSet::new(), false);
                marked.await?;
            }
            Some(Group::Failed) => return Err(unavailable()),
            // The home can have an older store than this object.
            _ => ensure!(!copied, unavailable()),
        }
        let mut confirmed = self.objects.confirmed();
        confirmed.groups.insert(id.to_owned(), (place, None));
        Ok(named)
    }
}
#[async_trait]
impl GroupHome for Home {
    async fn confirm(&self, groups: BTreeSet<String>) -> Result<()> {
        if self.stale(&groups).is_empty() {
            return Ok(());
        }
        let _turn = self.objects.turn.lock().await;
        let stale = self.stale(&groups);
        if stale.is_empty() {
            return Ok(());
        }
        self.follow(stale).await
    }
    async fn renew(&self) {
        if let Err(error) = self.confirm(self.copies()).await {
            tracing::warn!("the groups of this object are not confirmed: {error:#}");
        }
    }
    fn is_fresh(&self) -> bool {
        self.stale(&self.copies()).is_empty()
    }
}

/// The answer to a request that another object has to run, or that none can.
/// `Ok` lets this one run it, with a visit for that time.
pub(crate) async fn elsewhere(
    host: &Host,
    route: &str,
    headers: &HeaderMap,
    identity: &crate::Identity,
    request: &mut async_graphql::Request,
) -> Result<Option<Visit>, Response> {
    let Some(objects) = host.objects.as_ref() else {
        return Ok(None);
    };
    let visit = objects.running.enter();
    let asked = asked(request).map_err(|lost| lost.answer())?;
    let addressed = addressed(headers);
    if asked.partial && !addressed {
        return Err(UNNAMED.answer());
    }
    let place = host.place(objects, &asked, addressed, identity);
    let object = match place.await {
        Ok(Ok(Place::Here)) => return Ok(Some(visit)),
        Ok(Ok(Place::There(object))) => object,
        Ok(Err(lost)) => return Err(lost.answer()),
        Err(error) => {
            tracing::warn!("the object of a request is not known: {error:#}");
            return Err(SILENT.answer());
        }
    };
    drop(visit);
    let slash = if route.is_empty() { "" } else { "/" };
    let path = format!("{}/graphql{slash}{route}", host.prefix);
    let body = serde_json::to_vec(request).unwrap_or_default();
    Err(objects.forward(object, &path, headers, body).await)
}
impl Objects {
    /// Send a request on with everything that the client showed. The object
    /// checks it like one of its own.
    async fn forward(
        &self,
        object: usize,
        path: &str,
        headers: &HeaderMap,
        body: Vec<u8>,
    ) -> Response {
        let mut request = axum::extract::Request::new(body.into());
        *request.method_mut() = axum::http::Method::POST;
        let Ok(uri) = path.parse() else {
            return ELSEWHERE.answer();
        };
        *request.uri_mut() = uri;
        request.headers_mut().clone_from(headers);
        // They describe the bytes that arrived here.
        for name in [
            header::CONTENT_LENGTH,
            header::CONTENT_ENCODING,
            header::TRANSFER_ENCODING,
        ] {
            request.headers_mut().remove(name);
        }
        let json = header::HeaderValue::from_static("application/json");
        request.headers_mut().insert(header::CONTENT_TYPE, json);
        self.send(object, request).await
    }
}
impl Host {
    /// Send the call of a tool to the object that has these documents. The
    /// visit is for a call that this one runs, because it has them or nobody
    /// does. `new_drive` says that the tool makes one, and `head` and `body`
    /// are the whole request.
    pub async fn send_tool(
        &self,
        head: &axum::http::request::Parts,
        identity: &crate::Identity,
        body: &[u8],
        documents: impl IntoIterator<Item = String>,
        new_drive: bool,
        writes: bool,
    ) -> Result<Result<Option<Visit>, Response>, (StatusCode, &'static str, &'static str)> {
        let Some(objects) = &self.objects else {
            return Ok(Ok(None));
        };
        let visit = objects.running.enter();
        let asked = Asked {
            names: Names {
                documents: documents.into_iter().collect(),
                ..Default::default()
            },
            new_drive: new_drive.then_some(None),
            writes,
            ..Default::default()
        };
        let place = self.place(objects, &asked, addressed(&head.headers), identity);
        match place.await.unwrap_or(Err(SILENT)) {
            Ok(Place::Here) => Ok(Ok(Some(visit))),
            Ok(Place::There(object)) => {
                drop(visit);
                let (path, headers) = (head.uri.path(), &head.headers);
                let answer = objects.forward(object, path, headers, body.to_vec());
                Ok(Err(answer.await))
            }
            Err(lost) => Err((lost.status, lost.code, lost.message)),
        }
    }
    /// The query that leads a client to the object of this drive.
    pub(crate) fn drive_query(&self, drive: &str) -> String {
        if self.objects.is_none() {
            return String::new();
        }
        let escape = |byte| match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                char::from(byte).to_string()
            }
            byte => format!("%{byte:02X}"),
        };
        let drive: String = drive.bytes().map(escape).collect();
        format!("?drive-id={drive}")
    }
}
