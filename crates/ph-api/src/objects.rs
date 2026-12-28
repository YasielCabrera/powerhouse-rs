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
    Document, DocumentKey, Filter, GroupHome, GroupPage, GroupPlace, NewNames, Reserve, Subject,
    WeakReactor,
};
use ph_rt::time::Instant;
use ph_sync::Access as _;
use ph_wire::{Fault, Operation, Weight};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock},
    time::Duration,
};

mod names;
pub(crate) use names::{Asked, asked};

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
/// The bytes of the documents that one object gives for a page.
const PAGE_BYTES: usize = 4 * 1024 * 1024;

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
    /// A part of a search for the caller with this credential.
    Find {
        authorization: Option<String>,
        filter: Filter,
        after: Option<String>,
        limit: usize,
    },
    /// What changed since the object asked the home last.
    Shared {
        groups: BTreeMap<String, GroupPlace>,
        credentials: Option<u64>,
    },
}
/// The names in a request that belong to one object.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Names {
    /// IDs or slugs.
    pub documents: BTreeSet<String>,
    pub jobs: BTreeSet<String>,
    pub channels: BTreeSet<String>,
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
        }
    }
}
#[derive(Serialize, Deserialize)]
struct Found {
    documents: Vec<Document>,
    next: Option<String>,
}
#[derive(Serialize, Deserialize)]
struct Shared {
    /// Nothing for a group that the home does not have.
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
}

/// The copies of groups in this object, and whether everybody may read them.
#[derive(Clone, Default)]
pub(crate) struct Copies(Arc<RwLock<BTreeMap<String, bool>>>);
impl Copies {
    /// Nothing for a document that is no copy.
    pub fn is_public(&self, id: &str) -> Option<bool> {
        let copies = self.0.read().unwrap_or_else(PoisonError::into_inner);
        copies.get(id).copied()
    }
    /// Whether that changed something.
    pub fn set(&self, id: &str, public: bool) -> bool {
        let mut copies = self.0.write().unwrap_or_else(PoisonError::into_inner);
        copies.insert(id.to_owned(), public) != Some(public)
    }
    fn ids(&self) -> BTreeSet<String> {
        let copies = self.0.read().unwrap_or_else(PoisonError::into_inner);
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
        let answer = ph_rt::time::timeout(PATIENCE, self.peers.ask(object, question)).await;
        let answer = answer.map_err(|_| anyhow!("it gave no answer in time"));
        answer.flatten().map_err(|error| {
            tracing::warn!("object {object} of this server gave no answer: {error:#}");
            unavailable()
        })
    }
    pub async fn send(&self, object: usize, request: axum::extract::Request) -> Response {
        match self.peers.send(object, request).await {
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
            Question::Find {
                authorization,
                filter,
                after,
                limit,
            } => {
                let identity = self.authenticate_request(authorization.as_deref()).await?;
                self.admit(&identity).await?;
                let ctx = self.request(identity);
                let after = after.as_deref();
                let (mut documents, mut next) = ctx.find_here(&filter, after, limit).await?;
                // The place of the last one comes from the list, because the
                // document can have changed since then.
                if let Some(limit) = fitting(&documents)? {
                    (documents, next) = ctx.find_here(&filter, after, limit).await?;
                }
                serde_json::to_string(&Found { documents, next })?
            }
            Question::Shared {
                groups,
                credentials,
            } => serde_json::to_string(&self.share(groups, credentials).await?)?,
        })
    }
    async fn share(
        &self,
        groups: BTreeMap<String, GroupPlace>,
        credentials: Option<u64>,
    ) -> Result<Shared> {
        let mut shared = BTreeMap::new();
        for (id, known) in groups {
            let group = match self.reactor.group_page(&id, known).await? {
                Some(page) => Some(Group::Present {
                    page,
                    public: self.permissions.read(&Subject::default(), &id),
                }),
                None => {
                    let mark = self.reactor.marker(&id).await?;
                    mark.map(|mark| Group::Erased(Box::new(mark.marker)))
                }
            };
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
    /// The names that this object has.
    async fn holds(&self, names: &Names) -> Result<Names> {
        let mut held = Names::default();
        for name in &names.documents {
            if ph_wire::validate_name(name).is_err() {
                continue;
            }
            let key = self.reactor.resolve(&DocumentKey::main(name)).await?;
            let id = &key.document_id;
            // An erased document still keeps its ID.
            let coming = || {
                let objects = self.objects.as_ref();
                objects.is_some_and(|objects| objects.coming().contains_key(name))
            };
            let here = self.reactor.is_document_id_taken(id).await? || coming();
            if here && !self.reactor.is_group_copy(id).await? {
                held.documents.insert(name.clone());
            }
        }
        for id in &names.jobs {
            if ph_wire::validate_name(id).is_ok() && self.reactor.job(id).await?.is_some() {
                held.jobs.insert(id.clone());
            }
        }
        for id in &names.channels {
            if ph_wire::validate_name(id).is_ok() && self.sync.serves(id).await? {
                held.channels.insert(id.clone());
            }
        }
        Ok(held)
    }

    /// Find the object for these names. `addressed` says that the caller named
    /// a drive, so that this object is the right one or none is.
    pub(crate) async fn place(
        &self,
        objects: &Objects,
        asked: &Asked,
        addressed: bool,
    ) -> Result<Result<Place, Lost>> {
        let there = |object: usize| match object == objects.own {
            true => Ok(Place::Here),
            false if addressed || !objects.is_home() => Err(ELSEWHERE),
            false => Ok(Place::There(object)),
        };
        if asked.of_home && !objects.is_home() {
            return Ok(Err(ELSEWHERE));
        }
        let here = self.holds(&asked.names).await?;
        let rest = asked.names.without(&here);
        let mut owners = BTreeSet::new();
        owners.extend((!here.is_empty()).then_some(objects.own));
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
                    Ok(held) => owners.extend((!held.is_empty()).then_some(object)),
                    Err(_) => silent = true,
                }
            }
        }
        let mut owners = owners.into_iter();
        Ok(match (owners.next(), owners.next()) {
            (Some(_), Some(_)) => Err(APART),
            (Some(object), None) => there(object),
            // An object that is away can have it, and nothing may be there twice.
            (None, _) if silent => Err(SILENT),
            (None, _) => match &asked.new_drive {
                Some(Some(id)) => there(ph_wire::bucket(id, objects.count)?),
                // Its ID comes from the object that makes it.
                Some(None) if !addressed && objects.is_home() => {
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
    ) -> Result<Option<Lost>> {
        let Some(objects) = &self.objects else {
            return Ok(None);
        };
        let asked = &asked(request);
        if (asked.partial || asked.lists) && !addressed {
            return Ok(Some(UNNAMED));
        }
        Ok(match self.place(objects, asked, addressed).await? {
            Ok(Place::Here) => None,
            Ok(Place::There(_)) => Some(ELSEWHERE),
            Err(lost) => Some(lost),
        })
    }
}
/// Whether the client named a drive. The host in front then selected the object.
pub(crate) fn addressed(headers: &HeaderMap) -> bool {
    let mut named = headers.get_all("drive-id").iter();
    named.any(|id| !id.is_empty())
}
/// How many of these documents one answer can have, at least one. `None` if it
/// can have all.
fn fitting(documents: &[Document]) -> Result<Option<usize>> {
    let mut bytes = 0;
    for (n, document) in documents.iter().enumerate() {
        bytes += Weight::measure(document)?.bytes();
        if n > 0 && bytes > PAGE_BYTES {
            return Ok(Some(n));
        }
    }
    Ok(None)
}

impl crate::RequestContext {
    async fn find_here(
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
        let mut documents = vec![];
        while object < objects.count {
            let left = limit - documents.len();
            if left == 0 {
                return Ok((documents, Some(format!("{object}."))));
            }
            let (found, next) = if object == objects.own {
                self.find_here(filter, after.as_deref(), left).await?
            } else {
                let bearer = self.identity.bearer.as_ref();
                let question = Question::Find {
                    authorization: bearer.map(|bearer| bearer.to_string()),
                    filter: filter.clone(),
                    after,
                    limit: left,
                };
                let found: Found = objects.ask(object, &question).await?;
                (found.documents, found.next)
            };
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
        let taken = answers?.into_iter().flat_map(|held| held.documents).next();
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
    /// Take what the home has about these groups, and about those that their
    /// own permissions name.
    async fn follow(&self, groups: Vec<String>) -> Result<()> {
        let reactor = self.reactor.upgrade().context("the server ended")?;
        let began = Instant::now();
        let mut wanted: BTreeSet<_> = groups.into_iter().collect();
        let mut done = BTreeSet::new();
        while !wanted.is_empty() {
            let known = {
                let confirmed = self.objects.confirmed();
                let place = |id: &String| {
                    confirmed
                        .groups
                        .get(id)
                        .map_or_else(Default::default, |v| v.0)
                };
                wanted.iter().map(|id| (id.clone(), place(id))).collect()
            };
            let question = Question::Shared {
                groups: known,
                credentials: None,
            };
            let mut shared: Shared = self.objects.ask(HOME, &question).await?;
            for id in std::mem::take(&mut wanted) {
                let group = shared.groups.remove(&id).with_context(unavailable)?;
                let mut place = GroupPlace::default();
                let copied = reactor.is_group_copy(&id).await?;
                if let Some(Group::Present { page, public }) = group {
                    place = page.place;
                    // Hidden before it is there.
                    if self.permissions.5.set(&id, public) {
                        self.permissions.moved();
                    }
                    reactor.copy_group(&id, page).await?;
                    let named = reactor.named_groups(&id).await?;
                    let new = named.into_iter().filter(|id| !done.contains(id));
                    wanted.extend(self.stale(&new.collect()));
                    if place.revision == 0 {
                        wanted.insert(id.clone());
                    }
                } else if let (Some(Group::Erased(mark)), true) = (&group, copied) {
                    let marked = reactor.import_marker(&id, mark, BTreeSet::new());
                    marked.await?;
                } else {
                    // The home can have an older store than this object.
                    ensure!(!copied, unavailable());
                }
                let at = (!wanted.contains(&id)).then_some(began);
                if at.is_some() {
                    done.insert(id.clone());
                    wanted.remove(&id);
                }
                let mut confirmed = self.objects.confirmed();
                confirmed.groups.insert(id, (place, at));
            }
        }
        // Anybody can name a group that does not exist.
        let copies = self.copies();
        let mut confirmed = self.objects.confirmed();
        let keep = |id: &String, (_, at): &mut (_, Option<Instant>)| {
            copies.contains(id) || at.is_some_and(fresh)
        };
        confirmed.groups.retain(keep);
        Ok(())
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
/// `None` lets this one run it.
pub(crate) async fn elsewhere(
    host: &Host,
    route: &str,
    headers: &HeaderMap,
    request: &mut async_graphql::Request,
) -> Option<Response> {
    let objects = host.objects.as_ref()?;
    let asked = asked(request);
    let addressed = addressed(headers);
    if asked.partial && !addressed {
        return Some(UNNAMED.answer());
    }
    let object = match host.place(objects, &asked, addressed).await {
        Ok(Ok(Place::Here)) => return None,
        // Only the home joins the lists.
        Ok(Ok(Place::There(_))) if asked.lists => return Some(APART.answer()),
        Ok(Ok(Place::There(object))) => object,
        Ok(Err(lost)) => return Some(lost.answer()),
        Err(error) => {
            tracing::warn!("the object of a request is not known: {error:#}");
            return Some(SILENT.answer());
        }
    };
    let slash = if route.is_empty() { "" } else { "/" };
    let path = format!("{}/graphql{slash}{route}", host.prefix);
    let body = serde_json::to_vec(request).unwrap_or_default();
    Some(objects.forward(object, &path, headers, body).await)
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
    /// Send the call of a tool to the object that has these documents. `None`
    /// if this one has them or if nobody does. `new_drive` says that the tool
    /// makes one, and `body` is the whole request.
    pub async fn send_tool(
        &self,
        path: &str,
        headers: &HeaderMap,
        body: &[u8],
        documents: impl IntoIterator<Item = String>,
        new_drive: bool,
    ) -> Result<Option<Response>, (StatusCode, &'static str, &'static str)> {
        let Some(objects) = &self.objects else {
            return Ok(None);
        };
        let asked = Asked {
            names: Names {
                documents: documents.into_iter().collect(),
                ..Default::default()
            },
            new_drive: new_drive.then_some(None),
            ..Default::default()
        };
        let place = self.place(objects, &asked, addressed(headers)).await;
        match place.unwrap_or(Err(SILENT)) {
            Ok(Place::Here) => Ok(None),
            Ok(Place::There(object)) => {
                let answer = objects.forward(object, path, headers, body.to_vec());
                Ok(Some(answer.await))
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
