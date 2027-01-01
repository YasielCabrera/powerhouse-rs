use crate::Kept;
use anyhow::{Context, Result, ensure};
use futures::stream::BoxStream;
use ph_identity::{
    Authorization, AuthorizationPolicy, Claims, Credentials, IdentityError, PermissionLevel,
    TokenRules,
};
use ph_reactor::{
    Action, Admission, Audience, Changed, Document, DocumentKey, PURGED, PurgeRecord, Reactor,
    Subject, Unanswered, View, Window, WriteHandle,
};
use ph_rt::time::{SystemTime, UNIX_EPOCH};
use ph_store::{Commit, Share, StoreError};
use ph_sync::{Access, AccessVersion, SyncManager};
use ph_wire::Fault;
use serde_json::json;
use std::net::IpAddr;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use zeroize::Zeroizing;
mod caller;
mod creation;
mod follow;
mod moves;
mod rows;
mod stored;
pub use caller::Right;
pub use creation::Copy;
pub(crate) use creation::{Link, New, check_complete};
use stored::{POLICY, Reach, Stored};

/// A narrow request-scoped service for package hosts. Implementations must
/// check their own access policy and reject mutations in read-only calls.
#[async_trait::async_trait]
pub trait PackageService: Send + Sync + 'static {
    async fn call(
        &self,
        ctx: &RequestContext,
        method: &str,
        input: serde_json::Value,
        write: bool,
    ) -> Result<serde_json::Value>;
    /// Its changes from now on, if packages can watch them.
    fn changes(&self) -> Option<BoxStream<'static, Change>> {
        None
    }
}
/// A change that a package service reports to the packages.
#[derive(Clone, Debug)]
pub enum Change {
    At {
        path: String,
        /// Names the process that made the change and already knows it.
        origin: Option<String>,
    },
    /// There were more changes than the reader could take.
    Missed,
}
/// Without an answer of the sign-in service, a credential is not wrong.
fn unanswered(error: IdentityError) -> anyhow::Error {
    match error {
        IdentityError::Unavailable => anyhow::Error::from(error).context(Fault::TRUST_UNAVAILABLE),
        error => error.into(),
    }
}
fn seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
#[derive(Clone, Default)]
pub struct Identity {
    pub(crate) claims: Option<Claims>,
    remote: Option<ph_identity::RemoteGrant>,
    /// What the caller showed, for the other objects of this server. Each of
    /// them checks it again.
    pub(crate) bearer: Option<Arc<Zeroizing<String>>>,
    asks: Asks,
}
/// Which objects of the server a search asks.
#[derive(Clone, Copy, Default, PartialEq)]
enum Asks {
    /// Nobody made a request. Only the code of a package asks all of them.
    #[default]
    Work,
    /// A request that names no drive asks all of them.
    Everywhere,
    /// A request that names a drive is only for the object of the drive.
    OneObject,
}
impl Identity {
    pub fn subject(&self) -> Subject {
        self.claims
            .as_ref()
            .map(Claims::subject)
            .unwrap_or_default()
    }
    pub fn claims(&self) -> Option<&Claims> {
        self.claims.as_ref()
    }
    /// The credential, for the other objects of this server.
    pub(crate) fn credential(&self) -> Option<&str> {
        self.bearer.as_deref().map(|bearer| bearer.as_str())
    }
    pub(crate) fn asks_everywhere(&self) -> bool {
        self.asks == Asks::Everywhere
    }
    /// No request came with it.
    pub(crate) fn is_work(&self) -> bool {
        self.asks == Asks::Work
    }
    /// The same as `asks_everywhere` for the code of a package, which can also
    /// work in the background.
    pub(crate) fn names_no_drive(&self) -> bool {
        self.asks != Asks::OneObject
    }
    /// Let the lists of this caller go through all objects of the server,
    /// unless its request names a drive.
    pub fn for_request(mut self, headers: &axum::http::HeaderMap) -> Self {
        self.asks = match crate::objects::addressed(headers) {
            true => Asks::OneObject,
            false => Asks::Everywhere,
        };
        self
    }
}
/// New documents whose owner is not stored yet. Nobody may see them.
#[derive(Default)]
struct Hidden {
    /// This process makes them.
    here: std::collections::BTreeSet<String>,
    /// They are in the store, and another process made them.
    elsewhere: std::collections::BTreeSet<String>,
    /// This process makes them for one that ended.
    left: std::collections::BTreeSet<String>,
}
impl Hidden {
    fn contains(&self, id: &str) -> bool {
        [&self.here, &self.elsewhere, &self.left]
            .iter()
            .any(|ids| ids.contains(id))
    }
}
#[derive(Clone)]
pub(crate) struct Permissions(
    Arc<RwLock<Authorization>>,
    Arc<RwLock<Hidden>>,
    Option<ph_reactor::ParentIndex>,
    /// The documents that the first two changed for. It moves with each change.
    Arc<Mutex<Changed>>,
    /// The permissions of the documents, if the first part has only the
    /// settings.
    Option<Arc<rows::Rows>>,
    pub(crate) crate::objects::Copies,
);
type Links = std::collections::BTreeMap<String, std::collections::BTreeSet<String>>;
impl Permissions {
    fn changed(&self) -> MutexGuard<'_, Changed> {
        self.3.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn write<T>(lock: &RwLock<T>) -> Result<RwLockWriteGuard<'_, T>> {
        let guard = lock.write();
        guard.map_err(|_| anyhow::anyhow!("authorization unavailable"))
    }
    /// The version moves while the lock is held. A reader that saw the new
    /// version waits for the lock, so it also decides with the new rules.
    fn edit(&self, ids: &[&str]) -> Result<RwLockWriteGuard<'_, Authorization>> {
        let guard = Self::write(&self.0)?;
        let mut changed = self.changed();
        ids.iter().for_each(|id| changed.note(id));
        Ok(guard)
    }
    fn hidden(&self) -> Result<RwLockReadGuard<'_, Hidden>> {
        let guard = self.1.read();
        guard.map_err(|_| anyhow::anyhow!("authorization unavailable"))
    }
    /// Hide or show these documents.
    fn edit_hidden<T: AsRef<str>>(
        &self,
        ids: impl IntoIterator<Item = T>,
    ) -> Result<RwLockWriteGuard<'_, Hidden>> {
        let guard = Self::write(&self.1)?;
        let mut changed = self.changed();
        ids.into_iter().for_each(|id| changed.note(id.as_ref()));
        Ok(guard)
    }
    /// The copies of groups changed.
    pub(crate) fn moved(&self) {
        self.changed().doubt();
    }
    fn ready(&self, id: &str) -> bool {
        self.1.read().is_ok_and(|hidden| !hidden.contains(id))
    }
}
/// The rules, and the permissions and links of a document and its ancestors.
fn part(auth: &Authorization, links: Option<&Links>, id: &str) -> (Authorization, Option<Links>) {
    let (mut rules, mut above) = (auth.rules(), Links::new());
    let (mut todo, mut done) = (vec![id], std::collections::BTreeSet::new());
    while let Some(next) = todo.pop() {
        if !done.insert(next) {
            continue;
        }
        let row = auth.permissions(next);
        rules.set_permissions(next, row.cloned());
        let parents = match links {
            Some(links) => links.get(next),
            None => row.map(|row| &row.parents),
        };
        if let Some(parents) = parents {
            above.insert(next.into(), parents.clone());
            todo.extend(parents.iter().map(String::as_str));
        }
    }
    (rules, links.map(|_| above))
}
impl Permissions {
    /// Replace everything after a read of the store or a change of the settings.
    fn install(&self, next: Authorization) -> Result<()> {
        let mut live = Self::write(&self.0)?;
        self.changed().doubt();
        *live = match &self.4 {
            Some(rows) => {
                rows.clear()?;
                next.rules()
            }
            None => next,
        };
        Ok(())
    }
    /// The administrators or other settings changed, but no document did.
    fn configure(&self, next: &Authorization) -> Result<()> {
        let mut live = Self::write(&self.0)?;
        self.changed().doubt();
        live.configure(next);
        Ok(())
    }
    /// The store has a change of one document.
    fn set(&self, id: &str, row: Option<ph_identity::DocumentPermissions>) -> Result<()> {
        let mut live = self.edit(&[id])?;
        let row = match &self.4 {
            Some(rows) => {
                rows.set(id, row)?;
                None
            }
            None => row,
        };
        live.set_permissions(id, row);
        Ok(())
    }
    /// The permissions of this document alone, whatever its parents are.
    fn of<T>(&self, id: &str, read: impl FnOnce(&Authorization) -> T) -> Result<T> {
        let auth = self.0.read().map_err(caller::unavailable)?;
        Ok(match &self.4 {
            Some(rows) => read(&rows.with(&auth, &[id].into())?),
            None => read(&auth),
        })
    }
    /// Decide about a document with the permissions of it and its ancestors.
    /// `None` while a commit changes its parents.
    fn judge(
        &self,
        id: &str,
        user: Option<&str>,
        decision: impl FnOnce(&Authorization, Option<&Links>) -> bool,
    ) -> Result<Option<bool>> {
        let auth = self.0.read().map_err(caller::unavailable)?;
        let index = self.2.as_ref();
        // The parents change nothing for an administrator.
        let Some(index) = index.filter(|_| !auth.is_supreme_admin(user)) else {
            return Ok(Some(decision(&auth, None)));
        };
        let Some(rows) = &self.4 else {
            return index.decide(id, |parents| decision(&auth, Some(parents)));
        };
        loop {
            let version = index.version()?;
            let mut links = None;
            index.decide(id, |found| {
                links = Some(found.clone());
                true
            })?;
            let Some(links) = links else {
                return Ok(None);
            };
            let parents = links.values().flatten().map(String::as_str);
            let found = rows.with(&auth, &parents.chain([id]).collect())?;
            // The links and the permissions must belong to the same moment.
            if index.version()? == version {
                return Ok(Some(decision(&found, Some(&links))));
            }
        }
    }
    fn decide(
        &self,
        id: &str,
        user: Option<&str>,
        decision: impl FnOnce(&Authorization, Option<&Links>) -> bool,
    ) -> Result<bool> {
        if !self.ready(id) || self.5.is_public(id).is_some() {
            return Ok(false);
        }
        self.judge(id, user, decision)?.ok_or_else(caller::changing)
    }
    /// Like `read`, for a caller and not for a peer: the copy of a group is no
    /// document of this server.
    fn shows(&self, actor: &Subject, id: &str) -> bool {
        self.5.is_public(id).is_none() && allows(id, self.read(actor, id))
    }
    /// Who may read this document. `None` if everybody may.
    fn audience(&self, id: &str) -> Option<Audience> {
        if self.shows(&Subject::default(), id) {
            return None;
        }
        let mut kept = None;
        if self.5.is_public(id).is_none() && self.knows(id) && self.ready(id) {
            let judged = self.judge(id, None, |auth, links| {
                kept = Some(part(auth, links, id));
                true
            });
            if let Err(error) = judged {
                report(id, &error);
            }
        }
        let id = id.to_owned();
        Some(Audience::new(move |actor| {
            let user = actor.address.as_deref();
            let read = PermissionLevel::Read;
            kept.as_ref()
                .is_some_and(|(auth, links)| auth.access_via(&id, user, read, links.as_ref()))
        }))
    }
    /// Whether this server can decide about the document, see
    /// [`ph_reactor::ParentIndex::knows`].
    fn knows(&self, id: &str) -> bool {
        self.2.as_ref().is_none_or(|index| index.knows(id))
    }
    fn has_admins(&self) -> Result<bool> {
        self.0
            .read()
            .map(|guard| !guard.admins().is_empty())
            .map_err(|_| anyhow::anyhow!("authorization unavailable"))
    }
    fn snapshot(&self) -> Result<Authorization> {
        self.0
            .read()
            .map(|guard| guard.clone())
            .map_err(|_| anyhow::anyhow!("authorization unavailable"))
    }
}
/// The answer for somebody who only has to know who gets in now.
pub(crate) fn allows(id: &str, answer: Result<bool>) -> bool {
    answer.unwrap_or_else(|error| {
        report(id, &error);
        false
    })
}
/// The log has each damaged record once, and a commit soon ends.
fn report(id: &str, error: &anyhow::Error) {
    let changing = error.downcast_ref().is_some_and(StoreError::is_conflict);
    if !changing && ph_sdk::reactor::damage(error).is_none() {
        tracing::error!("nobody can use {id} now: {error:#}");
    }
}
impl Access for Permissions {
    fn version(&self) -> Option<u64> {
        // Both only move up, so each change of one of them moves the sum.
        self.versions().map(|now| now.rules + now.links)
    }
    fn versions(&self) -> Option<AccessVersion> {
        let links = match &self.2 {
            Some(index) => index.version().ok()?,
            None => 0,
        };
        let rules = self.changed().now();
        Some(AccessVersion { rules, links })
    }
    fn changed(&self, since: AccessVersion, has: &dyn Fn(&str) -> bool) -> bool {
        let rights = {
            let changed = Permissions::changed(self);
            let ids = changed.since(since.rules);
            ids.map(|ids| ids.map(str::to_owned).collect::<Vec<_>>())
        };
        match (rights, &self.2) {
            (None, _) => true,
            // Without links nobody passes a right on.
            (Some(rights), None) => rights.iter().any(|id| has(id)),
            (Some(rights), Some(index)) => index.touches(since.links, &rights, has).unwrap_or(true),
        }
    }
    fn read(&self, actor: &Subject, id: &str) -> Result<bool> {
        if let Some(public) = self.5.is_public(id) {
            return Ok(public);
        }
        if !self.knows(id) {
            return Ok(false);
        }
        let user = actor.address.as_deref();
        self.decide(id, user, |auth, parents| {
            auth.access_via(id, user, PermissionLevel::Read, parents)
        })
    }
    fn write(&self, actor: &Subject, id: &str, op: &str) -> Result<bool> {
        let user = actor.address.as_deref();
        self.decide(id, user, |auth, parents| {
            auth.can_mutate_via(id, op, user, parents)
        })
    }
    fn can_link(&self, actor: &Subject, id: &str, inherits: bool) -> Result<bool> {
        let needed = if inherits {
            PermissionLevel::Write
        } else {
            PermissionLevel::Read
        };
        let user = actor.address.as_deref();
        self.decide(id, user, |auth, parents| {
            auth.access_via(id, user, needed, parents)
        })
    }
}

/// What the last start required of callers before any document permission.
#[derive(Default, PartialEq, serde::Serialize, serde::Deserialize)]
struct Callers {
    identified: bool,
    licensed: bool,
}
const CALLERS: &str = "callers";
/// The permissions of the documents that an earlier version erased are gone.
const ERASED: &str = "erased";

/// Change the stored grants of a server that does not run. The settings of its
/// last start stay, so that the next start notices when it opens documents.
/// `settings` are for a store that no server has used yet. `update` tells
/// whether it changed anything.
pub async fn edit_stored_permissions(
    reactor: &Reactor,
    settings: Authorization,
    update: impl FnOnce(&mut Authorization) -> bool,
) -> Result<()> {
    let store = reactor.store();
    let stored = Stored::read(store.as_ref(), Reach::All).await?;
    let mut current = stored.permissions(&settings);
    if !update(&mut current) {
        return Ok(());
    }
    let mut commit = Commit::default();
    stored.save(store.as_ref(), &current, &mut commit).await?;
    store.commit(commit).await?;
    Ok(())
}

/// Let the erasures of this reactor also remove the stored permissions, for a
/// program that writes to the store of a server that does not run. Like
/// [`edit_stored_permissions`], this keeps the settings of the last start.
pub async fn guard_stored_permissions(reactor: &Reactor, settings: Authorization) -> Result<()> {
    let host = Host::new(reactor.clone(), settings, Credentials::default());
    reactor.load_parents().await?;
    host.reload_permissions().await
}

/// Where a host records the account that claimed it.
#[derive(Clone, Debug)]
pub struct OwnerClaim {
    pub records: ph_identity::Records,
    /// The address that the host listens on. A claim needs a loopback address.
    pub bound: IpAddr,
}

/// Something that an operator has to know now, in one line.
pub type Notice =
    Arc<dyn Fn() -> futures::future::BoxFuture<'static, Option<String>> + Send + Sync>;

/// Common state for request, subscription and attachment authorization.
#[derive(Clone)]
pub struct Host {
    services: std::collections::BTreeMap<String, Arc<dyn PackageService>>,
    pub reactor: Reactor,
    pub sync: SyncManager,
    pub credentials: Credentials,
    pub authority: Option<ph_identity::Authority>,
    /// Which bearer tokens every route accepts.
    pub tokens: TokenRules,
    pub require_authenticated: bool,
    /// Exact HTTP GraphQL paths, including any mount prefix.
    pub auth_exempt_paths: std::collections::BTreeSet<String>,
    pub access_gate: Option<Arc<dyn crate::gate::AccessGate>>,
    /// Accept settings that open documents which the stored settings protect.
    /// Only an operator's explicit choice for this start may set it.
    pub confirm_open: bool,
    /// The first verified caller becomes the administrator of a host that has
    /// none. Only for a host that nobody else can reach before its owner.
    pub owner_claim: Option<OwnerClaim>,
    /// Shared, because each copy of a token takes the one lock that all copies have.
    pub shutdown: Arc<ph_sdk::CancellationToken>,
    pub prefix: String,
    /// Another address for the sync of the same documents, without a slash at
    /// its end. Drive links name it.
    pub sync_url: Option<String>,
    pub trust: crate::Trust,
    pub limits: Arc<crate::Limits>,
    /// Where bodies go that are too large for the memory of a small host.
    pub large: Option<crate::Large>,
    /// Ends a query or mutation on a WebSocket or an event stream. The HTTP
    /// server applies the same time to ordinary requests itself.
    pub request_timeout: Option<std::time::Duration>,
    /// A host that opens its connections itself tells this when a credential of
    /// an open one can have ended, and after it began connections again. All of
    /// them then check theirs. A native server does this each second.
    pub recheck: ph_rt::duty::Changes,
    pub(crate) callers: crate::limits::Callers,
    /// For the values of all requests, on a host without `large`.
    room: Arc<std::sync::OnceLock<crate::Room>>,
    /// The same for the values of all answers.
    answers: Arc<std::sync::OnceLock<crate::http::room::Answers>>,
    subscriptions: crate::limits::Subscriptions,
    /// For creations, which go on without their callers. Their jobs need another
    /// place for the commit, so these are not the ones of the Reactor.
    creating: ph_reactor::Detached,
    /// The subgraphs of packages that this server runs without.
    pub omitted: crate::Omitted,
    /// More lines for `/ready`. It answers 200 with them.
    pub notice: Option<Notice>,
    /// The processors that have much to catch up.
    pub behind: crate::Behind,
    pub(crate) permissions: Permissions,
    policy_lock: Arc<tokio::sync::Mutex<()>>,
    /// The other objects, if several of them are this server.
    pub(crate) objects: Option<Arc<crate::objects::Objects>>,
}
impl Host {
    /// The room for the values of all requests. On a small host it counts them
    /// before they arrive here.
    pub(crate) fn room(&self) -> Option<&crate::Room> {
        let own = || crate::Room::with_callers(self.limits.parsed());
        self.large.is_none().then(|| self.room.get_or_init(own))
    }
    /// The place of one more answer to this caller.
    pub(crate) fn answer(&self, caller: &str) -> crate::Answer {
        if let Some(large) = &self.large {
            return crate::Answer::new(large.room.clone());
        }
        // As much as all requests, and one answer as much as those of a caller.
        let size = self.limits.parsed();
        let answers = || crate::http::room::Answers::new(size);
        let answers = self.answers.get_or_init(answers).clone();
        crate::Answer::of(caller, answers, size / 2)
    }
    pub fn open(reactor: Reactor) -> Self {
        Self::new(
            reactor,
            Authorization::new(AuthorizationPolicy::Open, [], false),
            Credentials::default(),
        )
    }
    pub fn new(reactor: Reactor, authorization: Authorization, credentials: Credentials) -> Self {
        let links = (authorization.policy() == AuthorizationPolicy::DocumentPermissions)
            .then(|| reactor.parent_index());
        let permissions = Permissions(
            Arc::new(RwLock::new(authorization)),
            Default::default(),
            links,
            Default::default(),
            rows::Rows::new(&reactor).map(Arc::new),
            Default::default(),
        );
        let host = Self {
            credentials,
            ..Self::with(reactor, permissions, Arc::default())
        };
        host.guard();
        host
    }
    fn with(
        reactor: Reactor,
        permissions: Permissions,
        policy_lock: Arc<tokio::sync::Mutex<()>>,
    ) -> Self {
        let sync = SyncManager::new(reactor.clone()).with_access(Arc::new(permissions.clone()));
        Self {
            creating: ph_reactor::Detached::new(reactor.config().max_job_bytes),
            reactor,
            services: Default::default(),
            sync,
            credentials: Credentials::default(),
            authority: None,
            tokens: TokenRules::default(),
            require_authenticated: false,
            auth_exempt_paths: Default::default(),
            access_gate: None,
            confirm_open: false,
            owner_claim: None,
            shutdown: Arc::default(),
            prefix: String::new(),
            sync_url: None,
            trust: Default::default(),
            limits: Default::default(),
            large: None,
            request_timeout: None,
            recheck: Default::default(),
            callers: Default::default(),
            room: Default::default(),
            answers: Default::default(),
            subscriptions: Default::default(),
            omitted: Default::default(),
            notice: None,
            behind: Default::default(),
            permissions,
            policy_lock,
            objects: None,
        }
    }
    pub fn audience(mut self, audience: impl Into<String>) -> Self {
        self.tokens.audience = Some(audience.into());
        self
    }
    pub fn provide(&mut self, name: &str, service: impl PackageService) -> Result<()> {
        ensure!(
            !name.is_empty() && !self.services.contains_key(name),
            "invalid or duplicate package service"
        );
        self.services.insert(name.into(), Arc::new(service));
        Ok(())
    }
    /// The changes of a package service from now on.
    pub fn changes(&self, service: &str) -> Option<BoxStream<'static, Change>> {
        self.services.get(service)?.changes()
    }
    /// Whether this server stores the drive, also when no caller may read it.
    /// Only a decision about the right server may use this.
    pub async fn holds_drive(&self, id: &str) -> Result<bool> {
        if id.contains('.') || ph_wire::validate_name(id).is_err() {
            return Ok(false);
        }
        match self.permissions.5.movers.of(id) {
            Some(crate::Moving::Gone) => return Ok(false),
            // The answer to the request itself says so.
            Some(_) => return Ok(true),
            None => {}
        }
        let kind = self.reactor.stored_type(&DocumentKey::main(id)).await?;
        Ok(kind.is_some_and(|kind| crate::drives::is_drive(&kind)))
    }
    /// Local-only convenience. A remote authority never falls through
    /// to the local grant file when it is unavailable or denies a key.
    ///
    /// Credentials in a store come from memory here. `authenticate_request`
    /// also sees what another process changed.
    pub fn authenticate(&self, header: Option<&str>) -> Result<Identity> {
        ensure!(
            header.is_none() || self.authority.is_none(),
            "remote identity requires authenticate_request"
        );
        Ok(Identity {
            claims: self
                .credentials
                .authenticate_optional(header, seconds(), &self.tokens)?,
            remote: None,
            bearer: None,
            asks: Asks::Work,
        })
    }
    pub fn websocket_identity(&self, params: &serde_json::Value) -> Result<Identity> {
        self.authenticate(ph_identity::websocket_authorization(params)?)
    }
    pub async fn authenticate_request(&self, header: Option<&str>) -> Result<Identity> {
        let mut identity = self.identify(header).await?;
        if self.objects.is_some() {
            identity.bearer = header.map(|header| Arc::new(header.to_owned().into()));
        }
        Ok(identity)
    }
    async fn identify(&self, header: Option<&str>) -> Result<Identity> {
        if let (Some(authority), Some(header)) = (&self.authority, header) {
            let known = authority.authenticate(header, seconds(), &self.tokens);
            let (claims, remote) = known.await.map_err(unanswered)?;
            Ok(Identity {
                claims: Some(claims),
                remote: Some(remote),
                bearer: None,
                asks: Asks::Work,
            })
        } else {
            if header.is_some() {
                self.refresh_credentials().await?;
            }
            self.authenticate(header)
        }
    }
    /// The identity of claims that this server accepted before it lost its
    /// memory. Nothing here proves them, so call [`Host::admit`] before the
    /// client gets anything.
    pub(crate) fn resumed(&self, claims: Option<Claims>) -> Result<Identity> {
        let remote = match (&self.authority, &claims) {
            (Some(authority), Some(claims)) => Some(authority.resume(claims).map_err(unanswered)?),
            _ => None,
        };
        Ok(Identity {
            claims,
            remote,
            bearer: None,
            asks: Asks::Work,
        })
    }
    /// Moves when a credential or the permissions change here. Another server
    /// that decides about credentials does not move it.
    pub fn access_version(&self) -> (u64, u64) {
        let remote = self.authority.as_ref().map_or(0, |known| known.revision());
        let version = self.permission_version().unwrap_or(u64::MAX);
        (self.credentials.revision() + remote, version)
    }
    pub async fn invalidate_credential(
        &self,
        address: &str,
        chain_id: Option<u64>,
        app: Option<&str>,
    ) -> Result<usize> {
        match &self.authority {
            Some(authority) => Ok(authority.invalidate(address, chain_id, app).await?),
            None => {
                let edit = |c: &Credentials| c.invalidate(address, chain_id, app);
                Ok(self.credentials.change(edit).await?)
            }
        }
    }
    fn current(&self, identity: &Identity) -> Result<bool> {
        let Some(claims) = identity.claims() else {
            return Ok(true);
        };
        match (&self.authority, &identity.remote) {
            (Some(authority), Some(grant)) => {
                ensure!(!grant.is_unknown(), Fault::TRUST_UNAVAILABLE);
                Ok(grant.is_current(authority, claims, seconds()))
            }
            (None, None) => Ok(self.credentials.is_authorized(claims, seconds())?),
            _ => Ok(false),
        }
    }
    pub fn requires_identity(&self) -> bool {
        self.require_authenticated || self.access_gate.is_some()
    }
    /// Authenticate the bearer first. Admission additionally checks an
    /// operator's caller requirement and the currently configured gate.
    pub async fn admit(&self, identity: &Identity) -> Result<()> {
        if identity.claims().is_none() {
            self.renew().await?;
            return self.admit_now(identity).await;
        }
        // All checks of an account share locks. A connection can leave the check
        // of a subscription without a poll while it waits for a second one, so
        // the owner of a lock must be a task of its own.
        let (host, identity) = (self.clone(), identity.clone());
        let check = async move {
            let known = async {
                if identity.remote.is_none() {
                    host.refresh_credentials().await?;
                }
                Ok(())
            };
            futures::future::try_join(host.reactor.renew(), known).await?;
            host.admit_now(&identity).await
        };
        ph_rt::spawn(Share::now().hold(check)).await?
    }
    /// The same for a caller that just asked the store for changes.
    async fn admit_now(&self, identity: &Identity) -> Result<()> {
        let Some(c) = identity.claims() else {
            ensure!(!self.requires_identity(), Fault::UNAUTHENTICATED);
            return Ok(());
        };
        if let (Some(authority), Some(grant)) = (&self.authority, &identity.remote) {
            let known = grant.refresh(authority, c, seconds()).await;
            known.map_err(unanswered)?;
        }
        ensure!(self.current(identity)?, Fault::UNAUTHENTICATED);
        if let Some(gate) = &self.access_gate {
            let account = c.address.to_ascii_lowercase();
            let admin = self
                .permissions
                .0
                .read()
                .is_ok_and(|a| a.admins().contains(&account));
            ensure!(
                admin || gate.check(&account).await.allowed,
                crate::gate::NO_LICENCE
            );
            ensure!(self.current(identity)?, Fault::UNAUTHENTICATED);
        }
        if let Some(claim) = &self.owner_claim
            && !self.permissions.has_admins()?
        {
            self.claim(claim, c).await?;
        }
        Ok(())
    }
    /// Learn what other servers with the same store changed about who may do
    /// what. A route that calls [`Host::admit`] needs no call of its own.
    pub async fn renew(&self) -> Result<()> {
        if self.reactor.store().shared().is_none() && !self.reactor.copies_groups() {
            return Ok(());
        }
        // It takes locks too, see `admit`.
        let reactor = self.reactor.clone();
        let renewal = async move { reactor.renew().await };
        ph_rt::spawn(Share::needed().hold(renewal)).await?
    }
    /// The record comes first and is durable at once, so an owner that one
    /// request saw is still the owner after a crash.
    async fn claim(&self, claim: &OwnerClaim, caller: &Claims) -> Result<()> {
        let _lock = self.policy_lock.lock().await;
        let mut next = self.permissions.snapshot()?;
        if next.can_be_claimed(claim.bound)? {
            let owner = claim.records.claim_owner(caller).await?;
            if next.accept_owner(owner, caller) {
                tracing::warn!(
                    administrators = ?next.admins(),
                    "the first verified account is now the administrator of this server. {} records it",
                    claim.records.owner_place()
                );
            }
        }
        self.permissions.configure(&next)
    }
    pub(crate) async fn admit_graphql(
        &self,
        identity: &Identity,
        route: &str,
        suffix: &str,
    ) -> Result<()> {
        if self.is_exempt(identity, route, suffix) {
            return self.renew().await;
        }
        self.admit(identity).await
    }
    /// `authenticate_request` and `admit_graphql` in one, for a request that
    /// starts now. It asks the store for all changes at the same time. The inner
    /// error is about the identity.
    pub(crate) async fn admit_request(
        &self,
        header: Option<&str>,
        route: &str,
        suffix: &str,
    ) -> Result<Result<Identity>> {
        let asked = futures::future::join(self.authenticate_request(header), self.renew());
        let (identity, renewed) = asked.await;
        let identity = match identity {
            Ok(identity) => identity,
            Err(error) => return Ok(Err(error)),
        };
        renewed?;
        if !self.is_exempt(&identity, route, suffix) {
            self.admit_now(&identity).await?;
        }
        Ok(Ok(identity))
    }
    fn is_exempt(&self, identity: &Identity, route: &str, suffix: &str) -> bool {
        if identity.claims().is_some() || self.auth_exempt_paths.is_empty() {
            return false;
        }
        let mut path = format!("{}/graphql", self.prefix);
        if !route.is_empty() {
            path.push('/');
            path.push_str(route)
        }
        path.push_str(suffix);
        self.auth_exempt_paths.contains(&path)
    }
    /// Everything about who may do what. This is a copy of all permissions, and
    /// a host that does not have them in memory reads them for it.
    pub fn authorization(&self) -> Result<Authorization> {
        let mut auth = self.permissions.snapshot()?;
        if self.permissions.4.is_some() {
            self.visit_permissions(|id, row| auth.set_permissions(id, Some(row.clone())))?;
        }
        if let Some(links) = &self.permissions.2 {
            auth.replace_parents(links.snapshot()?);
        }
        Ok(auth)
    }
    pub fn request(&self, identity: Identity) -> RequestContext {
        let subject = identity.subject();
        self.context(identity, subject)
    }
    fn context(&self, identity: Identity, subject: Subject) -> RequestContext {
        let permissions = self.permissions.clone();
        let view = self
            .reactor
            .view(subject.clone())
            .with_permissions(move |subject, id| permissions.shows(subject, id));
        RequestContext {
            host: Arc::new(self.clone()),
            origin: None,
            headers: Default::default(),
            drive: None,
            operation: Default::default(),
            handover: None,
            caller: None,
            accepted: Default::default(),
            indexes: None,
            models: self.reactor.registry(),
            identity,
            subject,
            view,
            server: false,
            acting: false,
        }
    }
    /// The access of a person who is not here, such as the publisher of a
    /// workflow. It reads and writes what this person may, and the server
    /// signs the writes. A document that decides about signers must also allow
    /// the server. The person has no session: it administers nothing and has
    /// no grants for the workflows of the settings.
    /// Only a verified signature may name the person. Never hand the context
    /// to a request.
    pub fn acting_for(&self, person: Subject) -> RequestContext {
        let mut ctx = self.context(Identity::default(), person);
        ctx.acting = true;
        ctx
    }
    /// Moves with each change of the grants, the policy or the drives that
    /// decide who can read a document.
    pub fn permission_version(&self) -> Option<u64> {
        self.permissions.version()
    }
    /// The server's own reads for an approved package processor. Package code
    /// already runs with the server's trust, so a processor sees every
    /// document, as in TypeScript. The context has no identity: a write still
    /// needs what an anonymous caller may do, and it administers nothing. Only
    /// the analytics of the host are open to it, for reads and writes.
    /// Never hand it to a request, a subgraph or another caller.
    pub fn processor_context(&self) -> RequestContext {
        let mut ctx = self.request(Identity::default());
        ctx.view = self.reactor.view(Subject::default()).unrestricted();
        ctx.server = true;
        ctx
    }
    /// Go on with everything that the last process left in the store. A host
    /// with background work calls [`Host::restore`].
    pub async fn recover(&self) -> Result<()> {
        self.load_rights().await?;
        self.reactor.recover().await?;
        self.recover_creations().await?;
        self.sync.join().await?;
        self.sync.recover_channels().await?;
        Ok(())
    }
    /// Like [`Host::recover`] for a server that does the rest in the
    /// background: the writes of many documents with
    /// [`ph_reactor::Reactor::recover_rest`], and the channels with
    /// [`SyncManager::recover_channels_page`].
    pub async fn restore(&self) -> Result<()> {
        self.load_rights().await?;
        // A closed store only reads. What is not complete stays hidden.
        if self.reactor.store().moved_to().is_none() {
            self.reactor.recover_at_start().await?;
        }
        self.recover_creations().await?;
        self.sync.join().await
    }
    async fn load_rights(&self) -> Result<()> {
        if self.reactor.store().shared().is_some() {
            self.restore_permissions().await?;
            self.reactor.load_parents().await?;
        } else {
            let parents = self.reactor.load_parents();
            futures::try_join!(self.restore_permissions(), parents)?;
        }
        self.forget_erased().await
    }
    /// Remove the permissions of a document that is no longer here. They have
    /// the addresses of people.
    pub async fn forget_permissions(&self, id: &str) -> Result<()> {
        let store = self.reactor.store();
        if !stored::is_key(id) || store.get(stored::DOCUMENTS, id).await?.value.is_none() {
            return Ok(());
        }
        self.change_permissions(Reach::Document(id), |all| {
            all.remove_document(id);
            Ok(())
        })
        .await
    }
    /// An earlier version left the permissions of erased documents on the
    /// servers that followed the erasure. Remove them once.
    async fn forget_erased(&self) -> Result<()> {
        const PAGE: u32 = 256;
        let store = self.reactor.store();
        if store.moved_to().is_some() || store.get(POLICY, ERASED).await?.value.is_some() {
            return Ok(());
        }
        let mut after = None;
        loop {
            let _lock = self.policy_lock.lock().await;
            let page = store.scan(PURGED, "", after.as_deref(), PAGE).await?;
            let ids: Vec<_> = page.iter().map(|row| row.key.as_str()).collect();
            let rows = store.lookup(stored::DOCUMENTS, &ids).await?;
            let last = ids.len() < PAGE as usize;
            let mut batch = Commit::default();
            for row in &rows {
                batch
                    .guard(stored::DOCUMENTS, &row.key, row.revision)
                    .delete(stored::DOCUMENTS, &row.key);
            }
            for mark in page.iter().filter(|mark| {
                rows.iter().any(|row| row.key == mark.key)
                    && self.permissions.audience(&mark.key).is_some()
            }) {
                let mut record: PurgeRecord = serde_json::from_value(mark.value.clone())?;
                record.hidden = true;
                batch
                    .guard(PURGED, &mark.key, mark.revision)
                    .put(PURGED, &mark.key, json!(record));
            }
            // A store without an erasure needs no note.
            if last && (after.is_some() || !page.is_empty()) {
                batch.put(POLICY, ERASED, json!(true));
            }
            if !batch.changes.is_empty() {
                match follow::commit(store.as_ref(), batch).await {
                    // Another server does the same.
                    Err(StoreError::Conflict(_)) => continue,
                    result => result?,
                };
            }
            for row in rows {
                self.permissions.set(&row.key, None)?;
            }
            if last {
                return Ok(());
            }
            after = page.last().map(|row| row.key.clone());
        }
    }
    /// Continue after an outage of the store. A commit without an answer can
    /// have reached it, so read what this process keeps in memory again.
    pub async fn resume(&self) -> Result<()> {
        self.reactor.look_again();
        self.reload_permissions().await?;
        self.reactor.load_parents().await?;
        self.reactor.recover().await?;
        self.recover_creations().await?;
        self.sync.recount();
        self.sync.recover_channels().await?;
        Ok(())
    }
    async fn reload_permissions(&self) -> Result<()> {
        if self.reactor.store().shared().is_some() {
            return self.renew().await;
        }
        let _lock = self.policy_lock.lock().await;
        let current = self.stored_permissions(self.kept()).await?.1;
        self.permissions.install(current)
    }
    /// What this process keeps in memory all the time.
    fn kept(&self) -> Reach<'static> {
        match self.permissions.4 {
            Some(_) => Reach::Settings,
            None => Reach::All,
        }
    }
    /// The stored grants under the settings of this start.
    async fn stored_permissions(&self, reach: Reach<'_>) -> Result<(Stored, Authorization)> {
        let stored = Stored::read(self.reactor.store().as_ref(), reach).await?;
        let current = match stored.settings {
            // Only this process has the permissions before its first commit.
            None => self.permissions.snapshot()?,
            Some(_) => self.read_settings(|settings| {
                let mut current = stored.permissions(settings);
                current.configure(settings);
                current
            })?,
        };
        Ok((stored, current))
    }
    /// Look at the settings for all documents without a copy. The permissions
    /// of a document can be missing here, so ask `RequestContext` who can use it.
    pub fn read_settings<T>(&self, read: impl FnOnce(&Authorization) -> T) -> Result<T> {
        let guard = self.permissions.0.read();
        let guard = guard.map_err(|_| anyhow::anyhow!("authorization unavailable"))?;
        Ok(read(&guard))
    }
    /// Whether the store names an administrator of a document, see
    /// [`Authorization::has_document_administrator`]. This looks at no more
    /// than `limit` documents. `None` if there are more and none of these has
    /// one.
    pub async fn stored_administrator(&self, limit: usize) -> Result<Option<bool>> {
        let store = self.reactor.store();
        let (mut after, mut seen, mut page) = (None, 0, 16);
        while seen < limit {
            let rows = store
                .scan(stored::DOCUMENTS, "", after.as_deref(), page)
                .await?;
            let last = rows.len() < page as usize;
            seen += rows.len();
            after = rows.last().map(|row| row.key.clone());
            let mut found = self.read_settings(Authorization::rules)?;
            for row in rows {
                found.set_permissions(&row.key, Some(stored::parse(&row.key, row.value)?));
            }
            if found.has_document_administrator() {
                return Ok(Some(true));
            }
            if last {
                return Ok(Some(false));
            }
            // Nearly always the first document has an owner.
            page = 256;
        }
        Ok(None)
    }
    /// The settings and the permissions of this one document.
    pub(crate) fn permissions_of<T>(
        &self,
        id: &str,
        read: impl FnOnce(&Authorization) -> T,
    ) -> Result<T> {
        self.permissions.of(id, read)
    }
    /// The permissions of all documents, in the order of their IDs.
    pub(crate) fn visit_permissions(
        &self,
        mut each: impl FnMut(&str, &ph_identity::DocumentPermissions),
    ) -> Result<()> {
        let auth = self.permissions.0.read().map_err(caller::unavailable)?;
        auth.permission_rows().for_each(|(id, row)| each(id, row));
        match &self.permissions.4 {
            Some(rows) => rows.visit(|id, row| {
                each(id, &row);
                true
            }),
            None => Ok(()),
        }
    }
    /// Combine the stored grants with the settings of this start. The settings
    /// are stored too, so that the next start can tell whether it opens
    /// documents because a settings file or a variable is missing.
    async fn restore_permissions(&self) -> Result<()> {
        let settings = self.permissions.snapshot()?;
        loop {
            let restored = self.try_restore(&settings).await;
            // Another server that starts was faster, so look at its result.
            if !self.is_raced(&restored) {
                return restored;
            }
        }
    }
    async fn try_restore(&self, settings: &Authorization) -> Result<()> {
        let store = self.reactor.store();
        let mut stored = Stored::read(store.as_ref(), self.kept()).await?;
        let before = |stored: &Stored| {
            let known = stored.settings.is_some();
            known.then(|| stored.permissions(settings))
        };
        let mut previous = before(&stored);
        if previous.as_ref().is_some_and(|p| settings.may_open(p)) {
            stored = Stored::read(store.as_ref(), Reach::All).await?;
            previous = before(&stored);
        }
        let checks = store.get(POLICY, CALLERS).await?;
        let checked: Callers = checks
            .value
            .map(serde_json::from_value)
            .transpose()?
            .unwrap_or_default();
        let callers = Callers {
            identified: self.requires_identity(),
            licensed: self.access_gate.is_some(),
        };
        // The next settings on top of the stored grants.
        let mut next = previous.clone().unwrap_or_else(|| settings.clone());
        next.configure(settings);

        let describe = |auth: &Authorization, callers: &Callers| {
            format!(
                "policy {}, default protection {}, callers must identify themselves {}, licence required {}",
                json!(auth.policy()),
                auth.default_protection(),
                callers.identified,
                callers.licensed
            )
        };
        let now = describe(&next, &callers);
        let before = previous
            .as_ref()
            .map_or_else(|| describe(&next, &checked), |p| describe(p, &checked));
        // Only administrators pass the strictest policy, whoever may call.
        let unchecked = settings.policy() != AuthorizationPolicy::AdminOnly
            && (checked.identified && !callers.identified || checked.licensed && !callers.licensed);
        if unchecked || previous.as_ref().is_some_and(|p| settings.opens(p)) {
            ensure!(
                self.confirm_open,
                "these settings give everyone access to documents that were protected (stored: {before}. Now: {now}). If a settings file or a variable is missing, restore it. To open the documents, start once with --confirm-open"
            );
            tracing::warn!("documents are now open to more callers: {now}");
        }
        let new = previous.is_none()
            && settings.policy() == AuthorizationPolicy::Open
            && callers == Callers::default();
        let converts = previous.is_some() && !stored.is_partial();
        if !converts && callers == checked && (new || previous.as_ref() == Some(&next)) {
            return self.permissions.install(next);
        }
        if converts {
            tracing::info!("each document gets a record of its own for its permissions");
        }
        if previous.is_some_and(|previous| previous != next || callers != checked) {
            let admins = settings.admins().len();
            tracing::info!(admins, "access settings changed: {now}");
        }
        if self.reactor.store().moved_to().is_some() {
            // It takes no change, so the settings hold for this process.
            return self.permissions.install(next);
        }
        let mut batch = Commit::default();
        batch
            .guard(POLICY, CALLERS, checks.revision)
            .put(POLICY, CALLERS, json!(callers));
        self.try_permissions(batch, self.kept(), |_| Ok(())).await
    }
    pub async fn edit_permissions(&self, mut update: impl FnMut(&mut Authorization)) -> Result<()> {
        self.change_permissions(Reach::All, |auth| {
            update(auth);
            Ok(())
        })
        .await
    }
    async fn change_permissions<T>(
        &self,
        reach: Reach<'_>,
        update: impl FnMut(&mut Authorization) -> Result<T>,
    ) -> Result<T> {
        self.commit_permissions(Commit::default(), reach, update)
            .await
    }
    /// `update` sees and changes only the documents in reach.
    async fn commit_permissions<T>(
        &self,
        batch: Commit,
        reach: Reach<'_>,
        mut update: impl FnMut(&mut Authorization) -> Result<T>,
    ) -> Result<T> {
        loop {
            let changed = self
                .try_permissions(batch.clone(), reach, &mut update)
                .await;
            // Another server was faster. The change starts from its result.
            if !self.is_raced(&changed) {
                return changed;
            }
        }
    }
    /// Whether another server changed the permissions at the same time.
    fn is_raced<T>(&self, changed: &Result<T>) -> bool {
        self.reactor.store().shared().is_some()
            && changed.as_ref().is_err_and(|error| {
                let error = error.downcast_ref::<StoreError>();
                error.is_some_and(
                    |error| matches!(error, StoreError::Conflict(at) if stored::is_policy(at)),
                )
            })
    }
    async fn try_permissions<T>(
        &self,
        mut batch: Commit,
        reach: Reach<'_>,
        mut update: impl FnMut(&mut Authorization) -> Result<T>,
    ) -> Result<T> {
        let lock = self.policy_lock.clone().lock_owned().await;
        let (stored, mut current) = self.stored_permissions(reach).await?;
        let result = update(&mut current)?;
        let store = self.reactor.store();
        stored.save(store.as_ref(), &current, &mut batch).await?;
        let one = match reach {
            Reach::Document(id) if stored.is_partial() => {
                ensure!(
                    current.permission_rows().all(|(other, _)| other == id),
                    "a change of one document reached another"
                );
                Some((id.to_owned(), current.permissions(id).cloned()))
            }
            _ => None,
        };
        // A disconnected caller must not leave revoked access in the live
        // cache after the store has accepted the revocation.
        let host = self.clone();
        let changed = stored.changed_by(&batch);
        let entering = self.reactor.enter(changed.keys().cloned())?;
        let update = async move {
            let (_lock, _entering) = (lock, entering);
            let store = host.reactor.store().as_ref();
            if let Some(rows) = &host.permissions.4 {
                rows.begin(changed)?;
            }
            if let Err(error) = follow::commit(store, batch).await {
                if let Some(rows) = &host.permissions.4 {
                    rows.clear()?;
                }
                // The store can still have the change. If it does not answer
                // now, `resume` reads it later.
                if let Ok((_, stored)) = host.stored_permissions(host.kept()).await {
                    host.permissions.install(stored)?;
                }
                return Err(error.into());
            }
            match one {
                Some((id, row)) => host.permissions.set(&id, row),
                None => host.permissions.install(current),
            }
        };
        ph_rt::spawn(ph_reactor::handed(Share::needed(), update))
            .await
            .context("permission update stopped")??;
        Ok(result)
    }
}

#[derive(Clone)]
pub struct RequestContext {
    pub(crate) origin: Option<String>,
    pub(crate) headers: crate::Headers,
    pub(crate) drive: Option<crate::http::Drive>,
    pub(crate) operation: crate::Operation,
    pub(crate) handover: Option<Arc<crate::http::large::Handover>>,
    /// Who opened a network stream, for the limits of one caller.
    pub(crate) caller: Option<String>,
    pub(crate) accepted: crate::unconfirmed::Accepted,
    indexes: Option<(crate::WeakApi, std::collections::BTreeSet<String>)>,
    models: Arc<ph_sdk::Registry>,
    pub(crate) host: Arc<Host>,
    pub(crate) identity: Identity,
    pub subject: Subject,
    pub(crate) view: View,
    /// Reads as the server. Only `Host::processor_context` sets it.
    pub(crate) server: bool,
    /// The server writes for the subject. Only `Host::acting_for` sets it.
    pub(crate) acting: bool,
}

fn window<'a>(
    visible: &'a (dyn Fn(&str) -> bool + Send + Sync),
    range: Range<usize>,
) -> Window<'a> {
    Window {
        offset: range.start,
        limit: range.len(),
        visible,
    }
}

impl RequestContext {
    /// What package code can read of the HTTP request, or of the one that
    /// opened the WebSocket. Empty for a call inside the application.
    pub fn headers(&self) -> &crate::Headers {
        &self.headers
    }
    /// The drive of this server that the request names in its `drive-id`.
    pub fn drive(&self) -> Option<&str> {
        self.drive.as_ref().map(|drive| drive.0.as_str())
    }
    /// The operation of the client that this belongs to.
    pub fn operation(&self) -> &crate::Operation {
        &self.operation
    }
    /// Grant this call read-only access to explicitly named index subgraphs.
    pub fn with_indexes(
        mut self,
        api: crate::WeakApi,
        routes: std::collections::BTreeSet<String>,
    ) -> Self {
        self.indexes = Some((api, routes));
        self
    }
    pub async fn query_index(
        &self,
        route: &str,
        query: &str,
        variables: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        use async_graphql_parser::types::OperationType;
        self.valid()?;
        let (weak, allowed) = self.indexes.as_ref().context("index queries not granted")?;
        ensure!(
            !route.is_empty() && allowed.contains(route),
            "index not granted"
        );
        let document = crate::parse_query(query).map_err(|error| anyhow::anyhow!(error.message))?;
        let mut operations = document.operations.iter();
        ensure!(
            operations
                .next()
                .is_some_and(|(_, op)| op.node.ty == OperationType::Query)
                && operations.next().is_none(),
            "expected one read-only query"
        );
        let api = weak.upgrade().context("index unavailable")?;
        let mut req = async_graphql::Request::new(query);
        if !variables.is_null() {
            ensure!(variables.is_object(), "invalid variables");
            req = req.variables(async_graphql::Variables::from_json(variables.clone()));
        }
        // The future of a whole query is too large for the frames of the callers.
        let work = Box::pin(api.execute(route, self.identity.clone(), req));
        let result = work.await?;
        self.valid()?;
        Ok(serde_json::to_value(result)?)
    }
    /// The caller's Origin for same-origin return URLs. This is supplied by
    /// the request and must never serve as proof of identity.
    pub fn origin(&self) -> Option<&str> {
        self.origin.as_deref()
    }
    pub async fn resource(
        &self,
        name: &str,
        method: &str,
        input: serde_json::Value,
        write: bool,
    ) -> Result<serde_json::Value> {
        self.valid()?;
        let resource = self
            .host
            .services
            .get(name)
            .with_context(|| format!("package service {name} is unavailable"))?;
        resource.call(self, method, input, write).await
    }
    /// Public identity and read facade for application subgraphs. No bearer
    /// tokens, raw store or server credentials cross this boundary.
    pub fn user(&self) -> Option<&Claims> {
        self.identity.claims()
    }
    /// Cancelled when the server stops, for work that waits for others.
    pub fn shutdown(&self) -> &ph_sdk::CancellationToken {
        &self.host.shutdown
    }
    /// Advertise reducer selection independently from the signing policy.
    /// A compatibility hint for an unknown family cannot admit a write.
    pub async fn creation_protocols(
        &self,
        model: Option<&str>,
        parent: Option<&str>,
    ) -> Result<serde_json::Value> {
        let available = model.is_none_or(|id| self.models().latest(id).is_some());
        let document = match parent {
            Some(parent) => self.get_outline(&DocumentKey::main(parent)).await?,
            None => None,
        };
        self.host
            .sync
            .creation_protocols(&self.view, available, document.as_ref())
            .await
    }
    pub fn models(&self) -> &ph_sdk::Registry {
        &self.models
    }
    pub async fn operations(
        &self,
        key: &DocumentKey,
        filter: &ph_sdk::OperationFilter,
    ) -> Result<Vec<ph_sdk::reactor::Row>> {
        let key = self.outline(key).await?.key();
        let work = self.view.operations(&key, filter);
        self.host.reactor.in_turn(work).await
    }
    pub async fn operation_page(
        &self,
        key: &DocumentKey,
        filter: &ph_sdk::OperationFilter,
        cursor: &str,
        limit: Option<u32>,
    ) -> Result<ph_reactor::OperationPage> {
        let key = self.outline(key).await?.key();
        let work = self.view.operation_page(&key, filter, cursor, limit);
        self.host.reactor.in_turn(work).await
    }
    pub async fn job(&self, id: &str) -> Result<ph_sdk::Job> {
        self.valid()?;
        let job = self.view.job(id).await?.context("JOB_NOT_FOUND")?;
        ensure!(self.can_follow(&job), "JOB_NOT_FOUND");
        Ok(job)
    }
    /// Whether the caller may know the status of this job.
    pub(crate) fn can_follow(&self, job: &ph_sdk::Job) -> bool {
        self.can_read(&job.document_id)
            || self.valid().is_ok() && job.is_submitted_by(&self.subject)
    }
    pub async fn consistent(&self, token: &ph_sdk::ConsistencyToken) -> Result<()> {
        self.valid()?;
        for coord in &token.coordinates {
            let id = &coord.document_id;
            ensure!(self.can_read(id), Fault::not_found(id));
        }
        self.host.reactor.wait_for(token).await
    }
    /// A place for one subscription of a package. Hold it until the package
    /// has released the subscription.
    pub fn package_subscription(&self) -> Result<crate::SubscriptionPlace> {
        let caller = self.caller.as_deref().or(self.subject.address.as_deref());
        Ok(self.host.subscriptions.enter(caller, &self.host.limits)?)
    }
    /// Whether the account may still ask, and whether this server can answer.
    pub fn valid(&self) -> Result<()> {
        ensure!(self.host.current(&self.identity)?, Fault::UNAUTHENTICATED);
        self.leased()
    }
    /// If another server can have changed the permissions, nobody gets an answer
    /// from the ones in memory.
    pub(crate) fn leased(&self) -> Result<()> {
        let store = self.host.reactor.store();
        ensure!(
            store.readable(),
            store
                .outage()
                .unwrap_or_else(|| StoreError::LeaseLost("permissions".into()))
        );
        Ok(())
    }
    /// Whether the server itself asks, for a processor of a package.
    pub fn is_server(&self) -> bool {
        self.server
    }
    pub fn can_read(&self, id: &str) -> bool {
        self.reader()(id)
    }
    /// `can_read` for a list. It checks the account once, now, and the
    /// permissions for each document. Take it after the list is loaded. A loop
    /// that also loads documents ends with `valid`.
    pub fn reader(&self) -> impl Fn(&str) -> bool + Send + Sync + '_ {
        let valid = self.valid().is_ok();
        move |id| valid && (self.server || self.host.permissions.shows(&self.subject, id))
    }
    pub fn can_change(&self, id: &str, operation: &str) -> bool {
        self.valid().is_ok()
            && if operation == "CREATE_DOCUMENT" {
                let user = self.subject.address.as_deref();
                let permissions = &self.host.permissions;
                allows(
                    id,
                    permissions.decide(id, user, |auth, _| auth.can_create(user)),
                )
            } else {
                allows(
                    id,
                    self.host.permissions.write(&self.subject, id, operation),
                )
            }
    }
    pub fn can_admin(&self, id: &str) -> Result<bool> {
        self.valid()?;
        let user = self.subject.address.as_deref();
        let permissions = &self.host.permissions;
        permissions.of(id, |auth| auth.can_manage(id, user))
    }
    pub fn is_admin(&self) -> Result<bool> {
        self.valid()?;
        let user = self.subject.address.as_deref();
        self.host.read_settings(|auth| auth.is_supreme_admin(user))
    }
    /// Whether the settings name this verified account as an administrator,
    /// also on an `OPEN` server. That is enough to read what the server does.
    /// To change something, see [`RequestContext::is_operator`].
    pub fn is_listed_admin(&self) -> Result<bool> {
        self.valid()?;
        let permissions = self.host.permissions.0.read();
        let permissions = permissions.map_err(caller::unavailable)?;
        let address = self.subject.address.as_deref();
        let address = address.map(str::to_ascii_lowercase);
        Ok(self.user().is_some()
            && address.is_some_and(|address| permissions.admins().contains(&address)))
    }
    /// Server management endpoints require a verified administrator even
    /// when ordinary document operations are open to everyone.
    pub fn is_operator(&self) -> Result<bool> {
        self.valid()?;
        // A list asks this for each entry, so do not copy the permissions.
        let permissions = self.host.permissions.0.read();
        let permissions = permissions.map_err(caller::unavailable)?;
        Ok(self.user().is_some()
            && !permissions.is_supreme_admin(None)
            && permissions.is_supreme_admin(self.subject.address.as_deref()))
    }
    pub async fn get(&self, key: &DocumentKey) -> Result<Option<Document>> {
        let k = self.view.resolve(key).await?;
        self.leased()?;
        if !self.can_read(&k.document_id) {
            return Ok(None);
        }
        let Some(mut value) = self.host.reactor.in_turn(self.view.get(&k)).await? else {
            return Ok(None);
        };
        value.retain_children(self.reader());
        Ok(Some(value))
    }
    pub async fn require(&self, key: &DocumentKey) -> Result<Document> {
        let doc = self.get(key).await?;
        doc.with_context(|| Fault::not_found(&key.document_id))
    }
    /// Like `get`, without the relationships and the folders of the document.
    pub async fn get_bare(&self, key: &DocumentKey) -> Result<Option<Document>> {
        let k = self.view.resolve(key).await?;
        self.leased()?;
        if !self.can_read(&k.document_id) {
            return Ok(None);
        }
        self.host.reactor.in_turn(self.view.get_bare(&k)).await
    }
    pub async fn require_bare(&self, key: &DocumentKey) -> Result<Document> {
        let doc = self.get_bare(key).await?;
        doc.with_context(|| Fault::not_found(&key.document_id))
    }
    /// Like `get_bare`, for a caller that does not use the content of a drive.
    /// The state of a document-drive has no `nodes` here.
    pub async fn get_outline(&self, key: &DocumentKey) -> Result<Option<Document>> {
        let k = self.view.resolve(key).await?;
        self.leased()?;
        if !self.can_read(&k.document_id) {
            return Ok(None);
        }
        let work = self.view.outline(&k, false);
        self.host.reactor.in_turn(work).await
    }
    pub async fn outline(&self, key: &DocumentKey) -> Result<Document> {
        let doc = self.get_outline(key).await?;
        doc.with_context(|| Fault::not_found(&key.document_id))
    }
    /// The readable relationships to a document, also after its deletion.
    pub async fn sources(&self, key: &DocumentKey) -> Result<Vec<ph_sdk::reactor::Edge>> {
        self.valid()?;
        let mut edges = self.view.sources(key, None).await?;
        self.valid()?;
        let readable = self.reader();
        edges.retain(|edge| readable(&edge.source_id) && readable(&edge.target_id));
        Ok(edges)
    }
    pub async fn find(&self, filter: &ph_sdk::Filter) -> Result<Vec<Document>> {
        self.valid()?;
        if let Some(parent) = &filter.parent_id {
            self.outline(&DocumentKey::new(
                parent,
                filter.branch.as_deref().unwrap_or("main"),
            ))
            .await?;
        }
        let work = self.view.find(filter);
        let mut docs = self.host.reactor.in_turn(work).await?;
        self.valid()?;
        let readable = self.reader();
        docs.retain(|doc| readable(&doc.header.id));
        for doc in &mut docs {
            doc.relationships.retain(|edge| readable(&edge.target_id));
        }
        Ok(docs)
    }
    /// The part of a search that `range` names, and whether more follow. The
    /// documents of a type start with the last changed one, and the ones below
    /// a parent have the order of their relationships. They have no
    /// relationships of their own.
    pub async fn find_page(
        &self,
        filter: &ph_sdk::Filter,
        range: Range<usize>,
    ) -> Result<(Vec<Document>, Option<usize>)> {
        self.valid()?;
        if let Some(parent) = &filter.parent_id {
            let branch = filter.branch.as_deref().unwrap_or("main");
            self.outline(&DocumentKey::new(parent, branch)).await?;
        }
        let page = {
            let readable = self.reader();
            let window = window(&readable, range);
            let work = self.view.find_page(filter, &window);
            self.host.reactor.in_turn(work).await?
        };
        self.valid()?;
        self.valid()?;
        Ok(page)
    }
    /// The same for the relationships of a document. An incoming one can come
    /// from a deleted document, unless `live` leaves these out.
    pub async fn edge_page(
        &self,
        key: &DocumentKey,
        incoming: bool,
        kind: Option<&str>,
        live: bool,
        range: Range<usize>,
    ) -> Result<(Vec<ph_reactor::Edge>, bool)> {
        self.valid()?;
        // The view reads the whole document for its relationships.
        let page = {
            let readable = self.reader();
            let window = window(&readable, range);
            let work = self.view.edge_page(key, incoming, kind, live, &window);
            self.host.reactor.in_turn(work).await?
        };
        self.valid()?;
        self.valid()?;
        Ok(page)
    }
    /// The documents at the other end of these relationships.
    pub async fn related_page(
        &self,
        key: &DocumentKey,
        incoming: bool,
        kind: Option<&str>,
        scopes: Option<&[String]>,
        range: Range<usize>,
    ) -> Result<(Vec<Document>, Option<usize>)> {
        let offset = range.start;
        let (edges, more) = self.edge_page(key, incoming, kind, true, range).await?;
        let ids = edges.into_iter().map(|edge| match incoming {
            true => edge.source_id,
            false => edge.target_id,
        });
        let ids: Vec<_> = ids.collect();
        let work = self.view.documents(&ids, &key.branch, scopes);
        let page = self.host.reactor.in_turn(work).await?;
        self.valid()?;
        let (documents, read) = page;
        let more = more || read < ids.len();
        Ok((documents, more.then_some(offset + read)))
    }
    pub async fn create(&self, model: &str, options: ph_sdk::Creation) -> Result<Document> {
        let handle = self.create_handle(model, options).await?;
        let id = std::slice::from_ref(&handle.key.document_id);
        let created = self.require(&handle.key).await;
        created.map_err(|error| Kept::with_created(error, id))
    }
    pub async fn create_handle(
        &self,
        model: &str,
        options: ph_sdk::Creation,
    ) -> Result<WriteHandle> {
        self.valid()?;
        let user = self.subject.address.as_deref();
        ensure!(
            self.host.read_settings(|auth| auth.can_create(user))?,
            Fault::FORBIDDEN
        );
        let registry = self.host.reactor.registry();
        let model = registry
            .latest(model)
            .with_context(|| Fault::MODEL_UNAVAILABLE.because(model))?;
        let draft = options.prepare(model, self.host.reactor.identity())?;
        let handle = self
            .submit_creation(
                draft.key,
                draft.actions,
                Admission::LocalFor(self.subject.clone()),
            )
            .await?;
        let job = handle.readable().await;
        let job = job.map_err(|error| Kept::with_lost(error, &handle.id))?;
        job.ensure_applied()?;
        self.accepted.document(&handle.key.document_id, &handle.id);
        Ok(handle)
    }
    pub async fn grant(&self, id: &str, user: &str, level: PermissionLevel) -> Result<()> {
        self.manage(id, |p, actor| {
            p.grant_by(id, user, level, actor, &ph_wire::timestamp());
            Ok(())
        })
        .await
    }
    pub async fn revoke(&self, id: &str, user: &str) -> Result<()> {
        self.manage(id, |p, _| {
            p.revoke(id, user);
            Ok(())
        })
        .await
    }
    pub(crate) async fn manage<T>(
        &self,
        id: &str,
        update: impl Fn(&mut Authorization, &str) -> Result<T>,
    ) -> Result<T> {
        // No change of an erased document, also if the erasure comes now.
        let mut batch = Commit::default();
        batch.guard(PURGED, id, 0);
        let result = self
            .host
            .commit_permissions(batch, Reach::Document(id), |p| {
                self.valid()?;
                let actor = self
                    .subject
                    .address
                    .as_deref()
                    .context(Fault::UNAUTHENTICATED)?;
                ensure!(p.can_manage(id, Some(actor)), Fault::FORBIDDEN);
                update(p, actor)
            })
            .await;
        if result.is_err() && self.host.reactor.store().is_purged(id).await? {
            anyhow::bail!(Fault::purged(id));
        }
        result
    }
    pub(crate) async fn admission(
        &self,
        key: &DocumentKey,
        actions: &[Action],
    ) -> Result<Admission> {
        self.admission_with_drafts(key, actions, &Default::default())
            .await
    }
    async fn admission_with_drafts(
        &self,
        key: &DocumentKey,
        actions: &[Action],
        drafts: &std::collections::BTreeSet<String>,
    ) -> Result<Admission> {
        self.valid()?;
        let signed = actions.iter().all(|a| a.signer_key().is_some());
        let creating = actions.first().is_some_and(|a| a.kind == "CREATE_DOCUMENT");
        for action in actions {
            let target = action.write_key(key);
            self.authorize_action(key, &target, action, creating, drafts)?;
            if signed && let Some(claims) = self.identity.claims() {
                ensure!(
                    claims.matches_action(&json!(action)),
                    Fault::UNAUTHENTICATED
                );
            }
        }
        if self.acting {
            return self.admit_acting(key, actions).await;
        }
        if signed {
            return Ok(Admission::Client(self.subject.clone()));
        }
        // The host signing key must never become a caller's policy key.
        ensure!(
            actions.iter().all(|a| a.signer_key().is_none()
                && a.scope != "auth"
                && a.write_key(key) == *key
                && a.kind != "CREATE_DOCUMENT"),
            Fault::SIGNED_ACTION_REQUIRED
        );
        if let Some(doc) = self.get_outline(key).await? {
            ensure!(
                doc.state["auth"]["version"] == 0,
                Fault::SIGNED_ACTION_REQUIRED
            );
        } else {
            anyhow::bail!(Fault::DOCUMENT_NOT_FOUND)
        }
        Ok(Admission::LocalFor(self.subject.clone()))
    }
    /// The server signs. So the rules of the document apply to the person
    /// here, and to the server when the action runs.
    async fn admit_acting(&self, key: &DocumentKey, actions: &[Action]) -> Result<Admission> {
        ensure!(
            actions
                .iter()
                .all(|a| a.signer_key().is_none() && a.scope != "auth" && a.write_key(key) == *key),
            Fault::SIGNED_ACTION_REQUIRED
        );
        let doc = self.get_outline(key).await?;
        doc.context(Fault::DOCUMENT_NOT_FOUND)?;
        let candidates: Vec<_> = actions
            .iter()
            .map(|a| ph_sdk::ActionCandidate::new(&a.scope, &a.kind, Some(a.input.clone())))
            .collect();
        let decisions = self.view.evaluate_actions(key, &candidates).await?;
        ensure!(decisions.all_allowed, Fault::FORBIDDEN);
        Ok(Admission::LocalFor(self.subject.clone()))
    }
    pub async fn submit(&self, key: &DocumentKey, actions: Vec<Action>) -> Result<WriteHandle> {
        self.send(key, actions, false).await
    }
    /// For a request that answers when the job ended, see
    /// [`ph_sdk::Reactor::submit_awaited`].
    pub async fn submit_awaited(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
    ) -> Result<WriteHandle> {
        self.send(key, actions, true).await
    }
    async fn send(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
        awaited: bool,
    ) -> Result<WriteHandle> {
        let submitted = async {
            let reactor = &self.host.reactor;
            let key = self.view.resolve(key).await?;
            let admission = self.admission(&key, &actions).await?;
            if actions.iter().any(|a| a.kind == "CREATE_DOCUMENT") {
                return self.submit_creation(key, actions, admission).await;
            }
            let submitted = match awaited {
                true => reactor.submit_awaited(&key, actions, admission).await,
                false => reactor.submit_as(&key, actions, admission).await,
            };
            let job = match &submitted {
                Ok(handle) => Some(&handle.id),
                // The store can have it.
                Err(error) => error.downcast_ref::<Unanswered>().map(|lost| &lost.job),
            };
            if let Some(job) = job {
                self.accepted.job(job);
            }
            submitted
        };
        submitted.await.map_err(|error| as_asked(error, key))
    }
    pub async fn execute(&self, key: &DocumentKey, actions: Vec<Action>) -> Result<Document> {
        let done = self.applied(key, actions).await?;
        let written = self.require(&done.key).await;
        written.map_err(|error| Kept::with_lost(error, &done.id))
    }
    /// Like `execute`, without the relationships and the folders.
    pub(crate) async fn execute_bare(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
    ) -> Result<Document> {
        let done = self.applied(key, actions).await?;
        let written = self.require_bare(&done.key).await;
        written.map_err(|error| Kept::with_lost(error, &done.id))
    }
    async fn applied(&self, key: &DocumentKey, actions: Vec<Action>) -> Result<WriteHandle> {
        let handle = self.submit_awaited(key, actions).await?;
        let job = handle.readable().await;
        let job = job.map_err(|error| Kept::with_lost(error, &handle.id))?;
        job.ensure_applied().map_err(|error| as_asked(error, key))?;
        Ok(handle)
    }
}
/// Name a missing document as the caller did. A slug must not tell the ID of a
/// hidden document.
pub(crate) fn as_asked(error: anyhow::Error, key: &DocumentKey) -> anyhow::Error {
    match Fault::of(&error) {
        Some(fault) if *fault == Fault::DOCUMENT_NOT_FOUND => {
            error.context(Fault::not_found(&key.document_id))
        }
        _ => error,
    }
}
