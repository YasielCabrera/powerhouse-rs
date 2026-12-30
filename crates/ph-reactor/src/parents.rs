//! Live parent links for hosts that inherit grants through `child`. Derive
//! from the committed main branch, never from a caller's filtered projection.
//! Registration is optional. A local-only Reactor pays no indexing cost.
mod limited;
use crate::{
    Changed, Document, DocumentKey, HEAD, MAX_TRIES, PARENTS, Reactor,
    damage::{Reported, parse},
    execution::Head,
    links,
    news::Told,
    view::checked,
};
use ph_store::{Commit, Damage, Receipt, Record, Share, Store, StoreError, changes};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, RwLock, RwLockWriteGuard},
};

/// Names of documents on the main branch that divide the store into parts, so
/// that a start can use several processors. The names have their ID in Base64,
/// and most IDs begin with a hexadecimal digit: up to 3, 7, 9, c and f. Other
/// names only make the parts less equal.
const PARTS: [&str; 5] = ["bWFpbg:M", "bWFpbg:N", "bWFpbg:O", "bWFpbg:Y", "bWFpbg:Z"];

/// How often a server asks for the changes of the others while it loads.
const FOLLOW: std::time::Duration = std::time::Duration::from_millis(100);

/// How many documents below a changed one a reader looks at. With more of them
/// it is as fast to ask about its own documents again.
const BELOW: usize = 1024;

/// Only a live document on the main branch passes grants on.
fn is_live(document: &Value) -> bool {
    let branch = document["header"]["branch"].as_str();
    has_children(branch.unwrap_or_default(), &document["state"])
}
fn has_children(branch: &str, state: &Value) -> bool {
    let state = &state["document"];
    branch == "main" && state["isDeleted"] != true && state["version"].as_u64().unwrap_or(0) > 0
}
/// Whether a document has the same place among the parents after a commit as
/// before it, apart from the links that the commit adds and removes. The other
/// processes then need no word about the commit, see [`State::follow`].
pub(crate) fn same_place(old: &Head, new: &Head) -> bool {
    let place = |head: &Head| {
        let Document { header, state, .. } = &head.document;
        (head.links.generation, has_children(&header.branch, state))
    };
    place(old) == place(new)
}

/// The head of a document that can have children, or `None` for another one.
fn parent_head(name: &str, revision: u64, value: Value) -> ph_store::Result<Option<Head>> {
    let branch = &value["document"]["header"]["branch"];
    if !branch.is_string() {
        return Err(Damage::new(HEAD, name, revision).into());
    }
    if branch != "main" || value["links"]["count"] == 0 {
        return Ok(None);
    }
    let head = parse(HEAD, name, revision, value)?;
    checked(head, name, revision).map(Some)
}
/// A head that nobody can read, with its key and at least its revision.
type Lost = (String, u64, Damage);
/// `revision` is the one of the head that the caller read.
fn lost(key: &str, revision: u64, error: &anyhow::Error) -> Option<Lost> {
    let damage = crate::damage(error)?;
    let revision = match damage.namespace == HEAD {
        true => damage.revision,
        false => revision,
    };
    Some((key.to_owned(), revision, damage.clone()))
}

type Links = BTreeMap<String, BTreeSet<String>>;
#[derive(Clone, Default, Serialize, Deserialize)]
struct Image {
    #[serde(skip)]
    revision: u64,
    /// The replay that the targets come from.
    generation: u64,
    id: String,
    live: bool,
    #[serde(skip)]
    targets: BTreeSet<String>,
    /// Nobody can read the head. The targets are still right, but nobody knows
    /// whether the document passes grants on.
    #[serde(skip)]
    damage: Option<Box<Damage>>,
}
impl Image {
    /// The image of a head. Its targets are stored apart from it.
    fn from_head(value: Option<&Value>) -> Self {
        let Some(head) = value else {
            return Self::default();
        };
        let doc = &head["document"];
        if doc["header"]["branch"] != "main" {
            return Self::default();
        }
        let live = is_live(doc);
        Self {
            generation: head["links"]["generation"].as_u64().unwrap_or_default(),
            id: if live {
                doc["header"]["id"].as_str().unwrap_or_default().to_owned()
            } else {
                String::new()
            },
            live,
            ..Default::default()
        }
    }
    fn children(&self) -> impl Iterator<Item = &String> {
        self.targets.iter().filter(|_| self.live)
    }
}
#[derive(Default)]
struct State {
    sources: BTreeMap<String, Image>,
    /// The documents that exist on another branch than `main`.
    branched: BTreeSet<String>,
    links: Links,
    /// The documents that nobody can read, see [`Image::damage`].
    damaged: BTreeMap<String, Box<Damage>>,
    pending: BTreeMap<String, usize>,
    /// The documents whose `links` or `pending` changed. Most commits change
    /// neither.
    changed: Changed,
    /// The revision of the topic up to which this has the commits of every
    /// process. Only with a shared store.
    followed: Option<u64>,
}
impl State {
    fn install(&mut self, key: String, revision: u64, mut next: Image) {
        if self
            .sources
            .get(&key)
            .is_some_and(|old| old.revision >= revision)
        {
            return;
        }
        let known = self.sources.remove(&key);
        let document = DocumentKey::from_storage_key(&key);
        if known.is_none() && self.followed.is_some() {
            // Nobody could see it here before, see `ParentIndex::knows`.
            match &document {
                Ok(document) => self.changed.note(&document.document_id),
                Err(_) => self.changed.doubt(),
            }
        }
        let old = known.unwrap_or_default();
        if old.damage.is_some() {
            self.damaged.remove(&old.id);
        }
        if let Some(damage) = &next.damage {
            self.damaged.insert(next.id.clone(), damage.clone());
        }
        if !old.children().eq(next.children())
            || old.damage != next.damage
            || (old.id != next.id && !next.targets.is_empty())
        {
            for child in old.children() {
                self.changed.note(child);
                self.unlink(child, &old.id);
            }
            for child in next.children() {
                self.changed.note(child);
                let parents = self.links.entry(child.clone()).or_default();
                parents.insert(next.id.clone());
            }
        }
        next.revision = revision;
        if let Ok(document) = document
            && document.branch != "main"
        {
            self.branched.insert(document.document_id);
        }
        self.sources.insert(key, next);
    }
    fn unlink(&mut self, child: &str, parent: &str) {
        if let Some(parents) = self.links.get_mut(child) {
            parents.remove(parent);
            if parents.is_empty() {
                self.links.remove(child);
            }
        }
    }
    /// Apply an append to the image of the head before it. False if the image
    /// is of another head, and must be read again.
    fn extend(&mut self, key: &str, from: u64, revision: u64, step: &Step) -> bool {
        let Some(mut image) = self.sources.remove(key) else {
            return false;
        };
        let known = image.revision == from && step.extends(&image);
        if known {
            for (child, present) in &step.changes {
                if *present {
                    image.targets.insert(child.clone());
                    let parents = self.links.entry(child.clone()).or_default();
                    parents.insert(image.id.clone());
                } else {
                    image.targets.remove(child);
                    self.unlink(child, &image.id);
                }
                self.changed.note(child);
            }
            image.revision = revision;
        }
        self.sources.insert(key.to_owned(), image);
        known
    }
    /// Apply a commit of any process. False if the head must be read again.
    fn follow(&mut self, step: Step) -> bool {
        // Without a guard nobody knows which head this was.
        let Some(from) = step.from else {
            return false;
        };
        let known = self.sources.get(&step.key).map(|image| image.revision);
        if known.is_some_and(|known| known > from) {
            return true;
        }
        if from == 0 && step.next.generation == 0 {
            self.install(step.key.clone(), 1, step.first());
            return true;
        }
        // The commits between the two changed nothing here.
        known.is_some_and(|known| self.extend(&step.key, known, from + 1, &step))
    }
    /// Whether one of these documents, or an ancestor of it, changed.
    fn touches(&self, since: u64, rights: &[String], has: &dyn Fn(&str) -> bool) -> bool {
        let Some(changed) = self.changed.since(since) else {
            return true;
        };
        let mut todo: Vec<_> = changed.chain(rights.iter().map(String::as_str)).collect();
        let mut done = BTreeSet::new();
        let mut below = 0;
        while let Some(next) = todo.pop() {
            if !done.insert(next) {
                continue;
            }
            if has(next) {
                return true;
            }
            let key = DocumentKey::main(next).storage_key();
            let children = self.sources.get(&key).map(|image| image.children());
            for child in children.into_iter().flatten() {
                below += 1;
                if below > BELOW {
                    return true;
                }
                todo.push(child);
            }
        }
        false
    }
    /// Whether a commit changes the parents of this document or of an ancestor.
    fn blocked(&self, id: &str) -> bool {
        let is_pending = |next: &str| self.pending.contains_key(next).then_some(());
        !self.pending.is_empty() && self.above(id, is_pending).is_some()
    }
    /// The first damaged ancestor. Its own record does not matter here for the
    /// document itself, because its rights are not in it.
    fn damaged_above(&self, id: &str) -> Option<&Damage> {
        if self.damaged.is_empty() {
            return None;
        }
        self.above(id, |next| self.damaged.get(next).filter(|_| next != id))
            .map(|damage| &**damage)
    }
    /// The first answer about the document or one of its ancestors.
    fn above<'a, T>(&'a self, id: &'a str, look: impl Fn(&str) -> Option<T>) -> Option<T> {
        let mut todo = vec![id];
        let mut done = BTreeSet::new();
        while let Some(next) = todo.pop() {
            let found = look(next);
            if found.is_some() {
                return found;
            }
            if done.insert(next)
                && let Some(parents) = self.links.get(next)
            {
                todo.extend(parents.iter().map(String::as_str));
            }
        }
        None
    }
}

/// A read-only, live view of the canonical inheritance graph.
#[derive(Clone, Default)]
pub struct ParentIndex(Arc<RwLock<State>>, Option<Arc<limited::Limited>>);
impl ParentIndex {
    pub(crate) fn new(
        store: &Arc<dyn Store>,
        limit: Option<usize>,
        reported: &Arc<Reported>,
    ) -> Self {
        let new = |limit| limited::Limited::new(store.clone(), limit, reported.clone());
        let limited = limit.map(|limit| Arc::new(new(limit)));
        Self(Default::default(), limited)
    }
    fn edit(&self) -> ph_store::Result<RwLockWriteGuard<'_, State>> {
        self.0.write().map_err(|_| unavailable())
    }
    /// A commit no longer changes the parents of these documents.
    fn release(&self, touched: &BTreeSet<String>) -> ph_store::Result<()> {
        let mut state = self.edit()?;
        for child in touched {
            state.changed.note(child);
            if let Some(count) = state.pending.get_mut(child) {
                *count -= 1;
                if *count == 0 {
                    state.pending.remove(child);
                }
            }
        }
        Ok(())
    }
    /// This number moves with each change that can affect a decision.
    pub fn version(&self) -> anyhow::Result<u64> {
        if let Some(limited) = &self.1 {
            return Ok(limited.version()?);
        }
        Ok(self.0.read().map_err(|_| unavailable())?.changed.now())
    }
    /// Whether a decision about one of these documents can have changed since
    /// this version. `rights` are the documents whose own rights changed.
    pub fn touches(
        &self,
        since: u64,
        rights: &[String],
        has: &dyn Fn(&str) -> bool,
    ) -> anyhow::Result<bool> {
        if let Some(limited) = &self.1 {
            return Ok(limited.touches(since, rights, has)?);
        }
        let state = self.0.read().map_err(|_| unavailable())?;
        Ok(state.touches(since, rights, has))
    }
    /// Decisions fail closed for a target or ancestor changing parents until
    /// storage reports whether its transaction was durable.
    pub fn check(&self, id: &str, decision: impl FnOnce(&Links) -> bool) -> bool {
        match self.decide(id, decision) {
            Ok(answer) => answer == Some(true),
            Err(error) => {
                // The log has each damaged record once.
                if crate::damage(&error).is_none() {
                    tracing::error!("nobody can use {id} now: {error:#}");
                }
                false
            }
        }
    }
    /// Like `check`, but tells a refusal from a question that cannot be
    /// answered yet. `None` means that a commit is changing the parents. If
    /// nobody can read an ancestor, that is the error until the repair, because
    /// its grants and its protection can both count. The links can be only
    /// those of the document and its ancestors.
    pub fn decide(
        &self,
        id: &str,
        decision: impl FnOnce(&Links) -> bool,
    ) -> anyhow::Result<Option<bool>> {
        if let Some(limited) = &self.1 {
            return Ok(limited.ancestors(id)?.map(|links| decision(&links)));
        }
        let state = self.0.read().map_err(|_| unavailable())?;
        if let Some(damage) = state.damaged_above(id) {
            return Err(StoreError::from(damage.clone()).into());
        }
        Ok((!state.blocked(id)).then(|| decision(&state.links)))
    }
    /// False for a document that this process has not heard of yet, although
    /// another one can have made it. Nobody may see it here before
    /// [`Reactor::renew`], because it can have an owner. A process with a store
    /// of its own knows every document.
    pub fn knows(&self, id: &str) -> bool {
        self.0.read().is_ok_and(|state| {
            state.followed.is_none()
                || state.branched.contains(id)
                || state
                    .sources
                    .contains_key(&DocumentKey::main(id).storage_key())
        })
    }
    /// Whether a document already names this one as its child.
    pub fn has_parents(&self, id: &str) -> anyhow::Result<bool> {
        if let Some(limited) = &self.1 {
            // During a commit a document can get its first parent.
            return Ok(limited
                .parents(id)?
                .is_none_or(|parents| !parents.is_empty()));
        }
        let state = self.0.read().map_err(|_| unavailable())?;
        Ok(state.links.contains_key(id))
    }
    /// Every document that exists on the main branch and that somebody can read.
    pub async fn documents(&self) -> anyhow::Result<Vec<String>> {
        if let Some(limited) = &self.1 {
            return Ok(limited.documents().await?);
        }
        let state = self.0.read().map_err(|_| unavailable())?;
        let sound = state
            .sources
            .values()
            .filter(|image| image.damage.is_none());
        let ids = sound.map(|image| &image.id);
        Ok(ids.filter(|id| !id.is_empty()).cloned().collect())
    }
    /// The links of all documents, also those of a damaged one.
    pub fn snapshot(&self) -> anyhow::Result<Links> {
        if let Some(limited) = &self.1 {
            return Ok(limited.snapshot()?);
        }
        self.0
            .read()
            .map(|s| s.links.clone())
            .map_err(|_| anyhow::anyhow!("parent index unavailable"))
    }
}
fn unavailable() -> StoreError {
    StoreError::Backend("parent index unavailable".into())
}
impl Reactor {
    pub fn parent_index(&self) -> ParentIndex {
        let new = || ParentIndex::new(&self.0.store, self.access_cache(), &self.0.reported);
        self.0.parents.get_or_init(new).clone()
    }
    /// How many documents keep their parents and permissions in memory, see
    /// [`Config::access_cache`]. `None` for all, also if the store can not work
    /// with less: other processes write to it, or its answers take time.
    pub fn access_cache(&self) -> Option<usize> {
        let store = self.store();
        let limited = store.at_once().is_some() && store.shared().is_none();
        self.0.config.access_cache.filter(|_| limited)
    }
    /// Call during startup, after installing the observer and before serving.
    /// Version checks also cover a recovery writer racing with the scan.
    pub async fn load_parents(&self) -> anyhow::Result<()> {
        let Some(index) = self.0.parents.get() else {
            return Ok(());
        };
        self.verify_profile().await?;
        if let Some(limited) = &index.1 {
            return Ok(limited.clear()?);
        }
        if self.shares() {
            let revision = self
                .store()
                .get(changes::NAMESPACE, PARENTS)
                .await?
                .revision;
            let _turn = self.0.following.lock().await;
            return self.replace_parents(index, revision).await;
        }
        self.load_parts(index).await
    }
    /// Add all documents of the store.
    async fn load_parts(&self, index: &ParentIndex) -> anyhow::Result<()> {
        let ends = PARTS.iter().map(|end| Some(*end)).chain([None]);
        let begins = [None].into_iter().chain(PARTS.map(Some));
        // The parts end when nobody waits for them any more.
        let waiting = Arc::new(());
        let parts = begins.zip(ends).map(|(begin, end)| {
            let (reactor, index) = (self.clone(), index.clone());
            let waiting = Arc::downgrade(&waiting);
            ph_rt::spawn(async move {
                let stopped = || waiting.strong_count() == 0;
                reactor.load_part(&index, begin, end, stopped).await
            })
        });
        let mut damaged = vec![];
        for part in parts.collect::<Vec<_>>() {
            damaged.extend(part.await??);
        }
        self.install_damaged(index, damaged).await
    }
    /// Add the documents between these two names, and return the damaged ones.
    async fn load_part(
        &self,
        index: &ParentIndex,
        begin: Option<&str>,
        end: Option<&str>,
        stopped: impl Fn() -> bool,
    ) -> anyhow::Result<Vec<Lost>> {
        let mut damaged = vec![];
        let mut after = begin.map(str::to_owned);
        loop {
            let page = self.scan_sound(HEAD, "", after.as_deref(), 256).await?;
            // No name is equal to a border, because the borders are incomplete.
            let is_here = |key: &str| end.is_none_or(|end| key < end);
            after = page.next.filter(|next| is_here(next));
            for row in page.entries {
                if !is_here(&row.key) {
                    break;
                }
                match self.parent_image(&row.key, row.revision, row.value).await {
                    Ok((revision, image)) => index.edit()?.install(row.key, revision, image),
                    Err(error) => {
                        damaged.push(lost(&row.key, row.revision, &error).ok_or(error)?);
                    }
                }
            }
            let found = page.damaged.into_iter().filter(|one| is_here(&one.key));
            damaged.extend(found.map(|one| (one.key.clone(), one.revision, one)));
            if after.is_none() || stopped() {
                return Ok(damaged);
            }
        }
    }
    /// Read all parents again, at least as of this revision of the topic.
    async fn replace_parents(&self, index: &ParentIndex, mut revision: u64) -> anyhow::Result<()> {
        loop {
            let next = ParentIndex::default();
            next.edit()?.followed = Some(revision);
            if self.read_parents(&next, &mut revision).await? {
                let mut next = std::mem::take(&mut *next.edit()?);
                let mut state = index.edit()?;
                next.pending = std::mem::take(&mut state.pending);
                next.changed.doubt_at(state.changed.now() + 1);
                *state = next;
                return Ok(());
            }
        }
    }
    /// The heads come in pages, and others write meanwhile. Nobody may see a new
    /// document from a later page before its parents and its owner, so this
    /// follows both. False if it fell too far behind.
    async fn read_parents(&self, next: &ParentIndex, revision: &mut u64) -> anyhow::Result<bool> {
        let mut parts = std::pin::pin!(self.load_parts(next));
        let mut done = false;
        loop {
            if !done && let Ok(loaded) = ph_rt::time::timeout(FOLLOW, &mut parts).await {
                loaded?;
                done = true;
            }
            let [parents, permissions] = self.news_of_rights().await?;
            if parents == *revision {
                if done {
                    self.ask_guardians(permissions).await?;
                    return Ok(true);
                }
                continue;
            }
            let known = std::mem::replace(revision, parents);
            if !self.catch_up_parents(next, known, parents).await? {
                return Ok(false);
            }
        }
    }
    /// Learn what every process did to the parents, up to this revision of the
    /// topic [`PARENTS`]. Until then a grant that ended can still pass.
    pub(crate) async fn follow_parents(&self, revision: u64) -> anyhow::Result<()> {
        let Some(index) = self.0.parents.get() else {
            return Ok(());
        };
        let followed = || anyhow::Ok(index.0.read().map_err(|_| unavailable())?.followed);
        if followed()?.is_some_and(|known| known >= revision) {
            return Ok(());
        }
        let _turn = self.0.following.lock().await;
        let follow = async {
            let caught_up = match followed()? {
                Some(known) if known >= revision => true,
                Some(known) => self.catch_up_parents(index, known, revision).await?,
                None => false,
            };
            if !caught_up {
                self.replace_parents(index, revision).await?;
            }
            Ok(())
        };
        Share::needed().hold(follow).await
    }
    /// Apply what happened between two revisions of the topic. False if the
    /// store does not have all of it any more.
    async fn catch_up_parents(
        &self,
        index: &ParentIndex,
        known: u64,
        revision: u64,
    ) -> anyhow::Result<bool> {
        let missed = changes::since(self.store().as_ref(), PARENTS, revision, known).await?;
        let steps = missed.and_then(|items| {
            let items = items.into_iter().map(serde_json::from_value);
            items.collect::<Result<Vec<Vec<Step>>, _>>().ok()
        });
        let Some(steps) = steps else {
            return Ok(false);
        };
        let mut stale = BTreeSet::new();
        {
            let mut state = index.edit()?;
            for step in steps.into_iter().flatten() {
                let key = step.key.clone();
                if !state.follow(step) {
                    stale.insert(key);
                }
            }
        }
        self.reload_parents(index, stale.iter()).await?;
        index.edit()?.followed = Some(revision);
        Ok(true)
    }
    /// The image of a head with its targets. It can be of a later head than
    /// the one that the caller read.
    async fn parent_image(
        &self,
        name: &str,
        revision: u64,
        value: Value,
    ) -> anyhow::Result<(u64, Image)> {
        let mut image = Image::from_head(Some(&value));
        let Some(mut head) = parent_head(name, revision, value)? else {
            return Ok((revision, image));
        };
        let mut revision = revision;
        for _ in 0..MAX_TRIES {
            if self.link(&mut head.document, head.links).await? {
                let edges = head.document.relationships.into_iter();
                image.targets = edges
                    .filter(|edge| edge.relationship_type == "child")
                    .map(|edge| edge.target_id)
                    .collect();
                return Ok((revision, image));
            }
            let record = self.store().get(HEAD, name).await?;
            revision = record.revision;
            image = Image::from_head(record.value.as_ref());
            let next = record.value.map(|value| parent_head(name, revision, value));
            let Some(next) = next.transpose()?.flatten() else {
                return Ok((revision, image));
            };
            head = next;
        }
        Err(crate::over_limit())
    }
    /// Add documents whose head or links nobody can read.
    async fn install_damaged(&self, index: &ParentIndex, damaged: Vec<Lost>) -> anyhow::Result<()> {
        let main = |name: &str| {
            let key = DocumentKey::from_storage_key(name).ok();
            key.filter(|key| key.branch == "main")
        };
        let keys: Vec<_> = damaged.iter().filter_map(|(name, ..)| main(name)).collect();
        let mut children = self.children_beside(&keys).await?;
        for (name, revision, damage) in damaged {
            self.leave_out(&damage);
            let image = main(&name).map(|key| Image {
                live: true,
                targets: children.remove(&key).unwrap_or_default(),
                id: key.document_id,
                damage: Some(damage.into()),
                ..Default::default()
            });
            index
                .edit()?
                .install(name, revision, image.unwrap_or_default());
        }
        Ok(())
    }
    async fn reload_parents(
        &self,
        index: &ParentIndex,
        keys: impl Iterator<Item = &String>,
    ) -> anyhow::Result<()> {
        let mut damaged = vec![];
        for key in keys {
            let (revision, image) = match self.store().get(HEAD, key).await {
                Ok(Record { revision, value }) => match value {
                    Some(value) => (revision, self.parent_image(key, revision, value).await),
                    None => (revision, Ok((revision, Image::default()))),
                },
                Err(error) => (0, Err(error.into())),
            };
            match image {
                Ok((revision, image)) => index.edit()?.install(key.clone(), revision, image),
                Err(error) => damaged.push(lost(key, revision, &error).ok_or(error)?),
            }
        }
        self.install_damaged(index, damaged).await
    }
    /// The write is durable, but its parents could not be read. The children
    /// stay blocked until they can, so that no grant that ended still passes.
    fn reload_later(&self, index: ParentIndex, stale: Vec<String>, touched: BTreeSet<String>) {
        // The retry must not keep a closed Reactor alive.
        let (reactor, author) = (Arc::downgrade(&self.0), self.1.clone());
        let retry = async move {
            loop {
                crate::wait(1000).await;
                let Some(inner) = reactor.upgrade() else {
                    return;
                };
                let reactor = Reactor(inner, author.clone(), crate::State::Durable, None);
                let read = match reactor.shares() {
                    true => reactor.renew().await,
                    false => reactor.reload_parents(&index, stale.iter()).await,
                };
                match read {
                    Ok(()) => {
                        let _ = index.release(&touched);
                        return;
                    }
                    Err(error) => tracing::warn!("the parent index still waits: {error:#}"),
                }
            }
        };
        ph_rt::spawn(retry);
    }
    async fn commit_limited(
        &self,
        batch: Commit,
        told: &[Told],
        index: Arc<limited::Limited>,
    ) -> ph_store::Result<Receipt> {
        let (reactor, told) = (self.clone(), told.to_vec());
        let apply = async move {
            let marked = index.begin(&batch)?;
            let result = reactor.commit_told(batch, &told, None).await;
            index.end(marked, result.is_ok())?;
            result
        };
        // As below, a caller that goes away must not split the two.
        ph_rt::spawn(crate::handed(Share::needed(), apply))
            .await
            .map_err(|_| unavailable())?
    }
    /// `told` are the events of this commit that no job has.
    pub(crate) async fn commit_heads(
        &self,
        batch: Commit,
        told: &[Told],
    ) -> ph_store::Result<Receipt> {
        self.commit_heads_with(batch, told, &[]).await
    }
    /// Like `commit_heads`. The heads with these names have the same place among
    /// the parents as the ones before them, see [`same_place`].
    pub(crate) async fn commit_heads_with(
        &self,
        batch: Commit,
        told: &[Told],
        quiet: &[String],
    ) -> ph_store::Result<Receipt> {
        let index = self.0.parents.get().cloned();
        if index.is_none() && !self.shares() {
            return self.store().commit(batch).await;
        }
        if let Some(limited) = index.as_ref().and_then(|index| index.1.clone()) {
            return self.commit_limited(batch, told, limited).await;
        }
        let mut children = links::inherited(&batch);
        let steps = batch
            .changes
            .iter()
            .enumerate()
            .filter(|(_, (ns, _, _))| ns == HEAD)
            .map(|(position, (_, key, value))| Step {
                position,
                from: batch
                    .guards
                    .iter()
                    .find(|(ns, name, _)| ns == HEAD && name == key)
                    .map(|(_, _, revision)| *revision),
                changes: children.remove(key).unwrap_or_default(),
                next: Image::from_head(value.as_ref()),
                key: key.clone(),
            })
            .collect::<Vec<_>>();
        if steps.is_empty() {
            return self.commit_told(batch, told, None).await;
        }
        let Some(index) = index else {
            // Every edit of every document would write the same record.
            let is_quiet = |step: &Step| step.changes.is_empty() && quiet.contains(&step.key);
            let passed: Vec<_> = steps.iter().filter(|step| !is_quiet(step)).collect();
            let passed = (!passed.is_empty()).then(|| json!(passed));
            return self.commit_told(batch, told, passed).await;
        };
        let reactor = self.clone();
        let told = told.to_vec();
        let apply = async move {
            let shares = reactor.shares();
            if shares {
                // This also has the last commit that gave each document of the
                // batch another place, so the comparison below is right.
                let latest = reactor.renew().await;
                latest.map_err(|error| StoreError::Backend(error.to_string()))?;
            }
            let mut passed = vec![];
            let touched = {
                let mut state = index.edit()?;
                let mut touched = BTreeSet::new();
                for step in &steps {
                    let old = state.sources.get(&step.key);
                    let same = old.is_some_and(|old| step.extends(old));
                    if !same || !step.changes.is_empty() {
                        passed.push(step);
                    }
                    touched.extend(step.changes.keys().cloned());
                    // Every other child can change its parents too.
                    if let Some(old) = state.sources.get(&step.key)
                        && !step.extends(old)
                    {
                        touched.extend(old.targets.iter().cloned());
                    }
                }
                for child in &touched {
                    state.changed.note(child);
                    *state.pending.entry(child.clone()).or_default() += 1;
                }
                touched
            };
            let passed = (!passed.is_empty()).then(|| json!(passed));
            let quiet = passed.is_none();
            let result = reactor.commit_told(batch, &told, passed).await;
            let mut stale = Vec::new();
            if shares {
                if quiet && result.is_ok() {
                    index.release(&touched)?;
                    return result;
                }
                // The topic has this commit, in its place among the others.
                if let Err(error) = reactor.renew().await {
                    tracing::error!("the parent index is not up to date: {error:#}");
                    reactor.reload_later(index, stale, touched);
                    return result;
                }
            } else if let Ok(receipt) = &result {
                let mut state = index.edit()?;
                for step in steps {
                    let revision = receipt.revisions[step.position];
                    let from = step.from.unwrap_or_default();
                    if from == 0 && step.next.generation == 0 {
                        state.install(step.key.clone(), revision, step.first());
                    } else if !state.extend(&step.key, from, revision, &step) {
                        stale.push(step.key);
                    }
                }
            }
            if let Err(error) = reactor.reload_parents(&index, stale.iter()).await {
                tracing::error!("the parent index is not up to date: {error:#}");
                reactor.reload_later(index, stale, touched);
                return result;
            }
            index.release(&touched)?;
            result
        };
        // Caller cancellation must not split the durable change and cache
        // publication. The authorized host registers the index on native.
        ph_rt::spawn(crate::handed(Share::needed(), apply))
            .await
            .map_err(|_| unavailable())?
    }
}

/// What one commit does to the parents of one head.
#[derive(Serialize, Deserialize)]
struct Step {
    #[serde(skip)]
    position: usize,
    key: String,
    /// The revision of the head that the commit replaces.
    from: Option<u64>,
    changes: BTreeMap<String, bool>,
    next: Image,
}
impl Step {
    /// The image of a new document.
    fn first(self) -> Image {
        let added = self.changes.into_iter().filter(|(_, present)| *present);
        Image {
            targets: added.map(|(child, _)| child).collect(),
            ..self.next
        }
    }
    /// Whether `changes` is all that this commit does to these parents.
    fn extends(&self, old: &Image) -> bool {
        self.next.live
            && old.damage.is_none()
            && old.live
            && self.next.generation == old.generation
            && self.next.id == old.id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_question_during_a_commit_has_no_answer_yet() -> anyhow::Result<()> {
        let index = ParentIndex::default();
        let image = |id: &str, child: &str| Image {
            id: id.into(),
            live: true,
            targets: BTreeSet::from([child.to_owned()]),
            ..Default::default()
        };
        {
            let mut state = index.0.write().unwrap();
            state.install("a".into(), 1, image("root", "child"));
            state.install("b".into(), 1, image("child", "leaf"));
            state.pending.insert("child".into(), 1);
        }
        // An ancestor of the leaf changes, so the leaf waits too.
        assert_eq!(index.decide("leaf", |_| true)?, None);
        assert_eq!(index.decide("root", |_| false)?, Some(false));
        index.0.write().unwrap().pending.clear();
        assert_eq!(
            index.decide("leaf", |links| links.contains_key("leaf"))?,
            Some(true)
        );
        let documents = futures::executor::block_on(index.documents())?;
        assert_eq!(documents, ["root", "child"]);

        // Nobody can read the root, so nobody can decide about what is below.
        let damage = Damage::new(HEAD, "a", 2);
        let damaged = Image {
            damage: Some(damage.into()),
            ..image("root", "child")
        };
        index.edit()?.install("a".into(), 2, damaged);
        assert_eq!(index.decide("root", |_| true)?, Some(true));
        for below in ["child", "leaf"] {
            let error = index.decide(below, |_| true).unwrap_err();
            assert_eq!(crate::damage(&error).unwrap().key, "a");
        }
        let since = index.version()?;
        index.edit()?.install("a".into(), 3, image("root", "child"));
        assert_eq!(index.decide("leaf", |_| true)?, Some(true));
        assert!(index.touches(since, &[], &|id| id == "child")?);
        Ok(())
    }
}
