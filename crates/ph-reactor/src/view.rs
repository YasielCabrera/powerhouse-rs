use crate::execution::Head;
mod around;
mod thin;

use crate::index::{ACCESS, Access};
use crate::links::{Linked, Published, is_child};
use crate::{
    Audience, ConsistencyToken, Document, DocumentKey, Edge, Followed, Job, LinkPosition,
    MAX_TRIES, Reactor, Row, Subject, Targets, VIEW, Window, event_row, over_limit,
};
use anyhow::{Context, Result, ensure};
use ph_history::{Projection, grouped_targets, recent_targets};
use ph_policy::{Groups, ReadGate, reads_on_state, referenced_group_ids};
use ph_rt::time::Instant;
use ph_store::{Damage, StoreError, scan_around};
use ph_wire::Fault;
use ph_wire::{AUTH, DOCUMENT, GLOBAL, LOCAL, parse_millis};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

/// The in-memory store never waits. Let other tasks and timers run between
/// two pages of a long read.
pub(crate) use ph_rt::yield_now as pause;

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Filter {
    pub branch: Option<String>,
    #[serde(rename = "type")]
    pub document_type: Option<String>,
    pub parent_id: Option<String>,
    pub scopes: Option<Vec<String>>,
    pub include_deleted: bool,
}
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct OperationFilter {
    pub scopes: Option<Vec<String>>,
    pub action_types: Option<Vec<String>>,
    pub since_revision: Option<u32>,
    pub timestamp_from: Option<String>,
    pub timestamp_to: Option<String>,
    pub effective: bool,
}

/// An operation filter with its times read once.
pub(crate) struct Selection<'a> {
    filter: &'a OperationFilter,
    from: Option<i64>,
    to: Option<i64>,
}
impl<'a> Selection<'a> {
    pub fn new(filter: &'a OperationFilter) -> Result<Self> {
        let time = |value: &Option<String>| value.as_deref().map(parse_millis).transpose();
        Ok(Self {
            from: time(&filter.timestamp_from)?,
            to: time(&filter.timestamp_to)?,
            filter,
        })
    }
    pub fn contains(&self, op: &crate::Operation) -> Result<bool> {
        let action = &op.action;
        let ms = parse_millis(&action.timestamp_utc_ms)?;
        let named = |names: &Option<Vec<String>>, name: &String| {
            let names = names.as_ref();
            names.is_none_or(|names| names.is_empty() || names.contains(name))
        };
        Ok(named(&self.filter.scopes, &action.scope)
            && named(&self.filter.action_types, &action.kind)
            && self.filter.since_revision.is_none_or(|r| op.index >= r)
            && self.from.is_none_or(|from| ms >= from)
            && self.to.is_none_or(|to| ms <= to))
    }
}

type Permissions = std::sync::Arc<dyn Fn(&Subject, &str) -> bool + Send + Sync>;
#[derive(Clone)]
pub struct View {
    pub(crate) reactor: Reactor,
    pub subject: Subject,
    pub(crate) permissions: Option<Permissions>,
    /// Set only for the host's own trusted code, see `unrestricted`.
    pub(crate) unrestricted: bool,
    /// A damaged document is an error, see `complete`.
    pub(crate) complete: bool,
}

/// Minimal, subject-scoped routing data from the authoritative write head.
/// Links and group references are disclosed only for readable scopes.
/// A signed snapshot can require additional scopes even when the document
/// itself is visible to the caller.
#[derive(Debug, Default)]
pub struct ReplicationBasis {
    pub protocols: Value,
    pub deleted: bool,
    pub members: BTreeSet<String>,
    /// Empty only for a group that the caller cannot read, or if it is closed.
    pub scopes: BTreeSet<String>,
    pub transferable: bool,
    /// Another document can change who reads a group, by naming it.
    pub group: bool,
    /// Nobody knows now who can read it, because it names a closed group. The
    /// other fields say nothing.
    pub closed: bool,
    /// Nobody can read its records now. Only `leads` says something then.
    pub damaged: bool,
    /// Whether the damaged document has children here.
    pub leads: bool,
}

impl Reactor {
    /// A token is a set of physical stream positions. Ordinals and logical
    /// action counts cannot substitute for those positions after a rewind.
    pub async fn consistent(&self, token: &ConsistencyToken) -> Result<bool> {
        ensure!(
            token.version == 1,
            Fault::BAD_USER_INPUT.because(format!(
                "Unsupported consistency token version {}",
                token.version
            ))
        );
        // Rewinds can write many physical occurrences for one input. A
        // single projection read covers all coordinates for that key.
        let mut required = BTreeMap::<DocumentKey, BTreeMap<&str, u32>>::new();
        for c in &token.coordinates {
            let key = DocumentKey::new(&c.document_id, &c.branch);
            key.validate()?;
            ph_wire::validate_name(&c.scope)?;
            let index = required
                .entry(key)
                .or_default()
                .entry(&c.scope)
                .or_default();
            *index = (*index).max(c.operation_index);
            ensure!(
                required.len() <= self.config().max_actions,
                self.exceeded(
                    "invalid consistency token: it names too many documents",
                    "maxActions",
                    self.config().max_actions
                )
            );
        }
        for (key, positions) in required {
            ensure!(
                !self.store().is_purged(&key.document_id).await?,
                Fault::purged(&key.document_id)
            );
            self.verify_profile().await?;
            // The positions are enough here, and the state can be large.
            let view = self.latest(VIEW, &key.storage_key()).await?.value;
            if view.is_none_or(|view| {
                let revision = |scope| view["revisions"][scope].as_u64().unwrap_or(0);
                let mut positions = positions.iter();
                positions.any(|(scope, &index)| revision(*scope) <= u64::from(index))
            }) {
                return Ok(false);
            }
        }
        Ok(true)
    }
    pub(crate) fn late(&self, what: impl std::fmt::Display) -> String {
        let seconds = self.config().read_timeout.as_secs_f64();
        format!(
            "{what}. The limit {}limits.readSeconds is {seconds}",
            self.config().settings
        )
    }
    pub async fn wait_for(&self, token: &ConsistencyToken) -> Result<()> {
        let start = Instant::now();
        let mut events = self.0.events.subscribe();
        let mut patience = crate::Patience::default();
        while !self.consistent(token).await? {
            ensure!(
                start.elapsed() < self.config().read_timeout,
                Fault::CONSISTENCY_TIMEOUT.because(self.late("the write is not readable yet"))
            );
            let mut keys = token
                .coordinates
                .iter()
                .map(|c| DocumentKey::new(&c.document_id, &c.branch));
            let here = keys.all(|key| self.0.scheduler.follows(&key));
            crate::wake_on(&mut events, &mut patience, here, |event| {
                // A job can also change other documents than its own.
                matches!(event, crate::Event::Job { key, status: crate::JobStatus::ReadReady, .. }
                | crate::Event::Document { key, .. } if token.coordinates.iter().any(|c| {
                    c.document_id == key.document_id && c.branch == key.branch
                }))
            })
            .await;
        }
        Ok(())
    }
}

/// One closed group must not stop an answer about many documents. It leaves out
/// those that name the group.
pub fn unless_closed<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Err(error) if Fault::GROUP_CLOSED.caused(&error) => Ok(None),
        result => result.map(Some),
    }
}
/// Only a document that exists has links. Without its state, nobody can tell
/// whether it still passes rights on to its children.
pub(crate) fn checked(head: Head, key: &str, revision: u64) -> Result<Head, StoreError> {
    let doc = &head.document;
    let exists = head.links.count == 0 || doc.state[DOCUMENT].is_object();
    if doc.key().storage_key() == key && exists {
        return Ok(head);
    }
    Err(Damage::new(crate::HEAD, key, revision).into())
}
fn every_scope() -> BTreeSet<String> {
    [GLOBAL, LOCAL, DOCUMENT, AUTH, ph_wire::HEADER]
        .map(str::to_owned)
        .into()
}
fn retain_scopes(doc: &mut Document, allowed: &BTreeSet<String>) {
    for bag in [&mut doc.state, &mut doc.initial_state] {
        if let Some(obj) = bag.as_object_mut() {
            obj.retain(|scope, _| allowed.contains(scope));
        }
    }
    doc.revisions.retain(|scope, _| allowed.contains(scope));
    doc.hashes.retain(|scope, _| allowed.contains(scope));
}

/// The actions with a retraction for each step of an undo or a redo. `None` if
/// these operations have too few steps.
fn expand(
    key: &DocumentKey,
    permitted: &BTreeSet<String>,
    mut projection: Projection,
    whole: bool,
    actions: Vec<crate::Action>,
) -> Result<Option<Vec<Vec<crate::Action>>>> {
    let mut result = vec![];
    let mut total = 0;
    for action in actions {
        let scope = &action.scope;
        ensure!(permitted.contains(scope), Fault::DOCUMENT_NOT_FOUND);
        let mut group = vec![];
        if matches!(action.kind.as_str(), "UNDO" | "REDO") {
            ensure!(
                action.signer_key().is_none() && matches!(scope.as_str(), GLOBAL | LOCAL),
                "invalid retraction"
            );
            let count = match action.input.get("count") {
                None | Some(Value::Null) => 1,
                Some(n) => n.as_u64().context("invalid count")?,
            };
            ensure!(
                (1..=256).contains(&count) && total + count <= 256,
                "invalid count"
            );
            total += count;
            for _ in 0..count {
                let rows = projection
                    .rows
                    .iter()
                    .filter(|o| o.action.scope == *scope)
                    .collect::<Vec<_>>();
                let targets = ph_history::targets(&rows, &projection.applied);
                // Nothing before an edit that is still there can be done again.
                let decided = action.kind == "REDO" && targets.undo_target.is_some();
                let target = if action.kind == "UNDO" {
                    targets.undo_target
                } else {
                    targets.redo_target
                };
                let Some(target) = target else {
                    ensure!(!whole && !decided, "no applicable undo or redo target");
                    return Ok(None);
                };
                let retract =
                    crate::Action::scoped(scope, "RETRACT", serde_json::json!({"target":target}));
                projection
                    .rows
                    .push(crate::Operation::new(key, retract.clone()));
                group.push(retract);
            }
        } else {
            projection.applied.insert(action.id.clone());
            projection
                .rows
                .push(crate::Operation::new(key, action.clone()));
            group.push(action);
        }
        result.push(group);
    }
    Ok(Some(result))
}

impl View {
    /// Read every document and scope, whatever its policy says. This is for
    /// code that the host itself trusts with the whole store. Never use it to
    /// answer a caller.
    pub fn unrestricted(mut self) -> Self {
        self.unrestricted = true;
        self
    }
    /// Apply an additional host read policy at every lookup, including
    /// indirect grants inherited from a document referencing a group.
    pub fn with_permissions(
        mut self,
        filter: impl Fn(&Subject, &str) -> bool + Send + Sync + 'static,
    ) -> Self {
        let prior = self.permissions.take();
        self.permissions = Some(Arc::new(move |subject, id| {
            prior.as_ref().is_none_or(|p| p(subject, id)) && filter(subject, id)
        }));
        self
    }
    /// The place of the last write of a document in the order of this store,
    /// or 0 without one. The times in the operations of a peer do not tell
    /// when they arrived here. `revisions` are the ones of the document.
    pub async fn last_write(
        &self,
        key: &DocumentKey,
        revisions: &BTreeMap<String, u32>,
    ) -> Result<u64> {
        let mut last = 0;
        for (scope, revision) in revisions {
            let Some(index) = revision.checked_sub(1) else {
                continue;
            };
            let stream = ph_store::Stream::new(&key.document_id, &key.branch, scope);
            let events = self.reactor.store().stream(&stream, index.into(), 1);
            last = events.await?.first().map_or(last, |e| last.max(e.ordinal));
        }
        Ok(last)
    }
    /// Host-level visibility of an identifier, including a purge notification
    /// for which no document remains. Live content must also pass `access`.
    pub fn permitted(&self, id: &str) -> bool {
        self.permissions
            .as_ref()
            .is_none_or(|filter| filter(&self.subject, id))
    }
    /// Whether this caller hears about the erasure of a document that this
    /// audience could read.
    pub fn hears_of(&self, audience: Option<&Audience>) -> bool {
        self.permissions.is_none() || audience.is_none_or(|one| one.includes(&self.subject))
    }
    /// Whether this reader may see a document that names the group. A damaged
    /// one counts only if no other document tells it.
    async fn serves_roster(&self, group: &str) -> Result<bool> {
        let prefix = crate::execution::reference_key(group, "");
        let store = self.reactor.store().as_ref();
        let limit = ph_policy::MAX_AUTH_GRANTS as u32;
        let page = scan_around(store, crate::REFERENCES, &prefix, None, limit).await?;
        // The key of a damaged reference has its document too.
        let sound = page.entries.into_iter().map(|row| row.key);
        let keys = sound.chain(page.damaged.into_iter().map(|row| row.key));
        let mut damaged = None;
        for key in keys {
            let id = key.strip_prefix(&prefix);
            let id = id.context("invalid group reference")?;
            match self.serves_group(id, group).await {
                Ok(true) => return Ok(true),
                Ok(false) => {}
                Err(error) if crate::damage(&error).is_some() => {
                    damaged.get_or_insert(error);
                }
                Err(error) => return Err(error),
            }
        }
        damaged.map_or(Ok(false), Err)
    }
    async fn serves_group(&self, id: &str, group: &str) -> Result<bool> {
        if !self.permitted(id) {
            return Ok(false);
        }
        let (_, Some(head)) = self.reactor.head(&DocumentKey::main(id)).await? else {
            return Ok(false);
        };
        if head.document.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE
            || head.document.deleted()
            || !head.groups.contains(group)
        {
            return Ok(false);
        }
        let groups = self.reactor.groups(&head.document.state).await;
        let groups = unless_closed(groups)?;
        Ok(groups.is_some_and(|groups| self.gate(&groups).visible(&head.document.state)))
    }

    /// Filtering a materialized view must not obscure a private scope in
    /// the signed snapshots that a replica would have to receive.
    pub async fn can_replicate(
        &self,
        key: &DocumentKey,
        scopes: &BTreeSet<String>,
    ) -> Result<bool> {
        if scopes.is_empty() || !self.permitted(&key.document_id) {
            return Ok(false);
        }
        let (_, Some(head)) = self.reactor.head(key).await? else {
            return Ok(false);
        };
        self.transferable(key, scopes, &head).await
    }
    async fn transferable(
        &self,
        key: &DocumentKey,
        scopes: &BTreeSet<String>,
        head: &Head,
    ) -> Result<bool> {
        if let Some(needed) = &head.snapshot_scopes {
            return Ok(needed.is_subset(scopes));
        }
        let history = self.reactor.history(key).await?;
        Ok(history
            .stream("document")
            .iter()
            .all(|op| may_send(scopes, op)))
    }
    pub fn reactor(&self) -> &Reactor {
        &self.reactor
    }
    fn gate<'a>(&'a self, groups: &'a Groups) -> ReadGate<'a> {
        let config = self.reactor.config();
        ReadGate {
            subject: &self.subject,
            groups: config.replay.auth_groups.then_some(groups),
            conditions: config.replay.auth_conditions,
            withhold_uninitialized: config.withhold_uninitialized,
        }
    }
    /// Determine readability from the latest committed state, even while
    /// projections are behind. This prevents a stale view undoing revocation.
    ///
    /// The commit that changes the permissions in the head also changes the
    /// small record of them. So the complete state is read only for a rule that
    /// looks at it, and for a document of an earlier version without a record.
    pub async fn access(&self, key: &DocumentKey) -> Result<BTreeSet<String>> {
        if !self.permitted(&key.document_id) {
            return Ok(Default::default());
        }
        self.reactor.verify_profile().await?;
        let small = self.reactor.latest(ACCESS, &key.storage_key()).await?;
        let small = small.value.and_then(|v| serde_json::from_value(v).ok());
        match small.filter(|access: &Access| access.ready && !self.looks_at_state(access)) {
            Some(access) => {
                let state = access.state();
                self.scopes(key, &access.document_type, &state).await
            }
            None => Ok(self.access_now(key).await?.0),
        }
    }
    /// Whether the small record cannot decide who reads the document.
    fn looks_at_state(&self, access: &Access) -> bool {
        self.needs_state(&access.auth)
    }
    /// Whether these permissions depend on the content of their document.
    fn needs_state(&self, auth: &Value) -> bool {
        let replay = &self.reactor.config().replay;
        !self.unrestricted
            && replay.auth_enforcement
            && replay.auth_conditions
            && reads_on_state(auth)
    }
    /// The same out of the head. Also the links of the document at this moment.
    async fn access_now(&self, key: &DocumentKey) -> Result<(BTreeSet<String>, Linked)> {
        if !self.permitted(&key.document_id) {
            return Ok(Default::default());
        }
        let (_, head) = self.reactor.head(key).await?;
        let Some(head) = head else {
            return Ok(Default::default());
        };
        Ok((self.access_head(key, &head).await?, head.links))
    }
    async fn access_head(&self, key: &DocumentKey, head: &Head) -> Result<BTreeSet<String>> {
        let kind = &head.document.header.document_type;
        self.scopes(key, kind, &head.document.state).await
    }
    async fn scopes(
        &self,
        key: &DocumentKey,
        document_type: &str,
        state: &Value,
    ) -> Result<BTreeSet<String>> {
        if self.unrestricted {
            return Ok(every_scope());
        }
        let mut scopes = BTreeSet::new();
        let groups = self.reactor.groups(state).await?;
        let gate = self.gate(&groups);
        let unprotected = !self.reactor.config().replay.auth_enforcement;
        if unprotected || gate.visible(state) {
            for scope in [GLOBAL, LOCAL, "document", AUTH, ph_wire::HEADER] {
                if unprotected || gate.allows(state, scope) {
                    scopes.insert(scope.into());
                }
            }
        }
        if self.reactor.config().replay.auth_groups
            && document_type == ph_policy::GROUP_DOCUMENT_TYPE
            && key.branch == "main"
            && !scopes.contains(GLOBAL)
            && self.serves_roster(&key.document_id).await?
        {
            scopes.extend([GLOBAL.to_owned(), AUTH.to_owned(), "document".to_owned()]);
        }
        Ok(scopes)
    }

    /// Whether this reader may see a document that has no rules.
    pub(crate) async fn reads_unguarded(&self) -> Result<bool> {
        let state = serde_json::json!({ GLOBAL: {}, AUTH: ph_policy::default_auth() });
        let any = DocumentKey::main("any");
        Ok(!self.scopes(&any, "", &state).await?.is_empty())
    }

    /// The documents among these that this subject may see, without their
    /// content. It asks the same as `access`, with a small record of each.
    pub(crate) async fn may_read(&self, keys: &[DocumentKey]) -> Result<Vec<DocumentKey>> {
        let readable = self.scopes_of(keys).await?;
        Ok(readable.into_iter().map(|(key, _)| key).collect())
    }
    /// Like `may_read`, with the scopes that `access` gives for each one.
    pub(crate) async fn scopes_of(
        &self,
        keys: &[DocumentKey],
    ) -> Result<Vec<(DocumentKey, Arc<BTreeSet<String>>)>> {
        let found = self.accesses(keys).await?;
        let found = found.into_iter().map(|(key, _, scopes)| (key, scopes));
        Ok(found.collect())
    }
    /// Like `scopes_of`, with the records that decided.
    pub(crate) async fn accesses(
        &self,
        keys: &[DocumentKey],
    ) -> Result<Vec<(DocumentKey, Access, Arc<BTreeSet<String>>)>> {
        let keys = keys.iter().filter(|key| self.permitted(&key.document_id));
        let keys: BTreeMap<_, _> = keys.map(|key| (key.storage_key(), key)).collect();
        let names: Vec<_> = keys.keys().map(String::as_str).collect();
        self.reactor.verify_profile().await?;
        let mut found = self.found_small::<Access>(ACCESS, &names).await?;
        let mut decided = BTreeMap::new();
        let mut result = vec![];
        for (name, key) in keys {
            let Some((_, access)) = found.remove(&name).filter(|(_, access)| access.ready) else {
                continue;
            };
            let scopes = if self.looks_at_state(&access) {
                match self.unless_unread(self.access_now(key).await)? {
                    Some((scopes, _)) => Arc::new(scopes),
                    None => continue,
                }
            } else {
                // The members of a group can also read it through a document.
                let group = access.document_type == ph_policy::GROUP_DOCUMENT_TYPE;
                let rules = serde_json::to_string(&(&access.scopes, &access.auth))?;
                let rules = (rules, group.then_some(&name).cloned());
                match decided.get(&rules) {
                    Some(scopes) => Arc::clone(scopes),
                    None => {
                        let state = access.state();
                        let scopes = self.scopes(key, &access.document_type, &state).await;
                        let scopes = Arc::new(self.unless_unread(scopes)?.unwrap_or_default());
                        decided.insert(rules, scopes.clone());
                        scopes
                    }
                }
            };
            if !scopes.is_empty() {
                result.push((key.clone(), access, scopes));
            }
        }
        Ok(result)
    }

    /// The heads for the exchange with a peer. They have no content, unless the
    /// permissions of the document depend on it.
    /// Those of a damaged one come apart.
    async fn thin_heads(&self, keys: &[DocumentKey]) -> Result<(Vec<Head>, Vec<Damage>)> {
        let keys = self.permitted_keys(keys);
        let refs = keys.iter().map(String::as_str).collect::<Vec<_>>();
        self.reactor.verify_profile().await?;
        let (mut heads, mut damaged) = (Vec::with_capacity(refs.len()), vec![]);
        let mut each = |key: &str, revision: u64, text: &str| {
            let head = thin::parse(text, |auth| self.needs_state(auth));
            match head.map(|head| checked(head, key, revision)) {
                Ok(Ok(head)) => heads.push(head),
                _ => damaged.push(Damage::new(crate::HEAD, key, revision)),
            }
        };
        let store = self.reactor.store();
        store.lookup_text(crate::HEAD, &refs, &mut each).await?;
        Ok((heads, damaged))
    }
    fn permitted_keys(&self, keys: &[DocumentKey]) -> Vec<String> {
        let keys = keys.iter().filter(|key| self.permitted(&key.document_id));
        keys.map(DocumentKey::storage_key).collect()
    }

    /// Exact IDs only. A link to a missing document cannot follow a
    /// coincidentally matching slug. A projection paused after unlinking or
    /// revocation must never keep an old collection membership alive.
    pub async fn replication_bases(
        &self,
        keys: &[DocumentKey],
    ) -> Result<Vec<(DocumentKey, ReplicationBasis)>> {
        let mut result = Vec::new();
        for chunk in keys.chunks(64) {
            let (heads, damaged) = self.thin_heads(chunk).await?;
            for damage in damaged {
                self.reactor.leave_out(&damage);
                let key = DocumentKey::from_storage_key(&damage.key)?;
                let basis = self.damaged_basis(&key).await?;
                result.push((key, basis));
            }
            for head in heads {
                let key = head.document.key();
                if !self.permitted(&key.document_id) {
                    continue;
                }
                let grant = match self.current_basis(&key, head).await {
                    Err(ref error) if let Some(damage) = crate::damage(error) => {
                        self.reactor.leave_out(damage);
                        Some(self.damaged_basis(&key).await?)
                    }
                    grant => grant?,
                };
                result.extend(grant.map(|grant| (key, grant)));
            }
        }
        Ok(result)
    }

    async fn damaged_basis(&self, key: &DocumentKey) -> Result<ReplicationBasis> {
        Ok(ReplicationBasis {
            damaged: true,
            leads: self.reactor.leads(key).await?,
            ..Default::default()
        })
    }
    async fn current_basis(
        &self,
        key: &DocumentKey,
        mut head: Head,
    ) -> Result<Option<ReplicationBasis>> {
        let links = head.links;
        if !self.reactor.link(&mut head.document, links).await? {
            let (_, Some(current)) = self.reactor.linked_head(key).await? else {
                return Ok(None);
            };
            head = current;
        }
        self.replication_basis(key, &head).await
    }
    async fn replication_basis(
        &self,
        key: &DocumentKey,
        head: &Head,
    ) -> Result<Option<ReplicationBasis>> {
        let doc = &head.document;
        if !doc.ready() {
            return Ok(None);
        }
        let Some(scopes) = unless_closed(self.access_head(key, head).await)? else {
            return Ok(Some(ReplicationBasis {
                closed: true,
                ..Default::default()
            }));
        };
        let group = doc.header.document_type == ph_policy::GROUP_DOCUMENT_TYPE;
        if scopes.is_empty() {
            return Ok(group.then(|| ReplicationBasis {
                group,
                ..Default::default()
            }));
        }
        let mut members = BTreeSet::new();
        if scopes.contains(ph_wire::DOCUMENT) {
            members.extend(
                doc.relationships
                    .iter()
                    .filter(|edge| {
                        matches!(edge.relationship_type.as_str(), "child" | ph_drive::CHILD)
                    })
                    .map(|edge| edge.target_id.clone()),
            );
        }
        if scopes.contains(AUTH) {
            members.extend(referenced_group_ids(&doc.state[AUTH]));
        }
        Ok(Some(ReplicationBasis {
            protocols: doc.header.protocol_versions.clone(),
            deleted: doc.deleted(),
            members,
            transferable: self.transferable(key, &scopes, head).await?,
            scopes,
            group,
            closed: false,
            damaged: false,
            leads: false,
        }))
    }

    pub async fn get(&self, key: &DocumentKey) -> Result<Option<Document>> {
        self.get_scopes(key, None, false).await
    }
    pub async fn require(&self, key: &DocumentKey) -> Result<Document> {
        let doc = self.get(key).await?;
        doc.with_context(|| Fault::not_found(&key.document_id))
    }
    pub async fn at(
        &self,
        key: &DocumentKey,
        token: &ConsistencyToken,
    ) -> Result<Option<Document>> {
        self.reactor.wait_for(token).await?;
        self.get(key).await
    }
    pub async fn get_scopes(
        &self,
        key: &DocumentKey,
        scopes: Option<&[String]>,
        deleted: bool,
    ) -> Result<Option<Document>> {
        let key = self.resolve(key).await?;
        for _ in 0..MAX_TRIES {
            let Some((mut doc, links)) = self.read(&key, scopes, deleted).await? else {
                return Ok(None);
            };
            if self.reactor.link(&mut doc, links).await? {
                return doc.joined().map(Some);
            }
        }
        Err(over_limit())
    }
    /// Like `get`, without the relationships and the folders. For a caller
    /// that does not use them, because a drive can have very many.
    pub async fn get_bare(&self, key: &DocumentKey) -> Result<Option<Document>> {
        self.bare(key, false).await
    }
    /// Like `get_bare`. The caller selects whether to see a deleted document.
    pub async fn bare(&self, key: &DocumentKey, deleted: bool) -> Result<Option<Document>> {
        let key = self.resolve(key).await?;
        // Boxed, because callers with a deep stack read documents.
        Box::pin(self.bare_scopes(&key, None, deleted)).await
    }
    /// Like `bare`, with these scopes of the state.
    pub async fn bare_scopes(
        &self,
        key: &DocumentKey,
        scopes: Option<&[String]>,
        deleted: bool,
    ) -> Result<Option<Document>> {
        for _ in 0..MAX_TRIES {
            let Some((mut doc, links)) = self.read(key, scopes, deleted).await? else {
                return Ok(None);
            };
            let hidden = doc.state.get(GLOBAL).is_none();
            if hidden || self.reactor.fill(&mut doc, links).await? {
                return doc.joined().map(Some);
            }
        }
        Err(over_limit())
    }
    /// Give a document of a list its nodes. It is read again if they changed.
    pub(crate) async fn with_nodes(
        &self,
        mut document: Document,
        links: Linked,
        scopes: Option<&[String]>,
    ) -> Result<Option<Document>> {
        if !document.is_apart() || document.state.get(GLOBAL).is_none() {
            return document.joined().map(Some);
        }
        let key = document.key();
        if Box::pin(self.reactor.fill(&mut document, links)).await? {
            return document.joined().map(Some);
        }
        Box::pin(self.bare_scopes(&key, scopes, false)).await
    }
    /// Like `bare`, and the state of a document-drive has no `nodes`. For a
    /// caller that needs the header, the permissions or whether the document
    /// is there. It does the same work for a small and a large drive.
    pub async fn outline(&self, key: &DocumentKey, deleted: bool) -> Result<Option<Document>> {
        self.outline_scopes(key, None, deleted).await
    }
    /// Like `outline`, with these scopes of the state.
    pub async fn outline_scopes(
        &self,
        key: &DocumentKey,
        scopes: Option<&[String]>,
        deleted: bool,
    ) -> Result<Option<Document>> {
        let key = self.resolve(key).await?;
        Ok(self.read(&key, scopes, deleted).await?.map(|(doc, _)| doc))
    }
    /// A document and the links that its caller has not read. Without a
    /// position these are all links. A caller that keeps what it learned from
    /// them does the same work after a change in a small and in a large drive.
    pub async fn follow(
        &self,
        key: &DocumentKey,
        seen: Option<LinkPosition>,
    ) -> Result<Option<Followed>> {
        let key = self.resolve(key).await?;
        for _ in 0..MAX_TRIES {
            let Some((doc, at)) = self.read(&key, None, false).await? else {
                return Ok(None);
            };
            if let Some(followed) = self.reactor.follow(doc, at, seen).await? {
                return Ok(Some(followed));
            }
        }
        Err(over_limit())
    }
    /// The visible part of a document, and which links its caller may add.
    pub(crate) async fn read(
        &self,
        key: &DocumentKey,
        scopes: Option<&[String]>,
        deleted: bool,
    ) -> Result<Option<(Document, Linked)>> {
        let Some(view) = self.shown(key, deleted).await? else {
            return Ok(None);
        };
        let allowed = self.access(key).await?;
        Ok(Self::filtered(view, &allowed, scopes))
    }
    async fn shown(&self, key: &DocumentKey, deleted: bool) -> Result<Option<Published>> {
        let view = self.reactor.published(&key.storage_key()).await;
        let view = self.unless_hidden(key, view.map(|(_, view)| view)).await?;
        Ok(view.filter(|view| view.document.ready() && (deleted || !view.document.deleted())))
    }
    /// Like `read` for all scopes. True if no newer links are stored.
    pub(crate) async fn read_now(
        &self,
        key: &DocumentKey,
    ) -> Result<Option<((Document, Linked), bool)>> {
        let Some(view) = self.shown(key, false).await? else {
            return Ok(None);
        };
        let (allowed, newest) = self.access_now(key).await?;
        let found = Self::filtered(view, &allowed, None);
        Ok(found.map(|found| {
            let current = found.1 == newest;
            (found, current)
        }))
    }
    pub(crate) fn filtered(
        view: Published,
        allowed: &BTreeSet<String>,
        scopes: Option<&[String]>,
    ) -> Option<(Document, Linked)> {
        let mut doc = view.document;
        if allowed.is_empty() {
            return None;
        }
        let keep = |s: &String| {
            allowed.contains(s)
                && (matches!(s.as_str(), "document" | AUTH | ph_wire::HEADER)
                    || scopes.is_none_or(|v| v.is_empty() || v.contains(s)))
        };
        for state in [&mut doc.state, &mut doc.initial_state] {
            if let Some(obj) = state.as_object_mut() {
                obj.retain(|s, _| keep(s));
            }
        }
        // A scope selector projects state. Already recorded stream
        // positions remain in the header, except for unauthorized scopes.
        doc.revisions.retain(|s, _| allowed.contains(s));
        doc.hashes.retain(|s, _| keep(s));
        // The links also have the nodes of a drive.
        let links = (allowed.contains(DOCUMENT) || doc.is_apart()).then_some(view.links);
        Some((doc, links.unwrap_or_default()))
    }

    /// Reconstruct the exact state after a delivered event, or the current
    /// state when no position is supplied. Historical reads apply today's
    /// host and scope permissions and include the final deletion event.
    pub async fn processor_document(
        &self,
        key: &DocumentKey,
        ordinal: Option<u64>,
    ) -> Result<Option<Document>> {
        // One document must not stop a processor.
        let allowed = unless_closed(self.access(key).await)?.unwrap_or_default();
        if allowed.is_empty() {
            return Ok(None);
        }
        let mut doc = match ordinal {
            // Boxed, because callers with a deep stack read documents.
            Some(n) => Box::pin(self.reactor.document_through(key, n)).await?,
            None => match Box::pin(self.get_scopes(key, None, true)).await? {
                Some(doc) => doc,
                None => return Ok(None),
            },
        };
        retain_scopes(&mut doc, &allowed);
        if allowed.contains("document") {
            doc.retain_children(|id| self.permitted(id));
        } else {
            doc.relationships.clear();
            doc.folders = Default::default();
        }
        Ok(Some(doc))
    }
    /// The same for the state of an operation that a processor gets. It leaves
    /// out the links, so its cost depends on neither them nor the history. The
    /// nodes of a drive can be apart from its state. `state_text` has both, and
    /// `joined` puts them into the state.
    pub async fn processor_state(
        &self,
        key: &DocumentKey,
        ordinal: Option<u64>,
    ) -> Result<Option<Document>> {
        let Some(ordinal) = ordinal else {
            let doc = self.processor_document(key, None).await?;
            return Ok(doc.map(|doc| doc.without_links()));
        };
        if !self.unrestricted {
            let doc = self.processor_document(key, Some(ordinal)).await?;
            return Ok(doc.map(|doc| doc.without_links()));
        }
        if !self.permitted(&key.document_id)
            || self.reactor.store().is_purged(&key.document_id).await?
        {
            return Ok(None);
        }
        let kept = Box::pin(self.reactor.state_through(key, ordinal)).await?;
        let mut doc = kept.document.clone();
        retain_scopes(&mut doc, &every_scope());
        Ok(Some(doc))
    }
    /// The document as it was after this operation of a scope. It has the
    /// scopes that the caller may read now.
    pub async fn document_after(
        &self,
        key: &DocumentKey,
        scope: &str,
        index: u32,
    ) -> Result<Option<Document>> {
        let key = self.resolve(key).await?;
        if !self.access(&key).await?.contains(scope) {
            return Ok(None);
        }
        let stream = ph_store::Stream::new(&key.document_id, &key.branch, scope);
        let events = self
            .reactor
            .store()
            .stream(&stream, index.into(), 1)
            .await?;
        match events
            .first()
            .filter(|event| event.index == u64::from(index))
        {
            Some(event) => self.processor_document(&key, Some(event.ordinal)).await,
            None => Ok(None),
        }
    }
    pub async fn find(&self, filter: &Filter) -> Result<Vec<Document>> {
        let mut result = Vec::new();
        self.each(filter, |doc| result.push(doc)).await?;
        result.sort_by(|a, b| {
            a.header
                .created_at_utc_iso
                .cmp(&b.header.created_at_utc_iso)
                .then_with(|| a.header.id.cmp(&b.header.id))
        });
        Ok(result)
    }
    /// Give the documents of `find` to `each` one after the other, in no
    /// special order. For a caller that keeps only a part of each document,
    /// because all documents together can need much memory.
    pub async fn each(&self, filter: &Filter, mut each: impl FnMut(Document)) -> Result<()> {
        let branch = filter.branch.as_deref().unwrap_or("main");
        // Limit the temporary view and policy data per batch. An explicit
        // parent uses its exact edges and never scans unrelated branches.
        if let Some(parent) = &filter.parent_id {
            let Some(doc) = self.get(&DocumentKey::new(parent, branch)).await? else {
                return Ok(());
            };
            let edges = doc.relationships.iter();
            let children = edges.filter(|edge| is_child(&edge.relationship_type));
            let ids = children.map(|edge| edge.target_id.as_str());
            self.each_of(ids, filter, each).await?;
        } else {
            let mut result = Vec::new();
            let mut after = None;
            let kind = filter.document_type.as_deref();
            loop {
                let keys = self.typed_names(branch, kind, &mut after).await?;
                let refs = keys.iter().map(String::as_str).collect::<Vec<_>>();
                self.project_page(&refs, filter, &mut result).await?;
                result.drain(..).for_each(&mut each);
                if after.is_none() {
                    break;
                }
                pause().await;
            }
        }
        Ok(())
    }
    /// Like `each`, for the documents with these IDs. The filter can only
    /// leave some of them out.
    pub async fn each_of(
        &self,
        ids: impl IntoIterator<Item = &str>,
        filter: &Filter,
        mut each: impl FnMut(Document),
    ) -> Result<()> {
        let branch = filter.branch.as_deref().unwrap_or("main");
        let keys = ids
            .into_iter()
            .map(|id| DocumentKey::new(id, branch).storage_key());
        let keys: Vec<_> = keys.collect::<BTreeSet<_>>().into_iter().collect();
        let mut result = Vec::new();
        for (n, chunk) in keys.chunks(64).enumerate() {
            if n > 0 {
                pause().await;
            }
            let refs = chunk.iter().map(String::as_str).collect::<Vec<_>>();
            self.project_page(&refs, filter, &mut result).await?;
            result.drain(..).for_each(&mut each);
        }
        Ok(())
    }
    async fn project_page(
        &self,
        names: &[&str],
        filter: &Filter,
        result: &mut Vec<Document>,
    ) -> Result<()> {
        let branch = filter.branch.as_deref().unwrap_or("main");
        let mut docs = BTreeMap::new();
        let views = self.found::<Value>(VIEW, names).await?;
        for (name, (revision, value)) in views {
            let header = &value["header"];
            if !header.is_object() {
                self.leave_out(Damage::new(VIEW, &name, revision))?;
                continue;
            }
            if header["branch"] != branch
                || filter
                    .document_type
                    .as_ref()
                    .is_some_and(|ty| header["documentType"] != *ty)
            {
                continue;
            }
            let view = self.sound(Published::read(&name, revision, value))?;
            let Some(view) = view else { continue };
            let doc = &view.document;
            if !doc.ready() || (!filter.include_deleted && doc.deleted()) {
                continue;
            }
            let key = doc.key();
            ensure!(key.storage_key() == name, "projection key mismatch");
            docs.insert(key, view);
        }
        let keys = docs.keys().cloned().collect::<Vec<_>>();
        for head in self.heads(&keys).await? {
            let key = head.document.key();
            if !self.permitted(&key.document_id) {
                continue;
            }
            let Some(scopes) = self.unless_unread(self.access_head(&key, &head).await)? else {
                continue;
            };
            let view = docs.remove(&key).context("unexpected projection key")?;
            let selected = filter.scopes.as_deref();
            let Some((mut doc, links)) = Self::filtered(view, &scopes, selected) else {
                continue;
            };
            match self.unless_unread(self.reactor.link(&mut doc, links).await)? {
                Some(true) => result.push(doc.joined()?),
                Some(false) => {
                    let doc = self.get_scopes(&key, selected, filter.include_deleted);
                    result.extend(self.unless_unread(doc.await)?.flatten());
                }
                None => {}
            }
        }
        Ok(())
    }
    pub async fn edges(
        &self,
        key: &DocumentKey,
        incoming: bool,
        kind: Option<&str>,
    ) -> Result<Vec<Edge>> {
        let all = Window {
            offset: 0,
            limit: usize::MAX,
            visible: &|_| true,
        };
        let (edges, _) = self.edge_page(key, incoming, kind, false, &all).await?;
        Ok(edges)
    }
    /// The visible relationships to a document, also after its own deletion.
    /// The oldest one comes first, as in TypeScript.
    pub async fn sources(&self, key: &DocumentKey, kind: Option<&str>) -> Result<Vec<Edge>> {
        let mut edges = self.incoming_edges(key).await?;
        edges.retain(|edge| kind.is_none_or(|kind| kind == edge.relationship_type));
        let sources: BTreeSet<_> = edges.iter().map(|edge| &edge.source_id).collect();
        let sources = sources
            .into_iter()
            .map(|id| DocumentKey::new(id, &key.branch));
        // Its callers also take a document out of all of its places.
        let all = self.clone().complete();
        let readable = all.may_read(&sources.collect::<Vec<_>>()).await?;
        let readable: BTreeSet<_> = readable.into_iter().map(|key| key.document_id).collect();
        edges.retain(|edge| readable.contains(&edge.source_id));
        Ok(edges)
    }

    pub async fn related(
        &self,
        key: &DocumentKey,
        incoming: bool,
        kind: Option<&str>,
    ) -> Result<Vec<Document>> {
        let mut docs = vec![];
        let mut seen = BTreeSet::new();
        for edge in self.edges(key, incoming, kind).await? {
            let id = if incoming {
                edge.source_id
            } else {
                edge.target_id
            };
            if seen.insert(id.clone()) {
                let doc = self.get(&DocumentKey::new(&id, &key.branch)).await;
                docs.extend(self.unless_unread(doc)?.flatten());
            }
        }
        Ok(docs)
    }

    pub async fn operations(
        &self,
        key: &DocumentKey,
        filter: &OperationFilter,
    ) -> Result<Vec<Row>> {
        let key = self.resolve(key).await?;
        let allowed = self.access(&key).await?;
        if allowed.is_empty() {
            return Ok(vec![]);
        }
        let selection = Selection::new(filter)?;
        let effective = if filter.effective {
            Some(
                self.reactor
                    .replay(&key)
                    .await?
                    .rows
                    .into_iter()
                    .map(|op| ((op.action.scope.clone(), op.index), op))
                    .collect::<BTreeMap<_, _>>(),
            )
        } else {
            None
        };
        let mut result = vec![];
        let mut after = 0;
        loop {
            let events = self
                .reactor
                .store()
                .document(&key.document_id, &key.branch, after, 1024)
                .await?;
            let done = events.len() < 1024;
            for event in events {
                after = event.ordinal;
                let mut row = event_row(&event)?;
                if !may_send(&allowed, &row.operation) {
                    continue;
                }
                if let Some(map) = &effective {
                    let Some(op) = map.get(&(event.stream.scope, row.operation.index)) else {
                        continue;
                    };
                    row.operation = op.clone();
                }
                if selection.contains(&row.operation)? {
                    result.push(row);
                }
            }
            if done {
                return Ok(result);
            }
            pause().await;
        }
    }
    pub async fn targets(&self, key: &DocumentKey, scope: &str) -> Result<Targets> {
        let key = self.resolve(key).await?;
        ensure!(
            self.access(&key).await?.contains(scope),
            Fault::DOCUMENT_NOT_FOUND
        );
        let head = self
            .reactor
            .head(&key)
            .await?
            .1
            .context(Fault::DOCUMENT_NOT_FOUND)?;
        Ok(head.targets.get(scope).cloned().unwrap_or_default())
    }

    pub async fn undo_group(
        &self,
        key: &DocumentKey,
        scope: &str,
        redo: bool,
    ) -> Result<Vec<String>> {
        let key = self.resolve(key).await?;
        ensure!(
            self.access(&key).await?.contains(scope),
            Fault::DOCUMENT_NOT_FOUND
        );
        let undo = (!redo).then_some((scope, 1));
        let mut recent = self.reactor.recent(&key, &[], undo).await?;
        loop {
            let (p, whole) = recent.more().await?;
            let rows = p
                .rows
                .iter()
                .filter(|o| o.action.scope == scope)
                .collect::<Vec<_>>();
            if whole {
                return Ok(grouped_targets(&rows, &p.applied, redo));
            }
            if let Some(targets) = recent_targets(&rows, &p.applied, redo) {
                return Ok(targets);
            }
        }
    }

    /// Prepare unsigned client actions for base reducer 3. Counted UNDO and
    /// REDO each walk rows, including preceding actions in this same batch.
    /// The executor rechecks liveness while guarding the stream head.
    pub async fn expand_retractions(
        &self,
        key: &DocumentKey,
        actions: Vec<crate::Action>,
    ) -> Result<Vec<Vec<crate::Action>>> {
        let key = self.require(key).await?.key();
        let permitted = self.access(&key).await?;
        let undo = actions.first().filter(|action| action.kind == "UNDO");
        let undo = undo.map(|action| {
            let count = action.input["count"].as_u64();
            let count = count.filter(|count| *count <= 256).unwrap_or(1);
            (action.scope.as_str(), count as usize)
        });
        let mut recent = self.reactor.recent(&key, &actions, undo).await?;
        loop {
            let (projection, whole) = recent.more().await?;
            let expanded = expand(&key, &permitted, projection, whole, actions.clone())?;
            if let Some(expanded) = expanded {
                return Ok(expanded);
            }
        }
    }
    /// The account that submitted the job always gets its status, but only the
    /// operations that it may read.
    pub async fn job(&self, id: &str) -> Result<Option<Job>> {
        self.visible_job(id, None).await
    }
    /// Only reuse the immutable batch ID list. Always read current job
    /// status, purge fences and permissions through this view.
    pub async fn job_for_handle(&self, handle: &crate::WriteHandle) -> Result<Option<Job>> {
        let meta =
            std::sync::Arc::ptr_eq(&self.reactor.0, &handle.reactor.0).then_some(&handle.batch);
        self.visible_job(&handle.id, meta).await
    }
    /// Nothing decides yet who may read a document that a job creates. The
    /// owner of this reactor can follow that job.
    async fn creates(&self, key: &DocumentKey) -> Result<bool> {
        Ok(self.permissions.is_none()
            && self.subject == self.reactor.subject()
            && self.reactor.head(key).await?.1.is_none()
            && !self.reactor.store().is_purged(&key.document_id).await?)
    }
    async fn visible_job(&self, id: &str, meta: Option<&crate::BatchMeta>) -> Result<Option<Job>> {
        let Some(mut job) = self.reactor.receipt(id, meta).await? else {
            return Ok(None);
        };
        let key = job.key();
        let allowed = unless_closed(self.access(&key).await)?.unwrap_or_default();
        let submitted = job.is_submitted_by(&self.subject);
        if allowed.is_empty() && !submitted && !self.creates(&key).await? {
            return Ok(None);
        }
        if !submitted {
            job.submitter = None;
        }
        let mut permissions = BTreeMap::from([(key.clone(), allowed)]);
        for coordinate in &job.consistency_token.coordinates {
            let target = DocumentKey::new(&coordinate.document_id, &coordinate.branch);
            if let std::collections::btree_map::Entry::Vacant(slot) = permissions.entry(target) {
                let accepted = unless_closed(self.access(slot.key()).await)?;
                slot.insert(accepted.unwrap_or_default());
            }
        }
        if let Some(result) = &mut job.result {
            result.operations.retain(|op| {
                permissions
                    .get(&op.action.write_key(&key))
                    .is_some_and(|allowed| may_send(allowed, op))
            });
            result
                .outcomes
                .retain(|id, _| result.operations.iter().any(|op| op.id == *id));
        }
        job.consistency_token.coordinates.retain(|c| {
            permissions
                .get(&DocumentKey::new(&c.document_id, &c.branch))
                .is_some_and(|p| p.contains(&c.scope))
        });
        Ok(Some(job))
    }
}

/// Signed snapshots cannot be redacted without breaking their signatures.
/// Withhold the row if any embedded scope is private to the recipient.
pub fn may_send(allowed: &BTreeSet<String>, op: &ph_wire::Operation) -> bool {
    allowed.contains(&op.action.scope)
        && (op.action.kind != "UPGRADE_DOCUMENT"
            || ["initialState", "state"].iter().all(|field| {
                let state = &op.action.input[*field];
                state.is_null()
                    || state
                        .as_object()
                        .is_some_and(|s| s.keys().all(|name| allowed.contains(name)))
            }))
}
