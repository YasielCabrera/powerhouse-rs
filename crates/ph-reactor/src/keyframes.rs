//! Disposable historical snapshots. A label is the last physical index on
//! one stream. The snapshot represents the end of the whole job, located by
//! the job's final event across its streams. Ordinal reads can therefore
//! never see an action that had not yet happened at their requested ordinal.
use crate::{
    Action, Document, DocumentKey, HEAD, Operation, Reactor, Targets,
    admission::Input,
    check::SavedRows,
    conflict,
    damage::{parse, unless_damaged},
    event_row,
    execution::{Evaluated, Head, Place, account, lacks_account, moved_accounts},
    links::Linked,
    states::Kept,
};
use anyhow::{Context, Result, ensure};
use ph_history::{
    Checkpoint, Evidence, Late, LateEdit, Projection, Replay, SubjectBindings, is_header,
    positional, undoable, unmet,
};
use ph_store::{Commit, Entry, Stream, scan_around};
use ph_wire::{Canonical, Fault, GLOBAL, LOCAL, parse_millis, state_hash, state_hash_of};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::Arc,
};

const DATA: &str = "reactor.keyframe";
const INDEX: &str = "reactor.keyframe-index";
/// The most events that a state in memory follows. A keyframe is nearer then.
const FOLLOWED: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct Rule {
    pub interval: u32,
    pub keep: Option<u32>,
}

fn keep<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<Option<u32>>, D::Error> {
    Option::<u32>::deserialize(d).map(Some)
}
/// Explicit null removes an inherited retention limit.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Override {
    /// Operations between two keyframes. 10 when nothing sets it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub interval: Option<u32>,
    /// The number of newest keyframes to keep. `null` keeps all.
    #[serde(deserialize_with = "keep", skip_serializing_if = "Option::is_none")]
    pub keep: Option<Option<u32>>,
}
impl Override {
    fn apply(self, to: Rule) -> Rule {
        Rule {
            interval: self.interval.unwrap_or(to.interval),
            keep: self.keep.unwrap_or(to.keep),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    /// The rule for every document type.
    pub default: Override,
    /// Other rules by document type.
    pub types: BTreeMap<String, Override>,
}
impl Settings {
    pub fn rule(&self, ty: &str) -> Rule {
        let base = self.default.apply(Rule {
            interval: 10,
            keep: None,
        });
        self.types.get(ty).copied().unwrap_or_default().apply(base)
    }
    pub fn validate(&self) -> Result<()> {
        for name in self.types.keys() {
            ph_wire::validate_name(name)?
        }
        for entry in std::iter::once(&self.default).chain(self.types.values()) {
            ensure!(
                entry.interval != Some(0) && entry.keep != Some(Some(0)),
                "keyframe interval and keep must be positive"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Meta {
    key: DocumentKey,
    document_type: String,
    scope: String,
    revision: u32,
    anchor_scope: String,
    anchor_index: u32,
    anchor_id: String,
    checksum: String,
    bytes: u64,
    /// 0 is a copy of the whole head, and 1 has the links inside the document.
    #[serde(default)]
    format: u8,
}
const FORMAT: u8 = 2;
fn checksum(name: &str, anchor: &str, data: &serde_json::Value) -> Result<String> {
    let (name, anchor) = (json!(name), json!(anchor));
    let parts = [&name, &anchor, data].map(Into::into);
    state_hash_of(Canonical::List(parts.into()))
}
impl Meta {
    fn seal(&mut self, name: &str, data: &serde_json::Value) -> Result<()> {
        self.format = FORMAT;
        self.bytes = ph_wire::Weight::measure(data)?.bytes() as u64;
        self.checksum = checksum(name, &self.anchor_id, data)?;
        Ok(())
    }
}

/// What a read continues from. Nothing here has an entry for every operation.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Saved {
    #[serde(serialize_with = "crate::links::serialize")]
    document: Document,
    /// An earlier version kept the links inside the document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    links: Option<Linked>,
    targets: BTreeMap<String, Targets>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checkpoint: Option<Checkpoint>,
    /// Only in copies by earlier versions. A read cannot continue from them.
    #[serde(default, skip_serializing)]
    groups: BTreeSet<String>,
}
impl Saved {
    fn usable(&self) -> bool {
        self.checkpoint.is_some() && self.groups.is_empty()
    }
}

fn prefix(key: &DocumentKey) -> String {
    format!("{}:", key.storage_key())
}
fn stream(key: &DocumentKey, scope: &str) -> Result<String> {
    Ok(format!("{}{}:", prefix(key), state_hash(&json!(scope))?))
}
fn slot(key: &DocumentKey, scope: &str, revision: u32) -> Result<String> {
    Ok(format!(
        "{}{:010}",
        stream(key, scope)?,
        u32::MAX - revision
    ))
}
fn forget(batch: &mut Commit, key: &str) {
    batch.delete(DATA, key).delete(INDEX, key);
}

fn put_frame(
    saved: Saved,
    scope: &str,
    revision: u32,
    anchor: &Place,
    batch: &mut Commit,
) -> Result<String> {
    let key = saved.document.key();
    let name = slot(&key, scope, revision)?;
    let mut meta = Meta {
        key,
        document_type: saved.document.header.document_type.clone(),
        scope: scope.to_owned(),
        revision,
        anchor_scope: anchor.scope.clone(),
        anchor_index: anchor.index,
        anchor_id: anchor.id.clone(),
        bytes: 0,
        checksum: String::new(),
        format: FORMAT,
    };
    let data = json!(saved);
    meta.seal(&name, &data)?;
    batch.put(INDEX, &name, json!(meta)).put(DATA, &name, data);
    Ok(name)
}

/// All rows after a keyframe, and the accounts of their signers.
type Tail = (Vec<Operation>, SubjectBindings);

/// The way back through the keyframes, first one by one and then with twice the
/// distance each time.
#[derive(Default)]
struct Back {
    steps: u32,
    newest: Option<u64>,
    /// The place of the last keyframe.
    last: Option<u64>,
}

/// The last operations of a document as a replay gives them.
pub(crate) struct Recent<'a> {
    reactor: &'a Reactor,
    key: &'a DocumentKey,
    /// What the caller wants to add to them.
    actions: &'a [Action],
    /// A scope, and how many of its edits the caller wants to undo first.
    undo: Option<(&'a str, usize)>,
    /// Only with a checkpoint, as for an edit.
    head: Option<Head>,
    back: Back,
}
impl Recent<'_> {
    /// More operations than the last time, and whether these are all of them.
    /// They have every target that the log has for their retractions and for the
    /// ones of the caller.
    pub async fn more(&mut self) -> Result<(Projection, bool)> {
        while let Some(head) = &self.head {
            let found = self.reactor.step_back(self.key, head, &mut self.back);
            let Some((at, from)) = found.await? else {
                break;
            };
            let awaited = from.checkpoint.iter().any(|checkpoint| {
                let mut actions = self.actions.iter();
                actions.any(|action| checkpoint.awaits(action))
            });
            if awaited || !self.reactor.precedes(&from, &[]) {
                continue;
            }
            let start = self
                .reactor
                .start_at(self.key, head, self.actions, at, from);
            let start = match start.await {
                // A writer was faster.
                Err(error) if conflict(&error) => break,
                start => start?,
            };
            let Some((from, tail)) = start else {
                continue;
            };
            if let Some((scope, count)) = self.undo {
                let rows = tail.0.iter().filter(|row| row.action.scope == scope);
                let rows: Vec<_> = rows.cloned().collect();
                if undoable(&positional(&rows)) < count {
                    continue;
                }
            }
            let mut unused = Commit::default();
            let late = self
                .reactor
                .replay_tail(from, tail, &[], false, &mut unused);
            match Box::pin(late).await? {
                Some((late, _)) => return Ok((late.suffix.projection, false)),
                None => break,
            }
        }
        Ok((self.reactor.replay(self.key).await?, true))
    }
}

impl Reactor {
    /// Add edits that are older than the newest operation, or an undo, without a
    /// replay of the whole history. It starts at the last keyframe before them
    /// and before the edits that they undo. `None` if only the whole history
    /// gives the result.
    pub(crate) async fn insert_late(
        &self,
        input: &Input,
        head: &Head,
        actions: &[Action],
        batch: &mut Commit,
    ) -> Result<Option<Evaluated>> {
        let key = &input.key;
        let kind = &head.document.header.document_type;
        let content = |action: &Action| matches!(action.scope.as_str(), GLOBAL | LOCAL);
        // The members of a group are stored as the changes in their order.
        if head.checkpoint.is_none()
            || kind == ph_policy::GROUP_DOCUMENT_TYPE
            || !actions.iter().all(content)
            || self.too_long().contains(&key.storage_key())
        {
            return Ok(None);
        }
        let undoes = actions.iter().any(|action| action.kind == "RETRACT");
        if undoes && !self.resumes_undo(head, actions) {
            return Ok(None);
        }
        let mut start = self.stored_before(key, head, actions).await?;
        // The nodes of a drive change with almost every operation, and new places
        // for their entries need the whole history. An undo without a keyframe
        // needs it too, because only the log tells the place of its target.
        let derived = start.is_none() && !undoes && !head.document.is_apart();
        if derived {
            start = self.derive_before(key, head, actions).await?;
        }
        let Some((from, (tail, mut accounts))) = start else {
            return Ok(None);
        };
        accounts.extend(input.bindings.clone());
        let interval = self.config().keyframes.rule(kind).interval;
        let middle = derived || tail.len() >= interval as usize;
        let mut guards = Commit::default();
        let late = self.replay_tail(from, (tail, accounts), actions, middle, &mut guards);
        let Some((Late { suffix, middle }, moved)) = Box::pin(late).await? else {
            return Ok(None);
        };
        if !suffix.projection.links.is_empty() {
            return Ok(None);
        }
        batch.guards.extend(guards.guards);
        // Without it, every edit after one from the future starts here again.
        if let Some(prefix) = middle {
            let saved = Saved {
                document: prefix.document,
                links: Some(head.links),
                targets: prefix.targets,
                checkpoint: Some(prefix.checkpoint),
                groups: BTreeSet::new(),
            };
            let anchor = Place::of(&prefix.anchor);
            put_frame(saved, &anchor.scope, anchor.index, &anchor, batch)?;
        }
        let mut projection = suffix.projection;
        let head = Head {
            document: projection.document.take_without_links(),
            links: head.links,
            bindings: Default::default(),
            targets: projection.targets.clone(),
            groups: head.groups.clone(),
            snapshot_scopes: head.snapshot_scopes.clone(),
            last_auth: head.last_auth,
            newest: None,
            checkpoint: Some(suffix.next),
        };
        Ok(Some(Evaluated {
            delta: suffix.delta.into(),
            projection,
            head,
            moved,
            appended: true,
            again: false,
        }))
    }

    fn resumes_undo(&self, head: &Head, actions: &[Action]) -> bool {
        let registry = self.registry();
        let replay = Replay {
            registry: &registry,
            options: self.config().replay,
        };
        let mut revisions = head.document.revisions.clone();
        for action in actions {
            *revisions.entry(action.scope.clone()).or_default() += 1;
        }
        replay.resumes_undo(&head.document, &revisions)
    }

    /// Replay the rows after a keyframe together with new edits. The result
    /// also has the accounts of the rows that it moves.
    async fn replay_tail(
        &self,
        mut from: Kept,
        (tail, accounts): Tail,
        actions: &[Action],
        middle: bool,
        guards: &mut Commit,
    ) -> Result<Option<(Late, SubjectBindings)>> {
        if !Box::pin(self.fill(&mut from.document, from.links)).await? {
            return Ok(None);
        }
        let every = tail.iter().map(|row| &row.action).chain(actions);
        let every: Vec<_> = every.cloned().collect();
        let Some(checkpoint) = from.checkpoint else {
            return Ok(None);
        };
        let state = &from.document.state;
        let groups = self.memberships_after(&checkpoint, state, &every, guards);
        let Some(groups) = groups.await? else {
            return Ok(None);
        };
        let evidence = Evidence {
            bindings: accounts,
            groups,
        };
        let (registry, actions) = (self.registry(), actions.to_vec());
        let options = self.config().replay;
        let max_rewind = self.config().max_rewind;
        let document_type = from.document.header.document_type.clone();
        let late = self.compute_for(Some(&document_type), move || {
            let replay = Replay {
                registry: &registry,
                options,
            };
            let edit = LateEdit {
                actions: &actions,
                tail: &tail,
                max_rewind,
                middle,
            };
            let (doc, targets) = (&from.document, &from.targets);
            let late = replay.insert_late(&checkpoint, doc, targets, edit, &evidence)?;
            Ok(late.map(|late| {
                let moved = moved_accounts(&late.suffix.delta, &evidence.bindings);
                (late, moved)
            }))
        });
        late.await
    }

    /// The last operations of a document. A search for what the user did last
    /// rarely needs the whole history.
    pub(crate) async fn recent<'a>(
        &'a self,
        key: &'a DocumentKey,
        actions: &'a [Action],
        undo: Option<(&'a str, usize)>,
    ) -> Result<Recent<'a>> {
        let (id, branch) = (&key.document_id, &key.branch);
        let added = actions.iter().filter(|a| !is_header(&a.kind));
        let added = added.map(|a| a.operation_id(key));
        let added: Vec<_> = added.collect();
        // An earlier retraction can name an action that is there already.
        let again = !added.is_empty() && self.store().has_operations(id, branch, &added).await?;
        let head = self.head(key).await?.1;
        Ok(Recent {
            reactor: self,
            key,
            actions,
            undo,
            head: head.filter(|head| head.checkpoint.is_some() && !again),
            back: Back::default(),
        })
    }

    /// The rows after a keyframe of this head. `None` if only the events before
    /// it tell the account of a signer.
    async fn tail(
        &self,
        key: &DocumentKey,
        head: &Head,
        mut after: u64,
        from: &Kept,
    ) -> Result<Option<Tail>> {
        let (mut tail, mut accounts) = (vec![], SubjectBindings::new());
        let (mut told, mut open) = (HashSet::new(), HashSet::new());
        let mut unknown = false;
        loop {
            let store = self.store();
            let page = store.document(&key.document_id, &key.branch, after, 256);
            let page = page.await?;
            let done = page.len() < 256;
            for event in page {
                after = event.ordinal;
                let id = event.operation_id.clone();
                if let Some(account) = account(&event) {
                    accounts.insert(id.clone(), account.to_owned());
                } else {
                    unknown = true;
                }
                match lacks_account(&event) {
                    true => open.insert(id),
                    false => told.insert(id),
                };
                tail.push(event_row(&event)?.operation);
            }
            if done {
                break;
            }
        }
        let stored: u32 = head.document.revisions.values().sum();
        let found: u32 = from.document.revisions.values().sum();
        if found as usize + tail.len() != stored as usize {
            return Err(ph_store::StoreError::Conflict("history advanced".into()).into());
        }
        if !open.is_subset(&told) {
            return Ok(None);
        }
        if unknown {
            // The same order as for the whole log.
            accounts.extend(self.earlier_accounts(key, Some(head)).await?);
        }
        Ok(Some((tail, accounts)))
    }

    /// The next keyframe on the way back, and its place.
    async fn step_back(
        &self,
        key: &DocumentKey,
        head: &Head,
        back: &mut Back,
    ) -> Result<Option<(u64, Kept)>> {
        /// Beyond this many keyframes the whole history costs no more.
        const FRAMES: u32 = 16;
        let place = match (back.last, back.newest) {
            (Some(last), Some(newest)) => {
                let distance = if back.steps <= 4 { 0 } else { newest - last };
                last.checked_sub(distance.saturating_add(1))
            }
            _ => Some(u64::MAX),
        };
        let Some(place) = place.filter(|_| back.steps < FRAMES) else {
            return Ok(None);
        };
        let Some((at, kept, links)) = self.keyframe_before(key, head, place).await? else {
            return Ok(None);
        };
        // A link between them would also need a new position.
        if links != Some(head.links) {
            return Ok(None);
        }
        back.steps += 1;
        back.newest = back.newest.or(Some(at));
        back.last = Some(at);
        Ok(Some((at, kept)))
    }
    /// The last keyframe that these actions can follow, and the rows after it.
    async fn stored_before(
        &self,
        key: &DocumentKey,
        head: &Head,
        actions: &[Action],
    ) -> Result<Option<(Kept, Tail)>> {
        let mut back = Back::default();
        while let Some((at, kept)) = self.step_back(key, head, &mut back).await? {
            if self.precedes(&kept, actions)
                && let Some(start) = self.start_at(key, head, actions, at, kept).await?
            {
                return Ok(Some(start));
            }
        }
        Ok(None)
    }
    /// Whether all of these actions sort after this state.
    fn precedes(&self, from: &Kept, actions: &[Action]) -> bool {
        let options = self.config().replay;
        let checkpoint = from.checkpoint.as_ref();
        checkpoint.is_some_and(|checkpoint| checkpoint.precedes(options, actions))
    }
    /// A state and the rows after it, if these actions and the rows need nothing
    /// from before it. A retraction needs its target.
    async fn start_at(
        &self,
        key: &DocumentKey,
        head: &Head,
        actions: &[Action],
        at: u64,
        from: Kept,
    ) -> Result<Option<(Kept, Tail)>> {
        let Some(tail) = self.tail(key, head, at, &from).await? else {
            return Ok(None);
        };
        let rows = tail.0.iter().map(|row| &row.action).chain(actions);
        // A target that is nowhere in the log can still arrive.
        let missing = unmet(rows).into_iter().map(|(scope, target)| {
            ph_wire::operation_id(&key.document_id, scope, &key.branch, target)
        });
        let missing: Vec<_> = missing.collect();
        let (id, branch) = (&key.document_id, &key.branch);
        let earlier =
            !missing.is_empty() && self.store().has_operations(id, branch, &missing).await?;
        Ok((!earlier).then_some((from, tail)))
    }

    /// The same without a keyframe, for example if one of the first operations
    /// came from the future. This replays the history before the actions, so
    /// it pays only if the caller then stores a keyframe.
    async fn derive_before(
        &self,
        key: &DocumentKey,
        head: &Head,
        actions: &[Action],
    ) -> Result<Option<(Kept, Tail)>> {
        let kind = &head.document.header.document_type;
        let interval = self.config().keyframes.rule(kind).interval as usize;
        let times = actions.iter().map(|a| parse_millis(&a.timestamp_utc_ms));
        let times: Vec<_> = times.collect::<Result<_>>()?;
        let Some(first) = times.into_iter().min() else {
            return Ok(None);
        };
        let mut last = BTreeMap::new();
        let (mut place, mut after, mut rows) = (None, 0, 0);
        loop {
            let store = self.store();
            let page = store.document(&key.document_id, &key.branch, after, 1024);
            let page = page.await?;
            let done = page.len() < 1024;
            for event in page {
                after = event.ordinal;
                rows += 1;
                let action = event_row(&event)?.operation.action;
                // A replay appends the operations that it moves, so the last
                // row of a scope always has its latest time.
                last.insert(action.scope, parse_millis(&action.timestamp_utc_ms)?);
                if last.values().all(|time| *time < first) {
                    place = Some((after, rows));
                }
            }
            if done {
                break;
            }
        }
        let Some((at, _)) = place.filter(|(_, before)| *before >= interval) else {
            return Ok(None);
        };
        let log = self.log_through(key, Some(head), at).await?;
        let saved = SavedRows::read(&log);
        let (replayed, before) = Box::pin(self.derive(key, log, &mut Commit::default())).await?;
        // The complete replay writes these operations to the log again.
        if !saved.decided_again(&replayed.rows).is_empty() {
            return Ok(None);
        }
        let before = Kept::new(before);
        if !self.precedes(&before, actions) {
            return Ok(None);
        }
        self.start_at(key, head, actions, at, before).await
    }

    /// One for each scope that reached a multiple of the interval since
    /// `previous`. A job with many operations can pass it.
    pub(crate) async fn write_keyframes<'a>(
        &self,
        previous: Option<&Head>,
        head: &Head,
        scopes: impl Iterator<Item = &'a String>,
        anchor: &Place,
        batch: &mut Commit,
    ) -> Result<()> {
        let doc = &head.document;
        let ty = &doc.header.document_type;
        let rule = self.config().keyframes.rule(ty);
        let key = doc.key();
        // Without a checkpoint no read can continue from the state.
        if !doc.ready() || head.checkpoint.is_none() {
            return Ok(());
        }
        for scope in scopes {
            let Some(revision) = doc.revision(scope).checked_sub(1) else {
                continue;
            };
            let before = previous.map_or(0, |old| old.document.revision(scope));
            let passed = revision / rule.interval > before.saturating_sub(1) / rule.interval;
            if revision == 0 || !(passed || revision.is_multiple_of(rule.interval)) {
                continue;
            }
            let saved = Saved {
                document: doc.clone(),
                links: Some(head.links),
                targets: head.targets.clone(),
                checkpoint: head.checkpoint.clone(),
                groups: BTreeSet::new(),
            };
            let name = put_frame(saved, scope, revision, anchor, batch)?;
            if let Some(keep) = rule.keep {
                let mut remaining = keep - 1;
                let mut after = None;
                let prefix = stream(&key, scope)?;
                loop {
                    let rows = self
                        .store()
                        .scan(INDEX, &prefix, after.as_deref(), 128)
                        .await?;
                    for row in &rows {
                        if row.key == name {
                            continue;
                        }
                        if remaining > 0 {
                            remaining -= 1;
                        } else {
                            forget(batch, &row.key);
                        }
                    }
                    if rows.len() < 128 {
                        break;
                    }
                    after = rows.last().map(|r| r.key.clone());
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn purge_keyframes(
        &self,
        key: &DocumentKey,
        batch: &mut Commit,
    ) -> Result<()> {
        // Walk both namespaces so even a damaged index cannot hide content.
        for ns in [INDEX, DATA] {
            self.delete_prefixed(ns, &prefix(key), batch).await?;
        }
        Ok(())
    }

    /// Unfiltered historical view for trusted processors. Public services
    /// must separately apply the caller's current authorization.
    pub async fn document_through(&self, key: &DocumentKey, ordinal: u64) -> Result<Document> {
        if let Some(doc) = self.cached_document(key, ordinal).await? {
            return doc.joined();
        }
        Ok(self.replay_through(key, ordinal).await?.document)
    }
    async fn cached_document(&self, key: &DocumentKey, ordinal: u64) -> Result<Option<Document>> {
        let Some((at, mut kept, links)) = self.keyframe_through(key, ordinal).await? else {
            return Ok(None);
        };
        // A later replay can have replaced the links that it had.
        if let Some(links) = links
            && !self.link(&mut kept.document, links).await?
        {
            return Ok(None);
        }
        let kept = self.follow_log(&kept, at, ordinal, usize::MAX).await?;
        Ok(kept.map(|kept| kept.document))
    }

    /// The state after an event, without the links of the document. Unlike
    /// `document_through`, it continues from a state that is still in memory:
    /// from the writer, or from the read before this one. So one more event
    /// costs one reduction, however large the document and its history are.
    pub(crate) async fn state_through(&self, key: &DocumentKey, ordinal: u64) -> Result<Arc<Kept>> {
        let states = &self.0.states;
        let generation = states.follow();
        let near = states.nearest(key, ordinal);
        let mut found = None;
        if let Some((at, kept)) = near
            && self.still_valid(&kept).await?
            && let Some(kept) = self.with_nodes(kept).await?
        {
            if at == ordinal {
                states.keep(generation, ordinal, &kept);
                return Ok(kept);
            }
            found = self.follow_log(&kept, at, ordinal, FOLLOWED).await?;
        }
        if found.is_none()
            && let Some((at, kept, _)) = self.keyframe_through(key, ordinal).await?
            && let Some(kept) = self.with_nodes(Arc::new(kept)).await?
        {
            found = self.follow_log(&kept, at, ordinal, usize::MAX).await?;
        }
        let kept = match found {
            Some(kept) => kept,
            None => {
                let head = self.head(key).await?.1;
                let head = head.context(Fault::DOCUMENT_NOT_FOUND)?;
                let log = self.log_through(key, Some(&head), ordinal).await?;
                let mut unused = Commit::default();
                let (p, mut head) = Box::pin(self.derive(key, log, &mut unused)).await?;
                head.document.apart = p.document.apart;
                Kept::new(head)
            }
        };
        let kept = Arc::new(kept);
        self.0.states.keep(generation, ordinal, &kept);
        Ok(kept)
    }
    /// A state with the nodes of its drive, or `None` if their entries changed.
    async fn with_nodes(&self, kept: Arc<Kept>) -> Result<Option<Arc<Kept>>> {
        if !kept.document.lacks_nodes() {
            return Ok(Some(kept));
        }
        let mut kept = Arc::unwrap_or_clone(kept);
        let found = self.fill(&mut kept.document, kept.links).await?;
        Ok(found.then(|| Arc::new(kept)))
    }
    /// Whether no group changed in a way that decides about this state again.
    async fn still_valid(&self, kept: &Kept) -> Result<bool> {
        match &kept.checkpoint {
            Some(checkpoint) => self.knows_groups(checkpoint).await,
            None => Ok(!kept.names_groups),
        }
    }

    /// The place of the newest keyframe up to this place in the log. A read of a
    /// later state, and an edit that belongs to a later place, need nothing from
    /// before it, except to replay the whole history.
    pub async fn last_keyframe(&self, key: &DocumentKey, ordinal: u64) -> Result<Option<u64>> {
        let found = self.keyframe_through(key, ordinal).await?;
        Ok(found.map(|(at, ..)| at))
    }
    /// The newest usable keyframe at or before this event, and its place.
    async fn keyframe_through(
        &self,
        key: &DocumentKey,
        ordinal: u64,
    ) -> Result<Option<(u64, Kept, Option<Linked>)>> {
        match self.head(key).await?.1 {
            Some(current) => self.keyframe_before(key, &current, ordinal).await,
            None => Ok(None),
        }
    }
    async fn keyframe_before(
        &self,
        key: &DocumentKey,
        current: &Head,
        ordinal: u64,
    ) -> Result<Option<(u64, Kept, Option<Linked>)>> {
        let mut best: Option<(u64, String, Meta)> = None;
        for scope in current.document.revisions.keys() {
            let kind = &current.document.header.document_type;
            let found = self.nearest_frame(key, kind, scope, ordinal).await?;
            if let Some(found) = found
                && best.as_ref().is_none_or(|(at, ..)| found.0 > *at)
            {
                best = Some(found);
            }
        }
        let Some((at, name, meta)) = best else {
            return Ok(None);
        };
        // A damaged one is only slower, because the log has everything.
        let (record, _) = unless_damaged(self.store().get(DATA, &name).await)?;
        let Some(body) = record.value else {
            return Ok(None);
        };
        if meta.checksum != checksum(&name, &meta.anchor_id, &body)? {
            return Ok(None);
        }
        let Ok(saved) = serde_json::from_value::<Saved>(body) else {
            return Ok(None);
        };
        let usable = saved.usable();
        let doc = saved.document;
        if doc.key() != *key
            || doc.revision(&meta.scope).checked_sub(1) != Some(meta.revision)
            || !usable
        {
            return Ok(None);
        }
        let Some(cp) = saved.checkpoint else {
            return Ok(None);
        };
        if !cp.valid(&doc, &saved.targets)
            || !cp.matches(self.config().replay)
            || !self.knows_groups(&cp).await?
        {
            return Ok(None);
        }
        let kept = Kept {
            document: doc,
            links: saved.links.unwrap_or_default(),
            targets: saved.targets,
            checkpoint: Some(cp),
            names_groups: false,
            earlier_accounts: None,
        };
        Ok(Some((at, kept, saved.links)))
    }

    /// The newest keyframe of one scope at or before this event. The keys sort
    /// by revision, and the events of a scope have the same order, so a search
    /// that halves the revisions finds it without a read of the others.
    async fn nearest_frame(
        &self,
        key: &DocumentKey,
        kind: &str,
        scope: &str,
        ordinal: u64,
    ) -> Result<Option<(u64, String, Meta)>> {
        let mut best = None;
        // What can still be better lies from `low` to below `high`.
        let (mut low, mut high) = (0, u32::MAX);
        let mut at = u32::MAX;
        loop {
            match self.frame_before(key, kind, scope, at).await? {
                Some((_, _, meta)) if meta.revision < low => low = at.saturating_add(1),
                Some((position, _, meta)) if position > ordinal => high = meta.revision,
                Some(found) => {
                    best = Some(found);
                    low = at.saturating_add(1);
                }
                None => low = at.saturating_add(1),
            }
            if low >= high {
                return Ok(best);
            }
            at = low + (high - low) / 2;
        }
    }
    /// The newest usable frame of a scope up to a revision, with the place of
    /// its anchor in the log. It steps over damaged rows.
    async fn frame_before(
        &self,
        key: &DocumentKey,
        kind: &str,
        scope: &str,
        revision: u32,
    ) -> Result<Option<(u64, String, Meta)>> {
        let prefix = stream(key, scope)?;
        let mut after = match revision.checked_add(1) {
            Some(next) => Some(slot(key, scope, next)?),
            None => None,
        };
        loop {
            let store = self.store().as_ref();
            let page = scan_around(store, INDEX, &prefix, after.as_deref(), 1).await?;
            let Some(row) = page.entries.into_iter().next() else {
                if page.next.is_none() {
                    return Ok(None);
                }
                after = page.next;
                continue;
            };
            if let Ok(meta) = serde_json::from_value::<Meta>(row.value)
                && meta.key == *key
                && meta.document_type == kind
                && meta.scope == scope
                && slot(key, scope, meta.revision)? == row.key
            {
                let anchor = Stream::new(&key.document_id, &key.branch, &meta.anchor_scope);
                let index = u64::from(meta.anchor_index);
                let place = self.store().place(&anchor, index, &meta.anchor_id).await?;
                if let Some(place) = place {
                    return Ok(Some((place, row.key, meta)));
                }
            }
            after = Some(row.key);
        }
    }

    /// Add the events after `at` to a state. This is limited to strict forward
    /// appends. On a rewrite, ACL change, upgrade, undo or a suspect cache, and
    /// after more than `most` events, the caller replays the signed log.
    async fn follow_log(
        &self,
        from: &Kept,
        at: u64,
        ordinal: u64,
        most: usize,
    ) -> Result<Option<Kept>> {
        if at == ordinal {
            return Ok(Some(from.clone()));
        }
        let Some(cp) = &from.checkpoint else {
            return Ok(None);
        };
        let key = from.document.key();
        let mut suffix = Vec::new();
        let mut accounts = BTreeMap::new();
        let mut after = at;
        // The next event is often the only one that is missing.
        let mut limit = 1;
        while after < ordinal {
            let events = self
                .store()
                .document(&key.document_id, &key.branch, after, limit)
                .await?;
            let done = events.len() < limit as usize;
            for event in events {
                if event.ordinal > ordinal {
                    after = ordinal;
                    break;
                }
                after = event.ordinal;
                if let Some(address) = account(&event) {
                    accounts.insert(event.operation_id.clone(), address.to_owned());
                }
                let op = event_row(&event)?.operation;
                if op.skip != 0
                    || suffix.len() == most
                    || !cp.can_append(self.config().replay, std::slice::from_ref(&op.action))
                {
                    return Ok(None);
                }
                suffix.push(op);
            }
            if done {
                break;
            }
            limit = (limit * 4).min(256);
        }
        if suffix.is_empty() {
            return Ok(Some(from.clone()));
        }
        let mut earlier = from.earlier_accounts.clone();
        if accounts.len() < suffix.len() {
            let known = match earlier {
                Some(known) => known,
                None => {
                    let current = self.head(&key).await?.1;
                    Arc::new(self.earlier_accounts(&key, current.as_ref()).await?)
                }
            };
            accounts.extend(
                known
                    .iter()
                    .map(|(id, address)| (id.clone(), address.clone())),
            );
            earlier = Some(known);
        }
        let actions: Vec<_> = suffix.iter().map(|o| o.action.clone()).collect();
        let registry = self.registry();
        let replay = Replay {
            registry: &registry,
            options: self.config().replay,
        };
        let Some(groups) = self
            .memberships_after(cp, &from.document.state, &actions, &mut Commit::default())
            .await?
        else {
            return Ok(None);
        };
        let evidence = Evidence {
            bindings: accounts,
            groups,
        };
        let Ok(Some(result)) = replay.append_in_memory(
            cp,
            from.document.clone(),
            &from.targets,
            &actions,
            &evidence,
        ) else {
            return Ok(None);
        };
        if result.projection.rows != suffix {
            return Ok(None);
        }
        Ok(Some(Kept {
            document: result.projection.document,
            links: from.links,
            targets: result.projection.targets,
            checkpoint: Some(result.next),
            names_groups: from.names_groups,
            earlier_accounts: earlier,
        }))
    }
}

/// A maintenance cursor identifies a particular document head. It never
/// includes state, signing keys or user inputs.
#[derive(Clone, Debug)]
pub struct Target {
    pub key: DocumentKey,
    pub document_type: String,
    pub deleted: bool,
    head_revision: u64,
}

#[derive(Clone, Debug)]
pub struct Frame {
    pub scope: String,
    pub revision: u32,
    pub bytes: u64,
    key: String,
    version: u64,
}

#[derive(Default)]
pub(crate) struct Rewritten {
    pub rewritten: usize,
    pub removed: usize,
}

impl Reactor {
    /// Replace the copies of the whole head that earlier versions stored. A
    /// copy that no read can continue from, or that repeats every child of a
    /// drive, is deleted. A damaged one stays, so
    /// that `doctor` still reports it.
    pub(crate) async fn rewrite_keyframes(
        &self,
        key: &DocumentKey,
        stop: &impl Fn() -> bool,
    ) -> Result<Rewritten> {
        let mut total = Rewritten::default();
        let earlier: Vec<_> = self
            .frame_index(key, INDEX)
            .await?
            .into_iter()
            .filter_map(|row| {
                let meta = serde_json::from_value::<Meta>(row.value).ok()?;
                (meta.format < FORMAT).then_some((row.key, row.revision, meta))
            })
            .collect();
        for chunk in earlier.chunks(32) {
            if stop() {
                break;
            }
            let mut batch = Commit::default();
            let mut done = Rewritten::default();
            for (name, revision, meta) in chunk {
                let (record, _) = unless_damaged(self.store().get(DATA, name).await)?;
                let Some(body) = record.value else {
                    continue;
                };
                if checksum(name, &meta.anchor_id, &body)? != meta.checksum {
                    continue;
                }
                let Ok(saved) = serde_json::from_value::<Saved>(body) else {
                    continue;
                };
                batch.guard(INDEX, name, *revision);
                // The links of an earlier version repeat in every copy.
                if saved.usable() && (saved.links.is_some() || !saved.document.has_links()) {
                    let saved = Saved {
                        links: saved.links.or_else(|| Some(Linked::default())),
                        ..saved
                    };
                    let data = json!(saved);
                    let mut meta = meta.clone();
                    meta.seal(name, &data)?;
                    batch.put(INDEX, name, json!(meta)).put(DATA, name, data);
                    done.rewritten += 1;
                } else {
                    forget(&mut batch, name);
                    done.removed += 1;
                }
            }
            if batch.changes.is_empty() {
                continue;
            }
            match self.store().commit(batch).await {
                // A write or another cleanup replaced a row. The next run
                // finds what is left.
                Err(e) if e.is_conflict() => continue,
                result => result?,
            };
            total.rewritten += done.rewritten;
            total.removed += done.removed;
        }
        Ok(total)
    }

    pub async fn keyframe_targets(&self) -> Result<Vec<Target>> {
        self.verify_profile().await?;
        let mut targets = Vec::new();
        let mut after = None;
        loop {
            let page = self.scan_sound(HEAD, "", after.as_deref(), 200).await?;
            after = page.next;
            for row in page.entries {
                let head: Head = parse(HEAD, &row.key, row.revision, row.value)?;
                targets.push(Target {
                    key: head.document.key(),
                    deleted: head.document.deleted(),
                    document_type: head.document.header.document_type,
                    head_revision: row.revision,
                });
            }
            if after.is_none() {
                break;
            }
        }
        Ok(targets)
    }

    async fn frame_index(&self, key: &DocumentKey, namespace: &str) -> Result<Vec<Entry>> {
        let (mut index, mut after) = (vec![], None);
        loop {
            let store = self.store().as_ref();
            let page = scan_around(store, namespace, &prefix(key), after.as_deref(), 128).await?;
            index.extend(page.entries);
            // The caller finds that this is no label.
            index.extend(page.damaged.into_iter().map(|damage| Entry {
                key: damage.key,
                revision: damage.revision,
                value: serde_json::Value::Null,
            }));
            after = page.next;
            if after.is_none() {
                return Ok(index);
            }
        }
    }

    /// By stream, newest first. Index entries contain the stored JSON byte
    /// count so a dry run need not materialize document state.
    pub async fn keyframes(&self, key: &DocumentKey) -> Result<Vec<Frame>> {
        let mut frames = vec![];
        for row in self.frame_index(key, INDEX).await? {
            let meta: Meta = serde_json::from_value(row.value)?;
            ensure!(
                &meta.key == key && slot(key, &meta.scope, meta.revision)? == row.key,
                "invalid keyframe label"
            );
            frames.push(Frame {
                scope: meta.scope,
                revision: meta.revision,
                bytes: meta.bytes,
                key: row.key,
                version: row.revision,
            });
        }
        Ok(frames)
    }

    /// Clean only the observed rows. A concurrent rewrite or deletion
    /// wins the race. A later cleanup can safely plan them again.
    pub async fn remove_keyframes(&self, target: &Target, frames: &[Frame]) -> Result<bool> {
        if frames.is_empty() {
            return Ok(true);
        }
        let mut batch = Commit::default();
        if target.deleted {
            batch.guard(HEAD, target.key.storage_key(), target.head_revision);
        }
        for frame in frames {
            ensure!(
                frame.key.starts_with(&prefix(&target.key)),
                "wrong cleanup target"
            );
            batch.guard(INDEX, &frame.key, frame.version);
            forget(&mut batch, &frame.key);
        }
        match self.store().commit(batch).await {
            Ok(_) => Ok(true),
            Err(e) if e.is_conflict() => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub(crate) async fn keyframe_issues(
        &self,
        key: &DocumentKey,
    ) -> Result<Vec<serde_json::Value>> {
        let mut issues = vec![];
        for row in self.frame_index(key, INDEX).await? {
            let Ok(meta) = serde_json::from_value::<Meta>(row.value) else {
                issues.push(json!({"reason":"invalid-keyframe-index"}));
                continue;
            };
            let problem =
                |reason: &str| json!({"scope":meta.scope,"revision":meta.revision,"reason":reason});
            if &meta.key != key || slot(key, &meta.scope, meta.revision)? != row.key {
                issues.push(problem("invalid-keyframe-label"));
                continue;
            }
            let (record, damaged) = unless_damaged(self.store().get(DATA, &row.key).await)?;
            if damaged {
                issues.push(problem("invalid-keyframe-state"));
                continue;
            }
            let Some(body) = record.value else {
                // Cleanup may have removed both rows while the diagnostic ran.
                if self.store().get(INDEX, &row.key).await?.value.is_some() {
                    issues.push(problem("missing-keyframe"));
                }
                continue;
            };
            if checksum(&row.key, &meta.anchor_id, &body)? != meta.checksum {
                issues.push(problem("keyframe-checksum-mismatch"));
                continue;
            }
            let Ok(head) = serde_json::from_value::<Saved>(body) else {
                issues.push(problem("invalid-keyframe-state"));
                continue;
            };
            let stream = Stream::new(&key.document_id, &key.branch, &meta.anchor_scope);
            let anchor = self
                .store()
                .stream(&stream, meta.anchor_index.into(), 1)
                .await?;
            if anchor
                .first()
                .is_none_or(|e| e.operation_id != meta.anchor_id)
                || head.document.key() != *key
                || head.document.revision(&meta.scope).checked_sub(1) != Some(meta.revision)
                || head
                    .checkpoint
                    .is_some_and(|cp| !cp.valid(&head.document, &head.targets))
            {
                issues.push(problem("keyframe-anchor-mismatch"));
            }
        }
        Ok(issues)
    }
}
