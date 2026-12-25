//! Disposable historical snapshots. A label is the last physical index on
//! one stream. The snapshot represents the end of the whole job, located by
//! the job's final event across its streams. Ordinal reads can therefore
//! never see an action that had not yet happened at their requested ordinal.
use crate::{
    Document, DocumentKey, HEAD, Operation, Reactor, Targets, event_row,
    execution::{Head, account},
    links::Linked,
    states::Kept,
};
use anyhow::{Context, Result, ensure};
use ph_history::{Checkpoint, Evidence, Replay};
use ph_store::{Commit, Entry, Stream};
use ph_wire::{Fault, state_hash};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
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
impl Meta {
    fn seal(&mut self, name: &str, data: &serde_json::Value) -> Result<()> {
        self.format = FORMAT;
        self.bytes = serde_json::to_vec(data)?.len() as u64;
        self.checksum = state_hash(&json!([name, self.anchor_id, data]))?;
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

impl Reactor {
    /// One for each scope that reached a multiple of the interval since
    /// `previous`. A job with many operations can pass it.
    pub(crate) async fn write_keyframes<'a>(
        &self,
        previous: Option<&Head>,
        head: &Head,
        scopes: impl Iterator<Item = &'a String>,
        anchor: &Operation,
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
            let name = slot(&key, scope, revision)?;
            let data = json!(Saved {
                document: doc.clone(),
                links: Some(head.links),
                targets: head.targets.clone(),
                checkpoint: head.checkpoint.clone(),
                groups: BTreeSet::new(),
            });
            let mut meta = Meta {
                key: key.clone(),
                document_type: ty.clone(),
                scope: scope.clone(),
                revision,
                anchor_scope: anchor.action.scope.clone(),
                anchor_index: anchor.index,
                anchor_id: anchor.id.clone(),
                bytes: 0,
                checksum: String::new(),
                format: FORMAT,
            };
            meta.seal(&name, &data)?;
            batch.put(INDEX, &name, json!(meta)).put(DATA, &name, data);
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
        let mut after = None;
        // Walk both namespaces so even a damaged index cannot hide content.
        for ns in [INDEX, DATA] {
            loop {
                let rows = self
                    .store()
                    .scan(ns, &prefix(key), after.as_deref(), 128)
                    .await?;
                for row in &rows {
                    batch.delete(ns, &row.key);
                }
                if rows.len() < 128 {
                    break;
                }
                after = rows.last().map(|r| r.key.clone());
            }
            after = None;
        }
        Ok(())
    }

    /// Unfiltered historical view for trusted processors. Public services
    /// must separately apply the caller's current authorization.
    pub async fn document_through(&self, key: &DocumentKey, ordinal: u64) -> Result<Document> {
        if let Some(doc) = self.cached_document(key, ordinal).await? {
            return Ok(doc);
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
        {
            if at == ordinal {
                return Ok(kept);
            }
            found = self.follow_log(&kept, at, ordinal, FOLLOWED).await?;
        }
        if found.is_none()
            && let Some((at, kept, _)) = self.keyframe_through(key, ordinal).await?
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
                let (_, head) = Box::pin(self.derive(key, log, &mut unused)).await?;
                Kept::new(head)
            }
        };
        let kept = Arc::new(kept);
        self.0.states.keep(generation, ordinal, &kept);
        Ok(kept)
    }
    /// Whether no group changed in a way that decides about this state again.
    async fn still_valid(&self, kept: &Kept) -> Result<bool> {
        match &kept.checkpoint {
            Some(checkpoint) => self.knows_groups(checkpoint).await,
            None => Ok(!kept.names_groups),
        }
    }

    /// The newest usable keyframe at or before this event, and its place.
    async fn keyframe_through(
        &self,
        key: &DocumentKey,
        ordinal: u64,
    ) -> Result<Option<(u64, Kept, Option<Linked>)>> {
        let Some(current) = self.head(key).await?.1 else {
            return Ok(None);
        };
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
        let Some(body) = self.store().get(DATA, &name).await?.value else {
            return Ok(None);
        };
        if meta.checksum != state_hash(&json!([&name, &meta.anchor_id, &body]))? {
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
            let rows = self.store().scan(INDEX, &prefix, after.as_deref(), 1);
            let Some(row) = rows.await?.pop() else {
                return Ok(None);
            };
            if let Ok(meta) = serde_json::from_value::<Meta>(row.value)
                && meta.key == *key
                && meta.document_type == kind
                && meta.scope == scope
                && slot(key, scope, meta.revision)? == row.key
            {
                let anchor = Stream::new(&key.document_id, &key.branch, &meta.anchor_scope);
                let index = u64::from(meta.anchor_index);
                let events = self.store().stream(&anchor, index, 1).await?;
                if let Some(event) = events.first()
                    && event.index == index
                    && event.operation_id == meta.anchor_id
                {
                    return Ok(Some((event.ordinal, row.key, meta)));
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
        let Ok(Some(result)) =
            replay.append_in_memory(cp, &from.document, &from.targets, &actions, &evidence)
        else {
            return Ok(None);
        };
        if result.projection.rows != suffix {
            return Ok(None);
        }
        Ok(Some(Kept {
            document: result.projection.document,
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
                let Some(body) = self.store().get(DATA, name).await?.value else {
                    continue;
                };
                if state_hash(&json!([name, meta.anchor_id, body]))? != meta.checksum {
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
            let page = self.store().scan(HEAD, "", after.as_deref(), 200).await?;
            let done = page.len() < 200;
            after = page.last().map(|r| r.key.clone());
            for row in page {
                let head: Head = serde_json::from_value(row.value)?;
                targets.push(Target {
                    key: head.document.key(),
                    deleted: head.document.deleted(),
                    document_type: head.document.header.document_type,
                    head_revision: row.revision,
                });
            }
            if done {
                break;
            }
        }
        Ok(targets)
    }

    async fn frame_index(&self, key: &DocumentKey, namespace: &str) -> Result<Vec<Entry>> {
        let mut index = vec![];
        loop {
            let after = index.last().map(|e: &Entry| e.key.as_str());
            let rows = self
                .store()
                .scan(namespace, &prefix(key), after, 128)
                .await?;
            let done = rows.len() < 128;
            index.extend(rows);
            if done {
                break;
            }
        }
        Ok(index)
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
            let record = self.store().get(DATA, &row.key).await?;
            let Some(body) = record.value else {
                // Cleanup may have removed both rows while the diagnostic ran.
                if self.store().get(INDEX, &row.key).await?.value.is_some() {
                    issues.push(problem("missing-keyframe"));
                }
                continue;
            };
            if state_hash(&json!([&row.key, &meta.anchor_id, &body]))? != meta.checksum {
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
