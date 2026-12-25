//! Disposable historical snapshots. A label is the last physical index on
//! one stream. The snapshot represents the end of the whole job, located by
//! the job's final event across its streams. Ordinal reads can therefore
//! never see an action that had not yet happened at their requested ordinal.
use crate::{
    Document, DocumentKey, HEAD, Operation, Reactor, Targets, event_row,
    execution::{Head, account},
    links::Linked,
};
use anyhow::{Result, ensure};
use ph_history::{Checkpoint, Evidence, Replay};
use ph_store::{Commit, Entry, Stream};
use ph_wire::state_hash;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const DATA: &str = "reactor.keyframe";
const INDEX: &str = "reactor.keyframe-index";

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
    pub(crate) async fn write_keyframes<'a>(
        &self,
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
            if revision == 0 || !revision.is_multiple_of(rule.interval) {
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
        let Some(current) = self.head(key).await?.1 else {
            return Ok(None);
        };
        let mut best = 0;
        let mut selected = None;
        let mut after = None;
        let mut last_scope = None;
        loop {
            let rows = self
                .store()
                .scan(INDEX, &prefix(key), after.as_deref(), 128)
                .await?;
            for row in &rows {
                let Ok(meta) = serde_json::from_value::<Meta>(row.value.clone()) else {
                    continue;
                };
                if meta.key != *key
                    || meta.document_type != current.document.header.document_type
                    || last_scope.as_ref() == Some(&meta.scope)
                    || slot(key, &meta.scope, meta.revision)? != row.key
                {
                    continue;
                }
                let anchor = Stream::new(&key.document_id, &key.branch, &meta.anchor_scope);
                let events = self
                    .store()
                    .stream(&anchor, meta.anchor_index.into(), 1)
                    .await?;
                let Some(event) = events.first() else {
                    continue;
                };
                if event.ordinal > ordinal
                    || event.index != u64::from(meta.anchor_index)
                    || event.operation_id != meta.anchor_id
                {
                    continue;
                }
                last_scope = Some(meta.scope.clone());
                if event.ordinal > best {
                    best = event.ordinal;
                    selected = Some((row.key.clone(), meta));
                }
            }
            if rows.len() < 128 {
                break;
            }
            after = rows.last().map(|r| r.key.clone());
        }
        let Some((name, meta)) = selected else {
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
        let mut doc = saved.document;
        if doc.key() != *key
            || doc.revision(&meta.scope).checked_sub(1) != Some(meta.revision)
            || !usable
        {
            return Ok(None);
        }
        let Some(cp) = saved.checkpoint else {
            return Ok(None);
        };
        if !cp.valid(&doc, &saved.targets) || !cp.matches(self.config().replay) {
            return Ok(None);
        }
        // A later replay can have replaced the links that it had.
        if let Some(links) = saved.links
            && !self.link(&mut doc, links).await?
        {
            return Ok(None);
        }
        if !self.knows_groups(&cp).await? {
            return Ok(None);
        }
        // Suffix replay is limited to strict forward appends. On a rewrite,
        // ACL change, upgrade, undo or a suspect cache, replay the signed log.
        let mut suffix = Vec::new();
        let mut accounts = BTreeMap::new();
        let mut after = best;
        while after < ordinal {
            let events = self
                .store()
                .document(&key.document_id, &key.branch, after, 256)
                .await?;
            let done = events.len() < 256;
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
                    || !cp.can_append(self.config().replay, std::slice::from_ref(&op.action))
                {
                    return Ok(None);
                }
                suffix.push(op);
            }
            if done {
                break;
            }
        }
        if suffix.is_empty() {
            return Ok(Some(doc));
        }
        if accounts.len() < suffix.len() {
            accounts.extend(self.earlier_accounts(key, Some(&current)).await?);
        }
        let actions: Vec<_> = suffix.iter().map(|o| o.action.clone()).collect();
        let registry = self.registry();
        let replay = Replay {
            registry: &registry,
            options: self.config().replay,
        };
        let Some(groups) = self
            .memberships_after(&cp, &doc.state, &actions, &mut Commit::default())
            .await?
        else {
            return Ok(None);
        };
        let evidence = Evidence {
            bindings: accounts,
            groups,
        };
        let Ok(Some(result)) = replay.append_new(&cp, &doc, &saved.targets, &actions, &evidence)
        else {
            return Ok(None);
        };
        if result.projection.rows != suffix {
            return Ok(None);
        }
        Ok(Some(result.projection.document))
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
