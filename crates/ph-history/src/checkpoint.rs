//! A checkpoint permits forward-only evaluation of a strict suffix. It is a
//! cache. The signed log is always sufficient to reconstruct it. An upgrade
//! belongs to the prefix, so an operation that sorts before it needs a replay.
use crate::{
    Delta, Document, Evidence, GroupMark, History, Projection, Replay, ReplayOptions, Targets,
    links::{INITIAL_STATE, STATE},
    retraction::unmet,
    upgrades::is_migration,
};
use anyhow::{Context, Result};
use ph_wire::{
    Action, Canonical, DOCUMENT, DocumentKey, GLOBAL, LOCAL, Operation, compare_ids, parse_millis,
    state_hash_of,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Checkpoint {
    through: i64,
    /// Maximum action ID at this millisecond in the shared UTF-16 order.
    /// Older checkpoints lack the tie-breaker and require a later timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    through_action: Option<String>,
    options: ReplayOptions,
    /// A RETRACT received before its target can rewrite a future append.
    forward: BTreeMap<String, BTreeSet<String>>,
    /// The groups that the permissions of the prefix named at any time, and
    /// how much of their changes the decisions about the prefix know.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    groups: BTreeMap<String, GroupMark>,
    checksum: String,
    /// Made in this process for a state that nobody stores, so without a
    /// checksum. It must not reach a store, and is not valid after it.
    #[serde(skip)]
    unsealed: bool,
}
impl Checkpoint {
    pub fn matches(&self, options: ReplayOptions) -> bool {
        self.options == options
    }
    /// The time of the newest operation of the prefix.
    pub fn through(&self) -> i64 {
        self.through
    }
    pub fn groups(&self) -> &BTreeMap<String, GroupMark> {
        &self.groups
    }
    /// Whether the decisions about the prefix are still the ones of a replay.
    /// `now` is the present mark of the group, and `next` the time of the first
    /// change that this checkpoint does not know. A change decides about later
    /// operations only.
    pub fn knows(&self, group: &str, now: GroupMark, next: Option<i64>) -> bool {
        self.groups.get(group).is_some_and(|known| {
            *known == now
                || (known.generation == now.generation
                    && known.changes < now.changes
                    && next.is_some_and(|time| time > self.through))
        })
    }
    /// Cover everything except the links, which can be stored apart.
    fn seal(&self, doc: &Document, targets: &BTreeMap<String, Targets>) -> Result<String> {
        self.sum(doc, targets, false)
    }
    fn sum(
        &self,
        doc: &Document,
        targets: &BTreeMap<String, Targets>,
        links: bool,
    ) -> Result<String> {
        let mut parts = vec![];
        if !self.groups.is_empty() {
            parts.extend([json!(3), json!(self.through), json!(self.through_action)]);
            parts.extend([json!(self.options), json!(self.forward), json!(self.groups)]);
        } else if let Some(last) = &self.through_action {
            parts.extend([json!(2), json!(self.through), json!(last)]);
            parts.extend([json!(self.options), json!(self.forward)]);
        } else {
            parts.extend([json!(1), json!(self.through)]);
            parts.extend([json!(self.options), json!(self.forward)]);
        }
        let (frame, targets) = (doc.frame(links)?, json!(targets));
        let mut fields = Canonical::fields(&frame);
        fields.push((STATE, (&doc.state).into()));
        fields.push((INITIAL_STATE, (&doc.initial_state).into()));
        let mut parts: Vec<Canonical> = parts.iter().map(Into::into).collect();
        parts.extend([Canonical::Object(fields), (&targets).into()]);
        state_hash_of(Canonical::List(parts))
    }
    fn cover(&mut self, action: &Action) -> Result<()> {
        let time = parse_millis(&action.timestamp_utc_ms)?;
        if time > self.through
            || (time == self.through
                && self
                    .through_action
                    .as_ref()
                    .is_some_and(|previous| compare_ids(&action.id, previous).is_gt()))
        {
            self.through = time;
            self.through_action = Some(action.id.clone());
        }
        Ok(())
    }
    /// Go on after these rows. It then has no checksum yet. The prefix must not
    /// have the target of a retraction that these rows lack.
    pub(crate) fn follow(
        &mut self,
        rows: &[Operation],
        groups: BTreeMap<String, GroupMark>,
    ) -> Result<()> {
        for row in rows {
            self.cover(&row.action)?;
        }
        for (scope, target) in unmet(rows.iter().map(|row| &row.action)) {
            let targets = self.forward.entry(scope.into()).or_default();
            targets.insert(target.into());
        }
        self.groups = groups;
        self.checksum.clear();
        self.unsealed = true;
        Ok(())
    }
    /// Make it valid for this state in a store.
    pub(crate) fn seal_for(
        &mut self,
        doc: &Document,
        targets: &BTreeMap<String, Targets>,
    ) -> Result<()> {
        self.checksum = self.seal(doc, targets)?;
        self.unsealed = false;
        Ok(())
    }
    /// Construct only from a complete replay with this evidence.
    pub fn from_projection(
        p: &Projection,
        options: ReplayOptions,
        groups: BTreeMap<String, GroupMark>,
    ) -> Result<Option<Self>> {
        // An upgrade can name more operations than this log has, for example
        // while a peer still sends them. The next ones then sort before it.
        // The same happens to every edit after an upgrade to a higher version
        // than the present one.
        let unsettled = |op: &Operation| {
            let input = &op.action.input;
            is_migration(&op.action)
                && op.denied_reason.is_none()
                && (input["toVersion"].as_u64() > Some(p.document.version().into())
                    || [GLOBAL, LOCAL].iter().any(|scope| {
                        input["revision"][scope]
                            .as_u64()
                            .is_some_and(|n| n > p.document.revision(scope).into())
                    }))
        };
        if !p.document.ready()
            || p.document.deleted()
            || !p.continues
            || p.rows.iter().any(unsettled)
        {
            return Ok(None);
        }
        let mut checkpoint = Self {
            through: i64::MIN,
            through_action: None,
            options,
            forward: BTreeMap::new(),
            groups: BTreeMap::new(),
            checksum: String::new(),
            unsealed: false,
        };
        checkpoint.follow(&p.rows, groups)?;
        checkpoint.seal_for(&p.document, &p.targets)?;
        Ok(Some(checkpoint))
    }
    pub fn valid(&self, doc: &Document, targets: &BTreeMap<String, Targets>) -> bool {
        if self.unsealed {
            return true;
        }
        let agrees = |sum: Result<String>| sum.is_ok_and(|v| v == self.checksum);
        // Earlier versions also covered the links that the document had then.
        agrees(self.seal(doc, targets)) || (doc.has_links() && agrees(self.sum(doc, targets, true)))
    }
    /// Keep a valid checkpoint valid when the links leave the document, or when
    /// `next` has its nodes apart.
    pub fn keep_links_apart(
        &mut self,
        doc: &Document,
        next: &Document,
        targets: &BTreeMap<String, Targets>,
    ) -> Result<()> {
        if self.valid(doc, targets) {
            self.checksum = self.seal(next, targets)?;
        }
        Ok(())
    }
    /// Compare a stored checkpoint to a full rebuild. A v1 checkpoint has
    /// no action ID suffix. Its checksum still covers the complete v1
    /// fields, the rebuilt document and the retraction targets. The marks of
    /// the groups can be older, if the later changes decide about nothing.
    pub fn agrees_with(
        &self,
        current: &Self,
        doc: &Document,
        targets: &BTreeMap<String, Targets>,
    ) -> bool {
        self == current
            || ((self.through_action.is_none() || self.through_action == current.through_action)
                && self.groups.keys().eq(current.groups.keys())
                && self.through == current.through
                && self.options == current.options
                && self.forward == current.forward
                && self.valid(doc, targets))
    }
    /// Whether the result of the prefix is all that these new actions need.
    pub fn can_append(&self, options: ReplayOptions, actions: &[Action]) -> bool {
        !actions.is_empty()
            && actions.iter().all(|a| a.kind != "RETRACT")
            && self.precedes(options, actions)
    }
    /// Whether all of these actions sort after the prefix, and it says nothing
    /// about them yet. A retraction among them can still change the prefix.
    pub fn precedes(&self, options: ReplayOptions, actions: &[Action]) -> bool {
        self.options == options
            && actions.iter().all(|a| {
                matches!(a.scope.as_str(), DOCUMENT | GLOBAL | LOCAL)
                    && !matches!(
                        a.kind.as_str(),
                        "UNDO"
                            | "REDO"
                            | "CREATE_DOCUMENT"
                            | "UPGRADE_DOCUMENT"
                            | "DELETE_DOCUMENT"
                    )
                    && parse_millis(&a.timestamp_utc_ms).is_ok_and(|t| {
                        t > self.through
                            || (t == self.through
                                && self
                                    .through_action
                                    .as_ref()
                                    .is_some_and(|last| compare_ids(&a.id, last).is_gt()))
                    })
                    && !self.awaits(a)
            })
    }
    /// Whether a retraction in the prefix names this action, which is not there.
    pub fn awaits(&self, action: &Action) -> bool {
        let named = self.forward.get(&action.scope);
        named.is_some_and(|ids| ids.contains(&action.id))
    }
}
/// A prepared suffix only contains new physical rows and their observations.
pub struct Suffix {
    pub delta: Delta,
    pub projection: Projection,
    pub next: Checkpoint,
}
impl Replay<'_> {
    /// `doc` needs the relationships that the actions name. It can leave out
    /// every other link.
    ///
    /// The caller must verify that the operation IDs are absent in every
    /// physical stream of this document and guard the head and affected
    /// stream revisions on commit. For every group of the checkpoint, the
    /// caller also verifies that the checkpoint `knows` it, supplies its
    /// members and guards them. For a group document, `membership` holds only
    /// the changes of the suffix.
    pub fn append_new(
        &self,
        checkpoint: &Checkpoint,
        doc: Document,
        targets: &BTreeMap<String, Targets>,
        actions: &[Action],
        evidence: &Evidence,
    ) -> Result<Option<Suffix>> {
        let Some(mut suffix) =
            self.append_in_memory(checkpoint, doc, targets, actions, evidence)?
        else {
            return Ok(None);
        };
        let Projection {
            document, targets, ..
        } = &suffix.projection;
        suffix.next.seal_for(document, targets)?;
        Ok(Some(suffix))
    }
    /// The same for a state that stays in memory. Its checkpoint has no
    /// checksum, because that costs more than the operation in a large document.
    pub fn append_in_memory(
        &self,
        checkpoint: &Checkpoint,
        doc: Document,
        targets: &BTreeMap<String, Targets>,
        actions: &[Action],
        evidence: &Evidence,
    ) -> Result<Option<Suffix>> {
        self.options.check()?;
        if !checkpoint.can_append(self.options, actions)
            || !checkpoint.valid(&doc, targets)
            || !checkpoint.groups.keys().eq(evidence.groups.keys())
            || !doc.fits(self.registry)
        {
            return Ok(None);
        }
        let key: DocumentKey = doc.key();
        let mut delta = History::default().plan(&key, actions.to_vec(), 0)?;
        let mut revisions = doc.revisions.clone();
        let mut next = checkpoint.clone();
        next.groups = evidence.marks();
        for row in &mut delta.rows {
            let scope = &row.action.scope;
            row.index = doc
                .revision(scope)
                .checked_add(row.index)
                .context("stream overflow")?;
            revisions.insert(
                scope.clone(),
                row.index.checked_add(1).context("stream overflow")?,
            );
            next.cover(&row.action)?;
        }
        let projection = self.reduce_ordered(
            doc,
            delta.rows.iter().collect(),
            revisions,
            targets.clone(),
            evidence,
            None,
        )?;
        next.checksum.clear();
        next.unsealed = true;
        Ok(Some(Suffix {
            delta,
            projection,
            next,
        }))
    }
}
