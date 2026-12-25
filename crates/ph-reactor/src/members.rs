//! The members of the groups, and what a changed group does to the documents
//! that name it. The head of a group has its present members, and every access
//! check reads them there. The changes are apart from it, one small record for
//! each, and only a replay reads them. All of this changes in the commit that
//! also changes the head of the group, whose revision guards it.
use crate::{
    Action, DocumentKey, GROUP, GROUP_DIRTY, HEAD, MAX_TRIES, Reactor, conflict,
    execution::{Head, reference_key},
    over_limit,
    protocol::SETTINGS,
};
use anyhow::{Result, ensure};
use ph_history::{Checkpoint, GroupMark, MemberChange, Membership};
use ph_policy::{GROUP_DOCUMENT_TYPE, Groups, referenced_group_ids};
use ph_store::{Commit, Keys, StoreError};
use ph_wire::{AUTH, GLOBAL, Operation, parse_millis};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// `<group>`, how many changes belong to it. It does not move when a group gets
/// another name.
const MEMBERS: &str = "reactor.group-members";
/// `<length of the group>:<group>:<position>`, each change of the members.
const CHANGES: &str = "reactor.group-change";
/// The references that `REFERENCES` leaves out, by the key of the document:
/// those of other branches and of groups.
pub(crate) const OTHER_REFERENCES: &str = "reactor.auth-references-apart";
/// Present while the groups of an earlier version are converted.
const CONVERTING: &str = "groups";
/// The changes that one commit of the conversion stores.
const CHUNK: usize = 256;

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
struct Roster {
    #[serde(flatten)]
    mark: GroupMark,
    /// The time of the last change.
    latest: Option<i64>,
}

/// The changes of one group that some documents do not know yet.
fn pending(since: Option<i64>) -> Value {
    // Without a time every operation can be affected.
    json!({"since":since})
}
fn since(value: &Value) -> Option<i64> {
    // An earlier version stored the id of the job.
    value["since"].as_i64()
}

fn changed(group: &str) -> StoreError {
    StoreError::Conflict(format!("group {group} changed"))
}
fn prefix(group: &str) -> String {
    reference_key(group, "")
}
fn slot(group: &str, position: usize) -> String {
    format!("{}{position:010}", prefix(group))
}

impl Reactor {
    /// A group without changes has no record. An earlier one that could not be
    /// converted is still there, and it must not count as an empty group.
    async fn counted(&self, group: &str) -> Result<(u64, Roster)> {
        let (revision, roster) = self.record::<Roster>(MEMBERS, group).await?;
        ensure!(
            roster.is_some() || self.store().get(GROUP, group).await?.value.is_none(),
            "the members of group {group} cannot be read. A rebuild of the group stores them again"
        );
        Ok((revision, roster.unwrap_or_default()))
    }
    /// How much is known about a group, and some of its changes, from one
    /// commit. The first number guards both.
    async fn roster(
        &self,
        group: &str,
        from: u32,
        most: u32,
    ) -> Result<(u64, Roster, Vec<MemberChange>)> {
        for _ in 0..MAX_TRIES {
            let (revision, roster) = self.counted(group).await?;
            let to = from.saturating_add(most).min(roster.mark.changes);
            if from >= to {
                return Ok((revision, roster, vec![]));
            }
            let ranges = [
                Keys {
                    namespace: MEMBERS,
                    start: group.to_owned(),
                    end: format!("{group}\u{1}"),
                },
                Keys {
                    namespace: CHANGES,
                    start: slot(group, from as usize),
                    end: slot(group, to as usize),
                },
            ];
            let mut read = None;
            let mut changes: Vec<serde_json::Result<MemberChange>> = vec![];
            self.store()
                .visit(&ranges, &mut |range, entry| match range {
                    0 => read = Some(entry.revision),
                    _ => changes.push(serde_json::from_value(entry.value)),
                })
                .await?;
            if read != Some(revision) {
                continue;
            }
            ensure!(
                changes.len() == (to - from) as usize,
                "the changes of group {group} are not complete"
            );
            let changes = changes.into_iter().collect::<serde_json::Result<_>>()?;
            return Ok((revision, roster, changes));
        }
        Err(over_limit())
    }
    /// Every change of the members of a group.
    pub(crate) async fn member_changes(&self, group: &str) -> Result<Vec<MemberChange>> {
        Ok(self.roster(group, 0, u32::MAX).await?.2)
    }

    /// The present state of a group, or `None` if it has no say.
    async fn group_state(&self, id: &str) -> Result<Option<Value>> {
        let (_, head) = self.head(&DocumentKey::main(id)).await?;
        // The members of a deleted group stay, if it ever had an edit.
        let document = head.map(|head| head.document).filter(|doc| {
            doc.header.document_type == GROUP_DOCUMENT_TYPE
                && (!doc.deleted() || doc.revision(GLOBAL) > 0)
        });
        Ok(document.map(|mut doc| doc.state[GLOBAL].take()))
    }
    /// The present members of the groups that these permissions name.
    pub async fn groups(&self, state: &Value) -> Result<Groups> {
        let mut groups = Groups::new();
        if self.config().replay.auth_groups {
            for id in referenced_group_ids(&state[AUTH]) {
                if let Some(state) = self.group_state(&id).await? {
                    groups.insert(id, state);
                }
            }
        }
        Ok(groups)
    }

    /// What a replay needs to know about these groups. The commit fails if one
    /// of them changes before it.
    pub(crate) async fn memberships(
        &self,
        groups: &BTreeSet<String>,
        batch: &mut Commit,
    ) -> Result<BTreeMap<String, Membership>> {
        let mut result = BTreeMap::new();
        if self.config().replay.auth_groups {
            for group in groups {
                let (revision, roster, changes) = self.roster(group, 0, u32::MAX).await?;
                batch.guard(MEMBERS, group, revision);
                let members = Membership::new(roster.mark, changes)?;
                result.insert(group.clone(), members);
            }
        }
        Ok(result)
    }
    /// The same for operations after a checkpoint with this state.
    /// `None` asks for a full replay, because a group changed the decisions
    /// before the checkpoint.
    pub(crate) async fn memberships_after(
        &self,
        checkpoint: &Checkpoint,
        state: &Value,
        actions: &[Action],
        batch: &mut Commit,
    ) -> Result<Option<BTreeMap<String, Membership>>> {
        let mut result = BTreeMap::new();
        let mut guards = vec![];
        let times = actions.iter().map(|a| parse_millis(&a.timestamp_utc_ms));
        let times = times.collect::<Result<Vec<_>>>()?;
        let oldest = times.into_iter().min();
        // An operation of the suffix cannot change the permissions.
        let named = referenced_group_ids(&state[AUTH]);
        for (group, known) in checkpoint.groups() {
            let (revision, roster, next) = self.roster(group, known.changes, 1).await?;
            let next = next.first().map(MemberChange::millis).transpose()?;
            if !checkpoint.knows(group, roster.mark, next) {
                return Ok(None);
            }
            guards.push((group, revision));
            let members = if roster.mark.changes == 0 || !named.contains(group) {
                Membership::unused(roster.mark)
            } else if oldest > roster.latest {
                // Only a purge in the meantime takes the state away.
                let present = self.group_state(group).await?;
                let present = present.ok_or_else(|| changed(group))?;
                Membership::present(roster.mark, &present)
            } else {
                let (again, roster, changes) = self.roster(group, 0, u32::MAX).await?;
                if again != revision {
                    return Err(changed(group).into());
                }
                Membership::new(roster.mark, changes)?
            };
            result.insert(group.clone(), members);
        }
        for (group, revision) in guards {
            batch.guard(MEMBERS, group, revision);
        }
        Ok(Some(result))
    }

    /// Store what a write changed about the members of a group. `suffix` says
    /// that these changes only follow the stored ones. True if a document that
    /// names the group can be affected.
    pub(crate) async fn write_members(
        &self,
        group: &str,
        changes: &[MemberChange],
        suffix: bool,
        batch: &mut Commit,
    ) -> Result<bool> {
        let (revision, mut roster) = if suffix {
            self.counted(group).await?
        } else {
            if self.store().get(GROUP, group).await?.value.is_some() {
                batch.delete(GROUP, group);
            }
            let (revision, roster) = self.record::<Roster>(MEMBERS, group).await?;
            (revision, roster.unwrap_or_default())
        };
        let stored = roster.mark.changes as usize;
        let mut first = stored;
        let mut new = changes;
        let mut from = changes.first().map(MemberChange::millis).transpose()?;
        if !suffix {
            let old = self.prefixed(CHANGES, &prefix(group)).await?;
            let pairs = old.iter().zip(changes).enumerate();
            first = pairs
                .take_while(|(n, (row, change))| {
                    row.key == slot(group, *n) && row.value == json!(change)
                })
                .count();
            new = &changes[first..];
            from = new.first().map(MemberChange::millis).transpose()?;
            let sound = old.len() == stored;
            if let Some(row) = old.get(first) {
                let change = serde_json::from_value::<MemberChange>(row.value.clone());
                let time = change.ok().and_then(|change| change.millis().ok());
                from = match from {
                    Some(from) => time.map(|time| time.min(from)),
                    None => time,
                };
            } else if sound && new.is_empty() {
                return Ok(false);
            }
            if !sound {
                from = None;
            }
            if !sound || first < old.len() {
                roster.mark.generation += 1;
            }
            let kept: BTreeSet<_> = (first..changes.len()).map(|n| slot(group, n)).collect();
            for row in &old[first..] {
                if !kept.contains(&row.key) {
                    batch.delete(CHANGES, &row.key);
                }
            }
        }
        if suffix && new.is_empty() {
            return Ok(false);
        }
        for (n, change) in new.iter().enumerate() {
            batch.put(CHANGES, slot(group, first + n), json!(change));
        }
        roster.mark.changes = u32::try_from(first + new.len())?;
        roster.latest = changes.last().map(MemberChange::millis).transpose()?;
        batch
            .guard(MEMBERS, group, revision)
            .put(MEMBERS, group, json!(roster));
        let waiting = self.store().get(GROUP_DIRTY, group).await?;
        let from = match &waiting.value {
            Some(value) => from.zip(since(value)).map(|(a, b)| a.min(b)),
            None => from,
        };
        batch
            .guard(GROUP_DIRTY, group, waiting.revision)
            .put(GROUP_DIRTY, group, pending(from));
        Ok(true)
    }
    pub(crate) async fn purge_members(&self, group: &str, batch: &mut Commit) -> Result<()> {
        for row in self.prefixed(CHANGES, &prefix(group)).await? {
            batch.delete(CHANGES, row.key);
        }
        batch
            .delete(MEMBERS, group)
            .delete(GROUP, group)
            .put(GROUP_DIRTY, group, pending(None));
        Ok(())
    }

    /// Whether the decisions before this checkpoint are the ones that its
    /// groups give now.
    pub(crate) async fn knows_groups(&self, checkpoint: &Checkpoint) -> Result<bool> {
        for (group, known) in checkpoint.groups() {
            let (_, roster, next) = self.roster(group, known.changes, 1).await?;
            let next = next.first().map(MemberChange::millis).transpose()?;
            if !checkpoint.knows(group, roster.mark, next) {
                return Ok(false);
            }
        }
        Ok(true)
    }
    /// Mark the store for the conversion of its groups. The version that goes
    /// with it keeps an earlier release out from the first commit on.
    pub(crate) fn begin_groups(&self, batch: &mut Commit) {
        batch.put(SETTINGS, CONVERTING, json!(true));
    }
    /// Convert the groups of a version that kept the complete member list of
    /// each operation in one record. Every commit leaves a store with which the
    /// next start continues, and other processes can do the same work.
    pub(crate) async fn upgrade_groups(&self) -> Result<()> {
        let marker = self.store().get(SETTINGS, CONVERTING).await?;
        if marker.value.is_none() {
            return Ok(());
        }
        tracing::info!("preparing the groups of the stored documents for this version");
        let mut after: Option<String> = None;
        loop {
            let page = self.store().scan(HEAD, "", after.as_deref(), 64).await?;
            let Some(last) = page.last() else { break };
            let next = last.key.clone();
            let mut batch = Commit::default();
            for row in page {
                let named = row.value["groups"].as_array();
                if named.is_none_or(Vec::is_empty) {
                    continue;
                }
                match serde_json::from_value::<Head>(row.value) {
                    Ok(head) => {
                        batch.guard(HEAD, &row.key, row.revision);
                        head.index_references(&mut batch, false);
                    }
                    // Its readers get an error, as before. Others still work.
                    Err(error) => {
                        tracing::error!("cannot prepare document {}: {error:#}", row.key);
                    }
                }
            }
            if !batch.changes.is_empty() {
                match self.store().commit(batch).await {
                    Err(e) if e.is_conflict() => continue,
                    result => result?,
                };
            }
            after = Some(next);
        }
        let mut after: Option<String> = None;
        // One by one, because an old record can be large.
        while let Some(row) = self
            .store()
            .scan(GROUP, "", after.as_deref(), 1)
            .await?
            .pop()
        {
            let group = row.key.clone();
            match self.convert_group(&group, row.revision, row.value).await {
                Ok(()) => {}
                Err(e) if conflict(&e) => continue,
                Err(e) if e.is::<StoreError>() => return Err(e),
                Err(e) => tracing::error!("cannot prepare group {group}: {e:#}"),
            }
            after = Some(group);
        }
        let mut batch = Commit::default();
        batch
            .guard(SETTINGS, CONVERTING, marker.revision)
            .delete(SETTINGS, CONVERTING);
        match self.store().commit(batch).await {
            Err(e) if e.is_conflict() => Ok(()),
            result => Ok(result.map(drop)?),
        }
    }
    async fn convert_group(&self, group: &str, revision: u64, value: Value) -> Result<()> {
        #[derive(Deserialize)]
        struct Earlier {
            operation: Operation,
            state: Value,
        }
        let rows: Vec<Earlier> = serde_json::from_value(value)?;
        let mut changes = vec![];
        let mut members = &Value::Null;
        for row in &rows {
            let next = &row.state["members"];
            changes.extend(MemberChange::between(&row.operation, members, next));
            members = next;
        }
        // The last commit counts all changes, so an earlier one shows nothing.
        let earlier = changes.len().saturating_sub(1) / CHUNK * CHUNK;
        let put = |batch: &mut Commit, first: usize, changes: &[MemberChange]| {
            batch.guard(GROUP, group, revision);
            for (n, change) in changes.iter().enumerate() {
                batch.put(CHANGES, slot(group, first + n), json!(change));
            }
        };
        for (n, chunk) in changes[..earlier].chunks(CHUNK).enumerate() {
            let mut batch = Commit::default();
            put(&mut batch, n * CHUNK, chunk);
            self.store().commit(batch).await?;
        }
        let mut batch = Commit::default();
        put(&mut batch, earlier, &changes[earlier..]);
        batch.delete(GROUP, group);
        if let Some(last) = changes.last() {
            let known = self.store().get(MEMBERS, group).await?;
            let roster = Roster {
                mark: GroupMark {
                    generation: 0,
                    changes: u32::try_from(changes.len())?,
                },
                latest: Some(last.millis()?),
            };
            batch
                .guard(MEMBERS, group, known.revision)
                .put(MEMBERS, group, json!(roster));
        }
        let key = DocumentKey::main(group).storage_key();
        let (head_revision, head) = self.record::<Head>(HEAD, &key).await?;
        if let Some(mut head) = head {
            let document = &head.document;
            let current = match rows.last() {
                Some(last) => {
                    last.operation.index.checked_add(1) == Some(document.revision(GLOBAL))
                        && last.state == document.state[GLOBAL]
                }
                None => document.revision(GLOBAL) == 0,
            };
            if !current {
                // The next write then replays the group and finds the rest.
                head.checkpoint = None;
                batch
                    .guard(HEAD, &key, head_revision)
                    .put(HEAD, &key, json!(head));
            }
        }
        self.store().commit(batch).await?;
        Ok(())
    }
}
