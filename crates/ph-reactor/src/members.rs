//! The members of the groups, and what a changed group does to the documents
//! that name it. The head of a group has its present members, and every access
//! check reads them there. The changes are apart from it, one small record for
//! each, and only a replay reads them. All of this changes in the commit that
//! also changes the head of the group, whose revision guards it.
use crate::{
    Action, Boxed, DocumentKey, GROUP, GROUP_DIRTY, HEAD, MAX_TRIES, Reactor, State, conflict,
    execution::{Head, reference_key},
    is_outage, over_limit,
    protocol::SETTINGS,
    wait,
};
use anyhow::{Result, ensure};
use ph_history::{Checkpoint, GroupMark, MemberChange, Membership};
use ph_policy::{GROUP_DOCUMENT_TYPE, Groups, referenced_group_ids};
use ph_store::{Commit, Entry, Keys, StoreError, lookup_around};
use ph_wire::{AUTH, Fault, GLOBAL, Operation, parse_millis};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::Ordering::SeqCst},
    time::Duration,
};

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
/// The longest pause before the documents of a group are tried again.
const MAX_PAUSE: Duration = Duration::from_secs(60);

/// How often the check of a document lets the edits that run now go first. It
/// looks every 10 ms.
const LOOKS: u32 = 25;
/// How many operations the check appends again for each millisecond of rest.
const PER_REST: usize = 10;

/// What a changed group appended again.
#[derive(Default)]
struct Again {
    documents: usize,
    operations: usize,
}
/// Leave the store and the processors time for others.
async fn rest(operations: usize) {
    wait(u32::try_from(operations.div_ceil(PER_REST)).unwrap_or(u32::MAX)).await;
}

type Task = futures::future::BoxFuture<'static, ()>;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct Roster {
    #[serde(flatten)]
    mark: GroupMark,
    /// The time of the last change.
    latest: Option<i64>,
    /// Whether a replay with the rules of the group model stored it. Without
    /// one, nobody knows the members, and the group is closed.
    #[serde(default)]
    ruled: bool,
}
impl Roster {
    const EMPTY: Self = Self {
        mark: GroupMark {
            generation: 0,
            changes: 0,
        },
        latest: None,
        ruled: true,
    };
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
    async fn noted(&self, group: &str) -> Result<(u64, Option<Roster>)> {
        let (revision, roster) = self.record::<Roster>(MEMBERS, group).await?;
        let unread = roster.is_none() && self.store().get(GROUP, group).await?.value.is_some();
        Ok((
            revision,
            roster.or_else(|| (!unread).then_some(Roster::EMPTY)),
        ))
    }
    async fn counted(&self, group: &str) -> Result<(u64, Roster)> {
        let (revision, noted) = self.noted(group).await?;
        // The other handles explain or replace a result of the earlier version.
        let reads = matches!(self.2, State::Durable | State::Ahead);
        let roster = match noted {
            Some(roster) if reads && self.closes(&roster).await? => None,
            roster => roster,
        };
        let Some(roster) = roster else {
            tracing::debug!(group, "the group is closed");
            let reason = "A group that this document names cannot be replayed, so nobody knows its members. The server tries again by itself. If this stays, an administrator finds the problem with `ph-rs doctor`";
            return Err(Fault::GROUP_CLOSED.because(reason).into());
        };
        Ok((revision, roster))
    }
    /// A store that moved away keeps its groups as they are.
    async fn closes(&self, roster: &Roster) -> Result<bool> {
        Ok(!roster.ruled && !self.keeps_earlier_groups().await?)
    }
    /// Whether the replay of this group with the rules of today failed. Nobody
    /// has a right from it, until another try succeeds.
    pub async fn is_closed_group(&self, group: &str) -> Result<bool> {
        match self.noted(group).await?.1 {
            Some(roster) => self.closes(&roster).await,
            None => Ok(true),
        }
    }
    /// Let the background work try this closed group again. False if somebody
    /// else replayed it meanwhile.
    pub(crate) async fn try_group_again(&self, group: &str, batch: &mut Commit) -> Result<bool> {
        let (revision, roster) = self.noted(group).await?;
        if roster.is_some_and(|roster| roster.ruled) {
            return Ok(false);
        }
        let waiting = self.store().get(GROUP_DIRTY, group).await?;
        batch
            .guard(MEMBERS, group, revision)
            .guard(GROUP_DIRTY, group, waiting.revision)
            .put(GROUP_DIRTY, group, pending(None));
        Ok(true)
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
        // A closed group has no checkpoint.
        if head.as_ref().is_some_and(|head| head.checkpoint.is_none()) {
            self.counted(id).await?;
        }
        // The members of a deleted group stay, if it ever had an edit.
        let document = head.map(|head| head.document).filter(|doc| {
            doc.header.document_type == GROUP_DOCUMENT_TYPE
                && (!doc.deleted() || doc.revision(GLOBAL) > 0)
        });
        Ok(document.map(|mut doc| doc.state[GLOBAL].take()))
    }
    /// The present members of the groups that these permissions name.
    pub fn groups<'a>(&'a self, state: &'a Value) -> Boxed<'a, Groups> {
        Box::pin(self.read_groups(state))
    }
    async fn read_groups(&self, state: &Value) -> Result<Groups> {
        let mut groups = Groups::new();
        if self.config().replay.auth_groups {
            let named = referenced_group_ids(&state[AUTH]);
            self.confirm_groups(named.iter().cloned().collect()).await?;
            for id in named {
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
                let (revision, roster, mut changes) = self.roster(group, 0, u32::MAX).await?;
                if self.2 == State::EarlierMembers {
                    let (earlier, key) = (self.with_earlier_groups(), DocumentKey::main(group));
                    changes = Box::pin(earlier.replay(&key)).await?.membership;
                }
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
            (revision, roster.unwrap_or(Roster::EMPTY))
        };
        let ruled = std::mem::replace(&mut roster.ruled, true);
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
                if !ruled {
                    batch
                        .guard(MEMBERS, group, revision)
                        .put(MEMBERS, group, json!(roster));
                }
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

    /// Whether a changed group can decide otherwise about a stored document.
    /// `since` is the time of the earliest change.
    async fn outdated(&self, head: &Head, since: Option<i64>) -> Result<bool> {
        if !self.config().replay.auth_groups {
            return Ok(false);
        }
        let newest = match &head.checkpoint {
            Some(checkpoint) => Some(checkpoint.through()),
            None => head.newest,
        };
        if newest
            .zip(since)
            .is_some_and(|(newest, since)| newest < since)
        {
            return Ok(false);
        }
        match &head.checkpoint {
            Some(checkpoint) => Ok(!self.knows_groups(checkpoint).await?),
            None => Ok(true),
        }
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
    /// Whether this document still waits for one of its groups.
    pub(crate) async fn waits_for_group(&self, head: &Head) -> Result<bool> {
        for group in &head.groups {
            let waiting = self.store().get(GROUP_DIRTY, group).await?;
            if let Some(value) = waiting.value
                && self.outdated(head, since(&value)).await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Decide again about the documents that name a changed group, in the
    /// background. The work is in the store, so `recover` goes on with it after
    /// a restart. A host that `Restarts` does it with `refresh_waiting`, because
    /// a task that tries again and again would keep it awake.
    pub(crate) async fn refresh_later(&self) {
        let waiting = self.store().scan(GROUP_DIRTY, "", None, 1).await;
        if waiting.is_ok_and(|rows| rows.is_empty()) {
            return;
        }
        if self.0.careful.is_some() {
            self.growth().tell();
            return;
        }
        // One that still waits for its turn also sees this change.
        if self.0.refresh_waits.swap(true, SeqCst) {
            return;
        }
        let task = self.durable().refresh_task();
        if ph_rt::in_runtime() {
            ph_rt::spawn(task);
        } else {
            self.0.refresh_waits.store(false, SeqCst);
        }
    }
    /// A named type, because a rebuild in this task can start the next one.
    fn refresh_task(self) -> Task {
        // The retry must not keep a closed Reactor alive.
        let (reactor, author) = (Arc::downgrade(&self.0), self.1.clone());
        Box::pin(async move {
            let mut pause = self.config().retry_delay;
            let mut this = self;
            loop {
                let stopped = || this.queue_paused() || !this.projections_enabled();
                let done = {
                    let _turn = this.0.refreshing.lock().await;
                    this.0.refresh_waits.store(false, SeqCst);
                    // Boxed, because a replay needs much space.
                    Box::pin(this.refresh(&stopped, true)).await
                };
                match done {
                    Ok(true) => return,
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!("a changed group waits for its documents: {error:#}");
                    }
                }
                // One task is enough to try again.
                if stopped() || this.0.refresh_retries.swap(true, SeqCst) {
                    return;
                }
                drop(this);
                pause = pause.min(MAX_PAUSE);
                wait(u32::try_from(pause.as_millis()).unwrap_or(u32::MAX)).await;
                pause = pause.saturating_mul(4).max(Duration::from_millis(100));
                let Some(inner) = reactor.upgrade() else {
                    return;
                };
                this = Self(inner, author.clone(), State::Durable, None);
                this.0.refresh_retries.store(false, SeqCst);
                // A newer change did not start yet, and sees the same work.
                if this.0.refresh_waits.swap(true, SeqCst) {
                    return;
                }
            }
        })
    }
    /// Check now every document that waits for a changed group. Writes and
    /// access checks do not need this. They ask the group itself. A document
    /// that cannot be replayed goes on waiting.
    pub async fn refresh_groups(&self) -> Result<()> {
        let _turn = self.0.refreshing.lock().await;
        Box::pin(self.durable().refresh(&|| false, false))
            .await
            .map(drop)
    }
    /// The same for the background work of a host, until it is `stopped`. The
    /// answer is whether nothing waits any more.
    pub async fn refresh_waiting(
        &self,
        stopped: &(dyn Fn() -> bool + Send + Sync),
    ) -> Result<bool> {
        let _turn = self.0.refreshing.lock().await;
        Box::pin(self.durable().refresh(stopped, true)).await
    }
    /// True if nothing waits any more. In the background, `calm`, other work
    /// goes first.
    async fn refresh(
        &self,
        stopped: &(dyn Fn() -> bool + Send + Sync),
        calm: bool,
    ) -> Result<bool> {
        let mut all = true;
        // The change can still wait for its write.
        self.ahead().settle().await?;
        for group in self.entries(GROUP_DIRTY).await? {
            if stopped() {
                return Ok(false);
            }
            if self.is_closed_group(&group.key).await? && !self.open_group(&group.key).await? {
                all = false;
                continue;
            }
            let mut again = Again::default();
            let done = self.refresh_group(&group, stopped, calm, &mut again).await;
            if again.documents > 0 {
                let Again {
                    documents,
                    operations,
                } = again;
                tracing::info!(group = %group.key, documents, operations, "a changed group decided again about operations, so the documents have them again");
            }
            let Some(complete) = done? else {
                return Ok(false);
            };
            if !complete {
                all = false;
                continue;
            }
            let mut done = Commit::default();
            done.guard(GROUP_DIRTY, &group.key, group.revision)
                .delete(GROUP_DIRTY, &group.key);
            match self.store().commit(done).await {
                // It changed again, and that write starts another turn.
                Err(e) if e.is_conflict() => (),
                Err(e) => return Err(e.into()),
                Ok(_) => (),
            }
        }
        Ok(all)
    }
    /// Whether every document of this group is done, or `None` if the work
    /// stopped before the end.
    async fn refresh_group(
        &self,
        group: &Entry,
        stopped: &(dyn Fn() -> bool + Send + Sync),
        calm: bool,
        again: &mut Again,
    ) -> Result<Option<bool>> {
        let since = since(&group.value);
        let mut complete = true;
        for namespace in [crate::REFERENCES, OTHER_REFERENCES] {
            let prefix = prefix(&group.key);
            let mut after: Option<String> = None;
            loop {
                let page = self
                    .store()
                    .scan(namespace, &prefix, after.as_deref(), 64)
                    .await?;
                let Some(last) = page.last() else { break };
                after = Some(last.key.clone());
                let names = page.iter().filter_map(|row| row.value.as_str());
                let names: Vec<_> = names
                    .map(|name| match namespace {
                        crate::REFERENCES => DocumentKey::main(name).storage_key(),
                        _ => name.to_owned(),
                    })
                    .collect();
                let names: Vec<_> = names.iter().map(String::as_str).collect();
                let store = self.store().as_ref();
                let (rows, damaged) = lookup_around(store, HEAD, &names).await?;
                // Its repair calculates it again.
                damaged.iter().for_each(|head| self.leave_out(head));
                for row in rows {
                    if stopped() {
                        return Ok(None);
                    }
                    match self.refresh_document(row.value, since, calm).await {
                        Ok(0) => {}
                        Ok(operations) => {
                            again.documents += 1;
                            again.operations += operations;
                            if calm {
                                rest(operations).await;
                            }
                        }
                        // Only the documents of a model wait for its computer.
                        Err(e) if is_outage(&e) && !crate::distant::is_away(&e) => {
                            return Err(e);
                        }
                        // Read access follows the current members without
                        // this. Repeat it when the document can be replayed.
                        Err(e) => {
                            tracing::warn!(document = %row.key, "a changed group is not applied to the stored result: {e:#}");
                            complete = false;
                        }
                    }
                }
            }
        }
        Ok(Some(complete))
    }
    /// How many operations the log of the document got again.
    async fn refresh_document(&self, head: Value, since: Option<i64>, calm: bool) -> Result<usize> {
        let head: Head = serde_json::from_value(head)?;
        if !self.outdated(&head, since).await? {
            return Ok(0);
        }
        // Edits go first, but a busy server has to check its documents too.
        let mut looks = if calm { LOOKS } else { 0 };
        while looks > 0 && !self.0.scheduler.is_idle() {
            wait(10).await;
            looks -= 1;
        }
        // The signatures were checked before the operations were stored.
        Box::pin(self.decide_again(&head.document.key())).await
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
            let page = self.scan_sound(HEAD, "", after.as_deref(), 64).await?;
            let mut batch = Commit::default();
            for row in page.entries {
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
            after = page.next;
            if after.is_none() {
                break;
            }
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
                Err(e) if is_outage(&e) => return Err(e),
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
        let known = self.store().get(MEMBERS, group).await?;
        let roster = Roster {
            mark: GroupMark {
                generation: 0,
                changes: u32::try_from(changes.len())?,
            },
            latest: changes.last().map(MemberChange::millis).transpose()?,
            // Without an operation, there is nothing to replay.
            ruled: rows.is_empty(),
        };
        batch
            .guard(MEMBERS, group, known.revision)
            .put(MEMBERS, group, json!(roster));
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
