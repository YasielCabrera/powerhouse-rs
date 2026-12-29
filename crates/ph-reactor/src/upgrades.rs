//! Replay the documents of which an earlier version stored another result.
use crate::{
    Action, Boxed, DocumentKey, HEAD, Reactor, State, SubjectBindings, conflict,
    damage::unless_damaged, distant::is_away, event_row, execution::Head, protocol::SETTINGS,
    refusal::is_passing, wait,
};
use anyhow::Result;
use futures::future::BoxFuture;
use ph_store::{Commit, StoreError, Stream};
use ph_wire::{AUTH, DOCUMENT, GLOBAL, MAIN};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::Ordering::Relaxed,
};

/// The upgraded documents. An earlier version used the revisions of an upgrade
/// for the order of the permissions. Now, as in TypeScript, they only select the
/// reducer of each operation.
const DECIDED: &str = "upgrades";
/// The documents that added a relationship again. An earlier version replaced
/// its metadata.
const REPEATED: &str = "relationships";
/// The groups. The model of an earlier version had no rules.
const RULES: &str = "group-rules";
/// How often a replay is tried again after an error of the store. A row that is
/// damaged fails each time, with an error like the one of a lost connection.
const TRIES: u32 = 4;
/// All documents of one start wait so many milliseconds together. A closed group
/// is tried again in the background, and the others at the next start.
const PATIENCE: u32 = 10_000;

/// How far the documents of an earlier version are decided again. The record
/// stays, because the check of a store must know which rows came before it.
#[derive(Default, PartialEq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
struct Decided {
    /// An earlier version wrote the operations up to this ordinal.
    through: u64,
    /// The documents after this key still wait for their turn.
    #[serde(skip_serializing_if = "Option::is_none")]
    after: Option<String>,
    /// The documents without a replay, for example because their model is not
    /// installed. Each start tries them again.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    left: BTreeSet<String>,
}

impl Decided {
    fn from_the_start() -> Self {
        Self {
            after: Some(String::new()),
            ..Default::default()
        }
    }
}

fn is_group(head: &Value) -> bool {
    let document = &head["document"];
    document["header"]["documentType"] == ph_policy::GROUP_DOCUMENT_TYPE
        && document["revisions"][GLOBAL].as_u64() > Some(0)
}
/// Whether permissions or a deletion can decide about an operation of this
/// document, and something follows its creation.
fn can_differ(head: &Value) -> bool {
    let document = &head["document"];
    let revision = |scope| document["revisions"][scope].as_u64().unwrap_or(0);
    let state = &document["state"];
    revision(DOCUMENT) > 2
        && (revision(AUTH) > 0
            || state[AUTH]["version"].as_f64() != Some(0.)
            || state[DOCUMENT]["isDeleted"] == true)
}

impl Reactor {
    /// Mark the store in the commit that also changes its version.
    pub(crate) async fn begin_upgrades(&self, batch: &mut Commit) -> Result<()> {
        let decided = Decided {
            through: self.store().head().await?,
            ..Decided::from_the_start()
        };
        batch.put(SETTINGS, DECIDED, json!(decided));
        Ok(())
    }
    /// The operations up to this ordinal can keep the result of another
    /// decision.
    pub(crate) async fn decided_through(&self) -> Result<u64> {
        let (_, decided) = self.record::<Decided>(SETTINGS, DECIDED).await?;
        Ok(decided.map_or(0, |decided| decided.through))
    }

    pub(crate) fn begin_repeated(&self, batch: &mut Commit) {
        batch.put(SETTINGS, REPEATED, json!(Decided::from_the_start()));
    }
    pub(crate) fn begin_group_rules(&self, batch: &mut Commit) {
        batch.put(SETTINGS, RULES, json!(Decided::from_the_start()));
    }

    pub(crate) async fn decide_upgrades(&self) -> Result<()> {
        self.replay_again(DECIDED).await
    }
    pub(crate) async fn repeat_links(&self) -> Result<()> {
        self.replay_again(REPEATED).await
    }
    /// A group whose members change also marks the documents that name it, and
    /// the background work decides again about them.
    pub(crate) async fn apply_group_rules(&self) -> Result<()> {
        self.replay_again(RULES).await
    }
    /// Each document is one commit. A start after a stop continues close to the
    /// last one, and other processes can do the same work.
    async fn replay_again(&self, setting: &str) -> Result<()> {
        loop {
            let (revision, decided) = self.record::<Decided>(SETTINGS, setting).await?;
            let Some(mut decided) = decided else {
                return Ok(());
            };
            if decided.after.is_none() {
                if decided.left.is_empty() {
                    return Ok(());
                }
                for name in std::mem::take(&mut decided.left) {
                    self.decide_upgraded(setting, name, &mut decided.left)
                        .await?;
                }
            }
            while let Some(after) = decided.after.take() {
                let page = self.scan_sound(HEAD, "", Some(&after), 64).await?;
                decided.after = page.next;
                let mut found = !page.damaged.is_empty();
                decided
                    .left
                    .extend(page.damaged.into_iter().map(|head| head.key));
                for row in page.entries {
                    let differs = match setting {
                        DECIDED if can_differ(&row.value) => self.is_upgraded(&row.key).await,
                        REPEATED if row.value["links"]["count"] != 0 => {
                            self.has_repeated(&row.key).await
                        }
                        RULES if is_group(&row.value) => Ok(true),
                        _ => continue,
                    };
                    // Without its operations, the replay finds the problem.
                    if self.readable(differs).await?.unwrap_or(true) {
                        found = true;
                        self.decide_upgraded(setting, row.key, &mut decided.left)
                            .await?;
                    }
                }
                if found {
                    break;
                }
            }
            let mut batch = Commit::default();
            batch.guard(SETTINGS, setting, revision);
            // Only the ordinal of the decisions has a later reader.
            if setting != DECIDED && decided == Decided::default() {
                batch.delete(SETTINGS, setting);
            } else {
                batch.put(SETTINGS, setting, json!(decided));
            }
            match self.store().commit(batch).await {
                Err(e) if e.is_conflict() => continue,
                result => result?,
            };
            if decided.after.is_none() {
                return Ok(());
            }
        }
    }

    async fn is_upgraded(&self, name: &str) -> Result<bool> {
        self.any_of_document(name, &mut |action| ph_history::is_migration(action))
            .await
    }
    async fn has_repeated(&self, name: &str) -> Result<bool> {
        let mut added = BTreeMap::new();
        let mut repeated = |action: &Action| {
            if action.kind != "ADD_RELATIONSHIP" {
                return false;
            }
            let field = |name: &str| action.input[name].to_string();
            let pair = (field("targetId"), field("relationshipType"));
            // The log can have the same operation at more than one place.
            let first = added.entry(pair).or_insert_with(|| action.id.clone());
            *first != action.id
        };
        self.any_of_document(name, &mut repeated).await
    }
    /// Whether an action in the `document` scope is such a one.
    async fn any_of_document(
        &self,
        name: &str,
        is: &mut (dyn FnMut(&Action) -> bool + Send),
    ) -> Result<bool> {
        let key = DocumentKey::from_storage_key(name)?;
        let stream = Stream {
            document_id: key.document_id,
            branch: key.branch,
            scope: DOCUMENT.into(),
        };
        let mut from = 0;
        loop {
            let rows = self.store().stream(&stream, from, 512).await?;
            let Some(last) = rows.last() else {
                return Ok(false);
            };
            from = last.index + 1;
            for event in &rows {
                // A damaged row is a problem of the replay, not of this check.
                if event_row(event).is_ok_and(|row| is(&row.operation.action)) {
                    return Ok(true);
                }
            }
        }
    }

    /// Without a replay, the document keeps its result. No later operation
    /// continues from it, so a write decides about the complete history. Only a
    /// group does not keep its members, because the rules can take the rights of
    /// one of them away. It stays closed, see `is_closed_group`.
    fn decide_upgraded<'a>(
        &'a self,
        setting: &'a str,
        name: String,
        left: &'a mut BTreeSet<String>,
    ) -> Boxed<'a, ()> {
        Box::pin(self.decide_one(setting, name, left))
    }
    async fn decide_one(
        &self,
        setting: &str,
        name: String,
        left: &mut BTreeSet<String>,
    ) -> Result<()> {
        let Ok(key) = DocumentKey::from_storage_key(&name) else {
            return Ok(());
        };
        let this = Self(self.0.clone(), self.1.clone(), State::Converting, None);
        let mut tries = 0;
        loop {
            let done = this.clone().decide_task(key.clone()).await;
            let error = match self.readable(done).await? {
                Ok(()) => return Ok(()),
                Err(e) if conflict(&e) => continue,
                // A model on another computer can stay away for a long time.
                Err(e) if is_passing(&e) && !is_away(&e) => {
                    let pause = 50 << tries;
                    if tries < TRIES && self.0.upgrade_waits.fetch_add(pause, Relaxed) < PATIENCE {
                        wait(pause).await;
                        tries += 1;
                        continue;
                    }
                    let failed = |e: &StoreError| {
                        matches!(e, StoreError::Backend(_) | StoreError::Unwritten(_))
                    };
                    if !e.downcast_ref().is_some_and(failed) {
                        return Err(e);
                    }
                    e
                }
                Err(e) => e,
            };
            let (row, damaged) = unless_damaged(self.store().get(HEAD, &name).await)?;
            // Without its head a document also waits, for a rebuild.
            let Some(value) = row.value.or(damaged.then_some(Value::Null)) else {
                return Ok(());
            };
            let mut batch = Commit::default();
            let closed = setting == RULES && key.branch == MAIN;
            if closed {
                if !self.try_group_again(&key.document_id, &mut batch).await? {
                    return Ok(());
                }
                tracing::error!(document = %name, "this group has no members until it can be replayed: {error:#}");
            } else {
                tracing::warn!(document = %name, "a document of an earlier version keeps its stored result until it can be replayed: {error:#}");
            }
            if let Ok(mut head) = serde_json::from_value::<Head>(value)
                && let Some(checkpoint) = head.checkpoint.take()
            {
                head.newest = Some(checkpoint.through());
                self.purge_keyframes(&key, &mut batch).await?;
                batch
                    .guard(HEAD, &name, row.revision)
                    .put(HEAD, &name, json!(head));
            }
            if !batch.changes.is_empty() {
                match self.store().commit(batch).await {
                    Err(e) if e.is_conflict() => continue,
                    result => result?,
                };
            }
            if !closed {
                left.insert(name);
            }
            return Ok(());
        }
    }
    /// Replay a closed group. False if that is still not possible.
    pub(crate) async fn open_group(&self, group: &str) -> Result<bool> {
        let this = Self(self.0.clone(), self.1.clone(), State::Converting, None);
        let done = this.decide_task(DocumentKey::main(group)).await;
        match self.readable(done).await? {
            Ok(()) => {
                tracing::info!(group, "the group has its members again");
                Ok(true)
            }
            Err(error) => {
                tracing::debug!(group, "the group stays closed: {error:#}");
                Ok(false)
            }
        }
    }
    /// A named type, because a replay also asks for the version of the store.
    fn decide_task(self, key: DocumentKey) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move {
            self.rederive(&key, false, &SubjectBindings::new())
                .await
                .map(drop)
        })
    }
}
