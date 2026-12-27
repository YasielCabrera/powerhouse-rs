//! Decide again about the upgraded documents of an earlier version. That one
//! used the revisions of an upgrade for the order of the permissions. Now, as
//! in TypeScript, they only select the reducer of each operation.
use crate::{
    DocumentKey, HEAD, Reactor, State, SubjectBindings, conflict, event_row, execution::Head,
    protocol::SETTINGS,
};
use anyhow::Result;
use futures::future::BoxFuture;
use ph_store::{Commit, Stream};
use ph_wire::{AUTH, DOCUMENT};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;

const DECIDED: &str = "upgrades";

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
            after: Some(String::new()),
            ..Default::default()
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

    /// Each document is one commit. A start after a stop continues close to the
    /// last one, and other processes can do the same work.
    pub(crate) async fn decide_upgrades(&self) -> Result<()> {
        loop {
            let (revision, decided) = self.record::<Decided>(SETTINGS, DECIDED).await?;
            let Some(mut decided) = decided else {
                return Ok(());
            };
            if decided.after.is_none() {
                if decided.left.is_empty() {
                    return Ok(());
                }
                for name in std::mem::take(&mut decided.left) {
                    self.decide_upgraded(name, &mut decided.left).await?;
                }
            }
            while let Some(after) = decided.after.take() {
                let page = self.store().scan(HEAD, "", Some(&after), 64).await?;
                decided.after = page.last().map(|row| row.key.clone());
                let mut found = false;
                for row in page {
                    if !can_differ(&row.value) {
                        continue;
                    }
                    // Without its operations, the replay finds the problem.
                    let upgraded = self.is_upgraded(&row.key).await;
                    if self.readable(upgraded).await?.unwrap_or(true) {
                        found = true;
                        self.decide_upgraded(row.key, &mut decided.left).await?;
                    }
                }
                if found {
                    break;
                }
            }
            let mut batch = Commit::default();
            batch
                .guard(SETTINGS, DECIDED, revision)
                .put(SETTINGS, DECIDED, json!(decided));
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
                if event_row(event).is_ok_and(|row| ph_history::is_migration(&row.operation.action))
                {
                    return Ok(true);
                }
            }
        }
    }

    /// Without a replay, the document keeps its result. No later operation
    /// continues from it, so a write decides about the complete history.
    async fn decide_upgraded(&self, name: String, left: &mut BTreeSet<String>) -> Result<()> {
        let Ok(key) = DocumentKey::from_storage_key(&name) else {
            return Ok(());
        };
        let this = Self(self.0.clone(), self.1.clone(), State::Converting, None);
        loop {
            let done = this.clone().decide_task(key.clone()).await;
            let error = match self.readable(done).await? {
                Ok(()) => return Ok(()),
                Err(e) if conflict(&e) => continue,
                Err(e) => e,
            };
            let row = self.store().get(HEAD, &name).await?;
            let Some(value) = row.value else {
                return Ok(());
            };
            tracing::warn!(document = %name, "an upgraded document keeps its stored result until it can be replayed: {error:#}");
            if let Ok(mut head) = serde_json::from_value::<Head>(value)
                && let Some(checkpoint) = head.checkpoint.take()
            {
                head.newest = Some(checkpoint.through());
                let mut batch = Commit::default();
                self.purge_keyframes(&key, &mut batch).await?;
                batch
                    .guard(HEAD, &name, row.revision)
                    .put(HEAD, &name, json!(head));
                match self.store().commit(batch).await {
                    Err(e) if e.is_conflict() => continue,
                    result => result?,
                };
            }
            left.insert(name);
            return Ok(());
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
