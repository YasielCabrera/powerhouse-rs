//! The signers that the host could not name. Without the account of a signer,
//! a grant for an address does not match, so the edit is refused. The host can
//! learn the account later. A host that asks again needs the documents where
//! this happened, and then decides again about their operations.
use crate::{
    DocumentKey, HEAD, MAX_TRIES, Reactor, SubjectBindings,
    admission::{Input, check_signature},
    execution::Head,
    over_limit,
    protocol::SETTINGS,
};
use anyhow::Result;
use ph_history::Delta;
use ph_identity::IdentityError;
use ph_store::Commit;
use ph_wire::{AUTH, Action, DOCUMENT};
use serde_json::{Value, json};

/// The protected documents with such a signer, by their storage key.
pub(crate) const UNNAMED: &str = "reactor.unnamed";
/// How far the documents of an earlier version are in this list: the last
/// storage key, or `true` after all of them.
const LISTED: &str = "unnamed";

/// A document with a signer that the host could not name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unnamed {
    pub key: DocumentKey,
    /// Moves when the document has more of these operations.
    pub revision: u64,
}

fn has_policy(auth: &Value) -> bool {
    auth["version"]
        .as_f64()
        .is_some_and(|version| version != 0.)
}
fn is_protected(head: &Head) -> bool {
    has_policy(&head.document.state[AUTH])
}
/// Whether this action can give its document a policy.
fn brings_policy(action: &Action) -> bool {
    action.scope == AUTH
        || action.scope == DOCUMENT
            && ["initialState", "state"]
                .iter()
                .any(|field| has_policy(&action.input[field][AUTH]))
}

impl Reactor {
    fn asks_again(&self) -> bool {
        let trust = self.0.trust.as_ref();
        trust.is_some_and(|trust| trust.asks_again())
    }
    /// Whether the decisions about these actions need the accounts of their
    /// signers. A document without a policy takes the edits of everyone, so a
    /// host that asks again does not have to answer for it now.
    pub(crate) async fn needs_names(&self, key: &DocumentKey, actions: &[Action]) -> Result<bool> {
        if !self.asks_again() || actions.iter().any(brings_policy) {
            return Ok(true);
        }
        let head = self.store().get(HEAD, &key.storage_key()).await?.value;
        Ok(head.is_some_and(|head| has_policy(&head["document"]["state"][AUTH])))
    }
    /// Remember a document whose new decisions lack the account of a signer.
    pub(crate) async fn note_unnamed(
        &self,
        input: &Input,
        previous: Option<&Head>,
        head: &Head,
        delta: &Delta,
        batch: &mut Commit,
    ) -> Result<()> {
        if !self.asks_again() || !is_protected(head) {
            return Ok(());
        }
        // Nobody asked for the signers while the document had no policy.
        let first = previous.is_some_and(|old| !is_protected(old));
        let mut new = delta.rows.iter().filter(|op| {
            delta.incoming.contains(&op.id)
                && op.action.signer_key().is_some()
                && !input.bindings.contains_key(&op.id)
        });
        if !first && new.next().is_none() {
            return Ok(());
        }
        // Also when it is listed already: `name_signers` can be about to end, and
        // must not remove a document that has another such operation now.
        let slot = input.key.storage_key();
        let noted = self.store().get(UNNAMED, &slot).await?;
        batch
            .guard(UNNAMED, &slot, noted.revision)
            .put(UNNAMED, &slot, json!(input.key));
        Ok(())
    }
    /// The documents for [`Self::name_signers`]. The first call also finds
    /// those of a store that an earlier version wrote. Always empty for a host
    /// that does not ask again.
    pub async fn unnamed(&self) -> Result<Vec<Unnamed>> {
        if !self.asks_again() {
            return Ok(vec![]);
        }
        self.list_unnamed().await?;
        let mut found = vec![];
        for entry in self.entries(UNNAMED).await? {
            found.push(Unnamed {
                key: serde_json::from_value(entry.value)?,
                revision: entry.revision,
            });
        }
        Ok(found)
    }
    async fn list_unnamed(&self) -> Result<()> {
        loop {
            let done = self.store().get(SETTINGS, LISTED).await?;
            if done.value == Some(json!(true)) {
                return Ok(());
            }
            let after = done.value.as_ref().and_then(Value::as_str);
            let page = self.store().scan(HEAD, "", after, 64).await?;
            let mut batch = Commit::default();
            let next = page.last().map_or(json!(true), |last| json!(last.key));
            batch
                .guard(SETTINGS, LISTED, done.revision)
                .put(SETTINGS, LISTED, next);
            for row in page {
                // Its readers get an error. The other documents go on.
                let Ok(head) = serde_json::from_value::<Head>(row.value) else {
                    continue;
                };
                if is_protected(&head) {
                    batch.put(UNNAMED, &row.key, json!(head.document.key()));
                }
            }
            match self.store().commit(batch).await {
                Err(error) if error.is_conflict() => {}
                result => {
                    result?;
                }
            }
        }
    }
    /// Ask the host again for the signers of this document, and decide again
    /// about its operations with each new answer. True if every signer has an
    /// account now. The document then leaves the list.
    pub async fn name_signers(&self, key: &DocumentKey) -> Result<bool> {
        let slot = key.storage_key();
        for _ in 0..MAX_TRIES {
            let noted = self.store().get(UNNAMED, &slot).await?.revision;
            let (revision, head) = self.head(key).await?;
            let (mut found, mut left) = (SubjectBindings::new(), false);
            if let Some(head) = &head {
                let log = self.log(key, Some(head)).await?;
                for op in log.history.streams.values().flatten() {
                    if op.action.signer_key().is_none() || log.accounts.contains_key(&op.id) {
                        continue;
                    }
                    match self.name(key, &op.action).await {
                        Ok(Some(account)) => {
                            found.insert(op.id.clone(), account);
                        }
                        Ok(None) => left = true,
                        // The other signers can still have an answer.
                        Err(error) => {
                            tracing::debug!(document = key.document_id, "{error:#}");
                            left = true;
                        }
                    }
                }
            }
            if !found.is_empty() {
                Box::pin(self.rederive(key, false, &found)).await?;
            }
            if left {
                return Ok(false);
            }
            if !found.is_empty() {
                // An edit can have arrived in the meantime.
                continue;
            }
            let mut done = Commit::default();
            done.guard(HEAD, &slot, revision)
                .guard(UNNAMED, &slot, noted)
                .delete(UNNAMED, &slot);
            match self.store().commit(done).await {
                Err(error) if error.is_conflict() => {}
                result => {
                    result?;
                    return Ok(true);
                }
            }
        }
        Err(over_limit())
    }
    /// The account of a stored signer. An error means that nobody can tell now.
    async fn name(&self, key: &DocumentKey, action: &Action) -> Result<Option<String>> {
        let Some(trust) = &self.0.trust else {
            return Ok(None);
        };
        match trust.authorize(action).await {
            Err(error)
                if matches!(
                    error.downcast_ref(),
                    None | Some(IdentityError::Unavailable)
                ) =>
            {
                Err(error)
            }
            Ok(Some(account)) => Ok(Some(account)),
            // An action with a delegation carries its own proof.
            _ => Ok(check_signature(key, action, None).unwrap_or_default()),
        }
    }
}
