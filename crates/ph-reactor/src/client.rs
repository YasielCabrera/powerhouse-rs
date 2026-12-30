//! Subject-aware operations shared by the SDK, worker and server adapters.
use crate::{ConsistencyToken, Document, DocumentKey, Job, Reactor, View};
use anyhow::{Context, Result, ensure};
use ph_policy::{Conditions, Decision, Evaluator, Request};
use ph_wire::Fault;
use ph_wire::{AUTH, validate_name};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct WriteTargetDescription {
    pub document_id: String,
    pub document_type: String,
    pub branch: String,
    pub slug: String,
    pub revision: BTreeMap<String, u32>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ActionCandidate {
    pub scope: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub input: Option<Value>,
}
fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(d).map(Some)
}
impl ActionCandidate {
    pub fn new(scope: impl Into<String>, kind: impl Into<String>, input: Option<Value>) -> Self {
        Self {
            scope: scope.into(),
            kind: kind.into(),
            input,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "decision", rename_all = "lowercase")]
pub enum Evaluation {
    Allow,
    Deny { reason: String },
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct ActionEvaluations {
    pub evaluations: Vec<Evaluation>,
    pub all_allowed: bool,
    pub any_allowed: bool,
    pub all_denied: bool,
    pub any_denied: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct UndoRedoAvailability {
    pub can_undo: bool,
    pub can_redo: bool,
}

impl Reactor {
    /// IDs stay reserved across soft deletion and a durable purge. Slugs
    /// do not reserve a document ID.
    pub async fn is_document_id_taken(&self, id: &str) -> Result<bool> {
        validate_name(id)?;
        Ok(self.store().is_purged(id).await?
            || self.head(&DocumentKey::main(id)).await?.1.is_some())
    }
    /// Whether the store has this branch of a document, also a deleted one.
    pub async fn is_stored(&self, key: &DocumentKey) -> Result<bool> {
        Ok(self.head(key).await?.1.is_some())
    }
}
impl View {
    /// An export must reconstruct the whole document. Check the committed
    /// scope inventory, since the caller's projection may already be filtered.
    pub async fn can_export(&self, document: &Document) -> Result<bool> {
        let key = document.key();
        let allowed = self.access(&key).await?;
        if !self.can_replicate(&key, &allowed).await? {
            return Ok(false);
        }
        let Some(head) = self.reactor.head(&key).await?.1 else {
            return Ok(false);
        };
        let stored = head.document;
        Ok(!stored.deleted()
            && stored.revisions == document.revisions
            && stored
                .revisions
                .keys()
                .chain(stored.state.as_object().into_iter().flat_map(|s| s.keys()))
                .chain(
                    stored
                        .initial_state
                        .as_object()
                        .into_iter()
                        .flat_map(|s| s.keys()),
                )
                .all(|scope| allowed.contains(scope)))
    }
    /// Resolve against the committed write head. The serving projection
    /// may still be behind this description.
    pub async fn describe(&self, key: &DocumentKey) -> Result<WriteTargetDescription> {
        let missing = Fault::not_found(&key.document_id);
        let key = self.resolve(key).await?;
        let Some(head) = self.reactor.head(&key).await?.1 else {
            anyhow::bail!(missing)
        };
        let d = head.document;
        let scopes = self.access(&key).await?;
        ensure!(d.ready() && !d.deleted() && !scopes.is_empty(), missing);
        let mut revision = d.revisions;
        revision.retain(|s, _| scopes.contains(s));
        Ok(WriteTargetDescription {
            document_id: d.header.id,
            document_type: d.header.document_type,
            branch: d.header.branch,
            slug: d.header.slug,
            revision,
        })
    }

    pub async fn resolve_id_or_slug(&self, key: &DocumentKey) -> Result<String> {
        Ok(self
            .get_by_id_or_slug(key, None)
            .await?
            .with_context(|| Fault::not_found(&key.document_id))?
            .header
            .id)
    }

    /// Direct read on the Reactor protocol. With document decisions enabled a
    /// deleted id still resolves to the state at deletion. The released slug,
    /// listings, batched reads, and the live-only `View::get` stay independent.
    pub async fn get_by_id_or_slug(
        &self,
        key: &DocumentKey,
        scopes: Option<&[String]>,
    ) -> Result<Option<Document>> {
        self.get_scopes(key, scopes, self.reactor.config().replay.document_decisions)
            .await
    }

    pub async fn is_served(&self, key: &DocumentKey, scopes: Option<&[String]>) -> Result<bool> {
        let deleted = self.reactor.config().replay.document_decisions;
        let key = self.resolve(key).await?;
        Ok(self.read(&key, scopes, deleted).await?.is_some())
    }

    /// Return one document per input ID in input order. A slug, missing
    /// ID or unavailable document fails the entire call. Multiple copies
    /// of the same ID still occupy separate positions in the result.
    pub async fn get_many(
        &self,
        keys: &[DocumentKey],
        scopes: Option<&[String]>,
        token: Option<&ConsistencyToken>,
    ) -> Result<Vec<Document>> {
        if let Some(token) = token {
            self.reactor.wait_for(token).await?;
        }
        let mut docs = Vec::with_capacity(keys.len());
        for key in keys {
            let doc = self
                .get_scopes(key, scopes, false)
                .await?
                .filter(|d| d.header.id == key.document_id)
                .with_context(|| Fault::not_found(&key.document_id))?;
            docs.push(doc);
        }
        Ok(docs)
    }

    pub async fn undo_redo_availability(
        &self,
        key: &DocumentKey,
        scope: &str,
    ) -> Result<UndoRedoAvailability> {
        let t = self.targets(key, scope).await?;
        Ok(UndoRedoAvailability {
            can_undo: t.undo_target.is_some(),
            can_redo: t.redo_target.is_some(),
        })
    }

    pub async fn wait_for_job(&self, id: &str) -> Result<Job> {
        self.job(id)
            .await?
            .with_context(|| crate::jobs::unknown(id))?;
        self.reactor.handle(id).await?.wait_status(true).await?;
        self.job(id)
            .await?
            .with_context(|| crate::jobs::unknown(id))
    }

    /// Evaluate all candidates with one policy, state and membership view.
    /// A later write always rechecks admission and persisted policy.
    async fn decisions(
        &self,
        key: &DocumentKey,
        candidates: &[ActionCandidate],
    ) -> Result<Vec<Decision>> {
        let options = self.reactor.config().replay;
        ensure!(options.auth_enforcement, Fault::AUTH_EVALUATION_UNSUPPORTED);
        // None of the others could be in one job.
        let most = self.reactor.config().max_actions;
        ensure!(
            candidates.len() <= most,
            Fault::BAD_USER_INPUT.because(self.reactor.exceeded(
                format!("too many candidates: the list has {}", candidates.len()),
                "maxActions",
                most
            ))
        );
        let key = self.resolve(key).await?;
        ensure!(self.permitted(&key.document_id), Fault::DOCUMENT_NOT_FOUND);
        let doc = self
            .reactor
            .head(&key)
            .await?
            .1
            .context(Fault::DOCUMENT_NOT_FOUND)?
            .document;
        ensure!(!doc.deleted() && doc.ready(), Fault::DOCUMENT_NOT_FOUND);
        let groups = self.reactor.groups(&doc.state).await?;
        let (subject, candidates) = (self.subject.clone(), candidates.to_vec());
        let work = move || {
            let state = &doc.state;
            let groups = options.auth_groups.then_some(&groups);
            let policy = Evaluator::new(&state[AUTH], &subject, groups);
            let decide = |candidate: &ActionCandidate| {
                validate_name(&candidate.scope)?;
                validate_name(&candidate.kind)?;
                Ok(policy.evaluate(
                    Request::execute(&candidate.scope, &candidate.kind),
                    options.auth_conditions.then_some(Conditions {
                        scope_state: &state[&candidate.scope],
                        action_input: candidate.input.as_ref(),
                    }),
                ))
            };
            candidates.iter().map(decide).collect()
        };
        // A policy with many conditions needs a while for a long list.
        self.reactor.compute(work).await
    }

    pub async fn evaluate(
        &self,
        key: &DocumentKey,
        scope: &str,
        operation: &str,
        input: Option<&Value>,
    ) -> Result<Decision> {
        let c = ActionCandidate::new(scope, operation, input.cloned());
        self.decisions(key, &[c])
            .await?
            .pop()
            .context("missing evaluation")
    }

    pub async fn evaluate_actions(
        &self,
        key: &DocumentKey,
        candidates: &[ActionCandidate],
    ) -> Result<ActionEvaluations> {
        let decisions = self.decisions(key, candidates).await?;
        let n = decisions.len();
        let allowed = decisions.iter().filter(|d| d.allowed()).count();
        let evaluations = decisions
            .iter()
            .map(|d| match d.denied_reason() {
                Some(reason) => Evaluation::Deny {
                    reason: reason.into(),
                },
                None => Evaluation::Allow,
            })
            .collect();
        Ok(ActionEvaluations {
            evaluations,
            all_allowed: n > 0 && allowed == n,
            any_allowed: allowed > 0,
            all_denied: n > 0 && allowed == 0,
            any_denied: allowed < n,
        })
    }
}
