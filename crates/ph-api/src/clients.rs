//! Shared, subject-bound services for subgraphs and package adapters.
use crate::{Kept, RequestContext};
use anyhow::{Context, Result, ensure};
use ph_reactor::Evaluation;
use ph_sdk::{Action, ActionCandidate, Client, Creation, DocumentKey, DrivePages, WriteHandle};
use ph_wire::Fault;
use serde_json::Value;

impl RequestContext {
    /// An event may contain a signed snapshot. Check every embedded scope
    /// against current read permissions before delivering the envelope.
    pub async fn may_deliver(&self, row: &ph_reactor::Row) -> Result<bool> {
        self.valid()?;
        let scopes = self.view.access(&row.context.key()).await;
        let scopes = ph_reactor::unless_closed(scopes)?;
        Ok(scopes.is_some_and(|scopes| ph_reactor::may_send(&scopes, &row.operation)))
    }
    pub async fn processor_document(
        &self,
        key: &DocumentKey,
        ordinal: Option<u64>,
    ) -> Result<Option<ph_sdk::Document>> {
        self.valid()?;
        let mut doc = self.view.processor_document(key, ordinal).await?;
        if let Some(doc) = &mut doc {
            doc.retain_children(self.reader());
        }
        Ok(doc)
    }
    /// The state after an operation, for the processor that gets it.
    pub async fn processor_state(
        &self,
        key: &DocumentKey,
        ordinal: Option<u64>,
    ) -> Result<Option<ph_sdk::Document>> {
        self.valid()?;
        self.view.processor_state(key, ordinal).await
    }
    /// An uncommitted, signed-identity draft. Generating a draft neither
    /// reserves a slug nor grants permission to commit the document.
    pub fn draft(&self, model: &str, version: Option<u32>, options: Creation) -> Result<Value> {
        self.valid()?;
        Client::new(self.host.reactor.clone()).new_document(model, version, options)
    }

    pub(crate) fn prepare_draft(
        &self,
        draft: &Value,
    ) -> Result<(DocumentKey, Vec<ph_sdk::Action>)> {
        self.valid()?;
        let user = self.subject.address.as_deref();
        ensure!(
            self.host.read_settings(|auth| auth.can_create(user))?,
            Fault::FORBIDDEN
        );
        let prepared = Client::new(self.host.reactor.clone()).prepare_document(draft)?;
        let creator = &draft["header"]["sig"]["publicKey"];
        // A TypeScript newDocument with no registered creator emits an
        // empty publicKey and two unsigned setup operations. Such a draft
        // can neither assert an identity nor seed a protected policy.
        let anonymous = creator.as_object().is_some_and(|key| key.is_empty())
            && draft["operations"]["document"]
                .as_array()
                .is_some_and(|rows| rows.len() == 2)
            && draft["state"]["auth"] == ph_policy::default_auth();
        ensure!(
            anonymous
                || creator == &self.host.reactor.identity().public_jwk()
                || self
                    .subject
                    .key
                    .as_deref()
                    .is_some_and(|did| ph_policy::is_document_creator(creator, did)),
            "draft creator must match the authenticated identity"
        );
        Ok(prepared)
    }
    pub async fn create_draft(&self, draft: &Value) -> Result<WriteHandle> {
        let (key, actions) = self.prepare_draft(draft)?;
        let handle = self
            .submit_creation(
                key,
                actions,
                ph_reactor::Admission::LocalFor(self.subject.clone()),
            )
            .await?;
        let job = self.creation_job(&handle).await?;
        let id = std::slice::from_ref(&handle.key.document_id);
        job.ensure_applied()
            .map_err(|error| Kept::with_created(error, id))?;
        Ok(handle)
    }

    pub async fn targets(&self, key: &DocumentKey, scope: &str) -> Result<ph_reactor::Targets> {
        let key = self.outline(key).await?.key();
        if !self.view.access(&key).await?.contains(scope) {
            return Ok(Default::default());
        }
        self.view.targets(&key, scope).await
    }

    pub async fn is_taken(&self, key: &DocumentKey) -> Result<bool> {
        self.valid()?;
        if !self.can_read(&key.document_id) {
            return Ok(false);
        }
        Ok(self
            .view
            .get_scopes(key, None, true)
            .await?
            .is_some_and(|doc| doc.header.id == key.document_id))
    }

    pub async fn duplicate_draft(&self, key: &DocumentKey) -> Result<Value> {
        let doc = self.require(key).await?;
        ensure!(
            ["document", "auth", "global", "local"]
                .iter()
                .all(|scope| doc.state.get(scope).is_some()),
            "cannot copy a partial view"
        );
        let copy = self.draft(
            &doc.header.document_type,
            Some(doc.version()),
            Creation {
                name: doc.header.name,
                branch: doc.header.branch,
                meta: Some(doc.header.meta),
                initial_state: Some(doc.state.clone()),
                ..Default::default()
            },
        )?;
        ph_policy::verify_duplicated_policy(
            &doc.header.id,
            &doc.state["auth"],
            &copy["state"]["auth"],
        )?;
        Ok(copy)
    }

    pub async fn wait_for_job(&self, id: &str) -> Result<ph_sdk::Job> {
        self.job(id).await?;
        self.view.wait_for_job(id).await?;
        self.job(id).await
    }
    pub async fn describe(&self, key: &DocumentKey) -> Result<ph_sdk::WriteTargetDescription> {
        self.valid()?;
        self.view.describe(key).await
    }
    pub async fn is_served(&self, key: &DocumentKey, scopes: Option<&[String]>) -> Result<bool> {
        self.valid()?;
        self.view.is_served(key, scopes).await
    }
    /// Run this apart from the requests. It can run several times, because a
    /// model can be on another computer.
    pub async fn compute<T: Send + 'static>(
        &self,
        work: impl Fn() -> Result<T> + Send + Sync + 'static,
    ) -> Result<T> {
        self.host.reactor.compute(work).await
    }
    /// The same with the model of this type of document.
    pub async fn compute_for<T: Send + 'static>(
        &self,
        document_type: &str,
        work: impl Fn() -> Result<T> + Send + Sync + 'static,
    ) -> Result<T> {
        let reactor = &self.host.reactor;
        reactor.compute_for(Some(document_type), work).await
    }
    async fn one(
        &self,
        key: &DocumentKey,
        scopes: Option<&[String]>,
    ) -> Result<Option<ph_sdk::Document>> {
        let ids = std::slice::from_ref(&key.document_id);
        // A damaged document is not a missing one.
        let view = self.view.clone().complete();
        let work = view.documents(ids, &key.branch, scopes);
        Ok(self.host.reactor.in_turn(work).await?.0.pop())
    }
    /// A document as a client sees it. A deleted one is missing, also when the
    /// Reactor can still show its state at the deletion. It comes without its
    /// relationships, because no answer has them in the document.
    pub async fn read_document(
        &self,
        key: &DocumentKey,
        scopes: Option<&[String]>,
    ) -> Result<ph_sdk::Document> {
        self.valid()?;
        key.validate()?;
        let mut doc = self.shown(key, scopes).await?;
        if doc.is_none() {
            // Most callers name the ID.
            let named = self.view.resolve(key).await?;
            if named != *key {
                doc = self.shown(&named, scopes).await?;
            }
        }
        // The rights can end during the read.
        doc.filter(|doc| self.can_read(&doc.header.id))
            .with_context(|| Fault::not_found(&key.document_id))
    }
    /// The same with an exact ID. Damage is an error only for somebody who may
    /// see the document.
    async fn shown(
        &self,
        key: &DocumentKey,
        scopes: Option<&[String]>,
    ) -> Result<Option<ph_sdk::Document>> {
        if !self.can_read(&key.document_id) {
            return Ok(None);
        }
        let found = self.one(key, scopes).await;
        self.view.unless_hidden(key, found).await
    }
    pub async fn get_many(
        &self,
        keys: &[DocumentKey],
        scopes: Option<&[String]>,
    ) -> Result<Vec<ph_sdk::Document>> {
        self.valid()?;
        let work = self.view.get_many(keys, scopes, None);
        let mut docs = self.host.reactor.in_turn(work).await?;
        let readable = self.reader();
        for doc in &mut docs {
            doc.retain_children(&readable);
        }
        Ok(docs)
    }
    pub async fn evaluate_actions(
        &self,
        key: &DocumentKey,
        candidates: &[ActionCandidate],
    ) -> Result<ph_sdk::ActionEvaluations> {
        let doc = self.outline(key).await?;
        self.view.evaluate_actions(&doc.key(), candidates).await
    }

    /// The actions that the server may not apply for the caller, by their place
    /// in the list, and why. It is for the text of an error: a write checks the
    /// same again.
    pub async fn denied_actions(
        &self,
        key: &DocumentKey,
        actions: &[Action],
    ) -> Result<Vec<(usize, String)>> {
        let key = self.view.resolve(key).await?;
        let mut reasons = vec![None; actions.len()];
        for (action, reason) in actions.iter().zip(&mut reasons) {
            let target = action.write_key(&key);
            if !self.can_change(&key.document_id, &action.kind)
                || !self.can_change(&target.document_id, &action.kind)
            {
                *reason = Some("insufficient permissions".to_owned());
            } else if action.scope == "auth" {
                *reason = Some("only a signed action changes permissions".to_owned());
            }
        }
        // Who may not even read the document learns nothing about its rules.
        if self.host.reactor.config().replay.auth_enforcement
            && self.get_outline(&key).await?.is_some()
        {
            let candidate =
                |a: &Action| ActionCandidate::new(&a.scope, &a.kind, Some(a.input.clone()));
            let candidates: Vec<_> = actions.iter().map(candidate).collect();
            let found = self.view.evaluate_actions(&key, &candidates).await?;
            for (found, reason) in found.evaluations.into_iter().zip(&mut reasons) {
                if let (Evaluation::Deny { reason: why }, None) = (found, &reason) {
                    *reason = Some(why);
                }
            }
        }
        let reasons = reasons.into_iter().enumerate();
        Ok(reasons.filter_map(|(n, why)| Some((n, why?))).collect())
    }

    pub async fn evaluate(
        &self,
        key: &DocumentKey,
        scope: &str,
        kind: &str,
        input: Option<&Value>,
    ) -> Result<ph_policy::Decision> {
        let doc = self.outline(key).await?;
        self.view.evaluate(&doc.key(), scope, kind, input).await
    }

    /// The nodes of a drive that the caller may see. A command on a few nodes
    /// and a page read only these. `None` if the drive is hidden or missing.
    pub async fn drive_pages(&self, key: &DocumentKey) -> Result<Option<DrivePages<'_>>> {
        let key = self.view.resolve(key).await?;
        self.leased()?;
        if !self.can_read(&key.document_id) {
            return Ok(None);
        }
        self.view.drive_pages(&key, self.reader()).await
    }
    pub async fn drive_listing(&self, key: &DocumentKey) -> Result<ph_drive::Listing> {
        let pages = self.drive_pages(key).await?;
        let pages = pages.with_context(|| Fault::not_found(&key.document_id))?;
        let listing = pages.listing().await?;
        self.valid()?;
        Ok(listing)
    }
}
