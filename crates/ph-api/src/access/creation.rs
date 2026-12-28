//! A new document may introduce both a new owner and inherited rights. The
//! host journals those facts with the creation, but applies local permissions
//! in its own transaction. No network import can mint a host receipt.
use super::*;
use opentelemetry::context::FutureExt;
use ph_reactor::{Batch, CREATED, Plan, is_outage};
use ph_wire::DOCUMENT;
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Protection {
    creator: String,
    parents: BTreeSet<String>,
}

impl RequestContext {
    pub(super) fn authorize_action(
        &self,
        key: &DocumentKey,
        target: &DocumentKey,
        action: &Action,
        creating: bool,
        drafts: &BTreeSet<String>,
    ) -> Result<()> {
        if creating {
            ensure!(
                self.can_change(&key.document_id, "CREATE_DOCUMENT"),
                Fault::FORBIDDEN
            );
            if target != key {
                ensure!(
                    action.kind == "ADD_RELATIONSHIP"
                        && action.input["targetId"] == key.document_id,
                    "invalid creation target"
                );
                ensure!(
                    self.can_change(&target.document_id, &action.kind)
                        && self
                            .host
                            .permissions
                            .can_link(&self.subject, &target.document_id, true),
                    Fault::FORBIDDEN
                );
            }
        } else {
            // Before the permissions, which can come together with the document.
            let known = self.host.permissions.knows(&key.document_id);
            ensure!(
                self.can_change(&key.document_id, &action.kind)
                    && (target == key || self.can_change(&target.document_id, &action.kind)),
                Fault::FORBIDDEN
            );
            // Other servers with this store can make it a moment later.
            ensure!(known, Fault::DOCUMENT_NOT_FOUND);
        }
        if let Some((id, inherits)) = action.link_target()
            && !(creating && id == key.document_id || drafts.contains(id))
        {
            ensure!(
                self.host.permissions.can_link(&self.subject, id, inherits),
                Fault::FORBIDDEN
            );
        }
        Ok(())
    }

    /// Preflight folder and file changes before creating the children. The
    /// new IDs have no local grants yet. Only ignore those specific target
    /// lookups during preflight. Actual publication rechecks every endpoint.
    pub async fn link_drafts(
        &self,
        parent: &DocumentKey,
        changes: Vec<Action>,
        drafts: &[serde_json::Value],
    ) -> Result<(WriteHandle, Vec<WriteHandle>)> {
        let (handle, children) = self.submit_drafts(parent, changes, drafts).await?;
        handle.readable().await?.ensure_applied()?;
        Ok((handle, children))
    }
    /// Like `link_drafts`, but returns when the parent accepted the change.
    pub async fn submit_drafts(
        &self,
        parent: &DocumentKey,
        changes: Vec<Action>,
        drafts: &[serde_json::Value],
    ) -> Result<(WriteHandle, Vec<WriteHandle>)> {
        let key = self.outline(parent).await?.key();
        let mut pending = BTreeSet::new();
        for draft in drafts {
            let (child, _) = self.prepare_draft(draft)?;
            ensure!(
                child.branch == key.branch
                    && child != key
                    && pending.insert(child.document_id.clone())
                    && !self
                        .host
                        .reactor
                        .is_document_id_taken(&child.document_id)
                        .await?,
                "invalid or existing child"
            );
        }
        let linked = changes
            .iter()
            .filter_map(|a| a.link_target().map(|(id, _)| id.to_owned()))
            .collect::<BTreeSet<_>>();
        ensure!(pending.is_subset(&linked), "draft without a relationship");
        self.admission_with_drafts(&key, &changes, &pending).await?;
        let mut children = Vec::with_capacity(drafts.len());
        // The new server has what this one accepted before its store moved, and
        // nothing else. So the client must neither send all again nor nothing.
        let partly = |some: bool, error: anyhow::Error| {
            let store = self.host.reactor.store();
            let accepted = some || is_timeout(&error);
            let Some(to) = store.moved_to().filter(|_| accepted) else {
                return error;
            };
            let ids = pending.iter().cloned().collect::<Vec<_>>().join(", ");
            Fault::JOB_TIMEOUT
                .because(format!(
                    "the store of this server moved to {to} before the end of this request. The server there can have some of the new documents {ids}, but not the change of {} that names them. Look there first, and send only what is missing",
                    key.document_id
                ))
                .into()
        };
        for draft in drafts {
            let child = self.create_draft(draft).await;
            children.push(child.map_err(|error| partly(!children.is_empty(), error))?);
        }
        let handle = self.submit(&key, changes).await;
        let handle = handle.map_err(|error| partly(!children.is_empty(), error))?;
        Ok((handle, children))
    }

    // Match the TS batch creation grammar. Signed arbitrary histories are
    // imported separately. A failed job keeps its own status in the batch.
    pub(crate) async fn creation_batch(&self, mut plans: Vec<Plan>) -> Result<Batch> {
        ensure!(
            plans.len() == 1,
            "A job that creates a document must be the only job in its batch"
        );
        let plan = plans.pop().context("empty batch")?;
        ph_wire::validate_name(&plan.key)?;
        ensure!(
            plan.depends_on.is_empty()
                && plan.scope == DOCUMENT
                && plan.actions.iter().all(|a| a.scope == DOCUMENT),
            "invalid creation scope or dependencies"
        );
        let (first, rest) = plan.actions.split_first().context("no creation")?;
        ensure!(
            first.kind == "CREATE_DOCUMENT",
            "CREATE_DOCUMENT must be the first action of its job"
        );
        let id = first.input["documentId"]
            .as_str()
            .context("CREATE_DOCUMENT input needs a documentId and model")?;
        ensure!(
            id == plan.document_id_or_slug && first.input["model"].is_string(),
            "CREATE_DOCUMENT names a different document or lacks a model"
        );
        for action in rest {
            let allowed = match action.kind.as_str() {
                "UPGRADE_DOCUMENT" => action.input["documentId"] == id,
                "ADD_RELATIONSHIP" => {
                    action.input["targetId"] == id
                        && action.input["sourceId"]
                            .as_str()
                            .is_some_and(|source| !source.is_empty() && source != id)
                }
                _ => false,
            };
            ensure!(
                allowed,
                "A create job may only upgrade the new document and link it under parents. Invalid action {}",
                action.kind
            );
        }
        let key = DocumentKey::new(id, plan.branch.as_deref().unwrap_or("main"));
        let handle = self.submit(&key, plan.actions).await?;
        Ok(Batch {
            jobs: vec![(plan.key, handle)],
        })
    }

    pub(crate) async fn submit_creation(
        &self,
        key: DocumentKey,
        actions: Vec<Action>,
        admission: Admission,
    ) -> Result<WriteHandle> {
        self.valid()?;
        let id = &key.document_id;
        let reactor = &self.host.reactor;
        ensure!(
            !reactor.is_document_id_taken(id).await?,
            Fault::DOCUMENT_ALREADY_EXISTS
                .because(format!("A document with id \"{id}\" already exists"))
        );
        let (restricted, known) = self.host.permissions.of(id, |auth| {
            let restricted = auth.policy() == AuthorizationPolicy::DocumentPermissions;
            (restricted, auth.permissions(id).is_some())
        })?;
        let receipt = if restricted {
            let linked = reactor.parent_index().has_parents(id)?;
            ensure!(!known && !linked, Fault::DOCUMENT_ALREADY_EXISTS);
            let creator = self
                .subject
                .address
                .clone()
                .context(Fault::UNAUTHENTICATED)?;
            let parents = actions
                .iter()
                .filter(|a| {
                    a.scope == DOCUMENT
                        && a.kind == "ADD_RELATIONSHIP"
                        && a.input["targetId"] == *id
                        && a.link_target().is_some_and(|(_, inherit)| inherit)
                })
                .map(|a| a.write_key(&key).document_id)
                .collect();
            Some(json!(Protection { creator, parents }))
        } else {
            None
        };
        let host = self.host.clone();
        // Admission and local permission finalization survive loss of the HTTP
        // request. The ID stays hidden from readers until both commits finish.
        ph_rt::spawn(
            async move {
                if restricted {
                    ensure!(
                        host.hide_id(&key.document_id)?,
                        Fault::DOCUMENT_ALREADY_EXISTS
                    );
                }
                let accepted = host
                    .reactor
                    .accept_creation(&key, actions, admission, receipt)
                    .await;
                if let Err(error) = accepted {
                    if restricted {
                        host.publish_id(&key.document_id)?;
                    }
                    return Err(error);
                }
                let handle = accepted?;
                // The archive of a move has the job already.
                let moved = |error| handle.moved().unwrap_or(error);
                if !restricted {
                    let done = host.reactor.run(&key).await;
                    if done.as_ref().is_err_and(is_outage) {
                        // The store has the job, so it needs no new request.
                        host.reactor.resume(&key);
                    }
                    done.map_err(moved)?;
                    return Ok(handle);
                }
                let done = host.finish_creation(&handle).await;
                if done.as_ref().is_err_and(is_outage) {
                    // Nobody can see the document before this is done, so
                    // continue after an outage of the store.
                    let handle = handle.clone();
                    ph_rt::spawn(async move {
                        let pause = std::time::Duration::from_secs(1);
                        while let Some(()) = host
                            .shutdown
                            .run_until_cancelled(ph_rt::time::sleep(pause))
                            .await
                        {
                            // The owner can be stored already, and readers
                            // must not see the document without it.
                            let done = match host.reload_permissions().await {
                                Ok(()) => host.finish_creation(&handle).await,
                                failed => failed,
                            };
                            match done {
                                Err(error) if is_outage(&error) => {}
                                Err(error) => {
                                    tracing::error!(document = %handle.key.document_id, "the document stays hidden: {error:#}");
                                    host.leave_creation(&handle).await;
                                    return;
                                }
                                Ok(()) => return,
                            }
                        }
                    });
                } else if done.is_err() {
                    host.leave_creation(&handle).await;
                }
                match done {
                    Ok(()) => Ok(handle),
                    Err(error) => Err(handle.moved().unwrap_or(error)),
                }
            }
            .with_current_context(),
        )
        .await
        .context("creation task interrupted")?
    }
}

impl Host {
    /// Run the creation, record the owner, and only then show the document.
    async fn finish_creation(&self, handle: &ph_sdk::WriteHandle) -> Result<()> {
        self.reactor.run(&handle.key).await?;
        let job = handle.wait_status(false).await?;
        if job.status.written() {
            self.apply_creation(&handle.key.document_id).await?;
            self.reactor.renew().await?;
        }
        self.publish_id(&handle.key.document_id)
    }
    /// No request waits for this creation any more, for example after a timeout.
    /// Whoever ends its job stores the owner.
    async fn leave_creation(&self, handle: &ph_sdk::WriteHandle) {
        let id = &handle.key.document_id;
        // Several servers find it in the store.
        let alone = self.reactor.store().shared().is_none();
        if let Ok(mut hidden) = self.permissions.hidden() {
            hidden.here.remove(id);
            if alone {
                hidden.left.insert(id.clone());
            }
        }
        if !alone {
            return self.reactor.release(id);
        }
        if let Err(error) = self.adopt_ended(handle).await {
            tracing::error!(document = %id, "the document stays hidden, because its owner could not be recorded: {error:#}");
        }
    }
    /// A job stores the owner at its end, unless a request still waits for it.
    /// So do that for one that ended before the request gave up. A document
    /// whose job goes on has to stay hidden until then.
    async fn adopt_ended(&self, handle: &ph_sdk::WriteHandle) -> Result<()> {
        if !handle.info().await?.status.finished() {
            return Ok(());
        }
        self.apply_creation(&handle.key.document_id).await?;
        self.show_left(&handle.key.document_id)
    }
    /// The document that no request finished has its owner.
    pub(super) fn show_left(&self, id: &str) -> Result<()> {
        self.permissions.hidden()?.left.remove(id);
        self.reactor.release(id);
        Ok(())
    }
    fn hide_id(&self, id: &str) -> Result<bool> {
        let mut hidden = self.permissions.hidden()?;
        let new = !hidden.elsewhere.contains(id) && hidden.here.insert(id.into());
        if new {
            self.reactor.hold(id);
        }
        Ok(new)
    }
    fn publish_id(&self, id: &str) -> Result<()> {
        self.permissions.hidden()?.here.remove(id);
        self.reactor.release(id);
        Ok(())
    }
    pub(super) async fn apply_creation(&self, id: &str) -> Result<()> {
        let applied = self.apply_receipt(id).await;
        if applied.is_err() && self.reactor.store().shared().is_some() {
            // Another process can have done the same at the same time.
            let row = self.reactor.store().get(CREATED, id).await?;
            if row.value.is_none() {
                return Ok(());
            }
        }
        applied
    }
    async fn apply_receipt(&self, id: &str) -> Result<()> {
        let row = self.reactor.store().get(CREATED, id).await?;
        let Some(value) = row.value else {
            return Ok(());
        };
        let request: Protection = serde_json::from_value(value)?;
        let mut batch = Commit::default();
        batch.guard(CREATED, id, row.revision).delete(CREATED, id);
        self.commit_permissions(batch, Reach::Document(id), |auth| {
            ensure!(
                auth.permissions(id).is_none(),
                "a document with these permissions already exists"
            );
            // The other policies do not use the default protection, so its value
            // is no choice for a document that was created under this one.
            let protected =
                (auth.policy() != AuthorizationPolicy::DocumentPermissions).then_some(true);
            auth.initialize(id, &request.creator, protected);
            auth.set_parents(id, request.parents.clone());
            Ok(())
        })
        .await
    }
    /// The owner of an interrupted creation is recorded under every policy, so
    /// that a later change back finds it.
    /// In a store that moved, these documents stay hidden. The new server has
    /// them too, and does this there.
    pub async fn recover_creations(&self) -> Result<()> {
        if self.reactor.store().shared().is_some() {
            // Another server can still do this. `Guardian::adopt` does it for
            // one that ended.
            return Ok(());
        }
        let mut after = None;
        loop {
            let rows = self
                .reactor
                .store()
                .scan(CREATED, "", after.as_deref(), 256)
                .await?;
            let Some(last) = rows.last() else {
                break;
            };
            after = Some(last.key.clone());
            let closed = self.reactor.store().moved_to().is_some();
            for row in rows {
                if closed {
                    self.permissions.hidden()?.left.insert(row.key);
                    continue;
                }
                // The request that creates this document still records it.
                if self.permissions.hidden()?.here.contains(&row.key) {
                    continue;
                }
                let Err(error) = self.apply_creation(&row.key).await else {
                    self.show_left(&row.key)?;
                    continue;
                };
                if is_outage(&error) {
                    return Err(error);
                }
                tracing::error!(document = %row.key, "the document stays hidden, because its owner could not be recorded: {error:#}");
                self.permissions.hidden()?.left.insert(row.key);
            }
        }
        Ok(())
    }
}
fn is_timeout(error: &anyhow::Error) -> bool {
    let fault = error.downcast_ref::<Fault>();
    fault.is_some_and(|fault| fault.name() == Fault::JOB_TIMEOUT.name())
}
