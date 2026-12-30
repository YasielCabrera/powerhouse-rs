//! A new document may introduce both a new owner and inherited rights. The
//! host journals those facts with the creation, but applies local permissions
//! in its own transaction. No network import can mint a host receipt.
use super::*;
use opentelemetry::context::FutureExt;
use ph_reactor::{Attached, Batch, CREATED, Creation, Plan, handed, is_outage};
use ph_store::Share;
use ph_wire::DOCUMENT;
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Protection {
    creator: String,
    parents: BTreeSet<String>,
    /// The parent that gets a link to the document in a write of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    place: Option<DocumentKey>,
}

impl Protection {
    /// Give the new document its owner. Without the place that its creator asked
    /// for, nobody else can see it.
    fn apply(&self, auth: &mut Authorization, id: &str, placed: bool) -> Result<()> {
        ensure!(
            auth.permissions(id).is_none(),
            "a document with these permissions already exists"
        );
        // The other policies do not use the default protection, so its value
        // is no choice for a document that was created under this one.
        let chosen = placed && auth.policy() == AuthorizationPolicy::DocumentPermissions;
        let protected = (!chosen).then_some(true);
        auth.initialize(id, &self.creator, protected);
        auth.set_parents(id, self.parents.clone());
        Ok(())
    }
}
/// With more new documents, the commit of their links could become too large for
/// the store.
const ATTACHED: usize = 16;

/// A document that nobody has stored yet.
pub(crate) struct New {
    pub key: DocumentKey,
    pub actions: Vec<Action>,
    pub admission: Admission,
    /// The document that has the content of this one.
    pub source: Option<DocumentKey>,
}

/// A copy of a document that nobody has stored yet. It does not have the
/// content, because the documents of a folder can be larger than the memory.
pub struct Copy {
    new: New,
    pub document_type: String,
}
impl Copy {
    pub fn id(&self) -> &str {
        &self.new.key.document_id
    }
}
/// The change of a document that names new ones.
pub(crate) struct Link {
    pub parent: DocumentKey,
    /// The folder of the drive that has to be there at the end.
    pub folder: Option<String>,
    pub changes: Vec<Action>,
}
/// Only a reader of the whole state may copy it.
pub(crate) fn check_complete(document: &Document) -> Result<()> {
    ensure!(
        [DOCUMENT, "auth", "global", "local"]
            .iter()
            .all(|scope| document.state.get(scope).is_some()),
        "cannot copy a partial view"
    );
    Ok(())
}

/// What a request for several documents did until now.
#[derive(Default)]
struct Made {
    /// The jobs of the new documents. Nobody can read these before the end.
    hidden: Vec<WriteHandle>,
    /// The new documents that the store has.
    created: Vec<String>,
}

impl RequestContext {
    fn can_link(&self, id: &str, inherits: bool) -> bool {
        let permissions = &self.host.permissions;
        super::allows(id, permissions.can_link(&self.subject, id, inherits))
    }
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
                        && self.can_link(&target.document_id, true),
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
            ensure!(self.can_link(id, inherits), Fault::FORBIDDEN);
        }
        Ok(())
    }

    /// Preflight folder and file changes before creating the children. The
    /// new IDs have no local grants yet, so the caller may link them although
    /// it cannot use them. Each new document appears together with its place
    /// in the parent.
    pub async fn link_drafts(
        &self,
        parent: &DocumentKey,
        changes: Vec<Action>,
        drafts: &[serde_json::Value],
    ) -> Result<(WriteHandle, Vec<WriteHandle>)> {
        linked(self.submit_drafts(parent, changes, drafts).await?).await
    }
    /// A copy of this document. It checks what `link_copies` needs, and the
    /// caller can plan many of them, because they have no content.
    pub async fn plan_copy(&self, source: &DocumentKey) -> Result<Copy> {
        let document = self.outline(source).await?;
        check_complete(&document)?;
        let version = document.version();
        let source = document.key();
        let policy = &document.state["auth"];
        ph_policy::verify_duplicated_policy(&source.document_id, policy, policy)?;
        let header = document.header;
        let options = Creation {
            name: header.name,
            branch: header.branch,
            meta: Some(header.meta),
            ..Default::default()
        };
        let draft = self.draft(&header.document_type, Some(version), options)?;
        let (key, actions) = self.prepare_draft(&draft)?;
        Ok(Copy {
            new: New {
                key,
                actions,
                admission: Admission::LocalFor(self.subject.clone()),
                source: Some(source),
            },
            document_type: header.document_type,
        })
    }
    /// Like `link_drafts`, for copies. It reads and stores the content of one
    /// after the other. `folder` is the place of the copies in a drive. Without
    /// it at the end, nobody could see them.
    pub async fn link_copies(
        &self,
        parent: &DocumentKey,
        folder: Option<&str>,
        changes: Vec<Action>,
        copies: Vec<Copy>,
    ) -> Result<(WriteHandle, Vec<WriteHandle>)> {
        let key = self.outline(parent).await?.key();
        let children = copies.into_iter().map(|copy| copy.new).collect();
        let link = Link {
            parent: key,
            folder: folder.map(str::to_owned),
            changes,
        };
        linked(self.create_linked(link, children).await?).await
    }
    async fn check_folder(&self, drive: &DocumentKey, id: &str) -> Result<()> {
        let Some(pages) = self.drive_pages(drive).await? else {
            anyhow::bail!(Fault::not_found(&drive.document_id));
        };
        let folder = pages.node(id).await?;
        ensure!(
            folder.is_some_and(|node| node.kind == ph_drive::Kind::Folder),
            "FolderNotFoundError"
        );
        Ok(())
    }
    /// Give a copy the content that its source has now.
    async fn filled(&self, mut new: New) -> Result<New> {
        let Some(source) = new.source.take() else {
            return Ok(new);
        };
        let mut document = self.require(&source).await?;
        document.initial_state = Value::Null;
        check_complete(&document)?;
        let version = document.version();
        let registry = self.host.reactor.registry();
        let model = registry.get(&document.header.document_type, version);
        let model = model.context(Fault::MODEL_UNAVAILABLE)?;
        let policy = document.state["auth"].clone();
        let state = Creation::complete_state(model, document.state)?;
        ph_policy::verify_duplicated_policy(&source.document_id, &policy, &state["auth"])?;
        let upgrade = new.actions.get_mut(1).context("missing upgrade")?;
        upgrade.input["toVersion"] = json!(version);
        upgrade.input["initialState"] = state;
        Ok(new)
    }
    /// Like `link_drafts`, but the caller looks at the change of the parent
    /// itself. The parent can have refused it.
    pub async fn submit_drafts(
        &self,
        parent: &DocumentKey,
        changes: Vec<Action>,
        drafts: &[serde_json::Value],
    ) -> Result<(WriteHandle, Vec<WriteHandle>)> {
        let key = self.outline(parent).await?.key();
        let mut children: Vec<New> = Vec::with_capacity(drafts.len());
        for draft in drafts {
            let (child, actions) = self.prepare_draft(draft)?;
            self.host.expect_new(&child, Some(&key)).await;
            let new = child != key && children.iter().all(|other| other.key != child);
            let reactor = &self.host.reactor;
            ensure!(
                new && !reactor.is_document_id_taken(&child.document_id).await?,
                "invalid or existing child"
            );
            children.push(New {
                key: child,
                actions,
                admission: Admission::LocalFor(self.subject.clone()),
                source: None,
            });
        }
        let link = Link {
            parent: key,
            folder: None,
            changes,
        };
        self.create_linked(link, children).await
    }
    pub(crate) async fn create_linked(
        &self,
        link: Link,
        children: Vec<New>,
    ) -> Result<(WriteHandle, Vec<WriteHandle>)> {
        let Link {
            parent, changes, ..
        } = &link;
        // Before the first document, which would stay without its place.
        self.host.reactor.check_action_count(changes.len())?;
        let linked: BTreeSet<_> = changes.iter().filter_map(Action::link_target).collect();
        let mut pending = BTreeSet::new();
        for New { key, .. } in &children {
            let id = key.document_id.as_str();
            ensure!(key.branch == parent.branch, "invalid or existing child");
            ensure!(
                linked.iter().any(|(target, _)| *target == id),
                "draft without a relationship"
            );
            pending.insert(id.to_owned());
        }
        self.admission_with_drafts(parent, changes, &pending)
            .await?;
        let ctx = self.clone();
        let parent = parent.clone();
        // The documents are hidden until the end, so this survives the loss of
        // the request.
        let work = async move {
            let mut made = Made::default();
            let written = ctx.write_linked(link, children, &pending, &mut made);
            let written = written.await;
            let Made { hidden, created } = made;
            let mut shown = Ok(());
            for child in &hidden {
                shown = shown.and(ctx.host.show_creation(child).await);
            }
            let written = written.and_then(|link| shown.map(|()| link));
            // The new server has what this one accepted before its store moved,
            // and nothing else. So the client must neither send all again nor
            // nothing.
            let link = written.map_err(|error| {
                let accepted = !hidden.is_empty() || is_timeout(&error);
                let store = ctx.host.reactor.store();
                let Some(to) = store.moved_to().filter(|_| accepted) else {
                    return error;
                };
                let ids = pending.into_iter().collect::<Vec<_>>().join(", ");
                Fault::JOB_TIMEOUT
                    .because(format!(
                        "the store of this server moved to {to} before the end of this request. The server there can have some of the new documents {ids}, but not the change of {} that names them. Look there first, and send only what is missing",
                        parent.document_id
                    ))
                    .into()
            });
            let link = link.map_err(|error| Kept::with_created(error, &created))?;
            Ok((link, hidden))
        };
        ph_rt::spawn(handed(Share::now(), work).with_current_context())
            .await
            .context("creation task interrupted")?
    }
    /// Store the documents and then the change of their parent. `made` also
    /// has what this did before an error.
    async fn write_linked(
        &self,
        link: Link,
        children: Vec<New>,
        pending: &BTreeSet<String>,
        made: &mut Made,
    ) -> Result<WriteHandle> {
        let Link {
            parent,
            folder,
            changes,
        } = link;
        for new in children {
            let copied = new.source.is_some();
            let new = self.filled(new).await?;
            let id = new.key.document_id.clone();
            let stored = async {
                let child = self.store_creation(new, Some(parent.clone())).await?;
                made.hidden.push(child.clone());
                self.creation_job(&child).await
            };
            let stored = stored.await;
            let is_open = |error: &anyhow::Error| is_outage(error) || is_timeout(error);
            // Nobody knows whether this copy is there or still comes.
            if stored.is_ok() || (copied && stored.as_ref().is_err_and(is_open)) {
                made.created.push(id);
            }
            stored?.ensure_applied()?;
            // The drafts of a request are no larger than the request.
            if let Some(copy) = made.hidden.last_mut().filter(|_| copied) {
                copy.forget_result();
            }
        }
        if let Some(folder) = &folder {
            // Somebody can have removed it since the start.
            Box::pin(self.check_folder(&parent, folder)).await?;
        }
        let admission = self
            .admission_with_drafts(&parent, &changes, pending)
            .await?;
        // The documents appear with their place if one commit has both. What is
        // not in that commit comes from `show_creation`.
        let mut attached = vec![];
        for child in made.hidden.iter().filter(|_| made.hidden.len() <= ATTACHED) {
            let id = &child.key.document_id;
            match self.host.attached(id).await {
                Ok(owner) => attached.extend(owner),
                Err(error) => {
                    tracing::warn!(document = %id, "the owner needs a commit of its own: {error:#}");
                }
            }
        }
        let reactor = &self.host.reactor;
        let link = reactor.submit_attached(&parent, changes, admission, attached);
        let link = link.await?;
        self.accepted.job(&link.id);
        // The caller reads the result. Whatever it is, the documents appear now.
        let _ = link.readable().await;
        Ok(link)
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
        let new = New {
            key,
            actions,
            admission,
            source: None,
        };
        self.store_creation(new, None).await
    }
    /// The permissions of a document that a workflow creates for a person. They
    /// are signed, so every other server that gets the document applies them
    /// too. TypeScript submits the same action in a job of its own. Here the
    /// job of the creation has it, so nobody ever sees the document without it,
    /// and there is no document if it cannot have it.
    fn run_policy(&self, actions: &[Action]) -> Option<Action> {
        let person = self.subject.address.as_deref().filter(|_| self.acting)?;
        let chosen = |action: &Action| {
            let version = &action.input["initialState"]["auth"]["version"];
            !version.is_null() && version.as_f64() != Some(0.)
        };
        if actions.iter().any(chosen) {
            return None;
        }
        let grant = |id: &str, description: &str, principal: Value| {
            json!({
                "id": id, "description": description, "effect": "allow",
                "principal": principal, "capability": {"can": "execute"}
            })
        };
        let mut grants = vec![grant(
            "run-user",
            "The user whose workflow run created this document",
            json!({"address": person}),
        )];
        let identity = self.host.reactor.identity();
        let address = &identity.user().address;
        let server = if self.host.reactor.config().replay.auth_conditions {
            Some(json!({"match":{"eq":[{"attr":"subject.key"},{"lit":identity.did()}]}}))
        } else {
            (!address.is_empty()).then(|| json!({"address": address}))
        };
        let runs = "The host that runs the workflow";
        grants.extend(server.map(|server| grant("run-host", runs, server)));
        let policy = json!({"version": 1, "grants": grants});
        Some(Action::scoped(ph_wire::AUTH, "INITIALIZE_AUTH", policy))
    }
    /// With a `place`, the document stays hidden until
    /// [`Host::show_creation`].
    async fn store_creation(&self, new: New, place: Option<DocumentKey>) -> Result<WriteHandle> {
        self.valid()?;
        let New {
            key,
            mut actions,
            admission,
            ..
        } = new;
        actions.extend(self.run_policy(&actions));
        let id = &key.document_id;
        if place.is_none() {
            self.host.expect_new(&key, None).await;
        }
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
        let placed = place.is_some();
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
            Some(json!(Protection {
                creator,
                parents,
                place
            }))
        } else {
            None
        };
        let host = self.host.clone();
        let room = host.creating.place(&actions).await?;
        // Admission and local permission finalization survive loss of the HTTP
        // request. The ID stays hidden from readers until both commits finish.
        let work = async move {
            let _room = room;
            if restricted {
                ensure!(
                    host.hide_id(&key.document_id)?,
                    Fault::DOCUMENT_ALREADY_EXISTS
                );
            }
            let accepted = host
                .reactor
                .create_awaited(&key, actions, admission, receipt)
                .await;
            if let Err(error) = accepted {
                if restricted {
                    match host.reactor.unanswered(&key, &error) {
                        // The store can have the document without its owner.
                        Some(lost) => host.leave_creation(&lost).await,
                        None => {
                            host.publish_id(&key.document_id)?;
                            host.adopt_left(&key.document_id).await;
                        }
                    }
                }
                return Err(error);
            }
            let handle = accepted?;
            // The archive of a move has the job already.
            let moved = |error| Kept::with_job(handle.moved().unwrap_or(error), &handle.id);
            if !restricted {
                let done = host.reactor.run(&key).await;
                if done.as_ref().is_err_and(is_outage) {
                    // The store has the job, so it needs no new request.
                    host.reactor.resume(&key);
                }
                done.map_err(moved)?;
                return Ok(handle);
            }
            let done = match placed {
                // The caller shows it, unless its request ends here.
                true => match host.run_creation(&handle).await {
                    Ok(_) => return Ok(handle),
                    Err(error) => Err(error),
                },
                false => host.finish_creation(&handle).await,
            };
            host.end_creation(&handle, done).await?;
            Ok(handle)
        };
        let work = handed(Share::now(), work).with_current_context();
        let stored: Result<WriteHandle> = ph_rt::spawn(work)
            .await
            .context("creation task interrupted")?;
        let handle = stored?;
        self.accepted.job(&handle.id);
        Ok(handle)
    }
    /// The job of a new document that the store has now.
    pub(crate) async fn creation_job(&self, handle: &WriteHandle) -> Result<ph_reactor::Job> {
        let job = handle.wait_status(true).await;
        let job = job.map_err(|error| Kept::with_job(error, &handle.id))?;
        job.ensure_success()?;
        self.accepted.document(&handle.key.document_id, &handle.id);
        Ok(job)
    }
}

impl Host {
    /// Let a store that is far away read at once what the creation of this
    /// document asks for.
    pub(crate) async fn expect_new(&self, key: &DocumentKey, parent: Option<&DocumentKey>) {
        let others = stored::names(&key.document_id);
        let expected = self.reactor.expect_new(key, parent, &others).await;
        // Each of the reads tells its own error.
        if let Err(error) = expected {
            tracing::debug!("could not read ahead: {error:#}");
        }
    }
    /// The owner of a new document for the commit of its link. `None` if there is
    /// nothing to record, or if the record needs a commit of its own.
    async fn attached(&self, id: &str) -> Result<Option<Attached>> {
        if !self.permissions.hidden()?.here.contains(id) {
            return Ok(None);
        }
        let store = self.reactor.store().as_ref();
        let row = store.get(CREATED, id).await?;
        let Some(value) = row.value else {
            return Ok(None);
        };
        let request: Protection = serde_json::from_value(value)?;
        let (stored, mut current) = self.stored_permissions(Reach::Document(id)).await?;
        if !stored.is_partial() || current.permissions(id).is_some() {
            return Ok(None);
        }
        request.apply(&mut current, id, true)?;
        let mut changes = Commit::default();
        changes.guard(CREATED, id, row.revision).delete(CREATED, id);
        stored.save(store, &current, &mut changes).await?;
        let document = id.to_owned();
        Ok((!stored::has_settings(&changes)).then_some(Attached { document, changes }))
    }
    /// Finish a creation with a place, after the write of the link.
    async fn show_creation(&self, handle: &WriteHandle) -> Result<()> {
        let id = &handle.key.document_id;
        let hidden = self.permissions.1.read();
        // The other policies hide nothing.
        if !hidden.is_ok_and(|hidden| hidden.here.contains(id)) {
            return Ok(());
        }
        let done = self.finish_creation(handle).await;
        self.end_creation(handle, done).await
    }
    /// Nobody can see the document before its creation is done, so continue
    /// after an outage of the store.
    async fn end_creation(&self, handle: &WriteHandle, done: Result<()>) -> Result<()> {
        if done.as_ref().is_err_and(is_outage) {
            let (host, handle) = (self.clone(), handle.clone());
            // Whoever does it, the store has the document already. So this needs
            // no duty of the caller, which can be over before the end.
            ph_rt::spawn(Share::needed().hold(async move {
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
            }));
        } else if done.is_err() {
            self.leave_creation(handle).await;
        }
        // The archive of a move has the job already.
        done.map_err(|error| Kept::with_job(handle.moved().unwrap_or(error), &handle.id))
    }
    /// Run the creation, and tell whether the store has the document.
    async fn run_creation(&self, handle: &WriteHandle) -> Result<bool> {
        self.reactor.run(&handle.key).await?;
        Ok(handle.wait_status(false).await?.status.written())
    }
    /// Run the creation, record the owner, and only then show the document.
    async fn finish_creation(&self, handle: &WriteHandle) -> Result<()> {
        let id = &handle.key.document_id;
        let written = self.run_creation(handle).await?;
        // An earlier request can have left it without an answer. Its job ended
        // before this one, and can be the one that made the document.
        if written || self.permissions.hidden()?.left.contains(id) {
            self.apply_creation(id).await?;
            self.reactor.renew().await?;
            return self.show(id, |hidden| {
                hidden.here.remove(id);
                hidden.left.remove(id);
            });
        }
        self.publish_id(id)
    }
    /// No request waits for this creation any more, for example after a timeout.
    /// Whoever ends its job stores the owner.
    async fn leave_creation(&self, handle: &WriteHandle) {
        let id = &handle.key.document_id;
        // Several servers find it in the store.
        let alone = self.reactor.store().shared().is_none();
        if let Ok(mut hidden) = self.permissions.edit_hidden([id]) {
            hidden.here.remove(id);
            if alone {
                hidden.left.insert(id.clone());
            }
        }
        if !alone {
            return self.reactor.release(id);
        }
        if let Err(error) = self.adopt_ended(handle).await {
            if is_outage(&error) {
                // The worker of the document asks when the store is back.
                return self.reactor.ask_later(handle);
            }
            tracing::error!(document = %id, "the document stays hidden, because its owner could not be recorded: {error:#}");
        }
    }
    /// A job stores the owner at its end, unless a request still waits for it.
    /// So do that for one that ended before the request gave up. A document
    /// whose job goes on has to stay hidden until then. Without a job there is
    /// no document, and a peer can still send one with this ID.
    async fn adopt_ended(&self, handle: &WriteHandle) -> Result<()> {
        let never_came = self.reactor.never_came(&handle.id).await?;
        if !never_came && !handle.info().await?.status.finished() {
            return Ok(());
        }
        self.apply_creation(&handle.key.document_id).await?;
        self.show_left(&handle.key.document_id)
    }
    /// The job of an earlier request can have ended while this one hid the
    /// document, and then nobody else stores the owner.
    async fn adopt_left(&self, id: &str) {
        let adopted = async {
            let left = self.permissions.hidden()?.left.contains(id);
            if left && self.reactor.store().get(CREATED, id).await?.value.is_some() {
                self.apply_creation(id).await?;
                self.show_left(id)?;
            }
            anyhow::Ok(())
        };
        if let Err(error) = adopted.await {
            tracing::error!(document = %id, "the document stays hidden, because its owner could not be recorded: {error:#}");
        }
    }
    /// The document that no request finished has its owner.
    pub(super) fn show_left(&self, id: &str) -> Result<()> {
        self.show(id, |hidden| _ = hidden.left.remove(id))
    }
    /// End one reason to hide the document. Its news go out with the last one:
    /// a subscriber drops the news of a document that it cannot see, and nobody
    /// tells it again.
    fn show(&self, id: &str, end: impl FnOnce(&mut Hidden)) -> Result<()> {
        let mut hidden = self.permissions.edit_hidden([id])?;
        end(&mut hidden);
        // Under the lock, so that no other request hides it before its news.
        if !hidden.here.contains(id) && !hidden.left.contains(id) {
            self.reactor.release(id);
        }
        Ok(())
    }
    fn hide_id(&self, id: &str) -> Result<bool> {
        let mut hidden = self.permissions.edit_hidden([id])?;
        let new = !hidden.elsewhere.contains(id) && hidden.here.insert(id.into());
        if new {
            self.reactor.hold(id);
        }
        Ok(new)
    }
    fn publish_id(&self, id: &str) -> Result<()> {
        self.show(id, |hidden| _ = hidden.here.remove(id))
    }
    pub(super) async fn apply_creation(&self, id: &str) -> Result<()> {
        let applied = self.apply_receipt(id).await;
        // Another server, or a late commit of the link, can have done the same at
        // the same time. After a commit without an answer, a server that has the
        // store for itself first has to read all permissions again.
        let shares = self.reactor.store().shared().is_some();
        let raced = |error: &anyhow::Error| {
            let error = error.downcast_ref::<StoreError>();
            error.is_some_and(StoreError::is_conflict)
        };
        if applied.as_ref().is_err_and(|error| shares || raced(error))
            && let Ok(row) = self.reactor.store().get(CREATED, id).await
            && row.value.is_none()
        {
            return self.follow_receipt(id).await;
        }
        applied
    }
    async fn apply_receipt(&self, id: &str) -> Result<()> {
        let row = self.reactor.store().get(CREATED, id).await?;
        let Some(value) = row.value else {
            return self.follow_receipt(id).await;
        };
        let request: Protection = serde_json::from_value(value)?;
        let placed = match &request.place {
            Some(place) => self.is_placed(id, place).await?,
            None => true,
        };
        let mut batch = Commit::default();
        batch.guard(CREATED, id, row.revision).delete(CREATED, id);
        self.commit_permissions(batch, Reach::Document(id), |auth| {
            request.apply(auth, id, placed)
        })
        .await
    }
    /// Another commit recorded the owner, for example the one of the link. The
    /// memory does not have it before this.
    async fn follow_receipt(&self, id: &str) -> Result<()> {
        let _lock = self.policy_lock.lock().await;
        let (stored, current) = self.stored_permissions(Reach::Document(id)).await?;
        if stored.is_partial() {
            self.permissions.set(id, current.permissions(id).cloned())?;
        }
        Ok(())
    }
    /// Whether the new document has its link, or a parent that everybody can
    /// read. The write of the link can have failed, or its process ended.
    async fn is_placed(&self, id: &str, place: &DocumentKey) -> Result<bool> {
        self.reactor.renew().await?;
        let everybody = Subject::default();
        if self.permissions.shows(&everybody, &place.document_id) {
            return Ok(true);
        }
        let document = DocumentKey::new(id, &place.branch);
        self.reactor.is_linked(place, &document).await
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
                    self.permissions
                        .edit_hidden([&row.key])?
                        .left
                        .insert(row.key);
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
                self.permissions
                    .edit_hidden([&row.key])?
                    .left
                    .insert(row.key);
            }
        }
        Ok(())
    }
}
/// Wait until the parent has its change, and it must not refuse it.
async fn linked(
    (handle, children): (WriteHandle, Vec<WriteHandle>),
) -> Result<(WriteHandle, Vec<WriteHandle>)> {
    let job = handle.readable().await;
    let applied = job.map_err(|error| Kept::with_lost(error, &handle.id));
    let applied = applied.and_then(|job| job.ensure_applied());
    applied.map_err(|error| {
        let ids = children.iter().map(|child| child.key.document_id.clone());
        Kept::with_created(error, &ids.collect::<Vec<_>>())
    })?;
    Ok((handle, children))
}
fn is_timeout(error: &anyhow::Error) -> bool {
    let fault = error.downcast_ref::<Fault>();
    fault.is_some_and(|fault| fault.name() == Fault::JOB_TIMEOUT.name())
}
