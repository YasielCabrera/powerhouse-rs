use super::*;
use crate::{
    Kept,
    access::{Link, New},
};
use anyhow::bail;
use ph_reactor::{Action, Admission, Creation, Job, Plan};
use ph_sdk::{Relationship, WriteHandle};
use ph_wire::Fault;
use ph_wire::action_from_json;

fn action(value: Value) -> Result<Action> {
    if value["id"].is_string() && value["timestampUtcMs"].is_string() {
        return stored(value);
    }
    ensure!(
        value.pointer("/context/signer").is_none(),
        Fault::INVALID_SIGNATURE
    );
    let mut action = Action::scoped(
        value["scope"].as_str().unwrap_or("global"),
        id(&value, &["type"])?,
        value["input"].clone(),
    );
    if let Some(id) = value["id"].as_str() {
        action.id = id.into()
    }
    if let Some(stamp) = value["timestampUtcMs"].as_str() {
        action.timestamp_utc_ms = stamp.into()
    }
    Ok(action)
}
/// An action that has its ID and time, and perhaps a signature.
fn stored(value: Value) -> Result<Action> {
    action_from_json(value).map_err(|error| {
        let reason = format!("Invalid action: {error}");
        Fault::BAD_USER_INPUT.because(reason).into()
    })
}
/// The generic mutation reports a write that cannot run as a failure of the
/// server, as in TypeScript.
fn failed(error: anyhow::Error) -> anyhow::Error {
    if crate::engine::is_temporary(&error) || crate::unconfirmed(&error).is_some() {
        return error;
    }
    let refusal = crate::Refusal::of(&error);
    let text = format!("Failed to execute actions: {refusal}");
    refusal.wrapped(text).into()
}
/// A push can be large, so its arguments end when the operations are there.
pub(super) async fn push(ctx: &RequestContext, mut args: Value) -> Result<Value> {
    let envelopes = args["envelopes"].take();
    let envelopes: Vec<ph_wire::Envelope> = owned_input(envelopes, "envelopes")?;
    if let Some(handover) = &ctx.handover {
        return handover.meet(envelopes).map(Value::Bool);
    }
    let revision = args["peerManifestRevision"].as_str();
    let sync = &ctx.host.sync;
    sync.push(&ctx.subject, envelopes, revision)
        .await
        .map(Value::Bool)
}
pub(super) async fn resolve(
    ctx: &RequestContext,
    field: &str,
    args: &Value,
    selection: &Value,
) -> Result<Value> {
    match field {
        "touchChannel" => Ok(json!(
            ctx.host
                .sync
                .touch(&ctx.subject, input(&args["input"], "input")?)
                .await?
        )),
        "createDocument" | "createEmptyDocument" => create(ctx, args).await,
        "execute" | "executeAsync" | "mutateDocument" | "mutateDocumentAsync" => {
            let key = key(args, &["documentIdOrSlug", "documentIdentifier"])?;
            let actions = args["actions"]
                .as_array()
                .context("missing actions")?
                .iter()
                .cloned()
                .map(action)
                .collect::<Result<Vec<_>>>()?;
            let submitted = match field {
                "mutateDocumentAsync" | "executeAsync" => ctx.submit(&key, actions).await,
                _ => ctx.submit_awaited(&key, actions).await,
            };
            let handle = submitted.map_err(|error| {
                let untyped = Fault::of(&error).is_none();
                if untyped || Fault::DOCUMENT_NOT_FOUND.caused(&error) {
                    failed(error)
                } else {
                    error
                }
            })?;
            if field == "mutateDocumentAsync" {
                return Ok(json!(handle.id));
            }
            if field == "executeAsync" {
                let job = ctx.job(&handle.id).await?;
                return Ok(ph_sdk::graphql_job(&job));
            }
            // A reducer rejection is a recorded outcome. The generic
            // multi-action mutation reads back the document even then.
            let lost = |error| Kept::with_lost(error, &handle.id);
            handle.readable().await.map_err(lost).map_err(|error| {
                let own = [Fault::ACTION_DENIED, Fault::DOCUMENT_SLUG_ALREADY_EXISTS];
                match own.iter().any(|fault| fault.caused(&error)) {
                    true => error,
                    false => failed(error),
                }
            })?;
            let written = ctx.require_bare(&handle.key).await;
            Ok(gql_document(written.map_err(lost)?))
        }
        "executeBatch" => batch(ctx, args, selection).await,
        "renameDocument" | "setPreferredEditor" => {
            let k = key(args, &["documentIdOrSlug", "documentIdentifier"])?;
            let action = if field == "renameDocument" {
                Action::new("SET_NAME", json!({"name":args["name"]}))
            } else {
                Action::new(
                    "SET_PREFERRED_EDITOR",
                    json!({"preferredEditor":args["preferredEditor"]}),
                )
            };
            Ok(gql_document(ctx.execute_bare(&k, vec![action]).await?))
        }
        "addRelationship" | "removeRelationship" | "updateRelationship" | "moveRelationship" => {
            relationship(ctx, field, args).await
        }
        "deleteDocument" | "deleteDocuments" => {
            let ids = if field == "deleteDocument" {
                vec![id(args, &["idOrSlug", "identifier"])?.to_owned()]
            } else {
                let ids = args.get("idsOrSlugs").or_else(|| args.get("identifiers"));
                let missing = || Fault::BAD_USER_INPUT.because("idsOrSlugs is required.");
                input(ids.with_context(missing)?, "idsOrSlugs")?
            };
            ctx.delete(ids, args["propagate"] == "CASCADE").await?;
            Ok(true.into())
        }
        _ => bail!("unknown mutation {field}"),
    }
}

async fn create(ctx: &RequestContext, args: &Value) -> Result<Value> {
    let parent = parent(args)?;
    let draft = match args["documentType"].as_str() {
        Some(kind) => Some(ctx.draft(kind, None, Creation::default())?),
        None => None,
    };
    let doc = draft.as_ref().unwrap_or(&args["document"]);
    let header = &doc["header"];
    ensure!(
        header.is_object(),
        "Invalid document: missing or invalid header"
    );
    let stream = doc["operations"].as_object();
    let mut actions = vec![];
    for rows in stream.into_iter().flat_map(|o| o.values()) {
        for op in rows.as_array().context("invalid operations")? {
            actions.push(stored(op["action"].clone())?);
        }
    }
    let created = if actions.iter().any(|a| a.signer_key().is_some()) {
        // Signed imports retain the original actions and their signatures.
        // Mixed signed/unsigned lists must fail through normal admission.
        let key = DocumentKey::new(
            id(header, &["id"])?,
            header["branch"].as_str().unwrap_or("main"),
        );
        ensure!(
            actions.first().is_some_and(
                |a| a.kind == "CREATE_DOCUMENT" && a.input["model"] == header["documentType"]
            ),
            "missing CREATE_DOCUMENT"
        );
        match placement(ctx, parent.as_ref(), header).await? {
            Some((parent, changes)) => {
                let admission = ctx.admission(&key, &actions).await?;
                let new = New {
                    key: key.clone(),
                    actions,
                    admission,
                    source: None,
                };
                let (link, _) = ctx
                    .create_linked(
                        Link {
                            parent,
                            folder: None,
                            changes,
                        },
                        vec![new],
                    )
                    .await?;
                link.readable().await?.ensure_applied()?;
            }
            None => {
                let job = ctx.submit(&key, actions).await?.readable().await?;
                job.ensure_applied()?;
            }
        }
        ctx.require_bare(&key).await?
    } else {
        ensure!(
            doc["state"]["auth"] == ph_policy::default_auth(),
            Fault::SIGNED_ACTION_REQUIRED
        );
        store_draft(ctx, doc, parent.as_ref()).await?
    };
    Ok(gql_document(created))
}

// Model-specific and generic creation have the same placement rules.
async fn placement(
    ctx: &RequestContext,
    parent: Option<&DocumentKey>,
    header: &Value,
) -> Result<Option<(DocumentKey, Vec<Action>)>> {
    use ph_sdk::system_models::{DRIVE, document_drive};
    let Some(parent) = parent else {
        return Ok(None);
    };
    let doc = ctx.outline(parent).await?;
    let key = doc.key();
    let child = id(header, &["id"])?;
    let new = DocumentKey::new(child, &key.branch);
    ctx.host.expect_new(&new, Some(&key)).await;
    let changes = match doc.header.document_type.as_str() {
        DRIVE | document_drive::ID => {
            let pages = ctx.drive_pages(&key).await?;
            let pages = pages.with_context(|| Fault::not_found(&key.document_id))?;
            // The caller chose the id. It can be the id of a folder of the drive.
            let layout = pages.layout(&[child], None).await?;
            let name = header["name"].as_str().unwrap_or_default();
            layout.attach(child, name, id(header, &["documentType"])?, None)?
        }
        _ => vec![Relationship::new(&key, child, "child").action("ADD_RELATIONSHIP")],
    };
    ensure!(
        changes
            .iter()
            .all(|action| ctx.can_change(&key.document_id, &action.kind)),
        Fault::FORBIDDEN
    );
    Ok(Some((key, changes)))
}

pub(crate) async fn store_draft(
    ctx: &RequestContext,
    draft: &Value,
    parent: Option<&DocumentKey>,
) -> Result<Document> {
    let link = placement(ctx, parent, &draft["header"]).await?;
    let child = if let Some((key, changes)) = link {
        let (_, mut children) = ctx
            .link_drafts(&key, changes, std::slice::from_ref(draft))
            .await?;
        children.pop().context("missing child receipt")?
    } else {
        ctx.create_draft(draft).await?
    };
    ctx.require_bare(&child.key).await
}

async fn relationship(ctx: &RequestContext, field: &str, args: &Value) -> Result<Value> {
    let kind = id(args, &["relationshipType"])?;
    let target = ctx
        .outline(&key(args, &["targetIdOrSlug", "targetIdentifier"])?)
        .await?;
    if field == "moveRelationship" {
        let from = ctx
            .outline(&key(
                args,
                &["sourceParentIdOrSlug", "sourceParentIdentifier"],
            )?)
            .await?;
        let to = ctx
            .outline(&key(
                args,
                &["targetParentIdOrSlug", "targetParentIdentifier"],
            )?)
            .await?;
        let (removed, added) = ctx
            .move_relationship(&from.key(), &to.key(), &target.key(), kind)
            .await?;
        let source = ctx.require_bare(&removed.key).await?;
        let destination = ctx.require_bare(&added.key).await?;
        return Ok(object([
            ("source", gql_document(source)),
            ("target", gql_document(destination)),
        ]));
    }
    let source = key(args, &["sourceIdOrSlug", "sourceIdentifier"])?;
    let mutation = match field {
        "addRelationship" => "ADD_RELATIONSHIP",
        "removeRelationship" => "REMOVE_RELATIONSHIP",
        _ => "UPDATE_RELATIONSHIP",
    };
    let result = ctx
        .relationship(
            &source,
            &target.key(),
            kind,
            mutation,
            args.get("metadata").cloned(),
        )
        .await?;
    Ok(gql_document(ctx.require_bare(&result.key).await?))
}

impl RequestContext {
    pub async fn check_actions(&self, key: &DocumentKey, actions: &[Action]) -> Result<()> {
        let key = self.outline(key).await?.key();
        self.admission(&key, actions).await.map(drop)
    }
    /// Resolve both endpoints under the caller, then update inherited access.
    pub async fn relationship(
        &self,
        source: &DocumentKey,
        target: &DocumentKey,
        kind: &str,
        mutation: &str,
        metadata: Option<Value>,
    ) -> Result<WriteHandle> {
        ensure!(
            source.branch == target.branch,
            "relationship branch mismatch"
        );
        ensure!(
            matches!(
                mutation,
                "ADD_RELATIONSHIP" | "UPDATE_RELATIONSHIP" | "REMOVE_RELATIONSHIP"
            ),
            "invalid relationship action"
        );
        let source = self.outline(source).await?;
        let target = self.outline(target).await?;
        let mut edge = Relationship::new(&source.key(), &target.header.id, kind);
        edge.metadata = metadata;
        let action = edge.action(mutation);
        if mutation == "UPDATE_RELATIONSHIP" {
            // Who may not write learns nothing else.
            self.admission(&source.key(), std::slice::from_ref(&action))
                .await?;
            self.host.reactor.require_relationship(&edge).await?;
        }
        let h = self.submit_awaited(&source.key(), vec![action]).await?;
        let job = h.readable().await;
        let job = job.map_err(|error| Kept::with_lost(error, &h.id))?;
        job.ensure_applied()?;
        Ok(h)
    }
    /// Preflight removal before attaching a second parent. The two parent
    /// streams have separate receipts, just like the TypeScript client. A move
    /// that is already done succeeds again.
    pub async fn move_relationship(
        &self,
        from: &DocumentKey,
        to: &DocumentKey,
        target: &DocumentKey,
        kind: &str,
    ) -> Result<(WriteHandle, WriteHandle)> {
        ensure!(
            from.branch == to.branch && to.branch == target.branch,
            "relationship branch mismatch"
        );
        let from = self.require(from).await?;
        let to = self.outline(to).await?;
        let target = self.outline(target).await?;
        let previous = from
            .relationships
            .iter()
            .find(|e| e.target_id == target.header.id && e.relationship_type == kind);
        let remove =
            Relationship::new(&from.key(), &target.header.id, kind).action("REMOVE_RELATIONSHIP");
        self.admission(&from.key(), std::slice::from_ref(&remove))
            .await?;
        let added = self
            .relationship(
                &to.key(),
                &target.key(),
                kind,
                "ADD_RELATIONSHIP",
                previous.map(|edge| edge.metadata.clone()),
            )
            .await?;
        if from.key() == to.key() {
            return Ok((added.clone(), added));
        }
        let removed = self
            .relationship(
                &from.key(),
                &target.key(),
                kind,
                "REMOVE_RELATIONSHIP",
                None,
            )
            .await?;
        Ok((removed, added))
    }
    /// Delete through the same preflight, relationship cleanup and propagation
    /// rules as a GraphQL request. Each document still has its own job.
    pub async fn delete(&self, ids: Vec<String>, cascade: bool) -> Result<()> {
        self.delete_handles(ids, cascade).await.map(drop)
    }
    pub async fn delete_handles(
        &self,
        ids: Vec<String>,
        cascade: bool,
    ) -> Result<Vec<WriteHandle>> {
        Ok(self.delete_jobs(ids, cascade).await?.0)
    }

    /// The first group follows the requested root order. The second holds
    /// descendant deletions and parent cleanup jobs from the same batch.
    pub async fn delete_jobs(
        &self,
        ids: Vec<String>,
        cascade: bool,
    ) -> Result<(Vec<WriteHandle>, Vec<WriteHandle>)> {
        let mut roots = Vec::with_capacity(ids.len());
        for id in ids {
            roots.push(self.outline(&DocumentKey::main(id)).await?.key());
        }
        let mode = if cascade {
            ph_sdk::Propagation::Cascade
        } else {
            ph_sdk::Propagation::Orphan
        };
        let plans = ph_sdk::deletion_plan(&self.view, &roots, mode, false).await?;
        let (deletes, mut related) = delete(self, plans).await?;
        let mut by_id = std::collections::BTreeMap::new();
        for h in deletes {
            by_id.insert(h.key.clone(), h);
        }
        let mut handles = vec![];
        for root in &roots {
            handles.push(by_id.get(root).context("missing root deletion")?.clone());
        }
        for key in roots {
            by_id.remove(&key);
        }
        related.extend(by_id.into_values());
        Ok((handles, related))
    }
    /// Remove a drive subtree after preflighting all branch, file and folder jobs.
    pub async fn delete_nodes(
        &self,
        drive: &DocumentKey,
        node: &str,
    ) -> Result<(WriteHandle, Vec<WriteHandle>)> {
        let pages = self.drive_pages(drive).await?;
        let pages = pages.with_context(|| Fault::not_found(&drive.document_id))?;
        let drive = pages.key();
        ensure!(drive.branch == "main", "expected a main drive");
        let plans = ph_sdk::removal_plan(&self.view, &pages, node).await?;
        let (mut removed, mut updated) = delete(self, plans).await?;
        let idx = updated
            .iter()
            .position(|h| h.key == drive)
            .context("missing drive cleanup job")?;
        let primary = updated.remove(idx);
        removed.extend(updated);
        Ok((primary, removed))
    }

    pub async fn expand_retractions(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
    ) -> Result<Vec<Vec<Action>>> {
        let key = self.outline(key).await?.key();
        self.view.expand_retractions(&key, actions).await
    }
}

async fn delete(
    ctx: &RequestContext,
    plans: Vec<Plan>,
) -> Result<(Vec<WriteHandle>, Vec<WriteHandle>)> {
    if plans.is_empty() {
        return Ok((vec![], vec![]));
    }
    let batch = ctx.submit_batch(plans).await?;
    let ended = batch.wait().await.map_err(|error| {
        // One commit took all of the jobs.
        match batch.jobs.first() {
            Some((_, first)) => Kept::with_job(error, &first.id),
            None => error,
        }
    })?;
    for job in ended.values() {
        job.ensure_applied()?;
    }
    let (mut receipts, mut parents) = (vec![], vec![]);
    for (name, h) in batch.jobs {
        if name.starts_with("delete:") {
            receipts.push(h);
        } else {
            parents.push(h);
        }
    }
    receipts.reverse();
    parents.reverse();
    Ok((receipts, parents))
}

impl RequestContext {
    pub async fn submit_batch(&self, plans: Vec<Plan>) -> Result<ph_reactor::Batch> {
        if plans
            .iter()
            .any(|p| p.actions.iter().any(|a| a.kind == "CREATE_DOCUMENT"))
        {
            return self.creation_batch(plans).await;
        }
        let ctx = self;
        let mut signed = None;
        for plan in &plans {
            let asked = DocumentKey::new(
                &plan.document_id_or_slug,
                plan.branch.as_deref().unwrap_or("main"),
            );
            let named = |error| crate::access::as_asked(error, &asked);
            let k = ctx.view.resolve(&asked).await.map_err(named)?;
            let admission = ctx.admission(&k, &plan.actions).await.map_err(named)?;
            let is_signed = matches!(admission, Admission::Client(_));
            ensure!(
                signed.is_none_or(|s| s == is_signed),
                "mixed client and server signers"
            );
            signed = Some(is_signed);
        }
        let caller = ctx.subject.clone();
        let admission = if signed == Some(true) {
            Admission::Client(caller)
        } else {
            Admission::LocalFor(caller)
        };
        let batch = ctx.host.reactor.submit_batch(plans, admission).await?;
        if let Some((_, first)) = batch.jobs.first() {
            ctx.accepted.job(&first.id);
        }
        Ok(batch)
    }
}

fn id_lists(selection: &Value) -> usize {
    selection
        .as_array()
        .into_iter()
        .flatten()
        .map(|field| {
            if field["name"] == "batchJobIds" {
                1
            } else {
                id_lists(&field["selection"])
            }
        })
        .sum()
}

async fn batch(ctx: &RequestContext, args: &Value, selection: &Value) -> Result<Value> {
    let plans: Vec<Plan> = input(&args["jobs"], "jobs")?;
    // The optional list of all job IDs, repeated in every result, can
    // dwarf a small request. Budget its wire size before admitting a write.
    // UUIDs use 36 bytes plus quotes and a separator in the JSON array.
    let copies = id_lists(selection);
    let ids_bytes = plans
        .len()
        .saturating_mul(plans.len())
        .saturating_mul(39)
        .saturating_mul(copies);
    let reactor = &ctx.host.reactor;
    let most = reactor.config().max_job_bytes;
    ensure!(
        ids_bytes <= most,
        Fault::BAD_USER_INPUT.because(format!(
            "{}. Omit batchJobIds or use smaller batches",
            reactor.exceeded(
                format!("the requested batchJobIds need {ids_bytes} bytes"),
                "maxJobBytes",
                most
            )
        ))
    );
    let batch = ctx.submit_batch(plans).await?;
    let result = batch.wait().await.map_err(|error| {
        // One commit took all of the jobs.
        match batch.jobs.first() {
            Some((_, first)) => Kept::with_lost(error, &first.id),
            None => error,
        }
    })?;
    let mut jobs = vec![];
    for (name, handle) in &batch.jobs {
        let job: &Job = &result[name];
        let mut response = job.clone();
        if job.status.written() {
            if let Some(visible) = ctx
                .view
                .job_for_handle(handle)
                .await?
                .filter(|job| ctx.can_follow(job))
            {
                response = visible
            } else {
                response.result = None;
                response.consistency_token.coordinates.clear();
            }
        }
        if copies == 0 {
            response.meta.batch_job_ids = Default::default();
        }
        jobs.push(json!({"key":name,"job":ph_sdk::graphql_job(&response)}));
    }
    Ok(json!({"jobs":jobs}))
}
