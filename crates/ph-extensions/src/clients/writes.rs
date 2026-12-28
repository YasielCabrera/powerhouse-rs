use super::*;
use ph_sdk::Plan;
use ph_wire::Fault;
use std::collections::BTreeMap;

fn other(args: &Value, name: &str) -> Result<DocumentKey> {
    Ok(DocumentKey::new(
        required(args, name)?,
        args["branch"].as_str().unwrap_or("main"),
    ))
}

async fn batch(ctx: &RequestContext, args: &Value, load: bool) -> Result<Value> {
    let batch = if load {
        // The package request must pass the caller's authorization as a
        // direct write. Only a configured peer may forward arbitrary signers.
        let loads = ph_sdk::LoadPlan::parse(args["jobs"].clone())?;
        let mut plans = Vec::with_capacity(loads.len());
        for item in loads {
            let plan = item.as_plan()?;
            for dependency in &item.external_deps {
                ctx.wait_for_job(dependency).await?.ensure_success()?;
            }
            plans.push(plan);
        }
        ctx.submit_batch(plans).await?
    } else {
        let mut plans = vec![];
        for item in args["jobs"].as_array().context("missing jobs")? {
            plans.push(Plan {
                key: required(item, "key")?.into(),
                document_id_or_slug: required(item, "documentId")?.into(),
                branch: item["branch"].as_str().map(str::to_owned),
                scope: required(item, "scope")?.into(),
                actions: item["actions"]
                    .as_array()
                    .context("missing actions")?
                    .iter()
                    .map(action)
                    .collect::<Result<Vec<_>>>()?,
                depends_on: item
                    .get("dependsOn")
                    .map(|v| serde_json::from_value(v.clone()))
                    .transpose()?
                    .unwrap_or_default(),
            })
        }
        ctx.submit_batch(plans).await?
    };
    let results = batch.wait().await?;
    if load {
        for result in results.values() {
            result.ensure_success()?;
        }
    }
    let mut jobs = BTreeMap::new();
    for (key, handle) in batch.jobs {
        let info = ctx.job(&handle.id).await?;
        let mut job = ph_sdk::job_info(&info);
        job["branch"] = json!(info.branch);
        jobs.insert(key, job);
    }
    Ok(json!({"jobs":jobs}))
}

async fn evaluate(ctx: &RequestContext, args: &Value) -> Result<Value> {
    let key = key(args)?;
    let candidates: Vec<ph_sdk::ActionCandidate> =
        serde_json::from_value(args["candidates"].clone())?;
    Ok(json!(ctx.evaluate_actions(&key, &candidates).await?))
}

/// Create a document with its place in another one. A piece learns itself
/// whether the other document took the change.
pub(super) async fn create_in(
    ctx: &RequestContext,
    args: &Value,
    parent: &DocumentKey,
    changes: Vec<Action>,
    document: &Value,
) -> Result<Value> {
    let drafts = std::slice::from_ref(document);
    let (link, mut children) = match of_piece(args) {
        true => ctx.submit_drafts(parent, changes, drafts).await?,
        false => ctx.link_drafts(parent, changes, drafts).await?,
    };
    let child = children.pop().context("missing child receipt")?;
    created(ctx, args, child, vec![link]).await
}
/// The answer about a new document that the store has already.
async fn created(
    ctx: &RequestContext,
    args: &Value,
    child: WriteHandle,
    others: Vec<WriteHandle>,
) -> Result<Value> {
    let ids = [child.key.document_id.clone()];
    let done = composite(ctx, args, child, others, None).await;
    done.map_err(|error| Kept::with_created(error, &ids))
}
async fn create(ctx: &RequestContext, args: &Value) -> Result<Value> {
    let document = match args.get("document") {
        Some(doc) => doc.clone(),
        None => draft(ctx, args)?,
    };
    let branch = document["header"]["branch"].as_str().unwrap_or("main");
    let parent = if let Some(id) = args["options"]["parentIdentifier"].as_str() {
        let d = ctx.require(&DocumentKey::new(id, branch)).await?;
        ensure!(
            ctx.can_change(&d.header.id, "ADD_RELATIONSHIP"),
            Fault::FORBIDDEN
        );
        Some(d.key())
    } else {
        None
    };
    if let Some(parent) = parent {
        let target = required(&document["header"], "id")?;
        let action = ph_sdk::Relationship::new(&parent, target, "child").action("ADD_RELATIONSHIP");
        create_in(ctx, args, &parent, vec![action], &document).await
    } else {
        let child = ctx.create_draft(&document).await?;
        created(ctx, args, child, vec![]).await
    }
}

pub(super) async fn service(ctx: &RequestContext, op: &str, args: &Value) -> Result<Value> {
    let scope = args["scope"].as_str().unwrap_or("global");
    let handle = match op {
        "create" => return create(ctx, args).await,
        "batch" | "loadBatch" => return batch(ctx, args, op == "loadBatch").await,
        "evaluate" => return evaluate(ctx, args).await,
        "describe" => return Ok(json!(ctx.describe(&key(args)?).await?)),
        "targets" => {
            let targets = ctx.targets(&key(args)?, scope).await?;
            let mut result = json!({});
            if let Some(undo) = targets.undo_target {
                result["undoTarget"] = json!(undo);
            }
            if let Some(redo) = targets.redo_target {
                result["redoTarget"] = json!(redo);
            }
            return Ok(result);
        }
        "undo" | "redo" => {
            let key = key(args)?;
            let action =
                Action::scoped(scope, if op == "undo" { "UNDO" } else { "REDO" }, json!({}));
            let expanded = ctx
                .expand_retractions(&key, vec![action])
                .await?
                .into_iter()
                .flatten()
                .collect::<Vec<_>>();
            ensure!(!expanded.is_empty(), "NoUndoRedoTargetError");
            ctx.submit(&key, expanded).await?
        }
        "rename" => {
            ctx.submit(
                &key(args)?,
                vec![Action::new(
                    "SET_NAME",
                    json!({"name":required(args,"name")?}),
                )],
            )
            .await?
        }
        "editor" => {
            ctx.submit(
                &key(args)?,
                vec![Action::new(
                    "SET_PREFERRED_EDITOR",
                    json!({"preferredEditor":args["editor"]}),
                )],
            )
            .await?
        }
        "upgrade" => {
            let key = key(args)?;
            let options =
                serde_json::from_value::<Option<ph_sdk::UpgradeOptions>>(args["options"].clone())?
                    .unwrap_or_default();
            let version = serde_json::from_value(args["version"].clone())?;
            match ph_sdk::upgrade_with(
                &key,
                ctx.models(),
                version,
                options,
                |k| async move { ctx.require(&k).await },
                |k, a| async move { ctx.submit(&k, vec![a]).await },
            )
            .await?
            {
                ph_sdk::Upgrade::Applied(handle) => handle,
                ph_sdk::Upgrade::Unchanged(key) => {
                    let token = ph_sdk::ConsistencyToken::default();
                    return Ok(
                        json!({"documentId":key.document_id,"branch":key.branch,"jobId":"","jobIds":[],"token":token,
                        "job":{"id":"","documentId":key.document_id,"status":ph_sdk::JobStatus::ReadReady,"consistencyToken":token,
                        "createdAtUtcIso":token.created_at_utc_iso,"meta":{"batchId":"","batchJobIds":[]}}}),
                    );
                }
            }
        }
        "relationship" => {
            ctx.relationship(
                &key(args)?,
                &other(args, "target")?,
                required(args, "kind")?,
                required(args, "mutation")?,
                args.get("metadata").cloned(),
            )
            .await?
        }
        "moveRelationship" => {
            let (removed, added) = ctx
                .move_relationship(
                    &key(args)?,
                    &other(args, "destination")?,
                    &other(args, "target")?,
                    required(args, "kind")?,
                )
                .await?;
            return Ok(
                json!({"removed":receipt(ctx,args,removed).await?,"added":receipt(ctx,args,added).await?}),
            );
        }
        "delete" => {
            let ids: Vec<String> = serde_json::from_value(args["ids"].clone())?;
            ensure!(
                args["propagate"].is_null()
                    || matches!(args["propagate"].as_str(), Some("none" | "cascade")),
                "invalid propagation mode"
            );
            let (handles, parts) = ctx.delete_jobs(ids, args["propagate"] == "cascade").await?;
            let mut result = vec![];
            if args["accepted"] == true {
                for h in &handles {
                    result.push(accepted(h).await?);
                }
                return Ok(json!(result));
            }
            for h in handles {
                result.push(composite(ctx, args, h, parts.clone(), None).await?);
            }
            return Ok(json!(result));
        }
        _ => bail!(Fault::FORBIDDEN.because(format!("unsupported service {op}"))),
    };
    receipt(ctx, args, handle).await
}
