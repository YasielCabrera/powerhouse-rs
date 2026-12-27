use super::{Options, not_a_drive, read, refused, schema, views};
use crate::error::{Code, Failure, ToolError};
use anyhow::{Context, Result, bail, ensure};
use ph_api::{RequestContext, is_drive};
use ph_drive::Kind;
use ph_sdk::{Action, Creation, Document, DocumentKey, Fault, Outcome, model::Model};
use serde_json::{Value, json};

/// Only these actions go through tools of their own.
const LIFECYCLE: [&str; 7] = [
    "CREATE_DOCUMENT",
    "DELETE_DOCUMENT",
    "UPGRADE_DOCUMENT",
    "PURGE_DOCUMENT",
    "ADD_RELATIONSHIP",
    "REMOVE_RELATIONSHIP",
    "UPDATE_RELATIONSHIP",
];

pub(crate) async fn new_document(
    ctx: &RequestContext,
    model: &str,
    creation: Creation,
) -> Result<Document> {
    ctx.create(model, creation).await.map_err(|error| {
        if !Fault::FORBIDDEN.caused(&error) {
            return error;
        }
        let message = match ctx.user() {
            Some(_) => "Forbidden: you may not create documents",
            None => "Authentication required to create documents",
        };
        ToolError::forbidden(message).into()
    })
}

/// The actions that file a document in a drive. Check them before the
/// document exists, because the two commit separately.
async fn filing(
    ctx: &RequestContext,
    drive: &DocumentKey,
    file: (&str, &str, &str),
    folder: Option<&str>,
) -> Result<Vec<Action>> {
    let pages = ctx.drive_pages(drive).await?;
    let pages = pages.with_context(|| Fault::not_found(&drive.document_id))?;
    let (id, name, model) = file;
    // Only these nodes, because the drive can have many others.
    let layout = pages.layout(&[id], folder).await?;
    if let Some(id) = folder {
        ensure!(
            layout
                .folders()
                .get(id)
                .is_some_and(|node| node.kind == Kind::Folder),
            ToolError::not_found(format!("Folder not found: {id}"))
        );
    }
    let actions = layout.attach(id, name, model, folder)?;
    ensure!(
        actions
            .iter()
            .all(|action| ctx.can_change(&drive.document_id, &action.kind)),
        ToolError::forbidden(format!(
            "Forbidden: you may not write to {}",
            drive.document_id
        ))
    );
    Ok(actions)
}

pub(crate) async fn create(ctx: &RequestContext, args: &Value) -> Result<Value> {
    let ty = args["documentType"].as_str().unwrap_or_default();
    schema::latest(ctx.models(), ty)?;
    let name = args["name"].as_str().unwrap_or_default();
    let folder = args["parentFolder"].as_str();
    let drive = if let Some(id) = args["driveId"].as_str() {
        let key = DocumentKey::main(id);
        let doc = ctx.outline(&key).await;
        let doc = doc.map_err(|error| refused(ctx, &key, error))?;
        ensure!(is_drive(&doc.header.document_type), not_a_drive(&doc));
        filing(ctx, &doc.key(), ("new", "new", ty), folder).await?;
        ensure!(
            doc.state["auth"]["version"].as_u64().unwrap_or(0) == 0,
            Fault::SIGNED_ACTION_REQUIRED
        );
        Some(doc.key())
    } else {
        ensure!(
            folder.is_none(),
            ToolError::invalid("parentFolder needs driveId to name a drive")
        );
        None
    };
    let creation = Creation {
        name: name.into(),
        ..Default::default()
    };
    let doc = new_document(ctx, ty, creation).await?;
    let id = &doc.header.id;
    let mut result = json!({"documentId":id,"documentType":ty,"revision":doc.revisions,"name":views::summary(&doc)["name"]});
    if let Some(key) = drive {
        // Name the document, so that an interrupted filing can be retried
        // without a second one.
        let filed = async {
            let actions = filing(ctx, &key, (id, name, ty), folder).await?;
            let job = ctx.submit(&key, actions).await?.readable().await?;
            job.ensure_applied()
        };
        filed.await.map_err(|error| {
            let mut error = ToolError::of(&error);
            error.message = format!(
                "Document {id} was created, but drive {} did not file it: {}",
                key.document_id, error.message
            );
            error
        })?;
        result["driveId"] = json!(key.document_id)
    }
    Ok(result)
}

fn validate(model: &Model, input: &Value, options: &Options) -> Result<(Action, String)> {
    let named = input["type"].as_str().unwrap_or_default();
    ensure!(
        !LIFECYCLE.contains(&named),
        ToolError::forbidden(
            "document lifecycle actions are refused; use createDocument or deleteDocument"
        )
    );
    ensure!(
        input.as_object().is_some_and(|o| o
            .keys()
            .all(|k| matches!(k.as_str(), "scope" | "type" | "input"))),
        "unexpected action property"
    );
    let ty = input["type"].as_str().context("missing action type")?;
    let value = input
        .get("input")
        .filter(|v| !v.is_null())
        .cloned()
        .unwrap_or_else(|| json!({}));
    let scope = input
        .get("scope")
        .map(|v| v.as_str().context("invalid scope"))
        .transpose()?;
    let (kind, default) = if let Some((_, op)) = schema::resolve(model, ty) {
        (
            op["actionType"].as_str().context("missing action type")?,
            op["scope"].as_str().context("missing action scope")?,
        )
    } else {
        let (default, _) = schema::base(ty).context("unknown action type")?;
        (ty, default)
    };
    let allowed = options.allowed_action_types.as_ref();
    ensure!(
        allowed.is_none_or(|allow| allow.contains(kind)),
        ToolError::forbidden(format!(
            "not an allowed action type (allowed: {})",
            allowed
                .into_iter()
                .flatten()
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        ))
    );
    let scope = scope.unwrap_or(default);
    ensure!(
        matches!(scope, "global" | "local")
            || (scope == "header" && kind == "SET_PREFERRED_EDITOR"),
        "invalid action scope"
    );
    if model.operation(kind).is_some() {
        model.validate_input(scope, kind, &value)?
    } else {
        match kind {
            "SET_NAME" => ensure!(
                scope == "global" && value["name"].is_string(),
                "invalid SET_NAME input"
            ),
            "SET_PREFERRED_EDITOR" => ensure!(
                scope == "header"
                    && value
                        .get("preferredEditor")
                        .is_some_and(|v| v.is_null() || v.is_string()),
                "invalid preferred editor"
            ),
            "UNDO" | "REDO" => ensure!(
                match value.get("count") {
                    None | Some(Value::Null) => value.is_object(),
                    Some(count) => count.as_u64().is_some_and(|n| (1..=256).contains(&n)),
                },
                "count must be a whole number from 1 to 256"
            ),
            "NOOP" => ensure!(value.is_object(), "invalid base action input"),
            _ => bail!("unsupported action {kind}"),
        }
    }
    Ok((Action::scoped(scope, kind, value), scope.to_string()))
}

pub(crate) async fn add(
    ctx: &RequestContext,
    key: &DocumentKey,
    args: &Value,
    options: &Options,
) -> Result<Value> {
    let document = read(ctx, key).await?;
    let key = document.key();
    let ty = &document.header.document_type;
    let model = ctx
        .models()
        .get(ty, document.version())
        .with_context(|| Fault::MODEL_UNAVAILABLE.because(ty))?;
    let inputs = args["actions"].as_array().context("expected actions")?;
    ensure!(
        (1..=256).contains(&inputs.len()),
        ToolError::invalid("expected 1 to 256 actions")
    );
    let mut failures = vec![];
    let mut actions = vec![];
    let mut results = vec![];
    let (own, given, allowed) = (model.clone(), inputs.clone(), options.clone());
    let checked = ctx.compute(move || {
        let inputs = given.iter();
        let checked = inputs.map(|input| validate(&own, input, &allowed));
        Ok(checked.collect::<Vec<_>>())
    });
    let checked = checked.await?;
    for (index, (input, checked)) in inputs.iter().zip(checked).enumerate() {
        match checked {
            Ok((action, scope)) => {
                results.push(json!({"index":index,"type":action.kind,"scope":scope}));
                actions.push(action)
            }
            Err(error) => {
                let own = error.downcast_ref::<ToolError>();
                failures.push(Failure {
                    index,
                    kind: input["type"].as_str().unwrap_or_default().into(),
                    code: own.map_or(Code::InvalidAction, |e| e.code),
                    error: error.to_string(),
                })
            }
        }
    }
    if !failures.is_empty() {
        return Err(ToolError::batch(failures, &schema::action_types(model)).into());
    }
    let retracts = |a: &Action| matches!(a.kind.as_str(), "UNDO" | "REDO");
    let expanded = if actions.iter().any(retracts) {
        let expanded = ctx.expand_retractions(&key, actions).await;
        // Without a fault, it is about the history: there is nothing to undo.
        expanded.map_err(|error| match error.downcast_ref::<&'static str>() {
            Some(reason) if Fault::of(&error).is_none() => ToolError::invalid(*reason).into(),
            _ => error,
        })?
    } else {
        actions.into_iter().map(|a| vec![a]).collect()
    };
    if refuse(ctx, &key, &expanded, &mut results) {
        return Ok(
            json!({"documentId":key.document_id,"revision":document.revisions,"success":false,"results":results}),
        );
    }
    let op_counts = expanded.iter().map(Vec::len).collect::<Vec<_>>();
    let handle = ctx
        .submit(&key, expanded.into_iter().flatten().collect())
        .await?;
    let job = handle.readable().await?;
    let outcome = job.result.context("submission failed")?;
    let mut at = 0;
    let mut success = true;
    for (result, count) in results.iter_mut().zip(op_counts) {
        for op in outcome
            .operations
            .get(at..at + count)
            .context("incomplete operation receipt")?
        {
            result["operationIndex"] = json!(op.index);
            match outcome.outcomes.get(&op.id) {
                Some(Outcome::Applied) => (),
                Some(Outcome::Denied { reason }) => {
                    result["error"] = json!({"kind":"denied","message":reason})
                }
                Some(Outcome::ReducerError {
                    message,
                    name,
                    code,
                }) => {
                    result["error"] = json!({"kind":"reducer-error","message":message});
                    if let Some(name) = name {
                        result["error"]["name"] = json!(name)
                    }
                    if let Some(code) = code {
                        result["error"]["code"] = json!(code)
                    }
                }
                None => result["error"] = json!({"kind":"not-applied","message":"missing receipt"}),
            }
        }
        at += count;
        success &= result["error"].is_null();
    }
    let doc = ctx.require(&key).await?;
    Ok(
        json!({"documentId":key.document_id,"revision":doc.revisions,"success":success,"results":results}),
    )
}

/// Mark the actions that the permissions of the server refuse. TypeScript
/// reports them in the results, because the batch itself was valid.
fn refuse(
    ctx: &RequestContext,
    key: &DocumentKey,
    actions: &[Vec<Action>],
    results: &mut [Value],
) -> bool {
    let reason = |group: &Vec<Action>| {
        let denied = |a: &&Action| !ctx.can_change(&key.document_id, &a.kind);
        let action = group.iter().find(denied)?;
        Some(format!("Forbidden: you may not execute {}", action.kind))
    };
    let reasons: Vec<_> = actions.iter().map(reason).collect();
    let Some(first) = reasons.iter().flatten().next() else {
        return false;
    };
    for (result, reason) in results.iter_mut().zip(&reasons) {
        result["error"] = match reason {
            Some(reason) => json!({"kind":"denied","message":reason}),
            None => json!({"kind":"not-applied","message":
                format!("The batch was refused, so nothing in it was written: {first}")}),
        };
    }
    true
}
