use super::{Options, schema, views};
use anyhow::{Context, Result, bail, ensure};
use ph_api::RequestContext;
use ph_drive::{CHILD, DRIVE, Kind, metadata};
use ph_sdk::Fault;
use ph_sdk::{Action, Creation, DocumentKey, DriveLayout, Outcome, Relationship, model::Model};
use serde_json::{Value, json};

pub(crate) async fn create(ctx: &RequestContext, args: &Value) -> Result<Value> {
    let ty = args["documentType"]
        .as_str()
        .context("missing document type")?;
    let name = args["name"].as_str().unwrap_or_default();
    let parent = args["parentFolder"].as_str();
    let drive = if let Some(id) = args["driveId"].as_str() {
        let doc = ctx.require(&DocumentKey::main(id)).await?;
        ensure!(doc.header.document_type == DRIVE, "expected a drive");
        ensure!(
            ctx.can_change(&doc.header.id, "ADD_RELATIONSHIP"),
            Fault::FORBIDDEN
        );
        ensure!(
            doc.state["auth"]["version"] == 0,
            Fault::SIGNED_ACTION_REQUIRED
        );
        if let Some(folder) = parent {
            ensure!(
                DriveLayout::read(&doc)?
                    .folders()
                    .get(folder)
                    .is_some_and(|node| node.kind == Kind::Folder),
                "folder not found"
            );
        }
        Some(doc.key())
    } else {
        ensure!(parent.is_none(), "parentFolder requires a drive");
        None
    };
    let doc = ctx
        .create(
            ty,
            Creation {
                name: name.into(),
                ..Default::default()
            },
        )
        .await?;
    let mut result = json!({"documentId":doc.header.id,"documentType":ty,"revision":doc.revisions,"name":views::summary(&doc)["name"]});
    if let Some(key) = drive {
        let link = Relationship::new(&key, &doc.header.id, CHILD).metadata(metadata(ty, parent));
        // The two documents commit separately. Include the created id so an
        // interrupted link can be retried without creating a second document.
        ctx.execute(&key, vec![link.action("ADD_RELATIONSHIP")])
            .await
            .with_context(|| format!("document {} created, drive link failed", doc.header.id))?;
        result["driveId"] = json!(key.document_id)
    }
    Ok(result)
}

fn validate(model: &Model, input: &Value, options: &Options) -> Result<(Action, String)> {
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
    ensure!(
        options
            .allowed_action_types
            .as_ref()
            .is_none_or(|allow| allow.contains(kind)),
        "action type {kind} is disabled"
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
            "UNDO" | "REDO" | "NOOP" => ensure!(value.is_object(), "invalid base action input"),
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
    let document = ctx.require(key).await?;
    let key = document.key();
    let model = ctx
        .models()
        .get(&document.header.document_type, document.version())
        .context("model unavailable")?;
    let inputs = args["actions"].as_array().context("expected actions")?;
    ensure!((1..=256).contains(&inputs.len()), "expected 1–256 actions");
    let mut errors = vec![];
    let mut actions = vec![];
    let mut results = vec![];
    for (index, input) in inputs.iter().enumerate() {
        match validate(model, input, options) {
            Ok((action, scope)) => {
                results.push(json!({"index":index,"type":action.kind,"scope":scope}));
                actions.push(action)
            }
            Err(e) => {
                errors.push(json!({"index":index,"type":input["type"],"message":e.to_string()}))
            }
        }
    }
    ensure!(errors.is_empty(), "INVALID_ACTION {}", Value::Array(errors));
    let expanded = if actions
        .iter()
        .any(|a| matches!(a.kind.as_str(), "UNDO" | "REDO"))
    {
        ctx.expand_retractions(&key, actions).await?
    } else {
        actions.into_iter().map(|a| vec![a]).collect()
    };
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
