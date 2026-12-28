//! The Reactor of a workflow piece: what it may not write, and the errors that
//! its code compares by their names. Both are as in TypeScript.
use super::action;
use crate::{Result, Value, json};
use ph_api::{FailedJob, Refusal, RequestContext};
use ph_sdk::{Action, DocumentKey};
use ph_wire::Fault;
use std::fmt;

const ACCESS_DENIED: &str = "ReactorAccessDeniedError";
const ACTIONS_FAILED: &str = "ReactorActionsFailedError";
const JOB_FAILED: &str = "ReactorJobFailedError";
const JOB_PENDING: &str = "ReactorJobPendingError";
const MODEL_UNAVAILABLE: &str = "DocumentModelUnavailableError";

#[derive(Debug)]
pub(crate) struct ReactorError {
    pub name: &'static str,
    message: String,
}
impl ReactorError {
    fn denied(message: impl Into<String>) -> Self {
        Self {
            name: ACCESS_DENIED,
            message: message.into(),
        }
    }
}
impl fmt::Display for ReactorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for ReactorError {}

pub(crate) async fn service(
    ctx: &RequestContext,
    op: &str,
    args: &Value,
    write: bool,
) -> Result<Value> {
    check(op, args)?;
    let done = super::service(ctx, &json!(op), args, write).await;
    match done {
        Ok(value) => Ok(value),
        Err(error) => Err(named(ctx, op, args, error).await),
    }
}
/// A piece changes documents only with the operations of their models.
fn check(op: &str, args: &Value) -> Result<(), ReactorError> {
    if op == "delete" && args["propagate"] == "cascade" {
        return Err(ReactorError::denied(
            "Cascade delete is not offered to pieces",
        ));
    }
    if op != "execute" {
        return Ok(());
    }
    for item in args["actions"].as_array().into_iter().flatten() {
        let kind = item["type"].as_str().unwrap_or_default();
        if !item["context"]["signer"].is_null() {
            return Err(ReactorError::denied(format!(
                "Action {kind} carries a signer; the host signs every action"
            )));
        }
        if Action::new(kind, Value::Null).target_field().is_some() {
            return Err(ReactorError::denied(format!(
                "{kind} is a document lifecycle action, which pieces may not execute"
            )));
        }
    }
    Ok(())
}
async fn named(
    ctx: &RequestContext,
    op: &str,
    args: &Value,
    error: anyhow::Error,
) -> anyhow::Error {
    let is = |kinds: &[Fault]| kinds.iter().any(|kind| kind.caused(&error));
    let text = || Refusal::of(&error).to_string();
    let (name, message) = if is(&[
        Fault::FORBIDDEN,
        Fault::UNAUTHENTICATED,
        Fault::ACTION_DENIED,
        Fault::SIGNED_ACTION_REQUIRED,
    ]) {
        let denied = denied(ctx, op, args).await;
        (ACCESS_DENIED, denied.unwrap_or_else(text))
    } else if is(&[Fault::MODEL_UNAVAILABLE]) || error.is::<ph_sdk::reactor::ModelUnavailable>() {
        let kind = args["type"].as_str().or(args["model"].as_str());
        let message = kind.map_or_else(text, |kind| {
            format!("No document model for \"{kind}\" is available to this piece")
        });
        (MODEL_UNAVAILABLE, message)
    } else if is(&[Fault::JOB_TIMEOUT]) {
        let message = format!("{}; its actions may yet be written", text());
        (JOB_PENDING, message)
    } else if is(&[Fault::REDUCER]) {
        (ACTIONS_FAILED, format!("An action failed: {}", text()))
    } else if let Some(FailedJob { id, .. }) = error.downcast_ref() {
        (JOB_FAILED, format!("Reactor job {id} failed: {}", text()))
    } else {
        return error;
    };
    ReactorError { name, message }.into()
}
/// Which actions of a write its caller may not apply. A piece reads the numbers
/// at the end with `deniedActionIndexes`.
async fn denied(ctx: &RequestContext, op: &str, args: &Value) -> Option<String> {
    let (id, actions) = match op {
        "execute" => {
            let actions = args["actions"].as_array()?.iter().map(action);
            (args["id"].as_str()?, actions.collect::<Result<_>>().ok()?)
        }
        "delete" => {
            let id = args["ids"][0].as_str()?;
            let input = json!({"documentId":id});
            let delete = Action::scoped("document", "DELETE_DOCUMENT", input);
            (id, vec![delete])
        }
        _ => return None,
    };
    let key = DocumentKey::new(id, args["branch"].as_str().unwrap_or("main"));
    let denied = ctx.denied_actions(&key, &actions).await.ok()?;
    let what = denied
        .iter()
        .map(|(n, reason)| format!("{} ({reason})", actions[*n].kind));
    let what = what.collect::<Vec<_>>().join(", ");
    let indexes = denied.iter().map(|(n, _)| n.to_string());
    let indexes = indexes.collect::<Vec<_>>().join(",");
    (!denied.is_empty()).then(|| {
        format!(
            "The run user may not apply {what} to document {id}; denied action indexes: [{indexes}]"
        )
    })
}
