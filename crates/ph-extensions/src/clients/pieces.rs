//! The Reactor of a workflow piece: what it may call, and the errors that its
//! code compares by their names. Both are as in TypeScript.
use super::action;
use crate::{Result, Value, json};
use anyhow::Context;
use ph_api::{FailedJob, Refusal, RequestContext};
use ph_drive::document_drive;
use ph_sdk::{Action, DocumentKey};
use ph_wire::Fault;
use std::fmt;

const ACCESS_DENIED: &str = "ReactorAccessDeniedError";
const ACTIONS_FAILED: &str = "ReactorActionsFailedError";
const JOB_FAILED: &str = "ReactorJobFailedError";
const JOB_PENDING: &str = "ReactorJobPendingError";
const MODEL_UNAVAILABLE: &str = "DocumentModelUnavailableError";
/// Set in the arguments of each call of a piece.
pub(super) const OUTCOMES: &str = "outcomes";
const READS: [&str; 11] = [
    "describeModels",
    "draft",
    "drive.get",
    "drive.list",
    "find",
    "get",
    "getOperations",
    "invokeModel",
    "modulePage",
    "queryIndex",
    "relationships",
];
const WRITES: [&str; 5] = [
    "create",
    "delete",
    "drive.addFile",
    "drive.addFolder",
    "execute",
];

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
    args: &mut Value,
    write: bool,
) -> Result<Value> {
    let fields = args.as_object_mut().context("missing arguments")?;
    fields.insert(OUTCOMES.into(), json!(true));
    check(op, args)?;
    if op.starts_with("drive.") {
        only_drive(ctx, args).await?;
    }
    let done = super::service(ctx, &json!(op), args, write).await;
    match done {
        Ok(value) => Ok(value),
        Err(error) => Err(named(ctx, op, args, error).await),
    }
}
/// A piece changes documents only with the operations of their models.
fn check(op: &str, args: &Value) -> Result<(), ReactorError> {
    if !READS.contains(&op) && !WRITES.contains(&op) {
        let text = format!("{op} is not available to workflow pieces");
        return Err(ReactorError::denied(text));
    }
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
async fn only_drive(ctx: &RequestContext, args: &Value) -> Result<()> {
    let Some(document) = ctx.get_outline(&super::key(args)?).await? else {
        return Ok(());
    };
    let header = document.header;
    let kind = header.document_type.as_str();
    if !matches!(kind, ph_drive::DRIVE | document_drive::ID) {
        let text = format!("Document {} is a {kind}, not a drive", header.id);
        return Err(ReactorError::denied(text).into());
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
    let message = match created(ctx, args).await.filter(|_| name != ACCESS_DENIED) {
        Some(id) => format!("Document {id} was created, but: {message}"),
        None => message,
    };
    ReactorError { name, message }.into()
}
/// The document of a call that wanted to create it, if it exists now.
async fn created<'a>(ctx: &RequestContext, args: &'a Value) -> Option<&'a str> {
    let header = &args["document"]["header"];
    let id = header["id"].as_str()?;
    let key = DocumentKey::new(id, header["branch"].as_str().unwrap_or("main"));
    ctx.get_outline(&key).await.ok()?.map(|_| id)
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
        "drive.addFile" | "drive.addFolder" => return denied_in_drive(ctx, args).await,
        _ => return None,
    };
    let key = DocumentKey::new(id, args["branch"].as_str().unwrap_or("main"));
    let denied = ctx.denied_actions(&key, &actions).await.ok()?;
    let denied: Vec<_> = denied
        .into_iter()
        .map(|(n, reason)| (n, actions[n].kind.as_str(), reason))
        .collect();
    (!denied.is_empty()).then(|| denial(id, &denied))
}
/// As in TypeScript, a new node counts as one action, although the drive can
/// need several for it.
async fn denied_in_drive(ctx: &RequestContext, args: &Value) -> Option<String> {
    let drive = ctx.drive_pages(&super::key(args).ok()?).await.ok()??;
    let parent = args["parent"].as_str();
    let layout = drive.layout(&[], None).await.ok()?;
    let header = &args["document"]["header"];
    let changes = match header["id"].as_str() {
        Some(id) => {
            let kind = header["documentType"].as_str()?;
            let name = header["name"].as_str().unwrap_or_default();
            layout.attach(id, name, kind, parent).ok()?
        }
        None => vec![layout.mkdir("", args["name"].as_str()?, parent)],
    };
    let key = drive.key();
    let denied = ctx.denied_actions(&key, &changes).await.ok()?;
    let (_, reason) = denied.into_iter().next()?;
    let kind = changes.last()?.kind.as_str();
    Some(denial(&key.document_id, &[(0, kind, reason)]))
}
fn denial(id: &str, denied: &[(usize, &str, String)]) -> String {
    let what = denied
        .iter()
        .map(|(_, kind, reason)| format!("{kind} ({reason})"));
    let what = what.collect::<Vec<_>>().join(", ");
    let indexes = denied.iter().map(|(n, ..)| n.to_string());
    let indexes = indexes.collect::<Vec<_>>().join(",");
    format!(
        "The run user may not apply {what} to document {id}; denied action indexes: [{indexes}]"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use ph_api::{Host, Identity};
    use ph_sdk::Reactor;

    fn context() -> Result<RequestContext> {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        Ok(Host::open(reactor).request(Identity::default()))
    }

    #[tokio::test]
    async fn a_piece_has_only_the_calls_of_its_client() -> Result<()> {
        let ctx = context()?;
        for op in [
            "rename",
            "upgrade",
            "batch",
            "undo",
            "drive.remove",
            "taken",
        ] {
            let error = service(&ctx, op, &mut json!({"id":"a"}), true).await;
            let error = error.err().context("an open call")?;
            let error = error.downcast::<ReactorError>()?;
            assert_eq!(error.name, ACCESS_DENIED);
            let text = format!("{op} is not available to workflow pieces");
            assert_eq!(error.to_string(), text);
        }
        Ok(())
    }
}
