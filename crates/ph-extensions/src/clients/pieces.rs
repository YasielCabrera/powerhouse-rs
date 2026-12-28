//! The Reactor of a workflow piece: what it may call, and the errors that its
//! code compares by their names. Both are as in TypeScript.
use super::action;
use crate::{Result, Value, json};
use anyhow::Context;
use ph_api::{FailedJob, Kept, Refusal, RequestContext};
use ph_drive::document_drive;
use ph_sdk::{
    Action, DocumentKey,
    reactor::{Unanswered, is_outage},
};
use ph_wire::Fault;
use std::{borrow::Cow, fmt};

const ACCESS_DENIED: &str = "ReactorAccessDeniedError";
const ACTIONS_FAILED: &str = "ReactorActionsFailedError";
const JOB_FAILED: &str = "ReactorJobFailedError";
const JOB_PENDING: &str = "ReactorJobPendingError";
const MODEL_UNAVAILABLE: &str = "DocumentModelUnavailableError";
/// Set in the arguments of each call of a piece.
pub(super) const OUTCOMES: &str = "outcomes";
/// The job of the write that a read belongs to.
const AFTER: &str = "after";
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
    pub name: Cow<'static, str>,
    message: String,
}
impl ReactorError {
    /// Another try could write the same again.
    fn pending(created: &[String], message: impl fmt::Display) -> Self {
        Self {
            name: JOB_PENDING.into(),
            message: after_creation(created, message),
        }
    }
    fn denied(message: impl Into<String>) -> Self {
        Self {
            name: ACCESS_DENIED.into(),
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
/// The author has to learn about a document that a failed call made.
fn after_creation(created: &[String], message: impl fmt::Display) -> String {
    match created {
        [] => message.to_string(),
        ids => format!("Document {} was created, but: {message}", ids.join(", ")),
    }
}

pub(crate) async fn service(
    ctx: &RequestContext,
    op: &str,
    args: &mut Value,
    write: bool,
) -> Result<Value> {
    let fields = args.as_object_mut().context("missing arguments")?;
    fields.insert(OUTCOMES.into(), json!(true));
    check(op, args)?;
    match answer(ctx, op, args, write).await {
        Ok(value) => Ok(value),
        Err(error) => Err(named(ctx, op, args, error).await),
    }
}
async fn answer(ctx: &RequestContext, op: &str, args: &Value, write: bool) -> Result<Value> {
    if op.starts_with("drive.") {
        only_drive(ctx, args).await?;
    }
    super::service(ctx, &json!(op), args, write).await
}
/// The error of a call if its run could not note the documents of the answer.
/// The piece may not get the answer then.
pub(crate) fn unnoted(
    op: &str,
    args: &Value,
    done: &Result<Value>,
    error: anyhow::Error,
) -> anyhow::Error {
    if let Err(done) = done
        && let Some(known) = done.downcast_ref::<ReactorError>()
        && known.name == JOB_PENDING
    {
        // It says already what the author has to look for, such as a job.
        return error.context(ReactorError::pending(&[], &known.message));
    }
    let (wrote, created) = match done {
        Ok(value) => (WRITES.contains(&op), created_by(op, value)),
        Err(error) => {
            let kept = error.downcast_ref::<Kept>();
            let created = kept.map(|kept| kept.created.clone());
            (kept.is_some(), created.unwrap_or_default())
        }
    };
    if !wrote && args[AFTER].is_null() {
        return error;
    }
    let reason =
        "The server accepted the change, but it could not note in the run which documents have it";
    let pending = ReactorError::pending(&created, reason);
    error.context(pending)
}
/// The document that this answer of a call is about, if the call made it.
fn created_by(op: &str, answer: &Value) -> Vec<String> {
    let id = answer["documentId"].as_str().map(str::to_owned);
    let created = id.filter(|_| matches!(op, "create" | "drive.addFile"));
    Vec::from_iter(created)
}
/// The error of a call whose answer does not fit in one message, if it belongs
/// to a write. None for a plain read.
pub(crate) fn oversized(op: &str, args: &Value, answer: &Value) -> Option<ReactorError> {
    let message = if let Some(id) = args[AFTER].as_str() {
        format!("Reactor job {id} is done, but the answer about it is too large for one message")
    } else if WRITES.contains(&op) {
        "The server accepted the change, but its answer is too large for one message".to_owned()
    } else {
        return None;
    };
    Some(ReactorError::pending(&created_by(op, answer), message))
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
    let kept = error.downcast_ref::<Kept>();
    let created = kept.map(|kept| kept.created.as_slice()).unwrap_or_default();
    let job = kept.and_then(|kept| kept.job.as_ref());
    let unanswered = error.downcast_ref::<Unanswered>();
    let lost = is_outage(&error);
    let pending = if is(&[Fault::JOB_TIMEOUT]) {
        Some(format!("{}; its actions may yet be written", text()))
    } else if let Some(Unanswered { job: id }) = unanswered {
        Some(format!(
            "The server lost its store before it knew whether the store has Reactor job {id}; its actions may or may not have been written"
        ))
    } else if let Some(id) = job {
        let reason = if lost {
            "the server lost its store before it knew the end"
        } else if is(&[Fault::UNAUTHENTICATED, Fault::TRUST_UNAVAILABLE]) {
            "the server could not check the sign-in of the run after that"
        } else {
            "the server does not know it any more, as after a restart"
        };
        Some(format!(
            "Reactor job {id} was accepted, but {reason}; its actions may or may not have been written"
        ))
    } else if lost && !created.is_empty() {
        let text = "the server lost its store before it could give the document its place";
        Some(text.into())
    } else if let Some(id) = args[AFTER].as_str()
        && (lost
            || is(&[
                Fault::CONSISTENCY_TIMEOUT,
                Fault::REACTOR_BUSY,
                Fault::TRUST_UNAVAILABLE,
                Fault::UNAUTHENTICATED,
            ]))
    {
        Some(format!(
            "Reactor job {id} is done, but the server could not read the document after it"
        ))
    } else {
        None
    };
    if let Some(message) = pending {
        let pending = ReactorError::pending(created, message);
        return error.context(pending);
    }
    let (name, message) = if is(&[
        Fault::FORBIDDEN,
        Fault::UNAUTHENTICATED,
        Fault::ACTION_DENIED,
        Fault::SIGNED_ACTION_REQUIRED,
    ]) {
        let denied = denied(ctx, op, args).await;
        (ACCESS_DENIED.into(), denied.unwrap_or_else(text))
    } else if is(&[Fault::MODEL_UNAVAILABLE]) || error.is::<ph_sdk::reactor::ModelUnavailable>() {
        let kind = args["type"].as_str().or(args["model"].as_str());
        let message = kind.map_or_else(text, |kind| {
            format!("No document model for \"{kind}\" is available to this piece")
        });
        (MODEL_UNAVAILABLE.into(), message)
    } else if is(&[Fault::REDUCER]) {
        let message = format!("An action failed: {}", text());
        (ACTIONS_FAILED.into(), message)
    } else if let Some(FailedJob { id, .. }) = error.downcast_ref() {
        let message = format!("Reactor job {id} failed: {}", text());
        (JOB_FAILED.into(), message)
    } else if created.is_empty() {
        return error;
    } else {
        let refusal = Refusal::of(&error);
        (refusal.code().to_owned().into(), refusal.to_string())
    };
    let message = after_creation(created, message);
    error.context(ReactorError { name, message })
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
    use ph_store::StoreError;

    fn context() -> Result<RequestContext> {
        let reactor = Reactor::memory(ph_examples::registry()?)?;
        Ok(Host::open(reactor).request(Identity::default()))
    }
    fn outage() -> anyhow::Error {
        StoreError::Backend("connection reset".into()).into()
    }
    fn name(error: &anyhow::Error) -> Option<&str> {
        let error = error.downcast_ref::<ReactorError>()?;
        Some(&error.name)
    }

    #[tokio::test]
    async fn only_a_read_after_a_write_hides_the_end_of_a_write() -> Result<()> {
        let ctx = context()?;
        let after = json!({"id":"a","after":"job"});
        let plain = json!({"id":"a"});
        for op in ["get", "drive.get"] {
            let error = named(&ctx, op, &after, outage()).await;
            assert_eq!(name(&error), Some(JOB_PENDING), "{op}");
            // Its run fails to note the documents for the same reason.
            let text = error.to_string();
            let error = unnoted(op, &after, &Err(error), outage());
            assert_eq!(name(&error), Some(JOB_PENDING), "{op}");
            assert_eq!(error.to_string(), text, "{op}");
            let error = named(&ctx, op, &plain, outage()).await;
            assert_eq!(name(&error), None, "{op}");
            let error = unnoted(op, &plain, &Ok(json!({})), outage());
            assert_eq!(name(&error), None, "{op}");
        }
        // Nobody took this write.
        let error = named(&ctx, "execute", &plain, outage()).await;
        assert_eq!(name(&error), None);
        let done = Ok(json!({"documentId":"new"}));
        let error = unnoted("execute", &plain, &done, outage());
        assert_eq!(name(&error), Some(JOB_PENDING));
        assert!(!error.to_string().contains("was created"), "{error}");
        let error = unnoted("create", &plain, &done, outage());
        assert_eq!(name(&error), Some(JOB_PENDING));
        assert!(
            error.to_string().starts_with("Document new was created"),
            "{error}"
        );
        let large = |op: &str, args: &Value| {
            let error = oversized(op, args, &json!({"documentId":"new"}))?;
            Some((error.name == JOB_PENDING, error.to_string()))
        };
        assert_eq!(large("get", &plain), None);
        let (pending, text) = large("get", &after).context("a read after a write")?;
        assert!(
            pending && text.starts_with("Reactor job job is done"),
            "{text}"
        );
        let (pending, text) = large("create", &plain).context("a write")?;
        assert!(
            pending && text.starts_with("Document new was created"),
            "{text}"
        );
        // Another try could get a new sign-in.
        let ended = || Fault::UNAUTHENTICATED.into();
        let error = named(&ctx, "execute", &plain, Kept::with_job(ended(), "job")).await;
        assert_eq!(name(&error), Some(JOB_PENDING));
        let error = named(&ctx, "execute", &plain, ended()).await;
        assert_eq!(name(&error), Some(ACCESS_DENIED));
        Ok(())
    }

    #[tokio::test]
    async fn each_error_names_the_document_that_exists_now() -> Result<()> {
        let ctx = context()?;
        for (error, kind) in [
            (Fault::FORBIDDEN.into(), ACCESS_DENIED),
            (Fault::REDUCER.because("full").into(), ACTIONS_FAILED),
            (outage(), JOB_PENDING),
            (
                Fault::BAD_USER_INPUT.because("long").into(),
                "BAD_USER_INPUT",
            ),
        ] {
            let error = Kept::with_created(error, &["new".to_owned()]);
            let error = named(&ctx, "create", &json!({}), error).await;
            assert_eq!(name(&error), Some(kind));
            let text = error.to_string();
            assert!(
                text.starts_with("Document new was created, but: "),
                "{text}"
            );
        }
        Ok(())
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
            assert_eq!(name(&error), Some(ACCESS_DENIED));
            let text = format!("{op} is not available to workflow pieces");
            assert_eq!(error.to_string(), text);
        }
        Ok(())
    }
}
