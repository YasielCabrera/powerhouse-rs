//! What a store cannot keep. New writes are checked at admission. A job that
//! the store refuses later fails, because it would be refused each time.
use crate::{Action, DocumentKey, Operation, Reactor};
use anyhow::{Result, ensure};
use ph_store::{MAX_JSON_DEPTH, Space, StoreError};
use ph_wire::{AUTH, DOCUMENT, Fault, is_operation_time, validate_name};
use serde_json::Value;

/// The job, its result, the list of operations, the operation and the action
/// are around the input of an action when its job is done. The stored receipt
/// leaves the operations out, but the limit stays: peers and earlier versions
/// store them there, and all must accept the same history.
const AROUND: u8 = 5;
/// The longest path of a field in an error.
const LONGEST: usize = 200;

/// Whether the store, or the computer of a model, failed in a way that can go
/// away. Every other error comes again in the same way, so nothing may wait for
/// it.
pub fn is_outage(error: &anyhow::Error) -> bool {
    let store = error.downcast_ref::<StoreError>();
    store.is_some_and(StoreError::is_temporary) || crate::distant::is_away(error)
}
/// Whether everything has to wait: for the store, or for a faster host.
pub(crate) fn is_passing(error: &anyhow::Error) -> bool {
    is_outage(error) || Fault::REACTOR_BUSY.caused(error)
}
/// Whether the same work can succeed soon, and nobody has to act first.
pub(crate) fn is_short(error: &anyhow::Error) -> bool {
    let store = error.downcast_ref::<StoreError>();
    let store = store.is_some_and(|error| {
        matches!(
            error,
            StoreError::Backend(_) | StoreError::Unwritten(_) | StoreError::Conflict(_)
        )
    });
    store || crate::distant::is_away(error) || Fault::REACTOR_BUSY.caused(error)
}
/// Whether the store can have the commit that failed like this.
pub(crate) fn is_unknown(error: &anyhow::Error) -> bool {
    matches!(error.downcast_ref(), Some(StoreError::Backend(_)))
}
/// Whether the disk of the store is full, and the store has nothing of the
/// commit that failed like this.
pub(crate) fn has_no_room(error: &anyhow::Error) -> bool {
    let store = error.downcast_ref::<StoreError>();
    store.is_some_and(|error| matches!(error, StoreError::Unwritten(_)) && error.is_full())
}
/// Whether the store failed or has no writer. The end of a job must then be
/// looked up later, because the job can have left its queue.
pub(crate) fn is_down(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref(),
        Some(StoreError::Backend(_) | StoreError::Unwritten(_) | StoreError::LeaseLost(_))
    )
}
/// Whether the store refused the data itself.
pub(crate) fn is_refused(error: &anyhow::Error) -> bool {
    error.is::<StoreError>() && !is_outage(error)
}
/// The error of a job that the store refused. The texts of the store name a
/// limit, and never the data.
pub(crate) fn failure(error: anyhow::Error) -> anyhow::Error {
    match error.downcast_ref() {
        Some(StoreError::Purged(id)) => Fault::purged(id).into(),
        Some(StoreError::Invalid(limit)) => Fault::WRITE_REFUSED.because(limit).into(),
        Some(StoreError::Damaged(_)) => Fault::RECORD_DAMAGED.into(),
        _ => error,
    }
}

/// Refuse an operation that a job with all of its operations could not store.
pub(crate) fn check_done(op: &Operation) -> Result<(), StoreError> {
    let mut values = [Some(&op.action.input), op.action.context.as_ref()]
        .into_iter()
        .flatten();
    if values.all(|value| ph_store::fits(value, AROUND)) {
        return Ok(());
    }
    Err(StoreError::Invalid(format!(
        "a record can have {MAX_JSON_DEPTH} levels of lists and objects"
    )))
}

impl Reactor {
    /// Refuse a new document when the store is nearly full. The other ones can
    /// still change, and an erasure can still make room.
    pub(crate) async fn check_space(&self, key: &DocumentKey, actions: &[Action]) -> Result<()> {
        let mut kinds = actions.iter().map(|action| action.kind.as_str());
        if !kinds.any(|kind| kind == "CREATE_DOCUMENT") {
            return Ok(());
        }
        let space = self.store().space();
        let Some(space) = space.filter(|space| space.is_over(Space::FULL)) else {
            return Ok(());
        };
        // It is no new one, or a peer sends its beginning again.
        if self.head(key).await?.1.is_some() {
            return Ok(());
        }
        let gigabytes = |bytes| bytes as f64 / 1e9;
        Err(Fault::STORE_FULL
            .because(format!(
                "this server takes no new documents, because its database has {:.1} of {:.0} GB. Its operator has to erase documents or give new ones another server",
                gigabytes(space.used),
                gigabytes(space.limit),
            ))
            .into())
    }
}

/// Refuse a new write that no job could store, or that no TypeScript peer
/// could. Accepted history does not come here and stays readable.
pub(crate) fn check_new(action: &Action) -> Result<()> {
    let kind = &action.kind;
    let refuse = |field: &str, problem: &str| -> Result<()> {
        Err(Fault::BAD_USER_INPUT
            .because(format!("{field} of {kind} {problem}"))
            .into())
    };
    if action.scope == DOCUMENT
        && matches!(
            kind.as_str(),
            "ADD_RELATIONSHIP" | "REMOVE_RELATIONSHIP" | "UPDATE_RELATIONSHIP"
        )
    {
        for name in ["sourceId", "targetId", "relationshipType"] {
            let value = action.input[name].as_str();
            if value.is_none_or(|text| validate_name(text).is_err()) {
                return refuse(&format!("input.{name}"), "must be a text of 1 to 512 bytes");
            }
        }
    }
    let mut times = vec![action.timestamp_utc_ms.as_str()];
    if action.scope == DOCUMENT && kind == "CREATE_DOCUMENT" {
        times.extend(action.input["signing"]["createdAtUtcIso"].as_str());
    }
    for time in times {
        ensure!(
            is_operation_time(time),
            Fault::INVALID_OPERATION_TIMESTAMP.because(format!(
                "\"{}\" is not a time for a new operation. Use UTC with a Z at the end, such as 2026-01-02T03:04:05.678Z",
                time.chars().take(LONGEST).collect::<String>()
            ))
        );
    }
    // The errors below name the type, which has a limit from here on.
    action.validate()?;
    for (name, value) in [
        ("input", Some(&action.input)),
        ("context", action.context.as_ref()),
    ] {
        let Some(value) = value else { continue };
        if !ph_store::fits(value, AROUND) {
            let most = MAX_JSON_DEPTH - AROUND;
            let problem = format!("has more than {most} levels of lists and objects");
            return refuse(name, &problem);
        }
        if let Some(path) = nul(value) {
            let mut field: String = name.chars().chain(path.chars()).take(LONGEST).collect();
            if field.len() < name.len() + path.len() {
                field.push('…');
            }
            return refuse(&field, "contains the character U+0000");
        }
    }
    for (field, group) in groups(action) {
        if validate_name(group).is_err() {
            return refuse(&field, "must be the ID of a group");
        }
    }
    Ok(())
}

/// Where a text or a key has the character. The caller checked the levels.
fn nul(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => text.contains('\0').then(String::new),
        Value::Array(items) => items
            .iter()
            .enumerate()
            .find_map(|(n, item)| Some(format!("[{n}]{}", nul(item)?))),
        Value::Object(fields) => fields.iter().find_map(|(key, value)| {
            let inner = if key.contains('\0') {
                String::new()
            } else {
                nul(value)?
            };
            let plain = |c: char| c.is_alphanumeric() || c == '_';
            Some(if key.chars().all(plain) {
                format!(".{key}{inner}")
            } else {
                format!("[{}]{inner}", Value::from(key.as_str()))
            })
        }),
        _ => None,
    }
}

/// The groups that a replay of this action reads, and their fields. The policy
/// itself reports a group that is empty or no text.
pub(crate) fn groups(action: &Action) -> Vec<(String, &str)> {
    let input = &action.input;
    let mut grants = vec![];
    match action.scope.as_str() {
        AUTH => {
            grants.push(("input.grant".to_owned(), &input["grant"]));
            grants.extend(listed("input", input));
        }
        DOCUMENT => {
            for state in ["initialState", "state"] {
                grants.extend(listed(&format!("input.{state}.auth"), &input[state][AUTH]));
            }
        }
        _ => {}
    }
    grants
        .into_iter()
        .filter_map(|(path, grant)| {
            let group = grant["principal"]["group"].as_str()?;
            (!group.is_empty()).then(|| (format!("{path}.principal.group"), group))
        })
        .collect()
}
fn listed<'a>(path: &str, auth: &'a Value) -> Vec<(String, &'a Value)> {
    let grants = auth["grants"].as_array().into_iter().flatten().enumerate();
    grants
        .map(|(n, grant)| (format!("{path}.grants[{n}]"), grant))
        .collect()
}
