//! What a store cannot keep. New writes are checked at admission. A job that
//! the store refuses later fails, because it would be refused each time.
use crate::Action;
use anyhow::Result;
use ph_store::{MAX_JSON_DEPTH, StoreError};
use ph_wire::{AUTH, DOCUMENT, Fault, validate_name};
use serde_json::Value;

/// The job, its result, the list of operations, the operation and the action
/// are around the input of an action when its job is done.
const AROUND: u8 = 5;
/// Whether the store failed in a way that can go away. Every other error comes
/// again in the same way, so nothing may wait for it.
pub fn is_outage(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<StoreError>()
        .is_some_and(StoreError::is_temporary)
}
/// Whether everything has to wait: for the store, or for a faster host.
pub(crate) fn is_passing(error: &anyhow::Error) -> bool {
    is_outage(error) || Fault::REACTOR_BUSY.caused(error)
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
        _ => error,
    }
}

/// Refuse a new write that no job could store. Accepted history does not come
/// here and stays readable.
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
    }
    for (field, group) in groups(action) {
        if validate_name(group).is_err() {
            return refuse(&field, "must be the ID of a group");
        }
    }
    Ok(())
}

/// The groups that a replay of this action reads, and their fields. The policy
/// itself reports a group that is empty or no text.
fn groups(action: &Action) -> Vec<(String, &str)> {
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
