use crate::Job;
use serde_json::{Value, json};

/// TypeScript client JobInfo. Keep operation payloads and transport signatures private.
pub fn job_info(info: &Job) -> Value {
    let mut value = json!({"id":info.id,"documentId":info.document_id,"status":info.status,
        "createdAtUtcIso":info.created_at,"consistencyToken":info.consistency_token,"meta":info.meta});
    if let Some(date) = &info.completed_at {
        value["completedAtUtcIso"] = json!(date);
    }
    if let Some(error) = &info.error {
        value["error"] = json!({"name":info.error_name,"message":error,"stack":""});
    }
    if let Some(result) = &info.result {
        let actions = result
            .operations
            .iter()
            .map(|op| {
                let mut outcome = json!(result.outcomes.get(&op.id));
                if outcome.is_null() {
                    outcome = json!({"kind":"applied"});
                }
                outcome["actionId"] = json!(op.action.id);
                outcome["scope"] = json!(op.action.scope);
                outcome["index"] = json!(op.index);
                outcome
            })
            .collect::<Vec<_>>();
        if result.operations.iter().any(|op| {
            op.action.kind == "DELETE_DOCUMENT" && op.error.is_none() && op.denied_reason.is_none()
        }) {
            value["deletedDocument"] = json!(true);
        }
        value["result"] =
            json!({"allApplied":actions.iter().all(|a|a["kind"]=="applied"),"actions":actions});
    }
    value
}

/// The GraphQL schema names time and error fields differently from the client.
pub fn graphql_job(info: &Job) -> Value {
    let mut response = json!(info);
    response["result"] = job_info(info)["result"].take();
    response
}
