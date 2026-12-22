//! JSON driver for interop/policy-contract.mjs, also usable from another port.
use ph_policy::{
    Conditions, Groups, PolicyError, Request, Subject, apply_auth, evaluate, evaluate_condition,
    grant_problem, is_document_creator, mentioned_group_ids, referenced_group_ids,
    resolve_snapshot_auth, verify_duplicated_policy,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::io;

fn run(case: &Value) -> Result<Value, PolicyError> {
    let auth = &case["auth"];
    let action = &case["action"];
    let kind = case["documentType"].as_str().unwrap_or("sample/code-first");
    let request = &case["request"];
    let scope = request["scope"].as_str().unwrap_or("global");
    let request = match request["verb"].as_str() {
        Some("execute") => Request::execute(scope, request["operation"].as_str().unwrap()),
        _ => Request::read(scope),
    };
    let subject = case
        .get("subject")
        .map(|value| Subject::deserialize(value).unwrap())
        .unwrap_or_default();
    let groups = case
        .get("groups")
        .map(|groups| Groups::deserialize(groups).unwrap());
    let conditions = case.get("conditions").map(|ctx| Conditions {
        scope_state: &ctx["scopeState"],
        action_input: ctx.get("actionInput"),
    });
    Ok(match case["method"].as_str().unwrap() {
        "evaluate" => json!(evaluate(
            auth,
            &subject,
            request,
            groups.as_ref(),
            conditions
        )),
        "evaluateCondition" => json!(evaluate_condition(
            &case["condition"],
            &subject,
            request,
            conditions.unwrap()
        )),
        "grantProblem" => json!(grant_problem(&case["grant"])),
        "referencedGroupIds" => json!(referenced_group_ids(auth)),
        "mentionedGroupIds" => json!(mentioned_group_ids(action)),
        "isDocumentCreator" => json!(is_document_creator(
            &case["jwk"],
            case["key"].as_str().unwrap_or("")
        )),
        "applyAuthAction" => apply_auth("sample", kind, &case["jwk"], auth, action)?,
        "resolveSnapshotAuth" => resolve_snapshot_auth("sample", kind, auth, &case["incoming"])?,
        "assertAuthPreservedOnDuplicate" => {
            verify_duplicated_policy("sample", auth, &case["incoming"])?;
            Value::Null
        }
        _ => panic!("unknown policy case"),
    })
}

fn main() {
    let cases: Vec<Value> = serde_json::from_reader(io::stdin().lock()).unwrap();
    let results = cases
        .iter()
        .map(|case| {
            run(case).unwrap_or_else(
                |error| json!({ "error": error.name(), "message": error.to_string() }),
            )
        })
        .collect::<Vec<_>>();
    serde_json::to_writer(io::stdout().lock(), &results).unwrap();
}
