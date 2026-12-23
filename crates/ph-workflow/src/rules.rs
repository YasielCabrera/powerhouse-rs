//! Compares the rules of the engine with TypeScript. The record comes from
//! `interop/workflow-rules.mjs`.
use crate::{Failure, Outcome, Result, Step, Value, conditions, json, template::step_input};

fn record() -> Value {
    serde_json::from_str(include_str!("../../../interop/workflow-rules.json")).unwrap()
}
fn run(action: &str, config: &Value, payload: &Value) -> Result<Outcome, Failure> {
    let step: Step = serde_json::from_value(json!({"id":"s","key":"s","pieceName":crate::CORE,
        "pieceVersion":"1","actionName":action,"config":config}))
    .unwrap();
    let scope = json!({"trigger":{"payload":payload},"steps":{},"variables":{}});
    let input = step_input(&scope, &step)?;
    match action {
        "branch" => conditions::branch(&input),
        _ => conditions::router(&input),
    }
}

#[test]
fn every_operator_gives_the_result_of_typescript() {
    let record = record();
    let operators = record["conditions"].as_object().unwrap();
    assert_eq!(operators.len(), 22);
    for (operator, cases) in operators {
        for case in cases.as_array().unwrap() {
            let mut config = json!({"operator":operator});
            for (side, name) in [("left", &case[0]), ("right", &case[1])] {
                if let Some(name) = name.as_str() {
                    config[side] = json!(format!("{{{{trigger.payload.{name}}}}}"));
                }
            }
            let outcome = run("branch", &config, &record["values"]);
            let router = run("router", &json!({"branches":[config]}), &record["values"]);
            let found = match (outcome, router) {
                (Ok(Outcome::Output { port, value }), Ok(Outcome::Output { port: route, .. })) => {
                    let result = value["result"] == true;
                    assert_eq!(port, result.to_string());
                    assert_eq!(route, if result { "branch_1" } else { "otherwise" });
                    json!(result)
                }
                (Err(error), Err(other)) => {
                    if error.name != "BranchConfigError" {
                        assert_eq!(error.message, other.message);
                    }
                    json!([error.name, error.message])
                }
                _ => panic!("the branch and the router differ: {operator} {case}"),
            };
            assert_eq!(found, case[2], "{operator} {case}");
        }
    }
}
