//! Compares the rules of the engine with TypeScript. The record comes from
//! `interop/workflow-rules.mjs`.
use crate::{
    Failure, Outcome, Result, Step, Value, conditions, json, manual, template::step_input,
};

fn record() -> Value {
    serde_json::from_str(include_str!("../../../interop/workflow-rules.json")).unwrap()
}
/// Equal numbers can be written in two ways.
fn same(ours: &Value, theirs: &Value) -> bool {
    match (ours, theirs) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, a)| b.get(key).is_some_and(|b| same(a, b)))
        }
        _ => ours == theirs,
    }
}
fn run(action: &str, config: &Value, payload: &Value) -> Result<Outcome, Failure> {
    let step: Step = serde_json::from_value(json!({"id":"s","key":"s","pieceName":crate::CORE,
        "pieceVersion":"1","actionName":action,"config":config}))
    .unwrap();
    let scope = json!({"trigger":{"payload":payload},"steps":{},"variables":{}});
    let input = step_input(&scope, &step)?;
    match action {
        "branch" => conditions::branch(&input),
        "router" => conditions::router(&input),
        "assert" => conditions::assert(&input),
        _ => conditions::loop_items(&input),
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

#[test]
fn core_steps_give_the_output_of_typescript() {
    let record = record();
    for case in record["steps"].as_array().unwrap() {
        let action = case[0].as_str().unwrap();
        let found = match run(action, &case[1], &record["values"]) {
            Ok(Outcome::Output { port, value }) => json!({"port":port,"output":value}),
            Ok(Outcome::Loop) => {
                let items = &case[2]["items"];
                assert!(items.is_number(), "{case}");
                json!({"items":items})
            }
            Ok(_) => panic!("{case}"),
            Err(error) => json!({"name":error.name,"message":error.message}),
        };
        assert!(same(&found, &case[2]), "{case}\nfound {found}");
    }
}

#[test]
fn a_manual_trigger_takes_the_payloads_of_typescript() {
    for case in record()["inputs"].as_array().unwrap() {
        let given = case[1].clone();
        let found = match manual::payload(&json!({"inputs":case[0]}), given) {
            Ok(value) => json!({"value":value}),
            Err(error) => json!({"error":error.to_string()}),
        };
        assert!(same(&found, &case[2]), "{case}\nfound {found}");
    }
}
