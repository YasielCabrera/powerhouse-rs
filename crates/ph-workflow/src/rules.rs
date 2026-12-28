//! Compares the rules of the engine with TypeScript. The record comes from
//! `interop/workflow-rules.mjs`.
use crate::{
    Action, Builder, Call, Failure, Outcome, Result, Schedule, Step, StepStatus, Trigger, Value,
    Workflow, async_trait, conditions, json, manual,
    services::{accepts_position, is_position, plausible},
    sources::same_trigger,
    template::step_input,
};
use ph_store::MemoryStore;
use std::{sync::Arc, time::Duration};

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
    let input = step_input(&scope, &step, usize::MAX)?;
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

fn workflow(definition: &Value) -> Workflow {
    serde_json::from_value(json!({"id":"flow","definition":definition})).unwrap()
}

#[tokio::test]
async fn a_workflow_runs_as_in_typescript() -> Result<()> {
    for case in record()["flows"].as_array().unwrap() {
        let engine = Builder::new(Arc::new(MemoryStore::default()))
            .workflow(workflow(&case["definition"]))?
            .build()?;
        let run = engine.run("flow", "one", case["payload"].clone()).await?;
        let mut steps = json!({});
        for step in &run.steps {
            // TypeScript does not report a step on a branch that was not taken.
            if step.status == StepStatus::Skipped && step.port.is_none() {
                continue;
            }
            let mut shown = json!({"status":step.status});
            // TypeScript leaves out that a step that failed takes "error".
            let port = step.port.as_deref().filter(|port| *port != "error");
            for (name, value) in [
                ("port", json!(port)),
                ("input", step.input.clone()),
                ("output", step.output.clone()),
                ("error", json!(step.error)),
                ("errorName", json!(step.error_name)),
            ] {
                if !value.is_null() {
                    shown[name] = value;
                }
            }
            steps[&step.path] = shown;
        }
        let found = json!({"status":run.status,"steps":steps});
        let mut expected = case["result"].clone();
        for step in expected["steps"].as_object_mut().unwrap().values_mut() {
            step.as_object_mut()
                .unwrap()
                .retain(|_, value| !value.is_null());
        }
        assert!(
            same(&found, &expected),
            "{}\nfound    {found}\nexpected {expected}",
            case["name"]
        );
    }
    Ok(())
}

/// Its clock moves by itself, so a slow step takes longer than the limit.
struct Wait;
#[async_trait]
impl Action for Wait {
    async fn execute(&self, call: Call<'_>) -> Result<Outcome, Failure> {
        if call.input["value"] == "slow" {
            ph_rt::time::sleep(Duration::from_millis(3300)).await;
        }
        Ok(Outcome::next(call.input["value"].clone()))
    }
}
#[tokio::test]
async fn a_run_ends_at_its_deadline_as_in_typescript() -> Result<()> {
    let record = record();
    let cases = record["late"].as_array().unwrap().iter();
    let checks = cases.map(|case| async move {
        let mut flow = workflow(&case["definition"]);
        for step in &mut flow.definition.steps {
            if step.action_name == "wait" {
                step.piece_name = "example".into();
            }
        }
        flow.policy = serde_json::from_value(json!({"runTimeoutSeconds":3}))?;
        let engine = Builder::new(Arc::new(MemoryStore::default()))
            .action("example", "1", "wait", Wait)?
            .workflow(flow)?
            .build()?;
        let run = engine.run("flow", "one", case["payload"].clone()).await?;
        let mut steps = json!({});
        for step in &run.steps {
            // TypeScript does not report a step on a branch that was not taken.
            if step.status != StepStatus::Skipped || step.port.is_some() {
                steps[&step.path] = json!(step.status);
            }
        }
        let found = json!({"status":run.status,"errorName":run.error_name,"steps":steps});
        assert_eq!(found, case["result"], "{}", case["name"]);
        Ok(())
    });
    futures::future::try_join_all(checks)
        .await
        .map(|_: Vec<()>| ())
}

#[test]
fn a_schedule_fires_as_in_typescript() {
    // The parsers of the two languages have texts of their own.
    let shown = |error: anyhow::Error| {
        let text = error.to_string();
        let end = text.find("\": ").filter(|_| text.contains("invalid cron"));
        text[..end.map_or(text.len(), |at| at + 1)].to_owned()
    };
    let at = |time: &Value| crate::dates::parse(time.as_str().unwrap()).unwrap() as u64;
    let record = record();
    let instants = record["instants"].as_array().unwrap();
    let mut wrong = vec![];
    for case in record["schedules"].as_array().unwrap() {
        let config = &case["config"];
        if *config == json!({"cron":"0 9 * * *"}) {
            // A difference: earlier versions took it, so it still runs.
            assert!(case["error"].is_string() && Schedule::parse(config).is_ok());
            continue;
        }
        let times = Schedule::parse(config).and_then(|schedule| {
            let times = instants.iter().map(|from| {
                let mut from = at(from);
                let times = (0..4).map(|_| {
                    from = schedule.next(from)?;
                    crate::blocks::iso(from)
                });
                times.collect::<Result<Vec<_>>>()
            });
            times.collect::<Result<Vec<_>>>()
        });
        let found = match times {
            Ok(times) => json!({"config":config,"times":times}),
            Err(error) => json!({"config":config,"error":shown(error)}),
        };
        if found != *case {
            wrong.push(format!("{case}\nfound {found}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_loop_is_refused_as_in_typescript() {
    for case in record()["loops"].as_array().unwrap() {
        let flow = workflow(&case["definition"]);
        let error = crate::dag::check_loops(&flow.definition).err();
        let found = json!(error.map(|error| error.to_string()));
        assert_eq!(found, case["violation"], "{}", case["name"]);
    }
}

#[test]
fn the_history_names_documents_as_in_typescript() {
    let record = record();
    for case in record["documents"].as_array().unwrap() {
        let mut found = case[0].clone();
        crate::references::shorten(&mut found);
        assert_eq!(found, case[1], "{}", case[0]);
        crate::references::shorten(&mut found);
        assert_eq!(found, case[1], "a second time");
    }
    for case in record["states"].as_array().unwrap() {
        let (model, schema) = (case[0].as_str().unwrap(), case[1].as_str().unwrap());
        let found = crate::runtime::state_fields(schema, model);
        assert_eq!(json!(found.nodes), case[2], "{schema}");
    }
}

#[test]
fn a_position_is_stored_as_in_typescript() {
    let now = 1_800_000_000_000;
    let record = record();
    for case in record["positions"].as_array().unwrap() {
        let (key, kept, new) = (case[0].as_str().unwrap(), case[1].get(0), &case[2]);
        let found = if !is_position(key) || accepts_position(kept, new, now) {
            Some(new)
        } else {
            kept.filter(|kept| plausible(kept, now))
        };
        assert_eq!(found, case[3].get(0), "{case}");
    }
}

#[test]
fn an_edit_keeps_a_trigger_as_in_typescript() {
    let record = &record()["edits"];
    let trigger = |edit: &Value| -> Trigger {
        let mut trigger = record["trigger"].clone();
        trigger["id"] = json!("start");
        let fields = edit.as_object().unwrap().clone();
        trigger.as_object_mut().unwrap().extend(fields);
        serde_json::from_value(trigger).unwrap()
    };
    for case in record["cases"].as_array().unwrap() {
        let same = same_trigger(&trigger(&json!({})), &trigger(&case[0]));
        assert_eq!(json!(same), case[1], "{case}");
    }
}

#[tokio::test]
async fn a_loop_output_stops_growing_where_it_does_in_typescript() -> Result<()> {
    let record = record();
    let mut flows = record["flows"].as_array().unwrap().iter();
    let flow = flows.find(|flow| flow["name"] == "a loop without a body");
    let engine = Builder::new(Arc::new(MemoryStore::default()))
        .workflow(workflow(&flow.unwrap()["definition"]))?
        .build()?;
    let items = vec!["x".repeat(1000); 300];
    let run = engine.run("flow", "one", json!(items)).await?;
    let output = &run.steps[0].output;
    let shown = output["iterations"].as_array().map(Vec::len);
    let found = json!({"count":output["count"],"shown":shown,
        "iterationsTruncated":output["iterationsTruncated"]});
    assert_eq!(found, record["truncation"]);
    Ok(())
}

#[test]
fn the_errors_of_expressions_have_the_names_of_typescript() {
    let scope = json!({"trigger":{"payload":{"name":"a"}},"variables":{},
        "steps":{"gone":{"output":{(crate::redact::UNAVAILABLE):"gone"}}}});
    for case in record()["mistakes"].as_array().unwrap() {
        let step: Step = serde_json::from_value(json!({"id":"s","key":"s","pieceName":crate::CORE,
            "pieceVersion":"1","actionName":"assert","config":{"text":case[0]}}))
        .unwrap();
        let name = step_input(&scope, &step, usize::MAX)
            .err()
            .map(|failure| failure.name);
        assert_eq!(json!(name), case[1], "{}", case[0]);
    }
}
