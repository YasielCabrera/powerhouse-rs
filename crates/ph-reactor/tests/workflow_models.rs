//! The rows, states and errors of the TypeScript reducers. Record them again
//! with `node interop/workflow-documents.mjs --record`.
use ph_model::{ModelError, Value, json};

#[test]
fn every_recorded_row_gives_the_typescript_state_and_error() {
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../../../interop/workflow-documents.json")).unwrap();
    let models = ph_system_models::workflows().unwrap();
    assert_eq!(cases.len(), models.len());
    let mut wrong = vec![];
    for (case, model) in cases.iter().zip(models) {
        for scope in ["global", "local"] {
            assert_eq!(model.initial(scope), &case["initial"][scope]);
        }
        for document in case["documents"].as_array().unwrap() {
            let mut state =
                json!({"global":model.initial("global"),"local":model.initial("local")});
            for (index, row) in document["rows"].as_array().unwrap().iter().enumerate() {
                let scope = row["scope"].as_str().unwrap_or("global");
                let (minute, second) = (index / 60, index % 60);
                let at = format!("2026-01-01T00:{minute:02}:{second:02}.000Z");
                let action = json!({"scope":scope,"type":row["type"],"input":row["input"],
                    "timestampUtcMs":at});
                let error = match model.reduce(&state[scope], &action, &Value::Null) {
                    Ok(next) => {
                        state[scope] = next.state;
                        Value::Null
                    }
                    Err(ModelError::Domain(e)) => json!(e.message),
                    Err(e) => json!(e.to_string()),
                };
                let hash = ph_wire::state_hash(&state[scope]).unwrap();
                let name = format!("{}, row {index}, {}", document["name"], row["type"]);
                if error != row["expect"]["error"] {
                    wrong.push(format!(
                        "{name}: {error} instead of {}",
                        row["expect"]["error"]
                    ));
                }
                if row["expect"]["hash"] != hash {
                    wrong.push(format!("{name}: another state, {:#}", state[scope]));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn the_declarations_are_those_of_typescript() {
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("../../../interop/workflow-documents.json")).unwrap();
    for (case, model) in cases.iter().zip(ph_system_models::workflows().unwrap()) {
        let meta = &model.definition()["model"];
        let mut operations = vec![];
        for module in model.specification()["modules"].as_array().unwrap() {
            for operation in module["operations"].as_array().unwrap() {
                let errors = operation["errors"].as_array().unwrap();
                let errors = errors.iter().map(|e| json!([e["name"], e["code"]]));
                operations.push(
                    json!({"module":module["name"],"type":operation["actionType"],
                    "scope":operation["scope"],"errors":errors.collect::<Vec<_>>()}),
                );
            }
        }
        let declared = json!({"id":model.id(),"name":meta["name"],"version":model.version(),
            "extension":meta["extension"],"description":meta["description"],
            "operations":operations});
        assert!(
            declared == case["declaration"],
            "{declared:#} instead of {:#}",
            case["declaration"]
        );
    }
}
