//! The rows, states and errors of a real TypeScript Reactor. Record them again
//! with `node interop/drive-cases.mjs --record`.
use ph_drive::document_drive;
use ph_model::{ModelError, Value, json};

#[test]
fn every_recorded_row_gives_the_typescript_state_and_error() -> anyhow::Result<()> {
    let cases: Value = serde_json::from_str(include_str!("../../../interop/drive-cases.json"))?;
    let cases = &cases["documentDrive"];
    let model = document_drive::model()?;
    let mut state = json!({"global":model.initial("global"),"local":model.initial("local")});
    state["global"]["name"] = cases["name"].clone();
    for row in cases["rows"].as_array().unwrap() {
        let scope = row["scope"].as_str().unwrap_or("global");
        let action = json!({"scope":scope,"type":row["type"],"input":row["input"]});
        let error = match model.reduce(&state[scope], &action, &Value::Null) {
            Ok(next) => {
                state[scope] = next.state;
                Value::Null
            }
            Err(ModelError::Domain(e)) => json!(e.message),
            Err(e @ ModelError::Invalid(_)) => json!(e.to_string()),
            Err(e) => return Err(e.into()),
        };
        let expect = &row["expect"];
        assert_eq!(error, expect["error"], "{}", row["name"]);
        assert_eq!(
            ph_wire::state_hash(&state[scope])?,
            expect["hash"].as_str().unwrap(),
            "{}: {:#} instead of {:#}",
            row["name"],
            state[scope],
            expect["state"]
        );
    }
    for scope in ["global", "local"] {
        assert_eq!(state[scope], cases[scope]);
    }
    let ids = |key: &str| serde_json::from_value::<Vec<String>>(cases["ids"][key].clone());
    let mut drive = model.initial("global").clone();
    for id in ids("added")? {
        let action = json!({"scope":"global","type":"ADD_FOLDER","input":{"id":id,"name":"n"}});
        drive = model.reduce(&drive, &action, &Value::Null)?.state;
    }
    let sorted: Vec<_> = drive["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["id"].clone())
        .collect();
    assert_eq!(json!(sorted), cases["ids"]["sorted"]);
    Ok(())
}
