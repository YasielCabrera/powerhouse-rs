//! The rules of the group model against `interop/group-cases.json`.
use ph_model::{ModelError, Result, Value, json};
use ph_system_models::group;

const CASES: &str = include_str!("../../../interop/group-cases.json");

/// A text can be a list of parts, each with the number of its repetitions.
fn text(value: &Value) -> String {
    let Some(parts) = value.as_array() else {
        return value.as_str().unwrap().into();
    };
    let part = |part: &Value| {
        let times = part[1].as_u64().unwrap();
        part[0].as_str().unwrap().repeat(times as usize)
    };
    parts.iter().map(part).collect()
}

#[test]
fn every_rule_gives_what_typescript_recorded() -> Result<()> {
    let cases: Value = serde_json::from_str(CASES).unwrap();
    let model = group()?;
    let names = model.definition()["specifications"][0]["modules"][0]["operations"].as_array();
    let names = names.unwrap().iter().flat_map(|operation| {
        let errors = operation["errors"].as_array().unwrap().iter();
        errors.map(|error| (error["code"].as_str().unwrap(), &error["name"]))
    });
    let names = std::collections::BTreeMap::from_iter(names);
    let mut seen = std::collections::BTreeSet::new();
    for case in cases.as_array().unwrap() {
        let mut state = model.initial("global").clone();
        for step in case["steps"].as_array().unwrap() {
            let kind = &step["type"];
            let mut send = |field: &str, value: String| {
                let action = json!({"scope":"global","type":kind,"input":{field:value}});
                match model.reduce(&state, &action, &json!({})) {
                    Ok(next) => {
                        state = next.state;
                        Value::Null
                    }
                    Err(ModelError::Domain(error)) => {
                        json!([names[&*error.code], error.message])
                    }
                    Err(error) => panic!("{error}"),
                }
            };
            let mut error = Value::Null;
            if let Some(count) = step["members"].as_u64() {
                for n in 0..count {
                    assert_eq!(send("address", format!("0x{n}")), Value::Null);
                }
            } else {
                let (field, value) = step["input"].as_object().unwrap().iter().next().unwrap();
                error = send(field, text(value));
            }
            seen.insert(error[0].as_str().unwrap_or_default().to_owned());
            let hash = ph_wire::state_hash(&state).unwrap();
            assert_eq!(
                (&error, json!(hash)),
                (&step["error"], step["hash"].clone()),
                "{}: {step}",
                case["name"]
            );
        }
    }
    seen.remove("");
    assert_eq!(seen.len(), names.len());
    Ok(())
}
