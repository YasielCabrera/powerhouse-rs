//! The model of `interop/field-options.ts`, with a field that has only one
//! text, and an error with a template.
use ph_model::{DomainError, Model, ModelBuilder, ModelType, Result};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, ModelType)]
struct State {
    #[ph(equals = r"v1\.0")]
    format: String,
    #[ph(equals = "yes")]
    agreed: Option<String>,
}

#[derive(Serialize, Deserialize, ModelType)]
struct Proof {
    #[ph(equals = r"a\/b", description = "Where it is")]
    place: String,
}

#[derive(Serialize, Deserialize, ModelType)]
struct Agree {
    #[ph(equals = r"v1\.0")]
    format: String,
    #[ph(equals = "yes", default = "yes")]
    answer: Option<String>,
    #[ph(equals = r"2026-01-01T00:00:00\.000Z", scalar = "DateTime")]
    at: Option<String>,
    #[ph(equals = "me", scalar = "PHID", deprecated = "Nobody reads it")]
    by: Option<String>,
    proofs: Option<Vec<Proof>>,
}

pub fn model() -> Result<Model> {
    let state = State {
        format: "v1.0".into(),
        agreed: None,
    };
    ModelBuilder::new("lab/field-options", "FieldOptions", 1, state)
        .description("Fields with one text")
        .extension("field-options")
        .author("Powerhouse Rust Lab")
        .global::<Agree>("answers", "agree", |state, _, _| {
            if state.agreed.is_some() {
                return Err(DomainError::new("ALREADY_AGREED", "Already agreed"));
            }
            state.agreed = Some("yes".into());
            Ok(())
        })
        .described_error("agree", "AlreadyAgreed", "ALREADY_AGREED", "Only once")
        .error_template("AlreadyAgreed", "{format} has an answer")
        .build()
}

#[cfg(test)]
mod tests {
    use ph_model::{ModelError, Value, json};

    /// `node interop/field-options.mjs --record` writes the cases.
    #[test]
    fn a_model_with_field_options_is_the_one_of_typescript() {
        let recorded = include_str!("../../../interop/field-options.json");
        let recorded: Value = serde_json::from_str(recorded).unwrap();
        let model = super::model().unwrap();
        assert_eq!(model.definition(), &recorded["definition"]);
        assert_eq!(model.api_specification(), recorded["specification"]);
        for case in recorded["cases"].as_array().unwrap() {
            let input = &case["input"];
            let action = json!({"type":"AGREE","scope":"global","input":input});
            match model.reduce(model.initial("global"), &action, &Value::Null) {
                Ok(next) => assert_eq!(next.state, case["state"], "{input}"),
                Err(ModelError::Invalid(why)) => assert_eq!(why, case["error"], "{input}"),
                Err(error) => panic!("{input}: {error}"),
            }
        }
    }
}
