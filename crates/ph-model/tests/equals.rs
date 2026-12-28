//! Declarations of `equals` and of error templates that `build` refuses. The
//! accepted ones are in `ph-sprint-example`, next to their TypeScript model.
use ph_model::{Empty, ModelBuilder, ModelType, Result, Value, json};
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize, ModelType)]
struct State {
    seen: String,
}
/// The reason why a model with this input field has no build.
macro_rules! refused {
    ($type:ty, $($option:tt)*) => {{
        #[derive(Deserialize, ModelType)]
        #[allow(dead_code)]
        struct Input {
            #[ph($($option)*)]
            value: $type,
        }
        let model = ModelBuilder::new("lab/equals", "Equals", 1, State::default());
        let model = model.global::<Input>("texts", "write", |_, _, _| Ok(()));
        model.build().unwrap_err().to_string()
    }};
}

#[test]
fn a_field_has_only_an_equals_that_the_host_can_check() {
    for (why, part) in [
        (refused!(String, equals = "1.0"), "not one plain text"),
        (refused!(String, equals = "yes|no"), "not one plain text"),
        (refused!(i32, equals = "1"), "only a field with one text"),
        (refused!(Vec<String>, equals = "a"), "only a field with one"),
        (
            refused!(String, equals = "yes", default = "no"),
            "\"no\" must match pattern /^yes$/",
        ),
        (
            refused!(String, scalar = "ID", equals = "6", default = 5),
            "5 must match pattern /^6$/",
        ),
    ] {
        assert!(why.contains(part), "{why}");
    }
    #[derive(Serialize, Deserialize, ModelType)]
    struct Kind {
        #[ph(equals = "note")]
        kind: String,
    }
    let url = |value: &str| {
        #[derive(Deserialize, ModelType)]
        #[allow(dead_code)]
        struct Input {
            #[ph(scalar = "URL", equals = r"https:\/\/a\.b")]
            value: String,
        }
        let model = ModelBuilder::new("lab/equals", "Equals", 1, State::default());
        let model = model.global::<Input>("texts", "write", |_, _, _| Ok(()));
        let input = json!({ "value": value });
        model
            .build()?
            .action("write", input, "a", "2026-01-01T00:00:00.000Z")
    };
    assert!(url(" https://a.b\n").is_ok());
    assert!(url("https://a.c").is_err());
    let kind = |kind: &str| ModelBuilder::new("lab/kind", "Kind", 1, Kind { kind: kind.into() });
    assert!(kind("note").build().is_ok());
    // TypeScript does not check what a reducer writes.
    let model = kind("note").global::<Empty>("texts", "write", |state, _, _| {
        state.kind = "task".into();
        Ok(())
    });
    let model = model.build().unwrap();
    let action = json!({"type":"WRITE","scope":"global","input":{}});
    let next = model.reduce(model.initial("global"), &action, &Value::Null);
    let state = next.unwrap().state;
    assert_eq!(state["kind"], "task");
    assert!(model.reduce(&state, &action, &Value::Null).is_ok());
    let why = kind("task").build().unwrap_err().to_string();
    assert!(why.contains("must match pattern /^note$/"), "{why}");
}

#[test]
fn a_template_belongs_to_a_declared_error() -> Result<()> {
    let model = || {
        ModelBuilder::new("lab/errors", "Errors", 1, State::default())
            .global::<Empty>("texts", "write", |_, _, _| Ok(()))
            .error("write", "Full", "FULL")
    };
    let full = model()
        .error_template("Full", "No place for {text}")
        .build()?;
    let errors = &full.operation("WRITE").unwrap()["errors"];
    assert_eq!(errors[0]["template"], "No place for {text}");
    let unknown = model().error_template("Empty", "Nothing").build();
    let why = unknown.unwrap_err().to_string();
    assert!(why.contains("unknown error Empty"), "{why}");
    Ok(())
}
