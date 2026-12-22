//! The model of `interop/defaults.ts` in Rust. `node interop/defaults.mjs
//! --record` writes what TypeScript makes of it.
use ph_model::{ModelBuilder, ModelError, ModelType, Record, Result, Value, json};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

const SHORT: u8 = 3;
const TAGS: [&str; 2] = ["new", "open"];

#[derive(Serialize, Deserialize, ModelType)]
enum Priority {
    #[serde(rename = "LOW")]
    Low,
    #[serde(rename = "HIGH")]
    High,
}
#[derive(Default, Serialize, Deserialize, ModelType)]
#[serde(default)]
struct Window {
    label: Option<String>,
    #[ph(default = 7)]
    days: i32,
}
/// No field has this type.
#[derive(Serialize, Deserialize, ModelType)]
#[ph(description = "Written by an export")]
struct Audit {
    at: String,
    priority: Option<Priority>,
}
#[derive(Default, Serialize, Deserialize, ModelType)]
#[ph(auxiliary(Audit))]
struct State {
    seen: String,
}
fn window(label: &str, days: u8) -> Window {
    Window {
        label: Some(label.into()),
        days: days.into(),
    }
}
#[derive(Deserialize, ModelType)]
struct Plan {
    #[ph(default = TAGS)]
    tags: Vec<String>,
    #[ph(default = window("short", SHORT))]
    window: Window,
    #[ph(default = json!({}))]
    partial: Option<Window>,
    #[ph(default = json!([window("first", 1), {}]))]
    windows: Option<Vec<Window>>,
    #[ph(default = [Priority::High])]
    priorities: Option<Vec<Priority>>,
    #[ph(default = "none")]
    note: Option<String>,
}

#[test]
fn defaults_and_auxiliary_types_match_a_typescript_model() {
    let recorded: Value = serde_json::from_str(include_str!("fixtures/defaults.json")).unwrap();
    let model = ModelBuilder::new("lab/defaults", "Defaults", 1, State::default())
        .description("Input defaults")
        .author("Powerhouse Rust Lab")
        .global::<Plan>("operations", "plan", |state, plan, ctx| {
            let input = &ctx.action["input"];
            state.seen = input.to_string();
            // The typed input has the primitive defaults, and only those.
            let days = &input["window"]["days"];
            assert_eq!(i64::from(plan.window.days), days.as_i64().unwrap_or(7));
            assert_eq!(json!(plan.tags), input["tags"]);
            assert_eq!(plan.partial.is_some(), input["partial"].is_object());
            assert_eq!(plan.windows.is_some(), input["windows"].is_array());
            assert_eq!(plan.priorities.is_some(), input["priorities"].is_array());
            let note = input.get("note").is_none().then_some("none");
            assert_eq!(plan.note.as_deref(), note);
            Ok(())
        })
        .build()
        .unwrap();
    assert_eq!(model.specification()["types"], recorded["types"]);
    assert_eq!(model.api_specification(), recorded["specification"]);
    for case in recorded["cases"].as_array().unwrap() {
        let input = &case["input"];
        let action = model.action("plan", input.clone(), "a", "2026-01-01T00:00:00.000Z");
        let result = action.and_then(|action| {
            let state = model.initial("global");
            Ok(model.reduce(state, &action, &Value::Null)?.state)
        });
        match result {
            Ok(state) => {
                let seen: Value = serde_json::from_str(state["seen"].as_str().unwrap()).unwrap();
                assert_eq!(seen, case["seen"], "{input}");
            }
            Err(ModelError::Invalid(message)) => assert_eq!(message, case["error"], "{input}"),
            Err(error) => panic!("{input}: {error}"),
        }
    }
}

fn build<I: Record + DeserializeOwned>() -> Result<ph_model::Model> {
    ModelBuilder::new("lab/defaults", "Defaults", 1, State::default())
        .global::<I>("operations", "plan", |_, _, _| Ok(()))
        .build()
}
/// The build of a model with one input field and this default.
macro_rules! default {
    ($type:ty, $default:expr) => {{
        #[derive(Deserialize, ModelType)]
        #[allow(dead_code)]
        struct Input {
            #[ph(default = $default)]
            value: $type,
        }
        build::<Input>()
    }};
}

#[test]
fn a_default_that_its_type_refuses_stops_the_build() {
    #[derive(Deserialize, ModelType)]
    #[allow(dead_code)]
    struct Named {
        name: String,
    }
    #[derive(Deserialize, ModelType)]
    #[allow(dead_code)]
    struct Tree {
        #[ph(default = json!({}))]
        child: Option<Box<Tree>>,
    }
    for (built, reason) in [
        (
            default!(Vec<i32>, ["one"]),
            "\"one\" is not a signed 32-bit integer",
        ),
        (default!(Vec<i32>, json!([1, null])), "null is not accepted"),
        (default!(i32, i64::MAX), "32-bit"),
        (default!(Vec<Priority>, ["NONE"]), "expected Priority"),
        (default!(Named, json!([])), "is not an object"),
        (default!(Named, json!({})), "needs the field name"),
        (
            default!(Named, json!({"name": "a", "age": 1})),
            "age is not declared",
        ),
        (
            default!(Option<Vec<Named>>, json!([{"name": 1}])),
            "expected String",
        ),
        (default!(Tree, json!({})), "from itself"),
    ] {
        let error = built.expect_err(reason).to_string();
        assert!(error.contains("invalid defaultValue"), "{error}");
        assert!(error.contains(reason), "{reason}: {error}");
    }
    for built in [
        default!(Option<i32>, None::<i32>),
        // GraphQL turns a single value into a list.
        default!(Vec<i32>, 1),
        default!(Vec<Vec<String>>, [["a"], ["b"]]),
        default!(Named, json!({"name": "a"})),
    ] {
        built.unwrap();
    }
}
