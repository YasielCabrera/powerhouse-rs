use ph_model::{
    DomainError, Empty, Model, ModelBuilder, ModelError, ModelType, Registry, Representation,
    Scalar, Transition, Value, definition_id, json,
};
use serde::{Deserialize, Serialize};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Default, Deserialize, Serialize, ModelType)]
#[serde(rename_all = "camelCase")]
struct Board {
    assigned_tasks: Vec<Task>,
    owner: Option<String>,
}

#[derive(Deserialize, Serialize, ModelType)]
struct Task {
    #[ph(scalar = "PHID")]
    id: String,
    priority: Priority,
    tags: Vec<Option<String>>,
}

#[derive(Deserialize, Serialize, ModelType)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Priority {
    Low,
    High,
}

#[derive(Deserialize, Serialize, ModelType)]
struct Create {
    task: Task,
}

#[derive(Default, Deserialize, Serialize, ModelType)]
struct Local {
    open: bool,
}

fn board(version: u32) -> Model {
    ModelBuilder::new("rs/board", "Board", version, Board::default())
        .local_state(Local::default())
        .global::<Create>("tasks", "createTask", |board, input, ctx| {
            if board.assigned_tasks.iter().any(|t| t.id == input.task.id) {
                return Err(DomainError::new("DUPLICATE", "task already exists"));
            }
            ctx.dispatch(json!({"type":"task-created","id":input.task.id}));
            board.assigned_tasks.push(input.task);
            Ok(())
        })
        .error("createTask", "DuplicateTask", "DUPLICATE")
        .local::<Empty>("ui", "togglePanel", |local, _, _| {
            local.open = !local.open;
            Ok(())
        })
        .build()
        .unwrap()
}

fn create() -> Value {
    json!({"scope":"global","type":"CREATE_TASK","input":{"task":{"id":"a","priority":"HIGH","tags":["t",null]}}})
}

#[test]
fn stable_ids_match_typescript() {
    let id = definition_id("lab/sprint", "module", &["planning"]).unwrap();
    assert_eq!(id, "24868722-8604-5714-b04b-f475436338ac");
    let id = definition_id("lab/sprint", "operation", &["planning", "addTask"]).unwrap();
    assert_eq!(id, "bef13ec6-2279-5bc8-a545-d5f6cad10e03");
    let id = definition_id(
        "lab/sprint",
        "error",
        &["planning", "addTask", "DuplicateTask"],
    )
    .unwrap();
    assert_eq!(id, "ddd7fd15-efd2-5c94-87c3-d90b53011ea7");
    assert!(definition_id("bad/e\u{301}", "module", &["task"]).is_err());
    assert!(definition_id("ok", "module", &["bad/module"]).is_err());
}

#[test]
fn typed_scope_state_dispatch_and_errors() {
    let model = board(1);
    let action = create();
    let initial = model.initial("global");
    let result = model.reduce(initial, &action, &Value::Null).unwrap();
    assert_eq!(result.state["assignedTasks"][0]["priority"], "HIGH");
    assert_eq!(
        result.dispatches,
        vec![json!({"type":"task-created","id":"a"})]
    );
    assert_eq!(initial["assignedTasks"], json!([]));
    let error = model
        .reduce(&result.state, &action, &Value::Null)
        .unwrap_err();
    assert_eq!(
        error,
        ModelError::Domain(DomainError::new("DUPLICATE", "task already exists"))
    );
    let toggle = json!({"scope":"local","type":"TOGGLE_PANEL","input":{}});
    assert_eq!(
        model
            .reduce(model.initial("local"), &toggle, &Value::Null)
            .unwrap()
            .state["open"],
        true
    );
    assert_eq!(model.specification()["scalars"][0]["name"], "PHID");
    let schema = &model.specification()["state"]["global"]["materialized"]["schema"];
    assert!(schema.as_str().unwrap().contains("assignedTasks: [Task!]!"));
    assert!(schema.as_str().unwrap().contains("tags: [String]!"));
}

#[test]
fn typed_input_rejects_wrong_scope_shape_and_unknown_enums() {
    let model = board(1);
    for (field, bad) in [
        ("priority", json!("MEDIUM")),
        ("id", Value::Null),
        ("tags", json!([4])),
    ] {
        let mut action = create();
        action["input"]["task"][field] = bad;
        assert!(matches!(
            model.reduce(model.initial("global"), &action, &Value::Null),
            Err(ModelError::Invalid(_))
        ));
    }
    assert!(
        model
            .validate_input("local", "CREATE_TASK", &create()["input"])
            .is_err()
    );
    assert!(
        model
            .validate_input("global", "MISSING_ACTION", &json!({}))
            .is_err()
    );
}

#[test]
fn upgrades_use_a_contiguous_path_and_stay_atomic() {
    let mut registry = Registry::new();
    let first = board(1);
    let mut state = json!({"global":first.initial("global"),"local":first.initial("local"),"document":{"version":1},"auth":{"version":0,"grants":[]}});
    let later = |v| {
        board(v).with_upgrade(v - 1, move |doc, _| {
            let mut next = doc.clone();
            for bag in ["state", "initialState"] {
                next[bag]["global"]["owner"] = json!(format!("v{v}"));
            }
            Ok(next)
        })
    };
    registry.register_all([first.clone(), later(3)]).unwrap();
    assert!(matches!(
        registry.migrate("rs/board", 1, 3, &state),
        Err(ModelError::Unavailable(_))
    ));
    assert!(registry.register_all([later(2), first.clone()]).is_err());
    assert!(registry.get("rs/board", 2).is_none());
    registry.register(later(2)).unwrap();
    let migrated = registry.migrate("rs/board", 1, 3, &state).unwrap();
    state["document"]["version"] = json!(3);
    state["global"]["owner"] = json!("v3");
    assert_eq!(migrated, state);
    assert!(registry.migrate("rs/board", 3, 1, &state).is_err());
    assert_eq!(registry.latest("rs/board").unwrap().version(), 3);
}

#[test]
fn invalid_definitions_and_bad_host_outputs_are_detected() {
    let model = board(1);
    let mut def = model.definition().clone();
    def["specifications"][0]["modules"][0]["operations"][0]["id"] = json!("edited");
    assert!(Model::new(def, 1, |_, _, _| unreachable!()).is_err());
    let broken = Model::new(model.definition().clone(), 1, |_, _, _| {
        Ok(Transition::new(json!({})))
    })
    .unwrap();
    assert!(matches!(
        broken.reduce(model.initial("global"), &create(), &Value::Null),
        Err(ModelError::Host(_))
    ));
}

#[test]
fn typed_reducers_preserve_forward_fields_absence_and_wire_names() {
    let model = board(1);
    let prior = json!({
        "assignedTasks":[{"id":"prior","priority":"LOW","tags":[],"assignedBy":"external"}],
        "extended":{"revision":4}
    });
    let result = model.reduce(&prior, &create(), &Value::Null).unwrap();
    assert_eq!(result.state["extended"], prior["extended"]);
    assert_eq!(result.state["assignedTasks"][0], prior["assignedTasks"][0]);
    assert!(result.state.get("owner").is_none());
    let action = model
        .action("togglePanel", Empty {}, "row-1", "2026-01-01T00:00:00.000Z")
        .unwrap();
    assert_eq!(action["type"], "TOGGLE_PANEL");
    assert_eq!(action["scope"], "local");
    assert_eq!(action["input"], json!({}));
    assert!(
        model
            .validate_input("local", "TOGGLE_PANEL", &json!({"_empty":42}))
            .is_err()
    );
}

#[derive(Clone, Serialize, Deserialize, ModelType)]
struct Totals {
    total: u64,
    balance: i64,
    share: f64,
    parts: Vec<u64>,
}

/// JSON of TypeScript has a whole float without a point, and Rust gives it one.
/// The state keeps that form, and also each step of a large integer.
#[test]
fn an_edit_of_a_large_integer_counts_beside_a_whole_float() {
    const LARGE: u64 = 1 << 53;
    let first = Totals {
        total: 0,
        balance: 0,
        share: 0.0,
        parts: vec![],
    };
    let model = ModelBuilder::new("test/totals", "Totals", 1, first)
        .global::<Empty>("Totals", "step", |state, _, _| {
            state.total += 1;
            state.balance -= 1;
            state.parts.iter_mut().for_each(|part| *part += 1);
            Ok(())
        })
        .build()
        .unwrap();
    let action = json!({"type":"STEP","scope":"global","input":{}});
    for share in ["0", "0.0", "3", "3.0", "0.5"] {
        for total in [5, LARGE, i64::MAX as u64, u64::MAX - 9] {
            let at = |step: u64| {
                let balance = -(LARGE as i64) - step as i64;
                let total = total + step;
                format!(
                    r#"{{"balance":{balance},"parts":[{total},{LARGE}],"share":{share},"total":{total}}}"#
                )
            };
            let mut state: Value = serde_json::from_str(&at(0)).unwrap();
            for step in 1..4 {
                state["parts"][1] = json!(LARGE - 1);
                state = model.reduce(&state, &action, &Value::Null).unwrap().state;
                assert_eq!(state.to_string(), at(step));
            }
        }
    }
}

#[derive(Clone, Serialize, Deserialize, ModelType)]
struct Loose {
    any: Value,
    share: f64,
}

/// A field without a type can get an integer in the place of an equal float.
#[test]
fn an_integer_is_not_the_float_beside_it() {
    let first = Loose {
        any: json!(null),
        share: 0.0,
    };
    let model = ModelBuilder::new("test/loose", "Loose", 1, first)
        .global::<Empty>("Loose", "step", |state, _, _| {
            state.any = json!((1u64 << 53) + 1);
            Ok(())
        })
        .build()
        .unwrap();
    let action = json!({"type":"STEP","scope":"global","input":{}});
    let state: Value = serde_json::from_str(r#"{"any":9007199254740992.0,"share":1}"#).unwrap();
    let next = model.reduce(&state, &action, &Value::Null).unwrap().state;
    assert_eq!(next.to_string(), r#"{"any":9007199254740993,"share":1}"#);
}

#[test]
fn package_scalar_predicates_run_for_initial_values_inputs_and_outputs() {
    use ph_model::{Representation, Scalar};
    #[derive(Serialize, Deserialize, ModelType)]
    struct Code {
        #[ph(scalar = "ProjectCode")]
        code: String,
    }
    let make = |code: &str| {
        ModelBuilder::new("app/code", "Code", 1, Code { code: code.into() })
            .scalar(Scalar::new(
                "ProjectCode",
                Representation::String,
                |value| value.as_str().is_some_and(|v| v.starts_with("PH-")),
            ))
            .global::<Code>("project", "changeCode", |state, input, _| {
                state.code = input.code;
                Ok(())
            })
            .global::<Empty>("project", "breakCode", |state, _, _| {
                state.code.clear();
                Ok(())
            })
            .build()
    };
    assert!(matches!(make("no"), Err(ModelError::Invalid(_))));
    let model = make("PH-1").unwrap();
    assert!(model.accepts_scalar("ProjectCode", &json!("PH-2")).unwrap());
    assert!(
        model
            .validate_input("global", "CHANGE_CODE", &json!({"code":"x"}))
            .is_err()
    );
    assert_eq!(
        model.specification()["scalars"][0]["implementation"],
        "package#ProjectCode"
    );
    let bad = json!({"scope":"global","type":"BREAK_CODE","input":{}});
    assert!(matches!(
        model.reduce(model.initial("global"), &bad, &Value::Null),
        Err(ModelError::Host(_))
    ));
}

#[test]
fn family_and_examples_share_the_same_ids_in_every_version() {
    use ph_model::{Example, OperationInfo, family};
    let build = |version| {
        ModelBuilder::new("lab/view", "View", version, Local::default())
            .state_example(
                "global",
                Example::new("open", Local { open: true }).unwrap(),
            )
            .global::<Empty>("panel", "toggle", |state, _, _| {
                state.open = !state.open;
                Ok(())
            })
            .operation_info(
                "toggle",
                OperationInfo {
                    description: Some("Toggle display".into()),
                    examples: vec![Example::new("click", Empty {}).unwrap()],
                    ..Default::default()
                },
            )
    };
    let first = build(1).build().unwrap();
    let second = build(2)
        .upgrade_from::<Local, Empty>(1, |old, local, _, _| Ok((old, local)))
        .build()
        .unwrap();
    assert!(family([second.clone(), first.clone()]).is_err());
    let versions = family([first, second]).unwrap();
    assert_eq!(versions[0].definition(), versions[1].definition());
    let example = &versions[0].specification()["state"]["global"]["examples"][0];
    assert_eq!(example["value"], r#"{"open":true}"#);
    assert_eq!(
        example["id"],
        definition_id("lab/view", "state-example", &["global", "open"]).unwrap()
    );
    let example = &versions[1].operation("TOGGLE").unwrap()["examples"][0];
    assert_eq!(
        example["id"],
        definition_id(
            "lab/view",
            "operation-example",
            &["panel", "toggle", "click"]
        )
        .unwrap()
    );
    let mut registry = Registry::new();
    registry.register_all(versions).unwrap();
    let state = json!({"global":{"open":true},"local":{},"document":{"version":1}});
    let document =
        json!({"header":{"documentType":"lab/view","id":"id"},"state":state,"initialState":state});
    let next = registry
        .migrate_document("lab/view", 1, 2, &document, &json!({}))
        .unwrap();
    assert_eq!(next["state"]["document"]["version"], 2);
    assert_eq!(next["initialState"]["document"]["version"], 1);
    assert_eq!(next["state"]["global"]["open"], true);
}

#[test]
fn rejects_incomplete_declarations_and_preserves_js_number_spelling() {
    assert!(
        ModelBuilder::new("app/empty", "Empty", 1, Empty {})
            .build()
            .is_err()
    );
    #[derive(Serialize, Deserialize, ModelType)]
    struct Cost {
        budget: f64,
        #[ph(scalar = "PHID")]
        owners: Vec<Option<String>>,
    }
    let model = ModelBuilder::new(
        "app/cost",
        "Cost",
        1,
        Cost {
            budget: 1.0,
            owners: vec![None],
        },
    )
    .build()
    .unwrap();
    let global = &model.specification()["state"]["global"];
    assert_eq!(
        global["materialized"]["initialValue"],
        r#"{"budget":1,"owners":[null]}"#
    );
    assert!(
        global["materialized"]["schema"]
            .as_str()
            .unwrap()
            .contains("owners: [PHID]!")
    );
    assert!(model.accepts_scalar("Amount", &json!({"value":4})).unwrap());
    assert!(
        !model
            .accepts_scalar("Amount_Fiat", &json!({"value":4}))
            .unwrap()
    );
}

#[test]
fn discriminated_state_unions_compile_interfaces_and_validate_typenames() {
    #[derive(Serialize, Deserialize, ModelType)]
    #[ph(interface)]
    struct Named {
        title: String,
    }
    #[derive(Serialize, Deserialize, ModelType)]
    #[ph(implements(Named))]
    struct Note {
        title: String,
        text: String,
    }
    #[derive(Serialize, Deserialize, ModelType)]
    #[ph(implements(Named))]
    struct Link {
        title: String,
        #[ph(scalar = "URL")]
        url: String,
    }
    #[derive(Serialize, Deserialize, ModelType)]
    #[serde(tag = "__typename")]
    enum Entry {
        Note(Note),
        Link(Link),
    }
    #[derive(Serialize, Deserialize, ModelType)]
    struct History {
        entries: Vec<Entry>,
    }
    let model = ModelBuilder::new("lab/history", "History", 1, History { entries: vec![] })
        .build()
        .unwrap();
    let schema = model.specification()["state"]["global"]["materialized"]["schema"]
        .as_str()
        .unwrap();
    assert!(schema.contains("union Entry = Note | Link"));
    assert!(schema.contains("type Note implements Named {"));
    assert!(schema.contains("interface Named {"));
    assert!(
        model
            .validate(
                "global",
                &json!({"entries":[{"__typename":"Note","title":"ok","text":"abc"}]})
            )
            .is_ok()
    );
    assert!(
        model
            .validate(
                "global",
                &json!({"entries":[{"__typename":"Link","title":"bad","text":"abc"}]})
            )
            .is_err()
    );
    let mut def = model.definition().clone();
    def["specifications"][0]["types"][2]["fields"][0]["type"]["name"] = json!("Int");
    assert!(Model::new(def, 1, |_, _, _| unreachable!()).is_err());
}

#[test]
fn input_defaults_fill_private_drafts_without_changing_actions() {
    #[derive(Default, Deserialize, Serialize, ModelType)]
    #[ph(description = "Costs\nFor one invoice")]
    struct Invoice {
        #[ph(description = "Displayed amount", deprecated = "Use total \"cents\"")]
        total: i32,
    }
    #[derive(Deserialize, ModelType)]
    struct Line {
        #[ph(default = 2)]
        quantity: i32,
        #[ph(default=-5)]
        price: i32,
    }
    #[derive(Deserialize, ModelType)]
    #[ph(description = "Optional discount and line quantities")]
    struct Order {
        #[ph(default = false)]
        discount: bool,
        lines: Vec<Line>,
    }
    let model = ModelBuilder::new("lab/invoice", "Invoice", 1, Invoice::default())
        .global::<Order>("sales", "applyOrder", |state, order, ctx| {
            assert!(ctx.action["input"].get("discount").is_none());
            state.total = order
                .lines
                .iter()
                .map(|line| line.quantity * line.price)
                .sum::<i32>()
                - i32::from(order.discount);
            Ok(())
        })
        .build()
        .unwrap();
    let operation = model.operation("APPLY_ORDER").unwrap();
    assert_eq!(
        operation["input"]["description"],
        "Optional discount and line quantities"
    );
    assert_eq!(operation["input"]["fields"][0]["defaultValue"], false);
    let schema = model.specification()["state"]["global"]["materialized"]["schema"]
        .as_str()
        .unwrap();
    assert!(schema.contains("\"\"\"\nCosts\nFor one invoice\n\"\"\""));
    assert!(schema.contains("@deprecated(reason: \"Use total \\\"cents\\\"\")"));
    let action = model
        .action(
            "applyOrder",
            json!({"lines":[{},{"price":9}]}),
            "row",
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
    let next = model
        .reduce(model.initial("global"), &action, &Value::Null)
        .unwrap();
    assert_eq!(next.state, json!({"total":8}));
    assert_eq!(action["input"], json!({"lines":[{},{"price":9}]}));
}

#[test]
fn a_deprecated_input_field_that_is_required_stops_the_build() {
    #[derive(Deserialize, ModelType)]
    struct Deprecated {
        #[ph(deprecated = "Use a new operation")]
        amount: i32,
    }
    let broken = ModelBuilder::new("lab/local", "Local", 1, Local::default())
        .global::<Deprecated>("charge", "claim", |_, input, _| {
            let _ = input.amount;
            Ok(())
        })
        .build();
    assert!(
        matches!(broken,Err(ModelError::Invalid(ref msg)) if msg.contains("required input field"))
    );
}

#[test]
fn preflight_checks_the_same_native_numeric_ranges_as_reduction() {
    #[derive(Serialize, Deserialize, ModelType)]
    struct Limit {
        count: u8,
    }
    let model = ModelBuilder::new("lab/limit", "Limit", 1, Limit { count: 0 })
        .global::<Limit>("rules", "setLimit", |state, input, _| {
            state.count = input.count;
            Ok(())
        })
        .build()
        .unwrap();
    for invalid in [json!(-1), json!(256), json!(0.5)] {
        let input = json!({"count":invalid});
        assert!(matches!(
            model.action("setLimit", &input, "row", "2026-01-01T00:00:00Z"),
            Err(ModelError::Invalid(_))
        ));
        assert!(matches!(
            model.validate("global", &input),
            Err(ModelError::Invalid(_))
        ));
        let check = model
            .validate_input("global", "SET_LIMIT", &input)
            .unwrap_err();
        let action = json!({"scope":"global","type":"SET_LIMIT","input":input});
        assert_eq!(
            model
                .reduce(model.initial("global"), &action, &Value::Null)
                .unwrap_err(),
            check
        );
    }
}

/// A state from a snapshot or an import can be wrong.
#[test]
fn a_state_is_checked_until_the_model_accepts_it() {
    let model = board(1);
    let wrong = json!({"assignedTasks":[{"id":"b","priority":"NONE","tags":[]}],"owner":null});
    let mut checked = false;
    let reduce = |state: &Value, checked: &mut bool, action: Value| {
        let result = model.reduce_checked(state, checked, &action, &Value::Null);
        assert_eq!(
            result.is_ok(),
            model.reduce(state, &action, &Value::Null).is_ok()
        );
        result
    };
    for _ in 0..2 {
        let error = reduce(&wrong, &mut checked, create()).unwrap_err();
        let expected = "global.assignedTasks[0].priority: expected Priority";
        assert_eq!(error, ModelError::Invalid(expected.into()));
        assert!(!checked);
    }
    let right = json!({"assignedTasks":[],"owner":null});
    let next = reduce(&right, &mut checked, create()).unwrap().state;
    assert!(checked);
    // The input and the reducer still refuse the action.
    let error = reduce(&next, &mut checked, create()).unwrap_err();
    assert!(matches!(error, ModelError::Domain(_)));
    let mut input = create();
    input["input"]["task"]["id"] = json!(null);
    let error = reduce(&next, &mut checked, input).unwrap_err();
    assert!(matches!(error, ModelError::Invalid(_)));
    assert!(checked);
}

#[derive(Clone, Serialize, Deserialize, ModelType)]
#[serde(untagged)]
enum Tag {
    Known(Known),
    Free(Free),
}
#[derive(Clone, Serialize, Deserialize, ModelType)]
struct Known {
    #[ph(scalar = "Name")]
    name: String,
}
#[derive(Clone, Serialize, Deserialize, ModelType)]
struct Free {
    name: String,
}
#[derive(Clone, Serialize, Deserialize, ModelType)]
struct Tagged {
    tag: Tag,
}

/// A host cannot tell which member an initial state has when the package refuses
/// a scalar of the first one. So it asks the package for the whole state.
#[test]
fn a_package_decides_about_a_union_in_the_initial_state() {
    let name = Scalar::new("Name", Representation::String, |value| value != "other");
    let tag = Tag::Free(Free {
        name: "other".into(),
    });
    let native = ModelBuilder::new("test/tagged", "Tagged", 1, Tagged { tag })
        .scalar(name)
        .build()
        .unwrap();
    let host = |accepts: bool| {
        Model::new(native.definition().clone(), 1, |_, _, _| unreachable!())?
            .with_state_validator(move |_, _| match accepts {
                true => Ok(()),
                false => Err(ModelError::Invalid("no member".into())),
            })?
            .with_package_validator(|checks, _| {
                Ok(checks.iter().all(|(_, value)| *value != "other"))
            })
    };
    assert!(host(true).is_ok());
    assert!(host(false).is_err());
    // Without a check of a whole state, the host asks about each member.
    let alone = Model::new(native.definition().clone(), 1, |_, _, _| unreachable!()).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let alone = alone.with_package_validator(move |checks, _| {
        count.fetch_add(1, Ordering::Relaxed);
        Ok(checks.iter().all(|(_, value)| *value != "other"))
    });
    let alone = alone.unwrap();
    calls.store(0, Ordering::Relaxed);
    let tag = |name: Value| json!({"tag":{"name":name}});
    alone.validate("global", &tag(json!("known"))).unwrap();
    assert_eq!(calls.swap(0, Ordering::Relaxed), 1);
    alone.validate("global", &tag(json!("other"))).unwrap();
    assert_eq!(calls.swap(0, Ordering::Relaxed), 1);
    assert!(alone.validate("global", &tag(json!(7))).is_err());
}

/// The host of a package gets all questions about one state with one allowance.
#[test]
fn all_questions_about_a_state_share_one_limit() {
    let even = |value: &Value| value.as_f64().is_some_and(|n| n % 2.0 == 0.0);
    let native = ModelBuilder::new("test/tree", "Tree", 1, Tree::default())
        .scalar(Scalar::new("EvenNumber", Representation::Number, even))
        .scalar(Scalar::new("SmallNumber", Representation::Number, |_| true))
        .build()
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let host = Model::new(native.definition().clone(), 1, |_, _, _| unreachable!())
        .unwrap()
        .with_package_validator(move |checks, allowance| {
            count.fetch_add(1, Ordering::Relaxed);
            if allowance.left() == 0.0 {
                return Err(ModelError::TimedOut("late".into()));
            }
            allowance.keep(allowance.left() - 0.125);
            Ok(checks
                .iter()
                .all(|(scalar, n)| *scalar != "EvenNumber" || even(n)))
        })
        .unwrap();
    let validate = |odd: usize| {
        calls.store(0, Ordering::Relaxed);
        let items = (0..odd).map(|n| json!({"n":2 * n + 1,"child":null,"last":null}));
        let result = host.validate(
            "global",
            &json!({"root":null,"more":items.collect::<Vec<_>>()}),
        );
        (result, calls.load(Ordering::Relaxed))
    };
    let late = Err(ModelError::TimedOut("late".into()));
    assert_eq!(validate(1000), (late, 9));
    // The next state has an allowance of its own.
    assert_eq!(validate(3).0, Ok(()));
}

#[derive(Clone, Default, Serialize, Deserialize, ModelType)]
struct Tree {
    root: Option<Branch>,
    more: Vec<Branch>,
}
#[derive(Clone, Serialize, Deserialize, ModelType)]
#[serde(untagged)]
enum Branch {
    Even(Even),
    Small(Small),
}
#[derive(Clone, Serialize, Deserialize, ModelType)]
struct Even {
    #[ph(scalar = "EvenNumber")]
    n: f64,
    child: Option<Box<Branch>>,
}
#[derive(Clone, Serialize, Deserialize, ModelType)]
struct Small {
    #[ph(scalar = "SmallNumber")]
    n: f64,
    child: Option<Box<Branch>>,
    last: Option<bool>,
}

/// The native model tries the members itself, so it is right. The other one
/// asks a package, which only says whether it accepts all values of a call.
#[test]
fn a_package_decides_about_unions_inside_of_unions() {
    let number = |value: &Value| value.as_f64().unwrap_or_default() as u64;
    let even = move |value: &Value| number(value).is_multiple_of(2);
    let small = move |value: &Value| number(value) < 5;
    let native = ModelBuilder::new("test/tree", "Tree", 1, Tree::default())
        .scalar(Scalar::new("EvenNumber", Representation::Number, even))
        .scalar(Scalar::new("SmallNumber", Representation::Number, small))
        .build()
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let host = Model::new(native.definition().clone(), 1, |_, _, _| unreachable!())
        .unwrap()
        .with_package_validator(move |checks, _| {
            count.fetch_add(1, Ordering::Relaxed);
            Ok(checks.iter().all(|(scalar, value)| match *scalar {
                "EvenNumber" => even(value),
                _ => small(value),
            }))
        })
        .unwrap();
    let same = |state: Value| {
        calls.store(0, Ordering::Relaxed);
        let result = host.validate("global", &state);
        assert_eq!(
            result.is_ok(),
            native.validate("global", &state).is_ok(),
            "{state}"
        );
        (result.is_ok(), calls.load(Ordering::Relaxed))
    };
    // Each level has a value that the first member refuses.
    let deep = |last: u64| {
        let end = json!({"n":last,"child":null,"last":null});
        (0..28).fold(end, |child, _| json!({"n":3,"child":child,"last":null}))
    };
    let tree = |root: Value, more: Value| json!({"root":root,"more":more});
    assert_eq!(same(tree(deep(3), json!([]))), (true, 2));
    // Both members refuse the last value.
    let (accepted, asked) = same(tree(deep(7), json!([])));
    assert!(!accepted && asked < 10, "{asked}");
    let list: Vec<_> = (0..1000)
        .map(|n| json!({"n":n % 5,"child":null,"last":null}))
        .collect();
    let (accepted, asked) = same(tree(json!(null), json!(list)));
    assert!(accepted && asked < 10, "{asked}");
    // A package on another computer answers a script: it accepts what it did not
    // hear yet, gets all these questions in one message, and the check runs again.
    // An answer counts only for the same question at the same place.
    type Script = Vec<(String, Option<bool>)>;
    let script = Arc::new(Mutex::new((Script::new(), 0)));
    let asked = script.clone();
    let far = Model::new(native.definition().clone(), 1, |_, _, _| unreachable!())
        .unwrap()
        .with_package_validator(move |checks, _| {
            let question = json!(checks).to_string();
            let (script, at) = &mut *asked.lock().unwrap();
            if script.get(*at).is_none_or(|(other, _)| *other != question) {
                script.truncate(*at);
                script.push((question, None));
            }
            *at += 1;
            Ok(script[*at - 1].1.unwrap_or(true))
        })
        .unwrap();
    let list: Vec<_> = (0..50)
        .map(|n| json!({"n":n as f64 / 11.0,"child":null,"last":null}))
        .collect();
    let state = tree(deep(3), json!(list));
    let mut messages = 0;
    let accepted = loop {
        script.lock().unwrap().1 = 0;
        let accepted = far.validate("global", &state).is_ok();
        let (script, at) = &mut *script.lock().unwrap();
        script.truncate(*at);
        let open: Vec<_> = script
            .iter_mut()
            .filter(|(_, answer)| answer.is_none())
            .collect();
        if open.is_empty() {
            break accepted;
        }
        messages += 1;
        for (question, answer) in open {
            let checks: Vec<(String, Value)> = serde_json::from_str(question).unwrap();
            let right = |(scalar, value): &(String, Value)| match scalar.as_str() {
                "EvenNumber" => even(value),
                _ => small(value),
            };
            *answer = Some(checks.iter().all(right));
        }
    };
    assert_eq!(accepted, native.validate("global", &state).is_ok());
    assert!(accepted && messages <= 4, "{messages}");
    // Any other states, always the same ones.
    let mut seed = 7_u64;
    let mut next = |most: u64| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (seed >> 33) % most
    };
    let mut accepted = 0;
    for _ in 0..2000 {
        let mut chain = || {
            let mut child = json!(null);
            for _ in 0..=next(5) {
                child = json!({"n":next(7),"child":child});
                match next(20) {
                    0 => child["last"] = json!("a text"),
                    1 => child["last"] = json!(true),
                    2 => child["child"] = json!(7),
                    _ => {}
                }
            }
            child
        };
        let state = tree(chain(), json!([chain(), chain()]));
        accepted += usize::from(same(state).0);
    }
    assert!((200..1800).contains(&accepted), "{accepted}");
}
