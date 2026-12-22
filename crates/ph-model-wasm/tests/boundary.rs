use ph_model::{DomainError, ModelError, Value, json};
use ph_model_wasm::{WasmOptions, load_embedded};

fn fixture(response: &Value, run: &str, output: &str) -> Vec<u8> {
    let data = serde_json::to_vec(response).unwrap();
    let encoded = data
        .iter()
        .map(|b| format!("\\{b:02x}"))
        .collect::<String>();
    wat::parse_str(format!(
        r#"(module
        (memory (export "memory") 1)
        (data (i32.const 4096) "{encoded}")
        (func (export "prepare") (param i32) (result i32) i32.const 0)
        (func (export "run") (result i32) {run} i32.const {len})
        (func (export "output") (result i32) {output}))"#,
        len = data.len()
    ))
    .unwrap()
}

#[test]
fn rejects_imports_and_missing_abi() {
    let imported = wat::parse_str(r#"(module (import "host" "get" (func)))"#).unwrap();
    assert!(matches!(load_embedded(&imported),Err(ModelError::Host(m)) if m.contains("import")));
    for bad in [
        wat::parse_str("(module)").unwrap(),
        vec![0, 1, 2],
        fixture(&json!({"value":{"abi":4}}), "", "i32.const 4096"),
    ] {
        assert!(matches!(load_embedded(&bad), Err(ModelError::Host(_))));
    }
}

#[test]
fn bounds_fuel_memory_module_and_output() {
    let limits = WasmOptions {
        fuel: 5000,
        max_memory_bytes: 65536,
        max_frame_bytes: 512,
        ..Default::default()
    };
    let cases = [
        (
            fixture(&json!({}), "(loop br 0)", "i32.const 4096"),
            "node.modelLimits.callSeconds is 5000 WebAssembly instructions",
        ),
        (
            fixture(&json!({}), "i32.const 1 memory.grow drop", "i32.const 4096"),
            "node.modelLimits.workerMemoryMb",
        ),
        (
            fixture(&json!({}), "", "i32.const -1"),
            "invalid output buffer",
        ),
        (
            fixture(&json!({"value":"x".repeat(513)}), "", "i32.const 4096"),
            "node.modelLimits.maxMessageBytes is 512",
        ),
    ];
    for (bad, expected) in cases {
        let error = limits.load_embedded(&bad).err().unwrap();
        assert!(
            matches!(&error, ModelError::Host(text) if text.contains(expected)),
            "{expected}: {error}"
        );
    }
    let tiny = WasmOptions {
        max_module_bytes: 1,
        ..Default::default()
    };
    assert!(
        matches!(tiny.load_embedded(&[0;2]),Err(ModelError::Host(m)) if m.contains("module size"))
    );
}

#[test]
fn guest_protocol_and_validation_are_shared_by_both_hosts() {
    let models = [ph_sprint_example::model().unwrap()];
    let call = |request: Value| {
        let bytes = ph_model::wasm::exchange(Ok(&models), &serde_json::to_vec(&request).unwrap());
        serde_json::from_slice::<Value>(&bytes).unwrap()
    };
    let description = call(json!({"method":"describe"}));
    let guest = fixture(&description, "", "i32.const 4096");
    assert_eq!(
        description["value"]["models"][0]["definition"],
        *models[0].definition()
    );
    // A description alone cannot satisfy the executable state validator.
    assert!(
        matches!(load_embedded(&guest),Err(ModelError::Host(message)) if message.contains("invalid state response"))
    );
    let state = models[0].initial("global");
    assert_eq!(
        call(json!({"method":"validateState","scope":"global","state":state})),
        json!({"value":true})
    );
    let action = json!({"type":"COMPLETE_TASK","scope":"global","input":{"id":"missing"}});
    let packet = call(json!({"method":"reduce","state":state,"action":action}));
    assert_eq!(
        packet["error"],
        json!({"kind":"domain","code":"MISSING_TASK","message":"MissingTask"})
    );
    assert_eq!(
        models[0].reduce(state, &action, &Value::Null).unwrap_err(),
        ModelError::Domain(DomainError::new("MISSING_TASK", "MissingTask"))
    );
    let malformed_state =
        call(json!({"method":"validateState","scope":"global","state":{"name":1}}));
    assert_eq!(malformed_state["error"]["kind"], "invalid");
    let invalid = call(json!({"method":"reduce","index":7,"state":{},"action":{}}));
    assert_eq!(invalid["error"]["kind"], "invalid");
}
