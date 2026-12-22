//! Optional cross-check against unmodified code-first authoring fixtures
//! from a separate TypeScript checkout. Only the fixture bytes are copied.
use ph_model::{Registry, Value, json};
use std::{env, fs, path::PathBuf};

#[test]
#[ignore = "set PH_TS_SOURCE to a Powerhouse TypeScript checkout"]
fn declared_reactor_ledger_and_invoices_run_without_rebuilding_the_source_tree() {
    let source = PathBuf::from(env::var_os("PH_TS_SOURCE").expect("set PH_TS_SOURCE"));
    let dir = tempfile::tempdir_in(".").unwrap();
    let ledger = dir.path().join("ledger.ts");
    fs::copy(
        source.join("packages/reactor/test/core/fixtures/declared-ledger.ts"),
        &ledger,
    )
    .unwrap();
    let fixture = source.join("packages/document-model/test/tooling/fixtures/control/src");
    for filename in ["invoice.ts", "helper.ts"] {
        fs::copy(fixture.join(filename), dir.path().join(filename)).unwrap();
    }
    let mut registry = Registry::new();
    for entry in [&ledger, &dir.path().join("invoice.ts")] {
        registry
            .register_all(ph_model_js::load(entry.to_str().unwrap(), "").unwrap())
            .unwrap();
    }
    assert_eq!(registry.iter().count(), 4);
    let v1 = registry.get("test/ledger", 1).unwrap();
    let v2 = registry.get("test/ledger", 2).unwrap();
    let input = json!({"scope":"global","type":"ADD_AMOUNT","input":{"amount":87}});
    let first = v1
        .reduce(v1.initial("global"), &input, &Value::Null)
        .unwrap();
    let state = registry
        .migrate(v1.id(), 1, 2, &json!({"global":first.state,"local":{}}))
        .unwrap();
    assert_eq!(state["global"], json!({"total":87,"currency":"USD"}));
    let change = json!({"scope":"global","type":"SET_CURRENCY","input":{"currency":"EUR"}});
    assert!(v1.reduce(&first.state, &change, &Value::Null).is_err());
    assert_eq!(
        v2.reduce(&state["global"], &change, &Value::Null)
            .unwrap()
            .state,
        json!({"total":87,"currency":"EUR"})
    );
    let invoice = registry.latest("test/invoice").unwrap();
    let title = json!({"scope":"global","type":"SET_TITLE","input":{"title":"  Launch  "}});
    assert_eq!(
        invoice
            .reduce(invoice.initial("global"), &title, &Value::Null)
            .unwrap()
            .state["title"],
        "Launch"
    );
}
