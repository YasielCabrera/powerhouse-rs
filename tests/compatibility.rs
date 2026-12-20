use powerhouse_rs::{
    Action, Operation, operation_id,
    signing::{self, Identity},
    state_hash,
};
use serde_json::{Value, json};

#[test]
fn verify_real_typescript_envelopes_and_replay_natively() -> anyhow::Result<()> {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/typescript.json"))?;
    let mut global = Value::Null;
    let mut count = 0;
    for env in fixture["envelopes"].as_array().unwrap() {
        for row in env["operations"].as_array().unwrap() {
            let doc = row["context"]["documentId"].as_str().unwrap();
            let op: Operation = serde_json::from_value(row["operation"].clone())?;
            signing::verify(doc, &op.action)?;
            assert_eq!(
                op.id,
                operation_id(doc, &op.action.scope, "main", &op.action.id)
            );
            match op.action.kind.as_str() {
                "CREATE_DOCUMENT" => assert_eq!(op.action.input["model"], ledger::ID),
                "UPGRADE_DOCUMENT" => global = op.action.input["initialState"]["global"].clone(),
                other => {
                    global = ledger::reduce(&global, other, &op.action.input).unwrap();
                    assert_eq!(op.hash, state_hash(&global)?);
                }
            }
            count += 1;
        }
    }
    assert_eq!(count, 3);
    assert_eq!(global["total"], 2);
    Ok(())
}

#[test]
fn v2_binds_document_user_action_and_signature() -> anyhow::Result<()> {
    let mut signed = Action::new("SET_TITLE", json!({"title":"Café 🦀"}));
    Identity::ephemeral().sign("lab", &mut signed, "")?;
    signing::verify("lab", &signed)?;
    assert!(signing::verify("other", &signed).is_err());
    let mut changed = signed.clone();
    changed.input["title"] = "Changed".into();
    assert!(signing::verify("lab", &changed).is_err());
    let mut changed = signed.clone();
    changed.context.as_mut().unwrap()["signer"]["user"]["chainId"] = 2.into();
    assert!(signing::verify("lab", &changed).is_err());
    let sig = &mut signed.context.as_mut().unwrap()["signer"]["signatures"][0];
    *sig = sig.as_str().unwrap().replace(", , ", ", altered, ").into();
    assert!(signing::verify("lab", &signed).is_err());
    Ok(())
}

#[test]
fn canonical_json_matches_the_typescript_utf16_and_number_rules() {
    let global = json!({"β":10,"😀":100,"�":-21,"a":1e-7,"x":1e20});
    assert_eq!(state_hash(&global).unwrap(), "UsIzMDu61wUSji1eMUrJPNr0Pjs=");
    assert_eq!(
        operation_id("doc", "global", "main", "one"),
        "2f9f5e81247f52835948f4f547eab721"
    );
}
