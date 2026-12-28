//! A document that a client made before its first write.
use anyhow::Result;
use ph_history::{Created, Creation};
use ph_wire::Fault;
use serde_json::{Value, json};

/// A draft of version 1, with another version in its second operation.
fn draft(to: u64) -> Result<Value> {
    let mut draft = Creation::default().draft(&ph_examples::sprint()?, json!({}))?;
    assert_eq!(draft["state"]["document"]["version"], 1);
    let upgrade = &mut draft["operations"]["document"][1];
    upgrade["input"]["toVersion"] = json!(to);
    upgrade["action"]["input"]["toVersion"] = json!(to);
    Ok(draft)
}

#[test]
fn a_model_without_a_version_writes_0_in_its_draft() -> Result<()> {
    for to in [0, 1] {
        let stored = &Created::from_draft(&draft(to)?)?.actions[1];
        assert_eq!(stored.kind, "UPGRADE_DOCUMENT");
        assert_eq!(stored.input["fromVersion"], 0);
        assert_eq!(stored.input["toVersion"], 1);
    }
    let mut from = draft(1)?;
    from["operations"]["document"][1]["input"]["fromVersion"] = json!(1);
    from["operations"]["document"][1]["action"]["input"]["fromVersion"] = json!(1);
    let mut unsigned = draft(1)?;
    unsigned["operations"]["document"][0]["hash"] = json!("a");
    for draft in [draft(2)?, from, unsigned, json!({})] {
        let error = Created::from_draft(&draft).err().expect("refused");
        let code = Fault::of(&error).map(Fault::name);
        assert_eq!(code, Some(Fault::BAD_USER_INPUT.name()), "{error:#}");
    }
    let error = Created::from_draft(&draft(2)?).err().expect("refused");
    let text = error.to_string();
    assert!(text.contains("toVersion 2"), "{text}");
    Ok(())
}
