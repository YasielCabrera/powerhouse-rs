//! What a caller learns about an error of a reducer.
use anyhow::{Context, Result};
use ph_model::{Model, Registry};
use ph_reactor::{Action, Creation, Outcome, Reactor};
use serde_json::{Value, json};

/// The message, code and name of the last of these operations.
async fn refused(model: Model, inputs: &[(&str, Value)]) -> Result<Value> {
    let kind = model.definition()["model"]["documentType"].clone();
    let kind = kind.as_str().context("no type")?;
    let mut registry = Registry::new();
    registry.register_all([model])?;
    let reactor = Reactor::memory(registry)?;
    let created = reactor.create(kind, Creation::default()).await?;
    let key = created.document().await?.key();
    let mut last = None;
    for (kind, input) in inputs {
        let action = Action::new(kind, input.clone());
        let job = reactor.execute(&key, vec![action]).await?;
        last = job
            .result
            .context("no result")?
            .outcomes
            .into_values()
            .last();
    }
    let Some(Outcome::ReducerError {
        message,
        code,
        name,
    }) = last
    else {
        anyhow::bail!("not refused: {last:?}");
    };
    Ok(json!([message, code, name]))
}

#[tokio::test]
async fn a_declared_error_has_its_name_beside_its_own_message() -> Result<()> {
    let same = json!({"address":"0xAb"});
    let add = [("ADD_MEMBER", same.clone()), ("ADD_MEMBER", same)];
    assert_eq!(
        refused(ph_system_models::group()?, &add).await?,
        json!([
            "Address is already a member: 0xAb",
            "DUPLICATE_MEMBER",
            "DuplicateMember"
        ])
    );
    let model =
        || anyhow::Ok(ph_model_js::load("../../interop/reducers.ts", "Reducers")?.remove(0));
    let fail = |kind: &str| [("FAIL", json!({ "kind": kind }))];
    assert_eq!(
        refused(model()?, &fail("declared")).await?,
        json!(["declared", "DECLARED", "Declared"])
    );
    assert_eq!(
        refused(model()?, &fail("custom")).await?,
        json!(["custom failure", "REDUCER_ERROR", null])
    );
    Ok(())
}
