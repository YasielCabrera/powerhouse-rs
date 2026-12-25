use anyhow::Result;
use ph_sdk::{Action, Archive, Client, OperationFilter, Reactor};
use serde_json::json;

#[tokio::test]
async fn a_copy_of_an_archive_is_a_document_of_its_own() -> Result<()> {
    let client = Client::new(Reactor::memory(ph_examples::registry()?)?);
    let plan = client.create_named(ph_examples::SPRINT, "Plan").await?;
    let goal = |goal: &str| Action::new("SET_GOAL", json!({"goal": goal}));
    client.apply(&plan.key(), goal("Then")).await?;
    let file = client.export(&plan.key()).await?.encode()?;
    client.apply(&plan.key(), goal("Now")).await?;

    let copy = client
        .import_copy(Archive::decode(&file)?, "Earlier plan")
        .await?;
    assert_ne!(copy.key(), plan.key());
    assert_eq!(copy.header.name, "Earlier plan");
    assert_eq!(copy.state["global"]["goal"], "Then");
    let filter = OperationFilter::default();
    let rows = client.read().operations(&copy.key(), &filter).await?;
    assert!(
        rows.iter()
            .all(|row| row.operation.action.kind != "SET_GOAL")
    );
    // The document of the file stays as it is, and both can change.
    client.apply(&copy.key(), goal("Later")).await?;
    let plan = client.read().require(&plan.key()).await?;
    assert_eq!(plan.state["global"]["goal"], "Now");

    // Only the operations count.
    let other = json!({"global": {"goal": "Never"}});
    for state in [None, Some(other)] {
        let mut file = Archive::decode(&file)?;
        file.state = state;
        let copy = client.import_copy(file, "Plan").await?;
        assert_eq!(copy.state["global"]["goal"], "Then");
    }
    // A rule refused this one, and the store of the file knows why.
    let mut file = Archive::decode(&file)?;
    let last = file.operations.get_mut("global").unwrap().last_mut();
    last.unwrap().denied_reason = Some("missing grant".into());
    let copy = client.import_copy(file, "Plan").await?;
    assert_ne!(copy.state["global"]["goal"], "Then");
    Ok(())
}
