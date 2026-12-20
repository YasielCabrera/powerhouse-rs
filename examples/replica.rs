//! A Rust application can package the materialized definition beside the
//! executable and attach its own native reducer. Run npm run build once.
use anyhow::{Result, ensure};
use powerhouse_rs::{Action, Model, Replica, signing::Identity, state_hash};
use serde_json::json;
use std::fs;

fn main() -> Result<()> {
    let definition = fs::read("target/ledger.definition.json")?;
    let mut model = Model::from_definition(serde_json::from_slice(&definition)?, |state, a| {
        ledger::reduce(state, &a.kind, &a.input).map_err(anyhow::Error::msg)
    })?;
    ensure!(model.id == ledger::ID && model.version == ledger::VERSION);
    ensure!(model.initial == json!(ledger::Ledger::default()));

    let signer = Identity::ephemeral();
    let mut document = Replica::create("local", &model, &signer)?;
    document.edit(
        &mut model,
        Action::new("ADD_ENTRY", json!({"id":"a", "label":"x", "points":2})),
        &signer,
    )?;
    document.validate(&mut model)?;
    let state = document.state(&mut model)?;
    // Also computed by the TypeScript host in interop/model.test.ts.
    ensure!(state_hash(&state)? == "0PmBwcnnumzfx6NTM2y1Qvnd3Us=");
    println!("{} v{}  {state}", model.id, model.version);
    Ok(())
}
