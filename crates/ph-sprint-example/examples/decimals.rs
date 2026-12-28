// Compile just this model into a standalone guest.
#[path = "../src/decimals.rs"]
mod decimals;

ph_model::export_model!(decimals::model);
