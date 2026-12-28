// Compile just this model into a standalone guest.
#[allow(dead_code)]
#[path = "../src/options.rs"]
mod options;

ph_model::export_model!(options::model);
