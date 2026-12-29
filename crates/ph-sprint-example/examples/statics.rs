// Compile just these models into a standalone guest.
#[path = "../src/statics.rs"]
mod statics;

ph_model::export_models!(statics::models);
