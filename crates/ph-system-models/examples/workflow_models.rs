//! Export the same structured models used by the native runtime.
ph_model::export_models!(|| ph_system_models::workflows().map(Vec::from));
