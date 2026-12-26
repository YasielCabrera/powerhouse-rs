//! Export the same structured models used by the native runtime.
ph_model::export_models!(|| Ok(vec![ph_examples::sprint()?, ph_examples::ledger()?]));
