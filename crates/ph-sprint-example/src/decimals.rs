//! Adds decimal numbers. The states of all hosts must agree in the last digit.
use ph_model::{Model, ModelBuilder, ModelType, Result};
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize, Deserialize, ModelType)]
struct Sum {
    total: f64,
    last: Vec<f64>,
}

#[derive(Serialize, Deserialize, ModelType)]
struct Add {
    values: Vec<f64>,
}

pub fn model() -> Result<Model> {
    ModelBuilder::new("lab/sum", "Sum", 1, Sum::default())
        .global::<Add>("sum", "add", |state, input, _| {
            state.total += input.values.iter().sum::<f64>();
            state.last = input.values;
            Ok(())
        })
        .build()
}
