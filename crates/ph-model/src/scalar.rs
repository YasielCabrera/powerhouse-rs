//! Package-defined scalars. The predicate is executable behavior and is never
//! reconstructed from its metadata alone.
use crate::{Value, json};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Representation {
    String,
    Number,
    Boolean,
    Object,
    Json,
}

impl Representation {
    fn spelling(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Number => "number",
            Self::Boolean => "boolean",
            Self::Object => "json-object",
            Self::Json => "json",
        }
    }
}

#[derive(Clone)]
pub struct Scalar {
    pub(crate) name: String,
    description: String,
    representation: Representation,
    pub(crate) validate: Arc<dyn Fn(&Value) -> bool + Send + Sync>,
}

impl Scalar {
    pub fn new(
        name: impl Into<String>,
        representation: Representation,
        validate: impl Fn(&Value) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            name: name.into(),
            representation,
            description: String::new(),
            validate: Arc::new(validate),
        }
    }

    pub fn description(mut self, text: impl Into<String>) -> Self {
        self.description = text.into();
        self
    }

    pub(crate) fn reference(&self) -> Value {
        json!({
            "name":self.name, "implementation":format!("package#{}",self.name), "coercionProfile":"catalog-v1",
            "definition":{
                "kind":"powerhouse.scalar", "formatVersion":1,"name":self.name,
                "representation":self.representation.spelling(),"description":self.description,
                "coercion":{"source":"derived"},"coercionProfile":"catalog-v1"
            }
        })
    }
}
