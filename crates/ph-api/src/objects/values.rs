//! The arguments of a request, read where they are. A request can use one
//! large variable in thousands of fields, so nothing here copies a value.
use async_graphql::Variables;
use async_graphql_parser::types::OperationDefinition;
use async_graphql_value::{ConstValue, Value as Input};
use std::collections::HashMap;

/// The variables of an operation with their defaults.
pub(crate) struct Known<'a> {
    given: &'a Variables,
    defaults: HashMap<&'a str, &'a ConstValue>,
}
impl<'a> Known<'a> {
    pub fn new(given: &'a Variables, operation: Option<&'a OperationDefinition>) -> Self {
        let definitions = operation.into_iter().flat_map(|o| &o.variable_definitions);
        let defaults = definitions.filter_map(|v| {
            let default = v.node.default_value.as_ref()?;
            Some((v.node.name.node.as_str(), &default.node))
        });
        Self {
            given,
            defaults: defaults.collect(),
        }
    }
    fn find(&self, name: &str) -> Option<&'a ConstValue> {
        let default = || self.defaults.get(name).copied();
        self.given.get(name).or_else(default)
    }
}

static NULL: ConstValue = ConstValue::Null;

#[derive(Clone, Copy)]
enum Place<'a> {
    /// In the text of the query. It can use variables.
    Text(&'a Input),
    Variable(&'a ConstValue),
}
/// One value in the arguments. Like in JSON, a part that is not there is null.
#[derive(Clone, Copy)]
pub(crate) struct Argument<'a> {
    place: Place<'a>,
    known: &'a Known<'a>,
}
impl<'a> Argument<'a> {
    pub fn new(value: &'a Input, known: &'a Known<'a>) -> Self {
        let place = match value {
            Input::Variable(name) => Place::Variable(known.find(name).unwrap_or(&NULL)),
            value => Place::Text(value),
        };
        Self { place, known }
    }
    fn constant(self, value: &'a ConstValue) -> Self {
        Self {
            place: Place::Variable(value),
            ..self
        }
    }
    pub fn is_null(self) -> bool {
        matches!(
            self.place,
            Place::Text(Input::Null) | Place::Variable(ConstValue::Null)
        )
    }
    pub fn text(self) -> Option<&'a str> {
        match self.place {
            Place::Text(Input::String(text)) | Place::Variable(ConstValue::String(text)) => {
                Some(text)
            }
            Place::Text(Input::Enum(name)) | Place::Variable(ConstValue::Enum(name)) => Some(name),
            _ => None,
        }
    }
    /// A field of an object.
    pub fn get(self, name: &str) -> Self {
        let found = match self.place {
            Place::Text(Input::Object(fields)) => {
                fields.get(name).map(|value| Self::new(value, self.known))
            }
            Place::Variable(ConstValue::Object(fields)) => {
                fields.get(name).map(|value| self.constant(value))
            }
            _ => None,
        };
        found.unwrap_or_else(|| self.constant(&NULL))
    }
    /// The fields of an object, and nothing for another value.
    pub fn fields(self) -> impl Iterator<Item = (&'a str, Self)> {
        let count = match self.place {
            Place::Text(Input::Object(fields)) => fields.len(),
            Place::Variable(ConstValue::Object(fields)) => fields.len(),
            _ => 0,
        };
        (0..count).filter_map(move |n| match self.place {
            Place::Text(Input::Object(fields)) => {
                let (name, value) = fields.get_index(n)?;
                Some((name.as_str(), Self::new(value, self.known)))
            }
            Place::Variable(ConstValue::Object(fields)) => {
                let (name, value) = fields.get_index(n)?;
                Some((name.as_str(), self.constant(value)))
            }
            _ => None,
        })
    }
    /// The values of a list, and nothing for another value.
    pub fn items(self) -> impl Iterator<Item = Self> {
        let count = match self.place {
            Place::Text(Input::List(items)) => items.len(),
            Place::Variable(ConstValue::List(items)) => items.len(),
            _ => 0,
        };
        (0..count).filter_map(move |n| match self.place {
            Place::Text(Input::List(items)) => Some(Self::new(items.get(n)?, self.known)),
            Place::Variable(ConstValue::List(items)) => Some(self.constant(items.get(n)?)),
            _ => None,
        })
    }
}
