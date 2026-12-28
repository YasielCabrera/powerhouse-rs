//! Arguments as a graphql-js resolver receives them. async-graphql fills in
//! the defaults of arguments, but not those of input fields, and it turns a
//! variable without a value into `null`. In GraphQL such a variable counts as
//! absent, so that the default applies. An explicit `null` stays `null`.
use anyhow::{Result, ensure};
use async_graphql::{Context, Error, Name, Positioned, Value, indexmap::IndexMap};
use async_graphql_parser::types::{BaseType, InputValueDefinition, Type};
use async_graphql_value::Value as Literal;
use std::collections::{BTreeMap, BTreeSet};

/// The name of a type without its lists.
pub(crate) fn named(ty: &Type) -> &str {
    match &ty.base {
        BaseType::Named(name) => name,
        BaseType::List(item) => named(item),
    }
}

/// The fields of each input object in a schema.
#[derive(Default)]
pub(crate) struct Inputs(BTreeMap<String, Vec<InputValueDefinition>>);

impl Inputs {
    pub fn insert(&mut self, name: &str, fields: &[Positioned<InputValueDefinition>]) {
        let fields = fields.iter().map(|field| field.node.clone()).collect();
        self.0.insert(name.into(), fields);
    }

    /// The arguments of the current field, with defaults.
    pub fn resolve(
        &self,
        ctx: &Context<'_>,
        declared: &[InputValueDefinition],
    ) -> async_graphql::Result<serde_json::Map<String, serde_json::Value>> {
        let given = &ctx.item.node.arguments;
        let given = given
            .iter()
            .filter_map(|(name, value)| Some((name.node.clone(), substitute(ctx, &value.node)?)))
            .collect();
        self.object(declared, given)
            .map_err(|(name, reason)| Error::new(format!("Argument \"{name}\" {reason}")))?
            .into_iter()
            .map(|(name, value)| Ok((name.to_string(), value.into_json()?)))
            .collect()
    }

    /// The given fields with the defaults of the others.
    pub fn object(
        &self,
        declared: &[InputValueDefinition],
        mut given: IndexMap<Name, Value>,
    ) -> Result<IndexMap<Name, Value>, (Name, String)> {
        let mut result = IndexMap::with_capacity(declared.len());
        for field in declared {
            let (name, ty) = (&field.name.node, &field.ty.node);
            let default = || Some(field.default_value.as_ref()?.node.clone());
            match given.shift_remove(name).or_else(default) {
                Some(value) => {
                    let value = self.value(ty, value).map_err(|e| (name.clone(), e))?;
                    result.insert(name.clone(), value);
                }
                None if ty.nullable => {}
                None => {
                    let reason = format!("of required type \"{ty}\" was not provided.");
                    return Err((name.clone(), reason));
                }
            }
        }
        Ok(result)
    }

    fn value(&self, ty: &Type, value: Value) -> Result<Value, String> {
        if value == Value::Null {
            return if ty.nullable {
                Ok(value)
            } else {
                Err(format!("of non-null type \"{ty}\" must not be null."))
            };
        }
        match (&ty.base, value) {
            (BaseType::List(item), Value::List(values)) => values
                .into_iter()
                .map(|value| self.value(item, value))
                .collect::<Result<_, _>>()
                .map(Value::List),
            // One value stands for a list of one.
            (BaseType::List(item), value) => Ok(Value::List(vec![self.value(item, value)?])),
            (BaseType::Named(name), Value::Object(given)) => match self.0.get(name.as_str()) {
                Some(fields) => {
                    self.object(fields, given)
                        .map(Value::Object)
                        .map_err(|(field, reason)| {
                            format!("has an invalid value: field \"{name}.{field}\" {reason}")
                        })
                }
                None => Ok(Value::Object(given)),
            },
            (BaseType::Named(name), Value::Number(number)) if name == "ID" => {
                Ok(Value::String(number.to_string()))
            }
            (_, value) => Ok(value),
        }
    }

    /// The types of these arguments and of the input objects below them, if the
    /// code of a subgraph changes values of one of their enums or scalars.
    pub fn conversions(
        &self,
        declared: &[InputValueDefinition],
        converts: &dyn Fn(&str) -> bool,
    ) -> serde_json::Value {
        let mut types = serde_json::Map::new();
        let mut found = false;
        let mut open = vec![];
        let mut describe = |fields: &[InputValueDefinition], open: &mut Vec<String>| {
            let fields = fields.iter().map(|field| {
                let ty = &field.ty.node;
                let name = named(ty);
                found |= converts(name);
                open.push(name.into());
                (field.name.node.to_string(), ty.to_string().into())
            });
            serde_json::Value::Object(fields.collect())
        };
        let arguments = describe(declared, &mut open);
        while let Some(name) = open.pop() {
            if let Some(fields) = self.0.get(&name)
                && !types.contains_key(&name)
            {
                types.insert(name, describe(fields, &mut open));
            }
        }
        match found {
            true => serde_json::json!({"arguments": arguments, "types": types}),
            false => serde_json::Value::Null,
        }
    }

    /// Refuse defaults that never end, such as `input A { a: A = {} }`.
    pub fn check(&self) -> Result<()> {
        let mut done = BTreeSet::new();
        for (name, fields) in &self.0 {
            for field in fields {
                self.finite(name, field, &mut vec![], &mut done)?;
            }
        }
        Ok(())
    }
    fn finite<'a>(
        &'a self,
        parent: &'a str,
        field: &'a InputValueDefinition,
        open: &mut Vec<(&'a str, &'a str)>,
        done: &mut BTreeSet<(&'a str, &'a str)>,
    ) -> Result<()> {
        let Some(default) = &field.default_value else {
            return Ok(());
        };
        let key = (parent, field.name.node.as_str());
        ensure!(
            !open.contains(&key),
            "the default of the GraphQL input field {parent}.{} contains itself",
            key.1
        );
        if done.contains(&key) {
            return Ok(());
        }
        open.push(key);
        self.expands(&field.ty.node.base, &default.node, open, done)?;
        open.pop();
        done.insert(key);
        Ok(())
    }
    fn expands<'a>(
        &'a self,
        ty: &'a BaseType,
        value: &'a Value,
        open: &mut Vec<(&'a str, &'a str)>,
        done: &mut BTreeSet<(&'a str, &'a str)>,
    ) -> Result<()> {
        match (ty, value) {
            (BaseType::List(item), Value::List(values)) => values
                .iter()
                .try_for_each(|value| self.expands(&item.base, value, open, done)),
            (BaseType::List(item), value) => self.expands(&item.base, value, open, done),
            (BaseType::Named(name), Value::Object(given)) => {
                for field in self.0.get(name.as_str()).into_iter().flatten() {
                    match given.get(&field.name.node) {
                        Some(value) => self.expands(&field.ty.node.base, value, open, done)?,
                        None => self.finite(name, field, open, done)?,
                    }
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// The value of an argument, or `None` if it is a variable without a value.
pub(crate) fn substitute(ctx: &Context<'_>, value: &Literal) -> Option<Value> {
    Some(match value {
        Literal::Variable(name) => {
            let env = ctx.query_env;
            let definitions = &env.operation.node.variable_definitions;
            let default = || {
                let definition = definitions.iter().find(|v| v.node.name.node == *name)?;
                Some(&definition.node.default_value.as_ref()?.node)
            };
            env.variables.get(name).or_else(default)?.clone()
        }
        Literal::List(values) => Value::List(
            values
                .iter()
                .map(|value| substitute(ctx, value).unwrap_or_default())
                .collect(),
        ),
        Literal::Object(fields) => Value::Object(
            fields
                .iter()
                .filter_map(|(name, value)| Some((name.clone(), substitute(ctx, value)?)))
                .collect(),
        ),
        value => value.clone().into_const()?,
    })
}
