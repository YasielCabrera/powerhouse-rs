//! What code outside of this program needs to know about the field that it
//! resolves: the types of the result, and the operation of the client.
use crate::{
    Subgraph,
    arguments::{Inputs, named},
    scalars::{Given, substitute},
};
use async_graphql::{Name, dynamic::ResolverContext, indexmap::IndexMap};
use async_graphql_parser::types::{
    Field, InputValueDefinition, OperationType, Selection, SelectionSet, Type, TypeDefinition,
    TypeKind,
};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

/// The variables of one operation go to the code with each field. Larger ones
/// stay here.
const MAX_VARIABLES: usize = 16 * 1024;

/// What a client asked for. Only a mutation may write.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OperationKind {
    #[default]
    Query,
    Mutation,
    Subscription,
}
impl OperationKind {
    pub(crate) fn of(ctx: &ResolverContext<'_>) -> Self {
        match ctx.query_env.operation.node.ty {
            OperationType::Query => Self::Query,
            OperationType::Mutation => Self::Mutation,
            OperationType::Subscription => Self::Subscription,
        }
    }
}

/// The operations that have ended since somebody asked.
#[derive(Clone, Default)]
pub struct Ended(Arc<Mutex<Vec<u64>>>);
impl Ended {
    fn list(&self) -> MutexGuard<'_, Vec<u64>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Take at most this many. The others stay for the next time.
    pub fn take(&self, most: usize) -> Vec<u64> {
        let mut list = self.list();
        let rest = list.len().saturating_sub(most);
        list.split_off(rest)
    }
    pub fn extend(&self, operations: Vec<u64>) {
        self.list().extend(operations);
    }
}
/// One operation of a client. All its fields share it.
#[derive(Clone)]
pub struct Operation(Arc<State>);
struct State {
    number: u64,
    variables: OnceLock<Value>,
    followers: Mutex<Vec<Weak<Mutex<Vec<u64>>>>>,
}
impl Default for Operation {
    fn default() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(Arc::new(State {
            number: NEXT.fetch_add(1, Ordering::Relaxed),
            variables: OnceLock::new(),
            followers: Mutex::default(),
        }))
    }
}
impl Operation {
    /// The number of the operation in this program. `ended` gets it after the
    /// last field.
    pub fn follow(&self, ended: &Ended) -> u64 {
        let own = Arc::downgrade(&ended.0);
        let followers = self.0.followers.lock();
        let mut followers = followers.unwrap_or_else(PoisonError::into_inner);
        if !followers.iter().any(|other| other.ptr_eq(&own)) {
            followers.push(own);
        }
        self.0.number
    }
    /// All variables with their defaults, or null if they are large.
    fn variables(&self, ctx: &ResolverContext<'_>) -> &Value {
        self.0.variables.get_or_init(|| {
            let env = ctx.query_env;
            let mut all = Map::new();
            for definition in &env.operation.node.variable_definitions {
                let name = &definition.node.name.node;
                let default = || Some(&definition.node.default_value.as_ref()?.node);
                if let Some(value) = env.variables.get(name).or_else(default) {
                    all.insert(name.to_string(), json!(value));
                }
            }
            let all = Value::Object(all);
            match all.to_string().len() <= MAX_VARIABLES {
                true => all,
                false => Value::Null,
            }
        })
    }
}
impl Drop for State {
    fn drop(&mut self) {
        let followers = self.followers.get_mut();
        for ended in followers.unwrap_or_else(PoisonError::into_inner) {
            if let Some(ended) = ended.upgrade() {
                Ended(ended).extend(vec![self.number]);
            }
        }
    }
}

struct Shape {
    ty: Type,
    arguments: Vec<InputValueDefinition>,
    /// Whether a resolver gives the value.
    custom: bool,
}
/// A part of a selection, and the object types that it is for.
type Part<'a> = (&'a Field, BTreeSet<&'a str>);
/// What the parts of one field need.
struct Around<'a, 'c> {
    ctx: &'a ResolverContext<'c>,
    inputs: &'a Inputs,
    graph: &'a dyn Subgraph,
}
/// The object types of a schema, and those of each interface and union.
#[derive(Default)]
pub(crate) struct Types {
    fields: BTreeMap<String, BTreeMap<String, Shape>>,
    possible: BTreeMap<String, BTreeSet<String>>,
}
impl Types {
    pub fn insert(&mut self, definition: &TypeDefinition, graph: &dyn Subgraph) {
        let name = definition.name.node.to_string();
        match &definition.kind {
            TypeKind::Object(object) => {
                for interface in &object.implements {
                    let interface = interface.node.to_string();
                    let possible = self.possible.entry(interface).or_default();
                    possible.insert(name.clone());
                }
                let fields = self.fields.entry(name.clone()).or_default();
                fields.extend(object.fields.iter().map(|field| {
                    let field = &field.node;
                    let custom = graph.custom_field(&name, &field.name.node);
                    let shape = Shape {
                        custom,
                        ty: field.ty.node.clone(),
                        arguments: field.arguments.iter().map(|a| a.node.clone()).collect(),
                    };
                    (field.name.node.to_string(), shape)
                }));
            }
            TypeKind::Interface(_) => {
                self.possible.entry(name).or_default();
            }
            TypeKind::Union(union) => {
                let members = union.members.iter().map(|m| m.node.to_string());
                self.possible.entry(name).or_default().extend(members);
            }
            _ => {}
        }
    }
    /// The object types that a value of this type can have. A scalar or an enum
    /// has none.
    fn objects<'a>(&'a self, name: &'a str) -> BTreeSet<&'a str> {
        match self.possible.get(name) {
            Some(possible) => possible.iter().map(String::as_str).collect(),
            None if self.fields.contains_key(name) => [name].into(),
            None => BTreeSet::new(),
        }
    }
    /// The parts of this field that the client asks for, and the types that
    /// they can have: `{"Pet":["Cat"],"Cat":{"name":"String!"}}`.
    pub fn selection(
        &self,
        ctx: &ResolverContext<'_>,
        ty: &Type,
        inputs: &Inputs,
        graph: &dyn Subgraph,
    ) -> (Value, Map<String, Value>) {
        let around = Around { ctx, inputs, graph };
        let (mut types, field) = (Map::new(), &ctx.item.node);
        let selection = self.select(&[named(ty)].into(), field, &around, &mut types);
        (selection, types)
    }
    /// The fields of a selection without its fragments.
    fn parts<'a>(
        &'a self,
        set: &'a SelectionSet,
        parents: &BTreeSet<&'a str>,
        ctx: &'a ResolverContext<'_>,
        parts: &mut Vec<Part<'a>>,
    ) {
        for item in &set.items {
            let (condition, set) = match &item.node {
                Selection::Field(field) => {
                    parts.push((&field.node, parents.clone()));
                    continue;
                }
                Selection::InlineFragment(fragment) => {
                    let fragment = &fragment.node;
                    (fragment.type_condition.as_ref(), &fragment.selection_set)
                }
                Selection::FragmentSpread(spread) => {
                    let fragments = &ctx.query_env.fragments;
                    let Some(fragment) = fragments.get(&spread.node.fragment_name.node) else {
                        continue;
                    };
                    let fragment = &fragment.node;
                    (Some(&fragment.type_condition), &fragment.selection_set)
                }
            };
            let parents = match condition {
                Some(condition) => {
                    let objects = self.objects(&condition.node.on.node);
                    parents.intersection(&objects).copied().collect()
                }
                None => parents.clone(),
            };
            self.parts(&set.node, &parents, ctx, parts);
        }
    }
    fn select(
        &self,
        names: &BTreeSet<&str>,
        field: &Field,
        around: &Around<'_, '_>,
        types: &mut Map<String, Value>,
    ) -> Value {
        let mut parents = BTreeSet::new();
        for name in names {
            let objects = self.objects(name);
            if self.possible.contains_key(*name) {
                types.insert((*name).into(), json!(objects));
            }
            for object in &objects {
                types.entry(*object).or_insert_with(|| json!({}));
            }
            parents.extend(objects);
        }
        let mut parts = vec![];
        let ctx = around.ctx;
        self.parts(&field.selection_set.node, &parents, ctx, &mut parts);
        let parts = parts.into_iter().map(|(part, on)| {
            let name = part.name.node.as_str();
            let mut next = BTreeSet::new();
            let mut custom = false;
            let mut declared = None;
            for parent in &on {
                let shapes = self.fields.get(*parent);
                if let Some(shape) = shapes.and_then(|shapes| shapes.get(name)) {
                    types[*parent][name] = json!(shape.ty.to_string());
                    next.insert(named(&shape.ty));
                    custom |= shape.custom;
                    declared.get_or_insert(&shape.arguments);
                }
            }
            let given = part.arguments.iter();
            let env = ctx.query_env;
            let given = given.filter_map(|(name, value)| {
                let value = substitute(&env.operation.node, &env.variables, &value.node)?;
                Some((name.node.clone(), value))
            });
            let given: IndexMap<Name, _> = given.collect();
            let mut result = json!({
                "name": name,
                "alias": part.alias.as_ref().map(|alias| &alias.node),
                "selection": self.select(&next, part, around, types),
            });
            let inputs = around.inputs;
            result["arguments"] = match declared {
                Some(declared) => {
                    let graph = around.graph;
                    let converts = |leaf: &str| graph.converts(leaf);
                    result["inputs"] = inputs.conversions(declared, &converts);
                    let parsed = ctx.data_opt().map(|parsed| Given { parsed, graph });
                    let read = inputs.object(declared, given.clone(), parsed.as_ref());
                    json!(read.unwrap_or(given))
                }
                None => json!(given),
            };
            if custom {
                result["resolver"] = json!(true);
            }
            if on != parents {
                result["on"] = json!(on);
            }
            result
        });
        parts.collect()
    }
}

/// The facts for the `info` of a JavaScript resolver.
pub(crate) fn describe(
    ctx: &ResolverContext<'_>,
    operation: &Operation,
    ty: &Type,
    types: Map<String, Value>,
    inputs: &Value,
) -> Value {
    json!({
        "returnType": ty.to_string(),
        "types": types,
        "inputs": inputs,
        "alias": ctx.field().alias(),
        "path": ctx.path_node,
        "operationName": ctx.query_env.operation_name,
        "variables": operation.variables(ctx),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_follower_learns_once_that_an_operation_has_ended() {
        let (ended, gone) = (Ended::default(), Ended::default());
        let operation = Operation::default();
        let other = operation.clone();
        let number = operation.follow(&ended);
        assert_eq!(other.follow(&ended), number);
        other.follow(&gone);
        drop((operation, gone));
        assert!(ended.take(2).is_empty());
        drop(other);
        assert_eq!(ended.take(2), [number]);
        assert!(ended.take(2).is_empty());
        ended.extend(vec![1, 2, 3]);
        assert_eq!([ended.take(2).len(), ended.take(2).len()], [2, 1]);
        assert_ne!(Operation::default().follow(&ended), number);
    }
}
