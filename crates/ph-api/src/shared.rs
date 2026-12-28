//! The types that TypeScript adds to every package subgraph. A package names
//! them without a definition. Only the named ones go into a schema, so a
//! server without packages serves the same schema as before.
use crate::{
    FieldRequest, RequestContext, Subgraph,
    engine::label,
    models::{DocumentTypes, concrete_type, document_types, scalar_catalog},
    scalars::Owners,
};
use anyhow::{Context, Result, anyhow, bail, ensure};
use apollo_compiler::ast::{Definition, Document};
use async_graphql_parser::types::{BaseType, Type, TypeDefinition, TypeKind, TypeSystemDefinition};
use async_trait::async_trait;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

type Definitions = Vec<TypeDefinition>;

fn definitions(sdl: &str) -> Result<Definitions> {
    Ok(crate::text::parse_schema(sdl)?
        .definitions
        .into_iter()
        .filter_map(|item| match item {
            TypeSystemDefinition::Type(ty) => Some(ty.node),
            _ => None,
        })
        .collect())
}
fn printed(sdl: String) -> Result<Vec<Definition>> {
    Document::parse(sdl, "shared.graphql")
        .map(|document| document.definitions)
        .map_err(|e| anyhow!("{}", e.errors))
}
/// The definitions that `sdl` does not have itself.
pub(crate) fn missing(shared: &str, sdl: &str) -> Result<String> {
    let own = definitions(sdl)?.into_iter().filter(|def| !def.extend);
    let own: BTreeSet<_> = own.map(|def| def.name.node.to_string()).collect();
    let new = |def: &Definition| def.name().is_none_or(|name| !own.contains(name.as_str()));
    let shared = printed(shared.to_owned())?.into_iter().filter(new);
    Ok(shared.map(|def| format!("{def}\n")).collect())
}
fn is_scalar(def: &TypeDefinition) -> bool {
    matches!(def.kind, TypeKind::Scalar)
}
/// GraphQL has these types without a definition.
fn is_builtin(name: &str) -> bool {
    matches!(name, "String" | "Int" | "ID" | "Float" | "Boolean")
}
fn named(ty: &Type) -> String {
    match &ty.base {
        BaseType::Named(name) => name.to_string(),
        BaseType::List(item) => named(item),
    }
}
/// The types of the fields and arguments, and the interfaces of an object.
fn references(def: &TypeDefinition) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut types = BTreeSet::new();
    let mut interfaces = BTreeSet::new();
    let (fields, implements) = match &def.kind {
        TypeKind::Object(o) => (&o.fields[..], &o.implements[..]),
        TypeKind::Interface(i) => (&i.fields[..], &i.implements[..]),
        TypeKind::Union(union) => {
            types.extend(union.members.iter().map(|m| m.node.to_string()));
            (&[][..], &[][..])
        }
        TypeKind::InputObject(input) => {
            types.extend(input.fields.iter().map(|f| named(&f.node.ty.node)));
            (&[][..], &[][..])
        }
        TypeKind::Scalar | TypeKind::Enum(_) => (&[][..], &[][..]),
    };
    for field in fields {
        types.insert(named(&field.node.ty.node));
        types.extend(field.node.arguments.iter().map(|a| named(&a.node.ty.node)));
    }
    interfaces.extend(implements.iter().map(|i| i.node.to_string()));
    (types, interfaces)
}

/// The names and definitions that every package subgraph can use.
pub fn shared_types(registry: &ph_model::Registry) -> Result<String> {
    Ok(document_types(registry)?.sdl)
}

/// The fields of the shared types, in `types`, that this package resolves
/// itself. [`Shared::needed`] refuses them.
pub(crate) fn custom_fields(types: &str, graph: &dyn Subgraph) -> Result<Vec<String>> {
    let mut found = vec![];
    for def in definitions(types)? {
        let TypeKind::Object(object) = &def.kind else {
            continue;
        };
        let name = &def.name.node;
        let fields = object.fields.iter().map(|field| &field.node.name.node);
        let custom = fields.filter(|field| graph.custom_field(name, field));
        found.extend(custom.map(|field| format!("{name}.{field}")));
    }
    Ok(found)
}

pub(crate) struct Shared {
    known: BTreeMap<String, TypeDefinition>,
    printed: Vec<Definition>,
    /// The scalars that packages export.
    scalars: BTreeSet<String>,
    types: Arc<DocumentTypes>,
}
impl Shared {
    /// Let the schemas of packages name these scalars. The first subgraph in
    /// the order of their names decides about a name.
    pub fn admit(&mut self, graphs: &[Arc<dyn Subgraph>]) -> Result<Owners> {
        let reserved = scalar_catalog();
        let mut owners = Owners::new();
        for graph in graphs {
            for def in printed(graph.sdl().to_owned())? {
                let Some(name) = def.name().map(ToString::to_string) else {
                    continue;
                };
                let refuse = |reason: &str| {
                    let graph = label(graph.as_ref());
                    tracing::warn!("the scalar {name} of {graph} is not used: {reason}");
                };
                let known = self.known.get(&name);
                if is_builtin(&name) || reserved.contains(&name) {
                    refuse("this server has a scalar of that name");
                } else if known.is_some_and(|def| !is_scalar(def)) {
                    refuse("an installed model has a type of that name");
                } else if let Some(other) = owners.get(&name) {
                    refuse(&format!("{} has it already", label(other.as_ref())));
                } else {
                    self.printed.retain(|other| other.name() != def.name());
                    let own = definitions(&def.to_string())?;
                    self.known
                        .extend(own.into_iter().map(|def| (name.clone(), def)));
                    self.printed.push(def);
                    owners.insert(name, graph.clone());
                }
            }
        }
        self.scalars = owners.keys().cloned().collect();
        Ok(owners)
    }
    pub fn new(registry: &ph_model::Registry) -> Result<Self> {
        let types = document_types(registry)?;
        Ok(Self {
            known: definitions(&types.sdl)?
                .into_iter()
                .map(|def| (def.name.node.to_string(), def))
                .collect(),
            printed: printed(types.sdl.clone())?,
            scalars: BTreeSet::new(),
            types: Arc::new(types),
        })
    }
    /// The shared types that the schema of a package needs.
    pub fn needed(&self, graph: &dyn Subgraph) -> Result<BTreeSet<String>> {
        let route = graph.name();
        let own = definitions(graph.sdl()).with_context(|| format!("invalid {route} schema"))?;
        let reserved = own
            .iter()
            .filter(|def| !def.extend && !is_scalar(def))
            .map(|def| def.name.node.as_str())
            .filter(|name| self.known.contains_key(*name))
            .collect::<Vec<_>>();
        ensure!(
            reserved.is_empty(),
            "subgraph {route} defines types reserved by the document-model schema: {}",
            reserved.join(", ")
        );
        // An extension of an unknown type also defines it in this schema.
        let extends =
            |def: &TypeDefinition| def.extend && self.known.contains_key(def.name.node.as_str());
        let defined = own
            .iter()
            .filter(|def| !extends(def))
            .map(|def| def.name.node.as_str())
            .collect::<BTreeSet<_>>();
        let mut needed = BTreeSet::new();
        // A value of an interface can be each of its types. A type that only
        // implements the interface does not need the other ones.
        let mut values = vec![];
        let mut interfaces = vec![];
        for def in &own {
            let (types, implements) = references(def);
            values.extend(types);
            interfaces.extend(implements);
            if extends(def) {
                interfaces.push(def.name.node.to_string());
            }
        }
        let mut expanded = BTreeSet::new();
        loop {
            let (name, value) = match (values.pop(), interfaces.pop()) {
                (Some(name), interface) => {
                    interfaces.extend(interface);
                    (name, true)
                }
                (None, Some(name)) => (name, false),
                (None, None) => break,
            };
            // Whoever repeats a scalar gets its description too.
            let own = defined.contains(name.as_str()) && !self.scalars.contains(&name);
            if own || is_builtin(&name) {
                continue;
            }
            let Some(def) = self.known.get(&name) else {
                bail!(
                    "subgraph {route} uses the type {name}, but neither its schema nor an installed model or package defines it"
                );
            };
            if value && matches!(def.kind, TypeKind::Interface(_)) && expanded.insert(name.clone())
            {
                values.extend(
                    self.known
                        .values()
                        .filter(|other| references(other).1.contains(&name))
                        .map(|other| other.name.node.to_string()),
                );
            }
            if needed.insert(name) {
                let (types, implements) = references(def);
                values.extend(types);
                interfaces.extend(implements);
            }
        }
        for name in &needed {
            let TypeKind::Object(object) = &self.known[name].kind else {
                continue;
            };
            for field in &object.fields {
                let field = &field.node.name.node;
                ensure!(
                    !graph.custom_field(name, field),
                    "subgraph {route} has a resolver for {name}.{field}, but this host resolves the fields of shared types itself"
                );
            }
        }
        Ok(needed)
    }
    /// A source for these types, without the ones that `graphs` define. `None`
    /// if there is nothing left to add.
    pub fn source<'a>(
        &self,
        route: &str,
        mut names: BTreeSet<String>,
        graphs: impl Iterator<Item = &'a Arc<dyn Subgraph>>,
    ) -> Result<Option<Arc<dyn Subgraph>>> {
        for graph in graphs {
            let taken = definitions(graph.sdl())?
                .iter()
                .filter(|def| !def.extend && !is_scalar(def))
                .map(|def| def.name.node.to_string())
                .filter(|name| names.remove(name))
                .collect::<BTreeSet<_>>();
            if taken.is_empty() {
                continue;
            }
            for theirs in printed(graph.sdl().to_owned())? {
                let Some(name) = theirs.name().filter(|n| taken.contains(n.as_str())) else {
                    continue;
                };
                ensure!(
                    theirs.is_extension_definition() || self.printed.contains(&theirs),
                    "subgraph {} defines another {name} than the installed models",
                    graph.name()
                );
            }
        }
        if names.is_empty() {
            return Ok(None);
        }
        Ok(Some(Arc::new(Source {
            route: route.to_owned(),
            sdl: self
                .printed
                .iter()
                .filter(|def| def.name().is_some_and(|n| names.contains(n.as_str())))
                .map(|def| format!("{def}\n"))
                .collect(),
            types: self.types.clone(),
        })))
    }
}

struct Source {
    route: String,
    sdl: String,
    types: Arc<DocumentTypes>,
}
#[async_trait]
impl Subgraph for Source {
    fn name(&self) -> &str {
        &self.route
    }
    fn sdl(&self) -> &str {
        &self.sdl
    }
    fn concrete_type(&self, name: &str, value: &Value) -> Option<String> {
        match self.types.abstracts.get(name) {
            Some(members) => concrete_type(members, value),
            None => value["__typename"].as_str().map(str::to_owned),
        }
    }
    async fn resolve(&self, _: &RequestContext, field: FieldRequest) -> Result<Value> {
        bail!("unknown field {}", field.field)
    }
}
