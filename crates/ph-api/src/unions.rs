//! async-graphql's dynamic executor matches a fragment against the object's
//! name and implemented interfaces. A union isn't in either set. At a field
//! already typed as that exact union, its type test is a tautology. Lower
//! only that case to an untyped inline fragment, keeping directives and
//! source positions. The normal validation and complexity checks follow.
use async_graphql::{
    Name, ServerError, ServerResult, Variables,
    extensions::{Extension, ExtensionContext, ExtensionFactory, NextParseQuery},
    registry::{MetaType, Registry},
};
use async_graphql_parser::{
    Positioned,
    types::{
        DocumentOperations, ExecutableDocument, FragmentDefinition, InlineFragment,
        OperationDefinition, OperationType, Selection, SelectionSet,
    },
};
use async_trait::async_trait;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

pub(crate) struct UnionFragments;
impl ExtensionFactory for UnionFragments {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Self)
    }
}
#[async_trait]
impl Extension for UnionFragments {
    async fn parse_query(
        &self,
        ctx: &ExtensionContext<'_>,
        query: &str,
        variables: &Variables,
        next: NextParseQuery<'_>,
    ) -> ServerResult<ExecutableDocument> {
        let mut doc = next.run(ctx, query, variables).await?;
        let registry = &ctx.schema_env.registry;
        let mut pass = Normalize {
            registry,
            templates: doc
                .fragments
                .iter()
                .filter(|(_, f)| {
                    f.node.directives.is_empty()
                        && matches!(
                            registry
                                .types
                                .get(f.node.type_condition.node.on.node.as_str()),
                            Some(MetaType::Union { .. })
                        )
                })
                .map(|(k, v)| (k.clone(), v.node.clone()))
                .collect(),
            kept: HashSet::new(),
            expanded: HashSet::new(),
            remaining: 8 * 1024 * 1024,
        };
        match &mut doc.operations {
            DocumentOperations::Single(op) => pass.operation(&mut op.node)?,
            DocumentOperations::Multiple(ops) => {
                for op in ops.values_mut() {
                    pass.operation(&mut op.node)?;
                }
            }
        }
        for f in doc.fragments.values_mut() {
            let parent = f.node.type_condition.node.on.node.as_str();
            pass.visit(parent, &mut f.node.selection_set.node, 0)?;
        }
        // Keep genuinely unused or conditionally incompatible definitions so
        // that the validator still rejects them at their original locations.
        doc.fragments
            .retain(|name, _| !pass.expanded.contains(name) || pass.kept.contains(name));
        Ok(doc)
    }
}
struct Normalize<'a> {
    registry: &'a Registry,
    templates: HashMap<Name, FragmentDefinition>,
    expanded: HashSet<Name>,
    kept: HashSet<Name>,
    remaining: usize,
}
impl Normalize<'_> {
    fn operation(&mut self, operation: &mut OperationDefinition) -> ServerResult<()> {
        let registry = self.registry;
        let root = match operation.ty {
            OperationType::Query => Some(registry.query_type.as_str()),
            OperationType::Mutation => registry.mutation_type.as_deref(),
            OperationType::Subscription => registry.subscription_type.as_deref(),
        };
        self.visit(
            root.unwrap_or_default(),
            &mut operation.selection_set.node,
            0,
        )
    }
    fn visit(&mut self, parent: &str, set: &mut SelectionSet, depth: usize) -> ServerResult<()> {
        let ty = self.registry.types.get(parent);
        let union = matches!(ty, Some(MetaType::Union { .. }));
        for item in &mut set.items {
            if depth > 64 {
                return Err(ServerError::new(
                    "Excessive fragment nesting",
                    Some(item.pos),
                ));
            }
            if let Selection::FragmentSpread(spread) = &item.node {
                let name = &spread.node.fragment_name.node;
                if let Some(def) = self.templates.get(name) {
                    if def.type_condition.node.on.node.as_str() != parent {
                        self.kept.insert(name.clone());
                        continue;
                    }
                    let bytes = serde_json::to_vec(&def.selection_set)
                        .map_err(|e| ServerError::new(e.to_string(), Some(item.pos)))?
                        .len();
                    self.remaining = self.remaining.checked_sub(bytes).ok_or_else(|| {
                        ServerError::new("Union expansion too large", Some(item.pos))
                    })?;
                    self.expanded.insert(name.clone());
                    item.node = Selection::InlineFragment(Positioned::new(
                        InlineFragment {
                            type_condition: None,
                            directives: spread.node.directives.clone(),
                            selection_set: def.selection_set.clone(),
                        },
                        spread.pos,
                    ));
                }
            }
            match &mut item.node {
                Selection::Field(field) => {
                    if field.node.selection_set.node.items.is_empty() {
                        continue;
                    }
                    let child = ty
                        .and_then(|t| t.field_by_name(field.node.name.node.as_str()))
                        .and_then(|field| self.registry.concrete_type_by_name(&field.ty))
                        .map_or("", |t| t.name());
                    self.visit(child, &mut field.node.selection_set.node, depth + 1)?;
                }
                Selection::InlineFragment(fragment) => {
                    let condition = &mut fragment.node.type_condition;
                    if union
                        && condition
                            .as_ref()
                            .is_some_and(|c| c.node.on.node.as_str() == parent)
                    {
                        *condition = None;
                    }
                    let child = condition
                        .as_ref()
                        .map_or(parent, |c| c.node.on.node.as_str());
                    self.visit(child, &mut fragment.node.selection_set.node, depth + 1)?;
                }
                Selection::FragmentSpread(_) => {}
            }
        }
        Ok(())
    }
}
