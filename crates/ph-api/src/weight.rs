//! Bound the work in a query before async-graphql sees it. The library
//! follows every copy of a fragment when it checks its own limits, so a
//! short query can ask for 2^30 visits. Measure each fragment once instead.
use async_graphql::{
    ErrorExtensionValues, Pos, Request, ServerError, ServerResult, ValidationResult,
    extensions::{
        Extension, ExtensionContext, ExtensionFactory, NextPrepareRequest, NextValidation,
    },
};
use async_graphql_parser::types::{ExecutableDocument, Selection, SelectionSet};
use async_trait::async_trait;
use std::{collections::HashMap, sync::Arc};

/// Fields, fragments and spreads in one request after expansion.
pub(crate) const MAX_SELECTIONS: usize = 20_000;
/// Nested selection sets, counted through fragments.
pub(crate) const MAX_NESTING: usize = 64;

pub(crate) struct QueryWeight;
impl ExtensionFactory for QueryWeight {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Self)
    }
}
#[async_trait]
impl Extension for QueryWeight {
    async fn prepare_request(
        &self,
        ctx: &ExtensionContext<'_>,
        request: Request,
        next: NextPrepareRequest<'_>,
    ) -> ServerResult<Request> {
        let mut request = next.run(ctx, request).await?;
        aside(|| check(request.parsed_query()?))?;
        Ok(request)
    }
    async fn validation(
        &self,
        ctx: &ExtensionContext<'_>,
        next: NextValidation<'_>,
    ) -> Result<ValidationResult, Vec<ServerError>> {
        aside(|| futures::executor::block_on(next.run(ctx)))
    }
}

/// Parsing and validation never wait, so a slow document would hold a runtime
/// thread. Hand the other tasks of that thread over first.
fn aside<T>(work: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};
    if Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::MultiThread) {
        tokio::task::block_in_place(work)
    } else {
        work()
    }
}

pub(crate) fn refusal(message: impl Into<String>, code: &str, pos: Option<Pos>) -> ServerError {
    let mut error = ServerError::new(message, pos);
    error
        .extensions
        .get_or_insert_with(ErrorExtensionValues::default)
        .set("code", code);
    error
}

fn check(doc: &ExecutableDocument) -> ServerResult<()> {
    let mut scale = Scale {
        doc,
        fragments: HashMap::new(),
        visited: 0,
    };
    let mut total = 0;
    for (_, operation) in doc.operations.iter() {
        let weight = scale.set(&operation.node.selection_set.node, 0)?;
        total = weight.selections.saturating_add(total);
        bounded(total)?;
    }
    // Validation also walks the fragments that no operation uses.
    for name in doc.fragments.keys() {
        bounded(scale.fragment(name, 0)?.selections)?;
    }
    Ok(())
}
fn bounded(selections: usize) -> ServerResult<()> {
    if selections > MAX_SELECTIONS {
        return Err(refusal(
            format!("Query is too complex. It selects more than {MAX_SELECTIONS} fields."),
            "QUERY_TOO_COMPLEX",
            None,
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, Default)]
struct Weight {
    selections: usize,
    /// Selection sets below this one.
    height: usize,
}
struct Scale<'a> {
    doc: &'a ExecutableDocument,
    fragments: HashMap<&'a str, Weight>,
    visited: usize,
}
impl<'a> Scale<'a> {
    fn set(&mut self, set: &'a SelectionSet, depth: usize) -> ServerResult<Weight> {
        let mut weight = Weight::default();
        for item in &set.items {
            self.visited += 1;
            bounded(self.visited)?;
            let nested = match &item.node {
                Selection::Field(field) => {
                    let set = &field.node.selection_set.node;
                    (!set.items.is_empty())
                        .then(|| self.nested(set, depth, item.pos))
                        .transpose()?
                }
                Selection::InlineFragment(fragment) => {
                    Some(self.nested(&fragment.node.selection_set.node, depth, item.pos)?)
                }
                // Validation reports the name of a missing fragment.
                Selection::FragmentSpread(spread) => {
                    match self.doc.fragments.get(&spread.node.fragment_name.node) {
                        Some(_) => {
                            shallow(depth + 1, item.pos)?;
                            let name = spread.node.fragment_name.node.as_str();
                            let weight = self.fragment(name, depth + 1)?;
                            shallow(depth + 1 + weight.height, item.pos)?;
                            Some(weight)
                        }
                        None => None,
                    }
                }
            };
            weight.selections = weight.selections.saturating_add(1);
            if let Some(nested) = nested {
                weight.selections = weight.selections.saturating_add(nested.selections);
                weight.height = weight.height.max(nested.height + 1);
            }
        }
        Ok(weight)
    }
    fn nested(&mut self, set: &'a SelectionSet, depth: usize, pos: Pos) -> ServerResult<Weight> {
        shallow(depth + 1, pos)?;
        self.set(set, depth + 1)
    }
    fn fragment(&mut self, name: &str, depth: usize) -> ServerResult<Weight> {
        if let Some(weight) = self.fragments.get(name) {
            return Ok(*weight);
        }
        // A cycle never completes a fragment. It ends at the nesting limit.
        let Some((name, fragment)) = self.doc.fragments.get_key_value(name) else {
            return Ok(Weight::default());
        };
        let weight = self.set(&fragment.node.selection_set.node, depth)?;
        self.fragments.insert(name, weight);
        Ok(weight)
    }
}
fn shallow(depth: usize, pos: Pos) -> ServerResult<()> {
    if depth > MAX_NESTING {
        return Err(refusal(
            format!("The recursion depth of the query cannot be greater than `{MAX_NESTING}`"),
            "QUERY_TOO_COMPLEX",
            Some(pos),
        ));
    }
    Ok(())
}
