//! Dynamic async-graphql resolvers can return an error without a path.
//! Keep the public field alias and list indices on errors. A failed
//! non-null root also invalidates the entire response data object.
use async_graphql::{
    PathSegment, Response, ServerResult, Value,
    extensions::{
        Extension, ExtensionContext, ExtensionFactory, NextExecute, NextResolve, ResolveInfo,
    },
};
use async_trait::async_trait;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::{
    collections::HashSet,
    sync::{Mutex, OnceLock},
};

pub(crate) struct Paths;
impl ExtensionFactory for Paths {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Operation::default())
    }
}
#[derive(Default)]
struct Operation {
    failed_root: AtomicBool,
    // A failed required field makes its parent null. Propagate the
    // original error only once, including through multiple required fields.
    null_parents: OnceLock<Mutex<HashSet<Vec<String>>>>,
}
#[async_trait]
impl Extension for Operation {
    async fn execute(
        &self,
        ctx: &ExtensionContext<'_>,
        name: Option<&str>,
        next: NextExecute<'_>,
    ) -> Response {
        let mut response = next.run(ctx, name).await;
        if self.failed_root.load(Ordering::Acquire) {
            response.data = Value::Null;
        }
        response
    }
    async fn resolve(
        &self,
        ctx: &ExtensionContext<'_>,
        info: ResolveInfo<'_>,
        next: NextResolve<'_>,
    ) -> ServerResult<Option<Value>> {
        let path = *info.path_node;
        let root = path.parent.is_none();
        if root && info.parent_type == "Mutation" && self.failed_root.load(Ordering::Acquire) {
            return Ok(None);
        }
        let required = info.return_type.ends_with('!');
        let result = next.run(ctx, info).await.map_err(|mut e| {
            if e.path.is_empty() {
                e.path = path
                    .to_string_vec()
                    .into_iter()
                    .map(|s| match s.parse() {
                        Ok(index) => PathSegment::Index(index),
                        Err(_) => PathSegment::Field(s),
                    })
                    .collect();
            }
            e
        });
        let bubble = self.null_parents.get().is_some_and(|pending| {
            pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&path.to_string_vec())
        });
        if required && (result.is_err() || bubble) {
            if let Some(parent) = path.parent {
                self.null_parents
                    .get_or_init(Default::default)
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(parent.to_string_vec());
            } else {
                self.failed_root.store(true, Ordering::Release);
            }
        }
        if bubble && result.is_ok() {
            Ok(None)
        } else {
            result
        }
    }
}
