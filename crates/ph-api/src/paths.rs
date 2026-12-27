//! Dynamic async-graphql resolvers can return an error without a path.
//! Keep the public field alias and list indices on errors. A failed
//! non-null root also invalidates the entire response data object.
use crate::http::room::{Answer, NoAnswer};
use async_graphql::{
    PathSegment, QueryPathSegment, Response, ServerError, ServerResult, Value,
    extensions::{
        Extension, ExtensionContext, ExtensionFactory, NextExecute, NextResolve, ResolveInfo,
    },
};
use async_trait::async_trait;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::{
    collections::HashSet,
    sync::{Mutex, OnceLock},
};

/// What a field about the schema needs until its object is complete.
const FIELD: usize = 160;
/// So many errors say that an answer has no place. An answer without a place can
/// miss thousands of fields, and their errors would need memory too.
const REFUSALS: usize = 100;

/// Resolve a field about the schema, and count it. No resolver of this server
/// sees such fields.
async fn inspect(
    ctx: &ExtensionContext<'_>,
    info: ResolveInfo<'_>,
    next: NextResolve<'_>,
) -> ServerResult<Option<Value>> {
    let Some(answer) = ctx.data_opt::<Answer>() else {
        return next.run(ctx, info).await;
    };
    let name = info.alias.unwrap_or(info.name).len();
    let add = |weight| answer.add(weight).map_err(NoAnswer::error);
    add(FIELD + name)?;
    let value = next.run(ctx, info).await?;
    add(match &value {
        Some(Value::String(text)) => text.len(),
        Some(Value::Object(_)) => ph_wire::Weight::OBJECT,
        _ => 0,
    })?;
    Ok(value)
}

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
    /// The library leaves the errors of the fields out of the events of a
    /// subscription. A client must learn that an event had no place. The
    /// subscription ends with it, so the client can begin again.
    subscribes: AtomicBool,
    /// How many errors say that the answer has no place.
    refused: AtomicUsize,
    no_place: Mutex<Vec<ServerError>>,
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
        let mut missed = self.no_place.lock().unwrap_or_else(|e| e.into_inner());
        response.errors.append(&mut missed);
        drop(missed);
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
        if root && info.parent_type == "Subscription" {
            self.subscribes.store(true, Ordering::Release);
        }
        let required = info.return_type.ends_with('!');
        let result = match info.is_for_introspection {
            true => inspect(ctx, info, next).await,
            false => next.run(ctx, info).await,
        };
        let mut many = false;
        let result = result.map_err(|mut e| {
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
            let no_place = NoAnswer::made(&e);
            // The first error of a row already ends its list.
            let row = matches!(path.segment, QueryPathSegment::Index(_));
            many = no_place && !row && self.refused.fetch_add(1, Ordering::AcqRel) >= REFUSALS;
            if !root && !many && no_place && self.subscribes.load(Ordering::Acquire) {
                let mut missed = self.no_place.lock().unwrap_or_else(|e| e.into_inner());
                missed.push(e.clone());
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
        if many || (bubble && result.is_ok()) {
            Ok(None)
        } else {
            result
        }
    }
}
