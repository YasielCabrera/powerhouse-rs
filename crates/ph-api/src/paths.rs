//! Dynamic async-graphql resolvers can return an error without a path.
//! Keep the public field alias and list indices on errors. A failed
//! non-null root also invalidates the entire response data object.
use crate::{
    direct::{Finished, Spot},
    http::room::{Answer, Held, NoAnswer},
};
use async_graphql::{
    PathSegment, Pos, QueryPathNode, QueryPathSegment, Request, Response, ServerError,
    ServerResult, Value,
    extensions::{
        Extension, ExtensionContext, ExtensionFactory, NextExecute, NextPrepareRequest,
        NextResolve, ResolveInfo,
    },
};
use async_graphql_parser::types::Field;
use async_trait::async_trait;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::{
    collections::HashMap,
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

/// How many fields the selection of each field has, with those of fragments. A
/// field that is there twice runs twice.
#[derive(Clone, Default)]
pub(crate) struct Copies {
    pub fields: Arc<HashMap<Pos, usize>>,
    /// Whether the operation is a mutation.
    pub mutation: bool,
}
impl Copies {
    pub fn of(all: Option<&Self>, field: &Field) -> Option<usize> {
        all?.fields.get(&field.name.pos).copied()
    }
}
/// Whether the field at this place can change something. A model has its
/// mutations in an object below the root. Only the rows of a list never do.
pub(crate) fn changes(mutation: bool, path: Option<&QueryPathNode<'_>>) -> bool {
    let mut places = std::iter::successors(path, |at| at.parent);
    mutation && !places.any(|at| matches!(at.segment, QueryPathSegment::Index(_)))
}

/// Count the fields of an object before one of them runs. The result is for as
/// long as they run. Each row of a list is an object. A field that can change
/// something always runs, and its resolver counts the fields below it then.
fn begin(ctx: &ExtensionContext<'_>, info: &ResolveInfo<'_>) -> Result<Option<Held>, NoAnswer> {
    let copies = ctx.data_opt::<Copies>();
    let Some((answer, fields)) = ctx
        .data_opt::<Answer>()
        .zip(Copies::of(copies, info.field))
        .filter(|_| !info.return_type.starts_with('['))
    else {
        return Ok(None);
    };
    match changes(copies.is_some_and(|all| all.mutation), Some(info.path_node)) {
        true => Ok(answer.always_runs(fields)),
        false => answer.runs(fields).map(Some),
    }
}

pub(crate) struct Paths;
impl ExtensionFactory for Paths {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(Operation::default())
    }
}
#[derive(Default)]
struct Operation {
    finished: Finished,
    failed_root: AtomicBool,
    /// The changes after a failed one do not run. One that is done, and has only
    /// no place for its answer, did not fail.
    stopped: AtomicBool,
    // A failed required field makes its parent null. Propagate the
    // original error only once, including through multiple required fields.
    // The value says whether the field failed, or had no place.
    null_parents: OnceLock<Mutex<HashMap<Vec<String>, bool>>>,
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
    async fn prepare_request(
        &self,
        ctx: &ExtensionContext<'_>,
        request: Request,
        next: NextPrepareRequest<'_>,
    ) -> ServerResult<Request> {
        let request = next.run(ctx, request).await?;
        #[cfg(test)]
        if (request.data).contains_key(&std::any::TypeId::of::<crate::direct::Library>()) {
            return Ok(request);
        }
        Ok(request.data(self.finished.clone()))
    }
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
        if root && info.parent_type == "Mutation" && self.stopped.load(Ordering::Acquire) {
            return Ok(None);
        }
        if root && info.parent_type == "Subscription" {
            self.subscribes.store(true, Ordering::Release);
        }
        let required = info.return_type.ends_with('!');
        let spot = match root && info.parent_type == "Subscription" {
            true => Spot::Event(std::ptr::from_ref(info.field).addr()),
            false => Spot::Field(std::ptr::from_ref(info.path_node).addr()),
        };
        // The whole answer of an event is complete before this, and that of another
        // field after its resolver.
        let event = match spot {
            Spot::Event(_) => self.finished.take(spot),
            Spot::Field(_) => None,
        };
        let result = match (begin(ctx, &info), event) {
            (Err(full), _) => Err(full.error()),
            (Ok(_running), Some(answer)) => Ok(Some(answer)),
            (Ok(_running), None) if info.is_for_introspection => inspect(ctx, info, next).await,
            (Ok(_running), None) => {
                let result = next.run(ctx, info).await;
                self.finished
                    .take(spot)
                    .map_or(result, |answer| Ok(Some(answer)))
            }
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
        let below = self.null_parents.get().and_then(|pending| {
            pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&path.to_string_vec())
        });
        let bubble = below.is_some();
        if required && (result.is_err() || bubble) {
            let own = result.as_ref().err();
            let failed = below == Some(true) || own.is_some_and(|e| !NoAnswer::made(e));
            if let Some(parent) = path.parent {
                let mut pending = self
                    .null_parents
                    .get_or_init(Default::default)
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                *pending.entry(parent.to_string_vec()).or_default() |= failed;
            } else {
                self.failed_root.store(true, Ordering::Release);
                self.stopped.fetch_or(failed, Ordering::AcqRel);
            }
        }
        if many || (bubble && result.is_ok()) {
            Ok(None)
        } else {
            result
        }
    }
}
