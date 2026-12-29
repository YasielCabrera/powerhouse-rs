//! Resolver ownership follows the reference SDL. All adapters share the same
//! policy-bound request context, including nested fields and subscriptions.
mod mutation;
pub(crate) use mutation::store_draft;
pub(crate) mod query;
mod subscriptions;
use crate::{Events, FieldRequest, REACTOR_SDL, RequestContext, Subgraph};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use ph_reactor::{Document, DocumentKey, Filter};
use ph_wire::Fault;
use serde_json::{Value, json};
use std::ops::Range;

pub struct ReactorGraph;
#[async_trait]
impl Subgraph for ReactorGraph {
    fn name(&self) -> &str {
        "r"
    }
    fn sdl(&self) -> &str {
        REACTOR_SDL
    }
    fn document_catalog(&self) -> bool {
        true
    }
    fn custom_field(&self, parent: &str, field: &str) -> bool {
        parent == "PHDocument" && field == "operations"
    }
    async fn resolve(&self, ctx: &RequestContext, req: FieldRequest) -> Result<Value> {
        if (req.parent_type.as_str(), req.field.as_str()) == ("Mutation", "pushSyncEnvelopes") {
            return mutation::push(ctx, req.arguments).await;
        }
        match req.parent_type.as_str() {
            "Query" => query::resolve(ctx, &req.field, &req.arguments, &req.selection).await,
            "Mutation" => mutation::resolve(ctx, &req.field, &req.arguments, &req.selection).await,
            "PHDocument" if ctx.identity.asks_everywhere() && !ctx.has(&req.parent).await? => {
                Err(Fault::BAD_USER_INPUT
                    .because("Another object of this server has a document of this list. Ask for its operations with documentOperations.")
                    .into())
            }
            "PHDocument" => query::operations(ctx, &req.arguments, Some(&req.parent)).await,
            _ => anyhow::bail!("unsupported Reactor field"),
        }
    }
    async fn subscribe(&self, ctx: RequestContext, req: FieldRequest) -> Result<Events> {
        subscriptions::subscribe(ctx, req).await
    }
}

/// Which part of a list a client asks for.
///
/// The Reactor resolvers distinguish "no paging supplied" (the TS
/// client's options have cursor "0") from a first explicit page (cursor "").
/// The SDL's offset is not forwarded by those resolvers. Operation and drive
/// paging use different adapters and are handled separately.
struct Paging {
    range: Range<usize>,
    previous: bool,
}
impl Paging {
    fn of(paging: &Value) -> Result<Self> {
        let cursor = paging["cursor"].as_str().unwrap_or_default();
        let start = match cursor {
            "" => 0,
            _ => cursor
                .parse()
                .context(Fault::INTERNAL.because("invalid cursor"))?,
        };
        Self::new(paging, start, 100)
    }
    /// The models have no limit of their own, and a cursor that is not a
    /// number starts at the first one.
    fn of_models(paging: &Value) -> Result<Self> {
        let cursor = paging["cursor"].as_str().unwrap_or_default();
        Self::new(paging, cursor.parse().unwrap_or(0), usize::MAX)
    }
    fn new(paging: &Value, start: usize, all: usize) -> Result<Self> {
        let first = paging["cursor"].as_str().unwrap_or_default().is_empty();
        let requested = paging["limit"].as_i64().unwrap_or_default();
        let default = first && requested == 0;
        let limit = if default {
            all
        } else if requested == 0 {
            10
        } else {
            ensure!(
                (1..=10_000).contains(&requested),
                Fault::BAD_USER_INPUT.because("invalid page limit")
            );
            requested as usize
        };
        Ok(Self {
            range: start..start.saturating_add(limit),
            previous: default || !first,
        })
    }
    /// The end of the range, if more follow it.
    fn next(&self, more: bool) -> Option<usize> {
        more.then_some(self.range.end)
    }
    fn answer(&self, items: Vec<Value>, next: Option<usize>) -> Value {
        let cursor = next.map(|next| next.to_string());
        page(items, self.previous, cursor)
    }
}
fn page(items: Vec<Value>, previous: bool, cursor: Option<String>) -> Value {
    object([
        ("items", items.into()),
        ("hasNextPage", cursor.is_some().into()),
        ("hasPreviousPage", previous.into()),
        ("cursor", cursor.into()),
    ])
}
/// `json!` makes a copy of each value that it gets. These move into the object,
/// because a document can be large.
fn object<const N: usize>(fields: [(&str, Value); N]) -> Value {
    let fields = fields.into_iter();
    Value::Object(fields.map(|(name, value)| (name.into(), value)).collect())
}

pub(crate) fn gql_document(doc: Document) -> Value {
    let mut revisions = doc.scope_revisions().into_iter().collect::<Vec<_>>();
    // The fixed model scopes come first, followed by additional streams.
    revisions.sort_by_key(|(scope, _)| scope == "auth" || doc.state.get(scope).is_none());
    let revisions = revisions
        .into_iter()
        .map(|(scope, revision)| json!({"scope":scope,"revision":revision}));
    let mut value = json!(doc.header);
    value["preferredEditor"] = doc.header.meta["preferredEditor"].clone();
    value["revisionsList"] = revisions.collect();
    value["state"] = doc.state;
    value
}
pub(crate) fn id<'a>(args: &'a Value, aliases: &[&str]) -> Result<&'a str> {
    let mut values = aliases.iter().filter_map(|k| args[k].as_str());
    let missing = || Fault::BAD_USER_INPUT.because(format!("{} is required.", aliases[0]));
    let result = values.next().with_context(missing)?;
    ensure!(
        values.next().is_none(),
        Fault::BAD_USER_INPUT.because(format!("Pass {}, not both.", aliases.join(" or ")))
    );
    ph_wire::validate_name(result).map_err(|error| {
        Fault::BAD_USER_INPUT.because(format!("Invalid {}: {error}", aliases[0]))
    })?;
    Ok(result)
}
/// The optional parent of a new document.
pub(crate) fn parent(args: &Value) -> Result<Option<DocumentKey>> {
    let names = ["parentIdOrSlug", "parentIdentifier"];
    if names.iter().all(|name| args[name].is_null()) {
        return Ok(None);
    }
    Ok(Some(DocumentKey::main(id(args, &names)?)))
}
/// An argument with rules that its GraphQL type does not show.
pub(crate) fn input<T: serde::de::DeserializeOwned>(value: &Value, name: &str) -> Result<T> {
    owned_input(value.clone(), name)
}
fn owned_input<T: serde::de::DeserializeOwned>(value: Value, name: &str) -> Result<T> {
    serde_json::from_value(value).map_err(|error| {
        let reason = format!("Invalid {name}: {error}");
        Fault::BAD_USER_INPUT.because(reason).into()
    })
}
fn branch(args: &Value) -> &str {
    args["branch"]
        .as_str()
        .or_else(|| args["view"]["branch"].as_str())
        .unwrap_or("main")
}
fn key(args: &Value, names: &[&str]) -> Result<DocumentKey> {
    Ok(DocumentKey::new(id(args, names)?, branch(args)))
}
pub(crate) fn search(args: &Value) -> Result<Filter> {
    Ok(Filter {
        branch: Some(branch(args).to_owned()),
        document_type: args["search"]["type"].as_str().map(str::to_owned),
        parent_id: args["search"]["parentId"].as_str().map(str::to_owned),
        scopes: input(&args["view"]["scopes"], "view.scopes")?,
        include_deleted: false,
    })
}
