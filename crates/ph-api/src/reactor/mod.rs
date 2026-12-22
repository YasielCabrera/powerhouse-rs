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
use serde_json::{Value, json};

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
        match req.parent_type.as_str() {
            "Query" => query::resolve(ctx, &req.field, &req.arguments).await,
            "Mutation" => mutation::resolve(ctx, &req.field, &req.arguments, &req.selection).await,
            "PHDocument" => query::operations(ctx, &req.arguments, Some(&req.parent)).await,
            _ => anyhow::bail!("unsupported Reactor field"),
        }
    }
    async fn subscribe(&self, ctx: RequestContext, req: FieldRequest) -> Result<Events> {
        subscriptions::subscribe(ctx, req).await
    }
}

// The Reactor resolvers distinguish "no paging supplied" (the TS
// client's options have cursor "0") from a first explicit page (cursor "").
// The SDL's offset is not forwarded by those resolvers. Operation and drive
// paging use different adapters and are handled separately.
fn discovery_page(items: Vec<Value>, paging: &Value, models: bool) -> Result<Value> {
    let cursor = paging["cursor"].as_str().unwrap_or_default();
    let requested = paging["limit"].as_i64().unwrap_or_default();
    let default = cursor.is_empty() && requested == 0;
    let limit = if default {
        if models { items.len() } else { 100 }
    } else if requested == 0 {
        10
    } else {
        ensure!(
            (1..=10_000).contains(&requested),
            "BAD_USER_INPUT: invalid page limit"
        );
        requested as usize
    };
    let start = if cursor.is_empty() {
        0
    } else if models {
        cursor.parse().unwrap_or(0)
    } else {
        cursor
            .parse::<usize>()
            .context("INTERNAL_SERVER_ERROR: invalid cursor")?
    }
    .min(items.len());
    let end = start.saturating_add(limit).min(items.len());
    Ok(
        json!({"items":items[start..end],"hasNextPage":end<items.len(),"hasPreviousPage":default||!cursor.is_empty(),
        "cursor":(end<items.len()).then(||end.to_string())}),
    )
}

fn window(len: usize, paging: &Value) -> Result<(usize, usize)> {
    let offset = paging["offset"].as_i64().unwrap_or(0);
    let limit = paging["limit"].as_i64().unwrap_or(100);
    ensure!(
        offset >= 0 && (1..=10_000).contains(&limit),
        "invalid page bounds"
    );
    let cursor = paging["cursor"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::parse::<usize>)
        .transpose()?
        .unwrap_or_default();
    let start = cursor.saturating_add(offset as usize).min(len);
    Ok((start, start.saturating_add(limit as usize).min(len)))
}

pub(crate) fn gql_document(doc: &Document) -> Value {
    let h = &doc.header;
    let mut value = json!(h);
    value["state"] = doc.state.clone();
    value["preferredEditor"] = h.meta["preferredEditor"].clone();
    let mut revisions = doc.scope_revisions().into_iter().collect::<Vec<_>>();
    // The fixed model scopes come first, followed by additional streams.
    revisions.sort_by_key(|(scope, _)| scope == "auth" || doc.state.get(scope).is_none());
    let revisions = revisions
        .into_iter()
        .map(|(scope, revision)| json!({"scope":scope,"revision":revision}))
        .collect::<Vec<_>>();
    value["revisionsList"] = json!(revisions);
    value
}
pub(crate) fn id<'a>(args: &'a Value, aliases: &[&str]) -> Result<&'a str> {
    let mut values = aliases.iter().filter_map(|k| args[k].as_str());
    let result = values
        .next()
        .context("BAD_USER_INPUT: missing document identifier")?;
    ensure!(
        values.next().is_none(),
        "BAD_USER_INPUT: conflicting document identifiers"
    );
    ph_wire::validate_name(result)?;
    Ok(result)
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
        scopes: serde_json::from_value(args["view"]["scopes"].clone())?,
        include_deleted: false,
    })
}
