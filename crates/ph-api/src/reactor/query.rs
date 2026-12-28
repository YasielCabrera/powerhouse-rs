use super::*;
use anyhow::bail;
use ph_drive::Kind;
use ph_reactor::{Job, OperationFilter};
use ph_sync::{Channel, Poll, Role};
use ph_wire::Fault;
use std::collections::BTreeSet;

/// Whether the answer to `document` needs the children. A package can add fields
/// to its type, and their code gets the whole answer.
fn needs_children(selection: &Value) -> bool {
    let others = |field: &Value| field["name"] != "document" && field["name"] != "__typename";
    let fields = selection.as_array();
    fields.is_none_or(|fields| fields.iter().any(others))
}

pub(crate) async fn resolve(
    ctx: &RequestContext,
    field: &str,
    args: &Value,
    selection: &Value,
) -> Result<Value> {
    if !args["consistency"].is_null() {
        ctx.consistent(&input(&args["consistency"], "consistency")?)
            .await?;
    }
    let paging = &args["paging"];
    match field {
        "documentModels" => {
            let mut models: Vec<_> = ctx.models().registered().collect();
            if let Some(namespace) = args["namespace"].as_str() {
                models.retain(|model| model.id().starts_with(namespace));
            }
            let paging = Paging::of_models(paging)?;
            let more = paging.range.end < models.len();
            let page = models.iter().skip(paging.range.start);
            let page = page.take(paging.range.len()).map(|model| {
                let name = &model.definition()["model"]["name"];
                json!({"id":model.id(),"name":name,"namespace":name.as_str().and_then(|n|n.split('/').next()),
                    "version":null,"specification":model.api_specification()})
            });
            Ok(paging.answer(page.collect(), paging.next(more)))
        }
        "document" => {
            let key = key(args, &["idOrSlug", "identifier"])?;
            let options = search(args)?;
            let children = async {
                if !needs_children(selection) {
                    return Ok(vec![]);
                }
                let page = ctx.edge_page(&key, false, Some("child"), true, 0..usize::MAX);
                page.await.map(|(edges, _)| edges)
            };
            let doc = ctx.read_document(&key, options.scopes.as_deref());
            // The document comes last, because it can be large and nothing
            // counts it before the end.
            let (children, doc) = (children.await, doc.await?);
            let mut seen = BTreeSet::new();
            let child_ids: Vec<_> = children?
                .into_iter()
                .map(|edge| edge.target_id)
                .filter(|id| seen.insert(id.clone()))
                .collect();
            Ok(json!({"document":gql_document(&doc),"childIds":child_ids}))
        }
        "findDocuments" => {
            let mut filter = search(args)?;
            filter.parent_id = filter.parent_id.filter(|id| !id.is_empty());
            filter.document_type = filter.document_type.filter(|kind| !kind.is_empty());
            ensure!(
                filter.parent_id.is_some() || filter.document_type.is_some(),
                Fault::INTERNAL.because("Failed to find documents: No search criteria provided")
            );
            if ctx.searches_objects(&filter) {
                let cursor = paging["cursor"].as_str().unwrap_or_default();
                let size = json!({"limit":paging["limit"]});
                let (previous, limit) = match cursor.is_empty() {
                    true => {
                        let paging = Paging::of(&size)?;
                        (paging.previous, paging.range.len())
                    }
                    // The size of a page after the first one.
                    false => {
                        let size = json!({"limit":paging["limit"],"cursor":"0"});
                        (true, Paging::of(&size)?.range.len())
                    }
                };
                let page = ctx.find_in_objects(&filter, cursor, limit).await?;
                let items: Vec<_> = page.0.iter().map(gql_document).collect();
                return Ok(json!({"items":items,"hasNextPage":page.1.is_some(),
                    "hasPreviousPage":previous,"cursor":page.1}));
            }
            let paging = Paging::of(paging)?;
            let (docs, next) = ctx.find_page(&filter, paging.range.clone()).await?;
            Ok(paging.answer(docs.iter().map(gql_document).collect(), next))
        }
        "documentOutgoingRelationships"
        | "documentIncomingRelationships"
        | "documentOutgoingRelationshipEdges"
        | "documentIncomingRelationshipEdges" => {
            let incoming = field.starts_with("documentIncoming");
            let key = if incoming {
                key(args, &["targetIdOrSlug", "targetIdentifier"])?
            } else {
                key(args, &["sourceIdOrSlug", "sourceIdentifier"])?
            };
            let key = ctx.outline(&key).await?.key();
            let kind = args["relationshipType"].as_str();
            let scopes = search(args)?.scopes;
            let paging = Paging::of(paging)?;
            let range = paging.range.clone();
            if field.ends_with("Edges") {
                let page = ctx.edge_page(&key, incoming, kind, false, range);
                let (edges, more) = page.await?;
                let edges = edges.iter().map(|edge| json!(edge)).collect();
                return Ok(paging.answer(edges, paging.next(more)));
            }
            let page = ctx.related_page(&key, incoming, kind, scopes.as_deref(), range);
            let (docs, next) = page.await?;
            Ok(paging.answer(docs.iter().map(gql_document).collect(), next))
        }
        "jobStatus" => {
            let id = id(args, &["jobId"])?;
            let job = ctx.view.job(id).await?;
            ctx.leased()?;
            let job = job
                .filter(|job| ctx.can_follow(job))
                .unwrap_or_else(|| Job::missing(id));
            Ok(ph_sdk::graphql_job(&job))
        }
        "documentServed" => {
            let k = key(args, &["idOrSlug"])?;
            // The gate also serves a visible tombstone. Otherwise a peer
            // could never discover that it should pull the deletion.
            let scopes = search(args)?.scopes;
            Ok(json!(ctx.is_served(&k, scopes.as_deref()).await?))
        }
        "createDefaults" => {
            let parent = args["parentIdOrSlug"].as_str();
            if let Some(parent) = parent {
                let found = ctx.get_outline(&DocumentKey::main(parent)).await?;
                // Without it, the versions would be those for another place.
                ensure!(
                    found.is_some(),
                    Fault::FORBIDDEN.because(format!(
                        "Forbidden: you may not read the parent {parent}, or it does not exist. Pass the ID of a document that you can read"
                    ))
                );
            }
            let versions = ctx
                .creation_protocols(args["documentType"].as_str(), parent)
                .await?;
            Ok(json!({"signaturePolicy":"v2-required","protocolVersions":versions}))
        }
        "undoRedoTargets" => {
            let k = key(args, &["documentIdOrSlug"])?;
            let key = ctx.outline(&k).await?.key();
            Ok(json!(
                ctx.view
                    .targets(&key, args["scope"].as_str().unwrap_or("global"))
                    .await?
            ))
        }
        "documentOperations" => operations(ctx, args, None).await,
        "evaluateActions" => {
            let k = key(args, &["documentIdOrSlug", "documentIdentifier"])?;
            let candidates: Vec<ph_sdk::ActionCandidate> =
                input(&args["candidates"], "candidates")?;
            let mut answer = json!(ctx.evaluate_actions(&k, &candidates).await?);
            for e in answer["evaluations"]
                .as_array_mut()
                .context("missing evaluations")?
            {
                e["decision"] = json!(
                    e["decision"]
                        .as_str()
                        .context("missing decision")?
                        .to_ascii_uppercase()
                );
            }
            Ok(answer)
        }
        "pollSyncEnvelopes" => {
            let poll: Poll = input(args, "poll")?;
            Ok(json!(ctx.host.sync.poll(&ctx.subject, poll).await?))
        }
        "syncHolds" => {
            let sync = &ctx.host.sync;
            let name = args["remoteName"].as_str();
            let channels = if ctx.is_admin()? {
                let named = |ch: &Channel| name.is_none_or(|name| ch.name == name);
                sync.states_where(|ch| !ch.holds.is_empty() && named(ch))
                    .await?
            } else {
                let own = |ch: &Channel| {
                    name == Some(ch.name.as_str())
                        && ch.role == Role::Serve
                        && ch.is_owned_by(&ctx.subject)
                };
                let known = name.is_some() && ctx.subject != Default::default();
                let own = match known {
                    true => sync.states_where(own).await?,
                    false => vec![],
                };
                ensure!(
                    !own.is_empty(),
                    Fault::FORBIDDEN.because(
                        "Forbidden: only an administrator lists all sync holds. Pass the name of a channel of your own as remoteName"
                    )
                );
                own
            };
            let readable = ctx.reader();
            let mut result = Vec::new();
            for channel in channels {
                if !readable(&channel.drive) {
                    continue;
                }
                for hold in channel.holds.into_values() {
                    if args["documentId"]
                        .as_str()
                        .is_none_or(|s| s == hold.document_id)
                        && readable(&hold.document_id)
                    {
                        result.push(hold)
                    }
                }
            }
            Ok(json!(result))
        }
        "peerAgreement" => {
            let collection = id(args, &["collectionId"])?;
            ph_drive::parse_collection(collection)?;
            let sync = &ctx.host.sync;
            // It names all peers of the collection.
            if !ctx.is_admin()? {
                let own = |ch: &ph_sync::Channel| {
                    ch.collection_id == collection
                        && ch.role == Role::Serve
                        && ch.is_owned_by(&ctx.subject)
                };
                let known = ctx.subject != Default::default();
                let member = known && !sync.states_where(own).await?.is_empty();
                ensure!(member, Fault::FORBIDDEN);
            }
            sync.agreement(collection).await
        }
        "driveNodes" | "driveNode" | "driveDescendants" => drive(ctx, field, args).await,
        _ => bail!("unknown query {field}"),
    }
}

pub(super) async fn operations(
    ctx: &RequestContext,
    args: &Value,
    parent: Option<&Value>,
) -> Result<Value> {
    let filter = &args["filter"];
    let key = if let Some(doc) = parent {
        DocumentKey::new(
            id(doc, &["id"])?,
            filter["branch"]
                .as_str()
                .or(doc["branch"].as_str())
                .unwrap_or("main"),
        )
    } else {
        key(filter, &["documentIdOrSlug", "documentId"])?
    };
    let asked = key.document_id.clone();
    let key = ctx.host.reactor.resolve(&key).await?;
    ensure!(ctx.can_read(&key.document_id), Fault::not_found(&asked));
    let opts = if filter.is_null() {
        OperationFilter::default()
    } else {
        input(filter, "filter")?
    };
    let paging = &args["paging"];
    let cursor = paging["cursor"].as_str().unwrap_or_default();
    let limit = match paging["limit"].as_i64() {
        Some(value) => {
            Some(u32::try_from(value).context(Fault::BAD_USER_INPUT.because("invalid page size"))?)
        }
        None if !cursor.is_empty() => Some(100),
        _ => None,
    };
    let work = ctx.view.operation_page(&key, &opts, cursor, limit);
    let page = ctx.host.reactor.in_turn(work).await?;
    // A deleted document keeps its history. The answer for one that never
    // existed is the same as for a hidden one.
    ensure!(
        !page.items.is_empty() || ctx.is_taken(&key).await?,
        Fault::not_found(&asked)
    );
    let items = page
        .items
        .iter()
        .map(ph_wire::graphql_operation)
        .collect::<Vec<_>>();
    Ok(
        json!({"items":items,"hasNextPage":page.next_cursor.is_some(),"hasPreviousPage":page.has_previous,"cursor":page.next_cursor}),
    )
}

fn adapt(node: &ph_drive::Node) -> Value {
    let mut value = json!(node);
    value["__typename"] = json!(match node.kind {
        Kind::File => "DriveFileNode",
        Kind::Folder => "DriveFolderNode",
    });
    value
}
async fn drive(ctx: &RequestContext, field: &str, args: &Value) -> Result<Value> {
    let key = DocumentKey::main(id(args, &["driveId"])?);
    let Some(drive) = ctx.drive_pages(&key).await? else {
        return Ok(match field {
            "driveNode" => Value::Null,
            "driveDescendants" => json!([]),
            _ => json!({"results":[],"nextCursor":null,"hasMore":false}),
        });
    };
    let answer = match field {
        "driveNode" => {
            let node = drive.node(id(args, &["id"])?).await?;
            node.as_ref().map(adapt).unwrap_or_default()
        }
        "driveDescendants" => {
            let nodes = drive.descendants(id(args, &["root"])?).await?;
            nodes.iter().map(adapt).collect()
        }
        _ => {
            let folder = args.get("parentFolder").map(Value::as_str);
            crate::drives::page(Some(&drive), folder, args, adapt).await?
        }
    };
    ctx.valid()?;
    Ok(answer)
}
