use super::*;
use anyhow::bail;
use ph_drive::Kind;
use ph_reactor::{Job, OperationFilter};
use ph_sync::{Poll, Role};
use ph_wire::Fault;

pub(crate) async fn resolve(ctx: &RequestContext, field: &str, args: &Value) -> Result<Value> {
    if !args["consistency"].is_null() {
        ctx.consistent(&input(&args["consistency"], "consistency")?)
            .await?;
    }
    let paging = &args["paging"];
    match field {
        "documentModels" => {
            let mut models = vec![];
            for model in ctx.models().registered() {
                let kind = model.id();
                if args["namespace"]
                    .as_str()
                    .is_some_and(|n| !kind.starts_with(n))
                {
                    continue;
                }
                let name = &model.definition()["model"]["name"];
                models.push(json!({"id":kind,"name":name,"namespace":name.as_str().and_then(|n|n.split('/').next()),
                    "version":null,"specification":model.api_specification()}));
            }
            discovery_page(models, paging, true)
        }
        "document" => {
            let key = key(args, &["idOrSlug", "identifier"])?;
            let options = search(args)?;
            let doc = ctx.read_document(&key, options.scopes.as_deref()).await?;
            let children = ctx.view.related(&doc.key(), false, Some("child")).await?;
            let readable = ctx.reader();
            let child_ids: Vec<_> = children
                .into_iter()
                .map(|child| child.header.id)
                .filter(|id| readable(id))
                .collect();
            Ok(json!({"document":gql_document(&doc),"childIds":child_ids}))
        }
        "findDocuments" => {
            let filter = search(args)?;
            ensure!(
                filter.parent_id.as_deref().is_some_and(|id| !id.is_empty())
                    || filter
                        .document_type
                        .as_deref()
                        .is_some_and(|ty| !ty.is_empty()),
                Fault::INTERNAL.because("Failed to find documents: No search criteria provided")
            );
            let mut docs = ctx.find(&filter).await?;
            if filter.parent_id.is_none() && filter.document_type.is_some() {
                docs.sort_by(|a, b| {
                    b.header
                        .last_modified_at_utc_iso
                        .cmp(&a.header.last_modified_at_utc_iso)
                        .then(a.header.id.cmp(&b.header.id))
                });
            }
            discovery_page(docs.iter().map(gql_document).collect(), paging, false)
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
            let doc = ctx.require_bare(&key).await?;
            let kind = args["relationshipType"].as_str();
            let edges = ctx.view.edges(&doc.key(), incoming, kind).await?;
            let scopes = search(args)?.scopes;
            let readable = ctx.reader();
            let mut result = vec![];
            for edge in edges {
                let target = if incoming {
                    &edge.source_id
                } else {
                    &edge.target_id
                };
                if !readable(target) {
                    continue;
                }
                if field.ends_with("Edges") {
                    result.push(json!(edge));
                } else if let Some(doc) = ctx
                    .view
                    .get_scopes(
                        &DocumentKey::new(target, &key.branch),
                        scopes.as_deref(),
                        false,
                    )
                    .await?
                {
                    result.push(gql_document(&doc));
                }
            }
            ctx.valid()?;
            discovery_page(result, paging, false)
        }
        "jobStatus" => {
            let id = id(args, &["jobId"])?;
            let job = ctx.view.job(id).await?;
            ctx.leased()?;
            let job = job
                .filter(|job| ctx.can_read(&job.document_id))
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
            let versions = ctx
                .creation_protocols(
                    args["documentType"].as_str(),
                    args["parentIdOrSlug"].as_str(),
                )
                .await?;
            Ok(json!({"signaturePolicy":"v2-required","protocolVersions":versions}))
        }
        "undoRedoTargets" => {
            let k = key(args, &["documentIdOrSlug"])?;
            let doc = ctx.require_bare(&k).await?;
            Ok(json!(
                ctx.view
                    .targets(&doc.key(), args["scope"].as_str().unwrap_or("global"))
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
            let channels = sync.states_where(|ch| !ch.holds.is_empty()).await?;
            let readable = ctx.reader();
            let admin = ctx.is_admin()?;
            let mut result = Vec::new();
            for channel in channels {
                if args["remoteName"]
                    .as_str()
                    .is_some_and(|n| n != channel.name)
                    || !readable(&channel.drive)
                {
                    continue;
                }
                if !admin && (channel.role != Role::Serve || !channel.is_owned_by(&ctx.subject)) {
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
            let (drive, _) = ph_drive::parse_collection(collection)?;
            ensure!(ctx.can_read(drive), Fault::FORBIDDEN);
            ctx.host.sync.agreement(collection).await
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
    let page = ctx.view.operation_page(&key, &opts, cursor, limit).await?;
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

async fn drive(ctx: &RequestContext, field: &str, args: &Value) -> Result<Value> {
    let key = DocumentKey::main(id(args, &["driveId"])?);
    if ctx.get_bare(&key).await?.is_none() {
        return Ok(match field {
            "driveNode" => Value::Null,
            "driveDescendants" => json!([]),
            _ => json!({"results":[],"nextCursor":null,"hasMore":false}),
        });
    }
    let listing = ctx.drive_listing(&key).await?;
    let adapt = |n: &ph_drive::Node| {
        let mut value = json!(n);
        value["__typename"] = if n.kind == Kind::File {
            "DriveFileNode"
        } else {
            "DriveFolderNode"
        }
        .into();
        value
    };
    match field {
        "driveNode" => Ok(listing
            .get(id(args, &["id"])?)
            .map(adapt)
            .unwrap_or_default()),
        "driveDescendants" => Ok(json!(
            listing
                .descendants(id(args, &["root"])?)
                .into_iter()
                .map(adapt)
                .collect::<Vec<_>>()
        )),
        _ => {
            let kind = match args["kind"].as_str() {
                Some("FILE") => Some(Kind::File),
                Some("FOLDER") => Some(Kind::Folder),
                _ => None,
            };
            let nodes: Vec<_> = listing
                .list(args.get("parentFolder").map(Value::as_str), kind)
                .into_iter()
                .map(adapt)
                .collect();
            let (start, end) = window(nodes.len(), &args["paging"])?;
            Ok(
                json!({"results":nodes[start..end],"hasMore":end<nodes.len(),"nextCursor":(end<nodes.len()).then(||end.to_string())}),
            )
        }
    }
}
