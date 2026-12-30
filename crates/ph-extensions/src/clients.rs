use crate::{Boxed, Result, Value, json};
use anyhow::{Context, bail, ensure};
use ph_api::{FailedJob, Kept, RequestContext};
use ph_sdk::{Action, Document, DocumentKey, Filter, WriteHandle, reactor::Unanswered};
use ph_wire::Fault;
use std::{collections::BTreeSet, ops::Range};
mod drives;
#[cfg(test)]
mod finding;
pub(crate) mod pieces;
mod writes;

fn key(args: &Value) -> Result<DocumentKey> {
    let id = args["id"].as_str().context("missing document identifier")?;
    Ok(DocumentKey::new(
        id,
        args["view"]["branch"]
            .as_str()
            .or(args["branch"].as_str())
            .unwrap_or("main"),
    ))
}
fn select(mut doc: Document, view: &Value) -> Value {
    if let Some(scopes) = view["scopes"].as_array().filter(|v| !v.is_empty()) {
        for obj in [&mut doc.state, &mut doc.initial_state] {
            if let Some(obj) = obj.as_object_mut() {
                obj.retain(|k, _| {
                    matches!(k.as_str(), "auth" | "document") || scopes.iter().any(|s| s == k)
                });
            }
        }
    }
    doc.as_ph_document()
}
fn page_size(paging: &Value) -> Result<usize> {
    let limit = paging["limit"].as_u64().unwrap_or(100).min(1000) as usize;
    ensure!(limit != 0, "invalid page limit");
    Ok(limit)
}
/// The part of a list that a client asks for.
fn range(paging: &Value) -> Result<Range<usize>> {
    let from = match paging["cursor"].as_str().unwrap_or_default() {
        "" => 0,
        cursor => cursor.parse::<usize>().context("invalid cursor")?,
    };
    Ok(from..from.saturating_add(page_size(paging)?))
}
fn answer(values: Vec<Value>, paging: &Value, next: Option<String>) -> Result<Value> {
    let cursor = paging["cursor"].as_str().unwrap_or_default();
    let mut response =
        json!({"results":values,"options":{"cursor":cursor,"limit":page_size(paging)?}});
    if let Some(next) = next {
        response["nextCursor"] = json!(next)
    }
    Ok(response)
}
fn page(values: Vec<Value>, paging: &Value) -> Result<Value> {
    let range = range(paging)?;
    let next = (range.end < values.len()).then(|| range.end.to_string());
    let values = values.into_iter().skip(range.start).take(range.len());
    answer(values.collect(), paging, next)
}
fn required<'a>(args: &'a Value, name: &str) -> Result<&'a str> {
    args[name]
        .as_str()
        .with_context(|| format!("missing {name}"))
}
fn draft(ctx: &RequestContext, args: &Value) -> Result<Value> {
    let options = &args["options"];
    check_versions(options)?;
    let version = options
        .get("documentModelVersion")
        .filter(|v| !v.is_null())
        .map(|v| serde_json::from_value(v.clone()))
        .transpose()?;
    let creation =
        serde_json::from_value::<Option<ph_sdk::Creation>>(options.clone())?.unwrap_or_default();
    ctx.draft(required(args, "model")?, version, creation)
}
fn check_versions(options: &Value) -> Result<()> {
    ensure!(
        options["signaturePolicy"].is_null() || options["signaturePolicy"] == "v2-required",
        "unsupported signature policy"
    );
    if let Some(selected) = options.get("protocolVersions").filter(|v| !v.is_null()) {
        let versions = ph_wire::protocols();
        for (name, version) in selected.as_object().context("expected protocol versions")? {
            ensure!(
                versions.get(name) == Some(version),
                "unsupported protocol version for {name}"
            );
        }
    }
    Ok(())
}

async fn receipt(ctx: &RequestContext, args: &Value, h: WriteHandle) -> Result<Value> {
    composite(ctx, args, h, vec![], None).await
}

/// Whether a piece called. It reads the outcome of each action of its write.
fn of_piece(args: &Value) -> bool {
    args[pieces::OUTCOMES] == true
}
/// The end of a job, and what the caller may see of it. A piece writes again
/// after an ordinary failure, so it learns when nobody knows the end.
async fn ended(
    ctx: &RequestContext,
    args: &Value,
    h: &WriteHandle,
) -> Result<(ph_sdk::Job, ph_sdk::Job)> {
    let unknown = |error| Kept::with_job(error, &h.id);
    let done = loop {
        match h.wait_status(true).await {
            // The limit of the step ends this wait. The store has the job, also
            // if its disk has no room for the end.
            Err(error)
                if of_piece(args)
                    && (Fault::JOB_TIMEOUT.caused(&error) || error.is::<Unanswered>())
                    && h.moved().is_none() =>
            {
                ctx.valid().map_err(unknown)?;
            }
            done => break done.map_err(unknown)?,
        }
    };
    done.ensure_success()
        .map_err(|error| FailedJob::of(&h.id, error))?;
    let current = ctx.job(&h.id).await.map_err(unknown)?;
    Ok((done, current))
}
async fn composite(
    ctx: &RequestContext,
    args: &Value,
    primary: WriteHandle,
    others: Vec<WriteHandle>,
    node: Option<String>,
) -> Result<Value> {
    let mut tokens = vec![];
    let mut ids = vec![];
    let mut jobs = vec![];
    for h in std::iter::once(&primary).chain(&others) {
        let (done, mut current) = ended(ctx, args, h).await?;
        tokens.push(current.consistency_token.clone());
        // Who made the write learns the outcome of each action, also of one in
        // a scope that only others can read.
        current.result = done.result;
        jobs.push(ph_sdk::job_info(&current));
        ids.push(&h.id);
    }
    let others = jobs.split_off(1);
    let job = jobs.pop();
    let mut result = json!({"documentId":primary.key.document_id,"branch":primary.key.branch,"jobId":primary.id,
        "jobIds":ids,"token":ph_sdk::WriteSet::merge_tokens(tokens)?,"job":job});
    if let Some(id) = node {
        result["nodeId"] = json!(id);
    }
    if of_piece(args) {
        result["otherJobs"] = json!(others);
    }
    Ok(result)
}
/// A write of a processor returns when its job is accepted. The caller waits
/// for the job if it needs the result.
async fn accepted(primary: &WriteHandle) -> Result<Value> {
    let job = primary.info().await?;
    Ok(
        json!({"documentId":primary.key.document_id,"branch":primary.key.branch,"jobId":primary.id,
        "job":ph_sdk::job_info(&job)}),
    )
}
fn action(item: &Value) -> Result<Action> {
    if item.get("id").is_some() || item.get("context").is_some() {
        return ph_wire::action_from_json(item.clone());
    }
    Ok(Action::scoped(
        item["scope"].as_str().unwrap_or("global"),
        item["type"].as_str().context("missing action type")?,
        item["input"].clone(),
    ))
}
/// The documents that a call named or that its answer has data of.
pub(crate) async fn documents(
    ctx: &RequestContext,
    args: &Value,
    answer: &Value,
) -> Result<BTreeSet<String>> {
    fn visit(value: &Value, found: &mut BTreeSet<String>) {
        match value {
            Value::Object(map) => {
                let header = value["header"]["id"].as_str();
                let own = ["documentId", "sourceId", "targetId"].map(|name| value[name].as_str());
                found.extend(own.into_iter().chain([header]).flatten().map(str::to_owned));
                // A document is recorded by its header. Its content can name
                // others, but holds no data of them.
                if header.is_none() {
                    map.values().for_each(|value| visit(value, found));
                }
            }
            Value::Array(items) => items.iter().for_each(|item| visit(item, found)),
            _ => {}
        }
    }
    let mut found = BTreeSet::new();
    visit(answer, &mut found);
    let ids = args["ids"].as_array().into_iter().flatten();
    let named = [
        &args["id"],
        &args["search"]["parentId"],
        &args["input"]["documentId"],
    ];
    for id in named.into_iter().chain(ids).filter_map(Value::as_str) {
        let key = key(&json!({"id":id,"view":args["view"],"branch":args["branch"]}))?;
        // The name can be a slug, or the ID of a job.
        if let Some(document) = ctx.get_outline(&key).await? {
            found.insert(document.header.id);
        } else if ctx.is_document(id).await? {
            found.insert(id.to_owned());
        }
    }
    Ok(found)
}
/// One call of package code. Its error names what the store already has for the
/// whole request, also if this call only reads.
pub(crate) fn service<'a>(
    ctx: &'a RequestContext,
    op: &'a str,
    args: &'a Value,
    write: bool,
) -> Boxed<'a, Value> {
    Box::pin(async move {
        let ctx = ctx.within_request();
        let done = perform(&ctx, op, args, write).await;
        done.map_err(|error| ctx.with_accepted(error))
    })
}
/// The calls that have a module of their own.
fn apart<'a>(
    ctx: &'a RequestContext,
    op: &'a str,
    args: &'a Value,
    write: bool,
) -> Boxed<'a, Value> {
    match op.starts_with("drive.") {
        true => Box::pin(drives::service(ctx, op, args, write)),
        false => Box::pin(writes::service(ctx, op, args)),
    }
}
async fn perform(ctx: &RequestContext, op: &str, args: &Value, write: bool) -> Result<Value> {
    ctx.valid()?;
    if let Some(token) = args.get("consistencyToken").filter(|v| !v.is_null()) {
        ctx.consistent(&serde_json::from_value(token.clone())?)
            .await?;
    }
    let view = &args["view"];
    ensure!(
        view["revision"].is_null(),
        "historical revision requires the history API"
    );
    let paging = &args["paging"];
    match op {
        "queryIndex" => {
            ctx.query_index(
                required(args, "subgraph")?,
                required(args, "query")?,
                &args["variables"],
            )
            .await
        }
        "resource" => {
            ctx.resource(
                required(args, "name")?,
                required(args, "method")?,
                args["input"].clone(),
                write,
            )
            .await
        }
        "processorState" => {
            let key = key(args)?;
            ph_processors::resulting_state(
                ctx.processor_state(&key, args["ordinal"].as_u64()).await,
            )
        }
        "draft" => draft(ctx, args),
        "signaturePolicy" => Ok(json!("v2-required")),
        "protocolVersions" => {
            check_versions(&args["options"])?;
            ctx.creation_protocols(
                args["options"]["documentType"].as_str(),
                args["options"]["parentIdentifier"].as_str(),
            )
            .await
        }
        "modulePage" => page(
            ctx.models()
                .registered()
                .filter(|m| {
                    args["namespace"]
                        .as_str()
                        .is_none_or(|prefix| m.id().starts_with(prefix))
                })
                .map(|m| json!([m.id(), m.version()]))
                .collect(),
            paging,
        ),
        "describeModels" => {
            let id = required(args, "type")?;
            let models = ctx
                .models()
                .iter()
                .filter(|m| m.id() == id)
                .cloned()
                .collect::<Vec<_>>();
            ensure!(!models.is_empty(), Fault::MODEL_UNAVAILABLE.because(id));
            let metadata: Value = serde_json::from_slice(&ph_sdk::model::wasm::exchange(
                Ok(&models),
                br#"{"method":"describe"}"#,
            ))?;
            ensure!(
                metadata.get("value").is_some(),
                "model family unavailable: {}",
                metadata["error"]
            );
            Ok(metadata["value"].clone())
        }
        "invokeModel" => {
            let id = required(args, "type")?;
            let version = serde_json::from_value(args["version"].clone())?;
            let model = ctx
                .models()
                .get(id, version)
                .context(Fault::MODEL_UNAVAILABLE)?;
            let mut payload = args["payload"].clone();
            ensure!(
                matches!(
                    payload["method"].as_str(),
                    Some("reduce" | "upgrade" | "scalar")
                ),
                "unsupported model method"
            );
            payload["index"] = json!(0);
            let payload = serde_json::to_vec(&payload)?;
            let model = model.clone();
            ctx.compute_for(id, move || {
                Ok(serde_json::from_slice(&ph_sdk::model::wasm::exchange(
                    Ok(std::slice::from_ref(&model)),
                    &payload,
                ))?)
            })
            .await
        }
        "get" => Ok(select(ctx.read_document(&key(args)?, None).await?, view)),
        "getMany" => {
            let scopes: Option<Vec<String>> = serde_json::from_value(view["scopes"].clone())?;
            let keys = args["ids"]
                .as_array()
                .context("missing ids")?
                .iter()
                .map(|id| key(&json!({"id":id,"view":view})))
                .collect::<Result<Vec<_>>>()?;
            let docs = ctx.get_many(&keys, scopes.as_deref()).await?;
            Ok(Value::Array(
                docs.iter().map(|d| d.as_ph_document()).collect(),
            ))
        }
        "getJobStatus" => Ok(ph_sdk::job_info(&ctx.job(required(args, "id")?).await?)),
        "find" => {
            let search = &args["search"];
            // TypeScript also takes an empty text for none.
            let text = |value: &Value| {
                let text = value.as_str().filter(|text| !text.is_empty());
                text.map(str::to_owned)
            };
            let filter = Filter {
                branch: text(&view["branch"]),
                document_type: text(&search["type"]),
                parent_id: text(&search["parentId"]),
                ..Default::default()
            };
            let names = |key: &str| {
                let names = serde_json::from_value::<Option<Vec<String>>>(search[key].clone());
                names.with_context(|| format!("{key} of a search is a list of texts"))
            };
            let mut paging = paging.clone();
            let (docs, next) = if let Some((names, by_slug)) =
                match (names("ids")?, names("slugs")?) {
                    (Some(_), Some(slugs)) if !slugs.is_empty() => {
                        bail!("Cannot use both ids and slugs in the same search")
                    }
                    (Some(ids), _) => Some((ids, false)),
                    (None, slugs) => slugs.map(|slugs| (slugs, true)),
                } {
                if paging["limit"].is_null() {
                    // As in TypeScript, the page then has all of them.
                    paging = json!({"cursor":paging["cursor"],"limit":names.len().max(1)});
                }
                let page = ctx.find_named(&filter, &names, by_slug, range(&paging)?);
                let (docs, next) = page.await?;
                (docs, next.map(|next| next.to_string()))
            } else if ctx.package_searches_objects(&filter) {
                let cursor = paging["cursor"].as_str().filter(|cursor| *cursor != "0");
                let limit = page_size(&paging)?;
                let page = ctx.find_in_objects(&filter, cursor.unwrap_or_default(), limit);
                page.await?
            } else if filter.document_type.is_none() && filter.parent_id.is_none() {
                let cursor = paging["cursor"].as_str();
                let cursor = cursor.filter(|cursor| !["", "0"].contains(cursor));
                ctx.find_here(&filter, cursor, page_size(&paging)?).await?
            } else {
                let (docs, next) = ctx.find_page(&filter, range(&paging)?).await?;
                (docs, next.map(|next| next.to_string()))
            };
            let docs = docs.into_iter().map(|doc| select(doc, view));
            answer(docs.collect(), &paging, next)
        }
        "isServed" => {
            let scopes: Option<Vec<String>> = serde_json::from_value(view["scopes"].clone())?;
            Ok(json!(ctx.is_served(&key(args)?, scopes.as_deref()).await?))
        }
        "getOperations" => {
            let mut filter: ph_sdk::OperationFilter = if args["filter"].is_object() {
                serde_json::from_value(args["filter"].clone())?
            } else {
                Default::default()
            };
            filter.scopes = serde_json::from_value(view["scopes"].clone())?;
            let cursor = paging["cursor"].as_str().unwrap_or("0");
            let limit = serde_json::from_value::<Option<u32>>(paging["limit"].clone())?;
            let result = ctx
                .operation_page(&key(args)?, &filter, cursor, limit)
                .await?;
            let mut ops = result
                .items
                .into_iter()
                .map(|op| json!(op))
                .collect::<Vec<_>>();
            for op in &mut ops {
                ph_wire::expand_signatures(&mut op["action"])?;
            }
            let mut out =
                json!({"results":ops,"options":{"cursor":cursor,"limit":limit.unwrap_or(100)}});
            if let Some(next) = result.next_cursor {
                out["nextCursor"] = json!(next);
            }
            Ok(out)
        }
        "relationships" => {
            let doc = ctx.outline(&key(args)?).await?;
            let incoming = args["incoming"] == true;
            let range = range(paging)?;
            let end = range.end;
            let (key, kind) = (doc.key(), args["kind"].as_str());
            let (values, next) = if args["edges"] == true {
                // The source of an incoming one can be a deleted document.
                let page = ctx.edge_page(&key, incoming, kind, false, range);
                let (edges, more) = page.await?;
                let edges = edges.iter().map(|edge| json!(edge)).collect();
                (edges, more.then_some(end))
            } else {
                let page = ctx.related_page(&key, incoming, kind, None, range);
                let (docs, next) = page.await?;
                let docs = docs.into_iter().map(|doc| select(doc, view));
                (docs.collect(), next)
            };
            answer(values, paging, next.map(|next| next.to_string()))
        }
        "definitions" => page(
            ctx.models()
                .registered()
                .filter(|m| {
                    args["namespace"]
                        .as_str()
                        .is_none_or(|s| m.id().starts_with(s))
                })
                .map(|m| m.definition().clone())
                .collect(),
            paging,
        ),
        "execute" if write => {
            let actions = args["actions"]
                .as_array()
                .context("missing actions")?
                .iter()
                .map(action)
                .collect::<Result<Vec<_>>>()?;
            if args["accepted"] == true {
                return accepted(&ctx.submit(&key(args)?, actions).await?).await;
            }
            let handle = ctx.submit_awaited(&key(args)?, actions).await?;
            receipt(ctx, args, handle).await
        }
        "taken" if write => Ok(json!(ctx.is_taken(&key(args)?).await?)),
        op if write || op.starts_with("drive.") => apart(ctx, op, args, write).await,
        _ => bail!(Fault::FORBIDDEN.because("unsupported service or operation outside a mutation")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outage::{Fate, Outage};
    use ph_api::{Host, Identity};
    use ph_sdk::{Creation, Reactor};

    /// A processor writes and does not wait for the job, but its call reads
    /// the job once.
    #[tokio::test]
    async fn a_call_names_the_write_that_the_store_took_before_an_outage() -> Result<()> {
        let store = Outage::new();
        let reactor = Reactor::builder(ph_examples::registry()?).store(store.clone());
        let ctx = Host::open(reactor.build()?).request(Identity::default());
        let sprint = ctx.create(ph_examples::SPRINT, Creation::default());
        let id = sprint.await?.header.id;
        let goal = json!({"type":"SET_GOAL","scope":"global","input":{"goal":"Ship"}});
        let args = json!({"id":id,"actions":[goal],"accepted":true});
        let mut errors = vec![];
        for fate in [Fate::Refused, Fate::Last] {
            store.judge("SET_GOAL", fate);
            let done = service(&ctx, "execute", &args, true).await;
            store.heal();
            errors.push(done.err().context("an answer without a store")?);
        }
        assert_eq!(ph_api::unconfirmed(&errors[0]), None);
        let known = ph_api::unconfirmed(&errors[1]).context("not named")?;
        let job = known.job_id.context("no job")?;
        let known = service(&ctx, "getJobStatus", &json!({"id":job}), false).await?;
        assert_eq!(known["documentId"], json!(id));
        Ok(())
    }
}
