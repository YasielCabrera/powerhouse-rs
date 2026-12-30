use super::*;
use crate::jobs::job;
use ph_sdk::{OperationFilter, Subject, View, Window};
use ph_wire::Fault;
fn window(range: &Range<usize>) -> Window<'static> {
    Window {
        offset: range.start,
        limit: range.len(),
        visible: &|_| true,
    }
}
impl Service {
    /// Only the owning worker can present a reactor notification. Resolve
    /// it under the current tab's authority before anything crosses its port.
    pub(crate) async fn change(
        &self,
        raw: &Value,
        search: &Value,
        options: &Value,
    ) -> Result<Value> {
        let view = self.view(options)?;
        let filter = ph_sdk::ChangeSearch::from_filters(search, options)?;
        let event = if raw["type"] == "PURGED" {
            ph_sdk::Event::Purged {
                id: text(&raw["id"])?.to_owned(),
                document_type: text(&raw["documentType"])?.to_owned(),
                applied_deletion: raw["appliedDeletion"] == true,
                audience: None,
            }
        } else {
            ph_sdk::Event::Document {
                key: serde_json::from_value(raw["key"].clone())?,
                change: serde_json::from_value(raw["type"].clone())?,
                related: serde_json::from_value(raw["related"].clone())?,
            }
        };
        Ok(ph_sdk::project_change(&view, &filter, event)
            .await?
            .map(|event| event.as_ph_event())
            .unwrap_or(Value::Null))
    }
    /// What a list of all documents shows of each one, as pages. With IDs, only
    /// of these.
    pub(crate) async fn summaries(&self, options: &Value, args: &Value) -> Result<Value> {
        let view = self.view(options)?;
        let branch = options["branch"].as_str().unwrap_or("main");
        let mut after = None;
        let results = if args["ids"].is_array() {
            let ids: Vec<String> = serde_json::from_value(args["ids"].clone())?;
            view.summaries_of(branch, &ids).await?
        } else {
            after = args["after"].as_str().map(str::to_owned);
            view.summaries(branch, &mut after).await?
        };
        Ok(json!({"results":results,"after":after}))
    }
    /// The IDs of all documents below a parent.
    pub(crate) async fn children(&self, args: &Value, options: &Value) -> Result<Value> {
        let view = self.view(options)?;
        let all = window(&(0..usize::MAX));
        let (ids, _) = view.find_ids(&search(args, options)?, &all).await?;
        Ok(json!(ids))
    }
    /// The IDs in a search, or those of its slugs.
    async fn named(
        &self,
        view: &View,
        filter: &ph_sdk::Filter,
        args: &Value,
    ) -> Result<Option<Vec<String>>> {
        let names = |key: &str| serde_json::from_value::<Option<Vec<String>>>(args[key].clone());
        let branch = filter.branch.as_deref().unwrap_or("main");
        let slugs = names("slugs")?;
        if let Some(ids) = names("ids")? {
            ensure!(
                slugs.is_none_or(|slugs| slugs.is_empty()),
                "Cannot use both ids and slugs in the same search"
            );
            return Ok(Some(ids));
        }
        Ok(match slugs {
            Some(slugs) => {
                let view = view.clone().complete();
                Some(view.ids_of_slugs(branch, &slugs).await?)
            }
            None => None,
        })
    }
    /// As in TypeScript, a page is a part of the IDs, in their order. Without a
    /// size it has all of them. Only the type can leave out more.
    async fn listed(
        &self,
        call: &Call<'_>,
        view: &View,
        filter: &ph_sdk::Filter,
        ids: Vec<String>,
    ) -> Result<Value> {
        let mut args = call.args.clone();
        if args[2]["limit"].is_null() {
            let array = args.as_array_mut().context("invalid RPC arguments")?;
            array.resize(array.len().max(3), Value::Null);
            args[2]["limit"] = json!(ids.len().max(1));
        }
        let range = range(&args[2])?;
        let end = range.end.min(ids.len());
        let part = &ids[range.start.min(end)..end];
        let branch = filter.branch.as_deref().unwrap_or("main");
        // A damaged document is not a missing one.
        let view = view.clone().complete();
        let docs = view.documents(part, branch, filter.scopes.as_deref());
        let (mut docs, _) = docs.await?;
        docs.retain(|doc| {
            let kind = filter.document_type.as_ref();
            kind.is_none_or(|kind| *kind == doc.header.document_type)
        });
        let docs = docs.iter().map(|doc| doc.as_ph_document()).collect();
        let call = Call {
            args: &args,
            ..*call
        };
        let more = range.end < ids.len();
        self.result_page(&call, 2, docs, more.then(|| range.end.to_string()))
    }
    /// The documents that link to these.
    pub(crate) async fn parents(&self, keys: &Value) -> Result<Value> {
        let keys: Vec<DocumentKey> = serde_json::from_value(keys.clone())?;
        let view = self.client.read();
        let mut parents = std::collections::BTreeSet::new();
        for key in keys {
            for edge in view.sources(&key, None).await? {
                parents.insert(DocumentKey::new(&edge.source_id, &key.branch));
            }
        }
        Ok(json!(parents))
    }
    pub(crate) fn view(&self, options: &Value) -> Result<View> {
        let local = self.client.reactor().subject();
        if let Some(subject) = options.get("subject").filter(|s| !s.is_null()) {
            let requested: Subject = serde_json::from_value(subject.clone())?;
            ensure!(
                requested
                    .key
                    .as_ref()
                    .is_none_or(|key| Some(key) == local.key.as_ref())
                    && requested
                        .address
                        .as_ref()
                        .is_none_or(|addr| Some(addr) == local.address.as_ref()),
                "IdentityMismatch"
            );
            return Ok(self.client.as_subject(requested));
        }
        Ok(self.client.read())
    }
    async fn consistent(&self, token: &Value) -> Result<()> {
        if !token.is_null() {
            self.client
                .reactor()
                .wait_for(&serde_json::from_value(token.clone())?)
                .await?;
        }
        Ok(())
    }
    pub(crate) async fn read(&self, call: &Call<'_>, name: &str) -> Result<Option<Value>> {
        let a = call.args;
        let reactor = self.client.reactor();
        let value = match name {
            "get" | "resolveIdOrSlug" | "isServed" | "getMany" => {
                self.consistent(&a[3]).await?;
                let view = self.view(&a[1])?;
                let scopes = scopes(&a[1])?;
                if name == "getMany" {
                    let keys = a[0]
                        .as_array()
                        .context("expected document ids")?
                        .iter()
                        .map(|id| key(id, &a[1]))
                        .collect::<Result<Vec<_>>>()?;
                    let docs = view.get_many(&keys, scopes.as_deref(), None).await?;
                    Value::Array(docs.iter().map(|d| d.as_ph_document()).collect())
                } else if name == "isServed" {
                    json!(
                        view.is_served(&key(&a[0], &a[1])?, scopes.as_deref())
                            .await?
                    )
                } else {
                    let doc = view
                        .get_by_id_or_slug(&key(&a[0], &a[1])?, scopes.as_deref())
                        .await?;
                    match name {
                        "resolveIdOrSlug" => {
                            json!(doc.context(Fault::DOCUMENT_NOT_FOUND)?.header.id)
                        }
                        _ => doc.context(Fault::DOCUMENT_NOT_FOUND)?.as_ph_document(),
                    }
                }
            }
            "find" => {
                self.consistent(&a[4]).await?;
                let (view, mut filter) = (self.view(&a[1])?, search(&a[0], &a[1])?);
                // TypeScript also takes an empty text for none.
                filter.parent_id = filter.parent_id.filter(|id| !id.is_empty());
                filter.document_type = filter.document_type.filter(|kind| !kind.is_empty());
                if let Some(ids) = self.named(&view, &filter, &a[0]).await? {
                    return Ok(Some(self.listed(call, &view, &filter, ids).await?));
                }
                ensure!(
                    filter.parent_id.is_some() || filter.document_type.is_some(),
                    "No search criteria provided"
                );
                let range = range(&a[2])?;
                let (docs, next) = view.find_page(&filter, &window(&range)).await?;
                let docs = docs.iter().map(|d| d.as_ph_document()).collect();
                self.result_page(call, 2, docs, next.map(|next| next.to_string()))?
            }
            "getOperations" => {
                let mut filter = if a[2].is_null() {
                    OperationFilter::default()
                } else {
                    serde_json::from_value(a[2].clone())?
                };
                filter.scopes = scopes(&a[1])?;
                let view = self.view(&a[1])?;
                let target = key(&a[0], &a[1])?;
                view.require(&target).await?;
                let cursor = a[3]["cursor"].as_str().unwrap_or_default();
                let limit = serde_json::from_value::<Option<u32>>(a[3]["limit"].clone())?;
                let page = view.operation_page(&target, &filter, cursor, limit).await?;
                let results = page
                    .items
                    .into_iter()
                    .map(|op| {
                        let mut value = json!(op);
                        ph_wire::expand_signatures(&mut value["action"])?;
                        Ok(value)
                    })
                    .collect::<Result<Vec<_>>>()?;
                self.result_page(call, 3, results, page.next_cursor)?
            }
            "getIncomingRelationships"
            | "getOutgoingRelationships"
            | "getIncomingRelationshipEdges"
            | "getOutgoingRelationshipEdges" => {
                self.consistent(&a[5]).await?;
                let incoming = name.starts_with("getIncoming");
                let view = self.view(&a[2])?;
                let target = key(&a[0], &a[2])?;
                let kind = a[1].as_str();
                let only_edges = name.ends_with("Edges");
                let range = range(&a[3])?;
                let window = window(&range);
                let page = view.edge_page(&target, incoming, kind, !only_edges, &window);
                let (edges, more) = page.await?;
                let items = if only_edges {
                    edges.iter().map(|edge| json!(edge)).collect()
                } else {
                    let ids = edges.into_iter().map(|edge| match incoming {
                        true => edge.source_id,
                        false => edge.target_id,
                    });
                    let ids: Vec<_> = ids.collect();
                    let requested = scopes(&a[2])?;
                    let docs = view.documents(&ids, &target.branch, requested.as_deref());
                    let (docs, _) = docs.await?;
                    docs.iter().map(|doc| doc.as_ph_document()).collect()
                };
                self.result_page(call, 3, items, more.then(|| range.end.to_string()))?
            }
            "getJobStatus" | "waitForJob" => {
                let id = a[0]
                    .as_str()
                    .or_else(|| a[0]["id"].as_str())
                    .context("missing job ID")?;
                if name == "waitForJob" {
                    reactor.handle(id).await?.wait_status(true).await?;
                }
                job(&self
                    .client
                    .read()
                    .job(id)
                    .await?
                    .unwrap_or_else(|| ph_reactor::Job::missing(id)))
            }
            "isDocumentIdTaken" => json!(reactor.is_document_id_taken(text(&a[0])?).await?),
            "describe" => json!(self.client.read().describe(&key(&a[0], &a[1])?).await?),
            "getCreateProtocolVersions" => {
                let opts = &a[0];
                let view = self.view(opts)?;
                let available = opts["documentType"]
                    .as_str()
                    .is_none_or(|id| reactor.registry().latest(id).is_some());
                let parent = match opts["parentIdentifier"].as_str() {
                    Some(parent) => view.get(&DocumentKey::main(parent)).await?,
                    None => None,
                };
                self.sync
                    .creation_protocols(&view, available, parent.as_ref())
                    .await?
            }
            "getCreateSignaturePolicy" => json!("v2-required"),
            "newDocument" => self.draft(text(&a[0])?, &a[1])?,
            "getDocumentModelModules" => {
                let prefix = a[0].as_str().unwrap_or("");
                let entries = reactor
                    .registry()
                    .registered()
                    .filter(|m| m.id().starts_with(prefix))
                    .map(|m| json!({"definition":m.definition(),"version":m.version()}))
                    .collect();
                self.page(call, entries, 1)?
            }
            "getDocumentModelModule" | "getDocumentModelModuleForDocument" => {
                let ty = a[0]
                    .as_str()
                    .or_else(|| a[0]["header"]["documentType"].as_str())
                    .context("missing document type")?;
                let registry = reactor.registry();
                let m = if let Some(n) = a[0]["state"]["document"]["version"].as_u64() {
                    registry.get(ty, u32::try_from(n)?)
                } else {
                    registry.latest(ty)
                }
                .context(Fault::MODEL_UNAVAILABLE)?;
                json!({"definition":m.definition(),"version":m.version()})
            }
            "undoRedoTargets" | "undoRedoAvailability" => {
                let view = self.view(&a[2])?;
                let targets = view
                    .targets(&key(&a[0], &a[2])?, a[1].as_str().unwrap_or("global"))
                    .await?;
                if name == "undoRedoTargets" {
                    let mut value = json!(targets);
                    value.as_object_mut().unwrap().retain(|_, v| !v.is_null());
                    value
                } else {
                    json!({"canUndo":targets.undo_target.is_some(),"canRedo":targets.redo_target.is_some()})
                }
            }
            "evaluateActions" => {
                // Evaluation is a read-only hypothetical check.
                let view = if a[3].is_null() {
                    self.client.read()
                } else {
                    self.client
                        .as_subject(serde_json::from_value(a[3].clone())?)
                };
                let key = key(&a[0], &a[1])?;
                let candidates: Vec<ph_sdk::ActionCandidate> =
                    serde_json::from_value(a[2].clone())?;
                json!(view.evaluate_actions(&key, &candidates).await?)
            }
            _ => return Ok(None),
        };
        Ok(Some(value))
    }
}
