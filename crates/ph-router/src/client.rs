use crate::{
    Action, DocumentKey, Error, OperationFilter, Plan, Propagation, Relationship, Request, Result,
    Router, Value,
    dispatch::{Aim, Call, Kind},
    json,
};
use anyhow::{Context, ensure};
use futures::{StreamExt, TryStreamExt, stream};
use ph_remote::{
    ActionCandidate, ActionEvaluations, CreateDefaults, Creation, Document, Edge, Job, MoveResult,
    Page, Targets, UpgradeOptions, WithChildren,
};
use ph_wire::ConsistencyToken;
use std::time::Duration;

pub(crate) const DOCUMENT: &str = "id slug preferredEditor meta protocolVersions name documentType state revisionsList{scope revision} createdAtUtcIso lastModifiedAtUtcIso";
const JOB: &str = "id documentId status result error errorName createdAt completedAt consistencyToken{version createdAtUtcIso coordinates{documentId scope branch operationIndex}}meta{batchId batchJobIds}";
const OP: &str = "id index timestampUtcMs hash skip error deniedReason action{id type scope input timestampUtcMs context{signer{user{address networkId chainId}app{name key}signatures}}}";

impl Router {
    /// Read a document.
    pub async fn get(&self, key: &DocumentKey) -> Result<Value> {
        self.at(key, None, None).await
    }
    /// Read a document. `drive` helps to find its backend, and `token` waits
    /// for an earlier write.
    pub async fn at(
        &self,
        key: &DocumentKey,
        drive: Option<&DocumentKey>,
        token: Option<&ConsistencyToken>,
    ) -> Result<Value> {
        let query = format!(
            "query Read($id:String!,$view:ViewFilterInput,$token:ConsistencyTokenInput){{document(idOrSlug:$id,view:$view,consistency:$token){{document{{{DOCUMENT}}}childIds}}}}"
        );
        let req = Request::new(
            "document",
            query,
            json!({"id":key.document_id,"view":{"branch":key.branch},"token":token}),
        );
        let v = self.dispatch(key, drive, req).await?;
        ensure!(v["document"]["id"].is_string(), Error::Unavailable);
        Ok(v)
    }
    /// Read the operations of a document, page by page.
    pub async fn operations(
        &self,
        key: &DocumentKey,
        filter: &OperationFilter,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Value> {
        ensure!(
            !filter.effective,
            "effective operation filtering requires a local view"
        );
        let mut f = json!(filter);
        let object = f.as_object_mut().context("invalid operation filter")?;
        object.remove("effective");
        object.insert("documentIdOrSlug".into(), json!(key.document_id));
        object.insert("branch".into(), json!(key.branch));
        let query = format!(
            "query Operations($filter:OperationsFilterInput!,$paging:PagingInput){{documentOperations(filter:$filter,paging:$paging){{items{{{OP}}}cursor hasNextPage hasPreviousPage}}}}"
        );
        self.dispatch(
            key,
            None,
            Request::new(
                "documentOperations",
                query,
                json!({"filter":f,"paging":{"limit":limit,"cursor":cursor}}),
            ),
        )
        .await
    }
    /// Let the server create an empty document. With a parent it goes to the
    /// backend of the parent, else to the default or the primary backend.
    pub async fn create(&self, model: &str, parent: Option<&DocumentKey>) -> Result<Value> {
        let types = [model.to_owned()];
        let create = |call: Call| {
            let types = &types;
            async move {
                self.check_models(&call.backend, types).await?;
                let parent = parent.map(|key| key.document_id.as_str());
                let doc = call.client().create_empty(model, parent).await?;
                self.remember(&DocumentKey::main(&doc.id), &call.backend, None);
                Ok(json!(doc))
            }
        };
        match parent {
            Some(key) => {
                ensure!(
                    key.branch == "main",
                    "createEmptyDocument only supports main"
                );
                let aim = Aim::document(key);
                self.attempt(aim, Kind::Write, create).await
            }
            None => create(self.call(self.home_of_new())).await,
        }
    }
    /// The header and the first state of a new document, with the defaults of
    /// the server that will get it. Nothing is stored.
    pub async fn new_document(
        &self,
        model: &ph_sdk::model::Model,
        options: Creation,
        parent: Option<&DocumentKey>,
    ) -> Result<Value> {
        let backend = match parent {
            Some(key) => self.locate(key).await?,
            None => self.home_of_new(),
        };
        let parent = parent.map(|key| key.document_id.as_str());
        let writer = self.call(backend).writer();
        writer.new_document(model, options, parent).await
    }
    /// Store a draft. An ID that another backend holds is not created again.
    pub async fn create_document(
        &self,
        draft: &Value,
        parent: Option<&DocumentKey>,
    ) -> Result<Document> {
        let header = &draft["header"];
        let id = header["id"].as_str().context("missing document id")?;
        let branch = header["branch"].as_str().filter(|b| !b.is_empty());
        let key = DocumentKey::new(id, branch.unwrap_or("main"));
        let kind = header["documentType"].as_str();
        let types = [kind.context("missing document type")?.to_owned()];
        let existing = parent.cloned().into_iter().collect::<Vec<_>>();
        let types = &types;
        self.attempt_all(&existing, &[key], false, |call| async move {
            self.check_models(&call.backend, types).await?;
            let parent = parent.map(|key| key.document_id.as_str());
            call.writer().create(draft, parent).await
        })
        .await
    }
    /// What the server uses for a new document of this type.
    pub async fn create_defaults(
        &self,
        model: Option<&str>,
        parent: Option<&DocumentKey>,
    ) -> Result<CreateDefaults> {
        let ask = |call: Call| async move {
            let parent = parent.map(|key| key.document_id.as_str());
            call.client().create_defaults(model, parent).await
        };
        match parent {
            Some(key) => self.attempt(Aim::document(key), Kind::Read, ask).await,
            None => ask(self.call(self.home_of_new())).await,
        }
    }
    /// Send actions and read the document after them.
    pub async fn execute(&self, key: &DocumentKey, actions: &[Action]) -> Result<Value> {
        self.write(key, None, actions, false).await
    }
    /// Send actions as one job.
    pub async fn submit(&self, key: &DocumentKey, actions: &[Action]) -> Result<Value> {
        self.write(key, None, actions, true).await
    }
    /// Send actions to a document, and choose whether to wait.
    pub async fn write(
        &self,
        key: &DocumentKey,
        drive: Option<&DocumentKey>,
        actions: &[Action],
        asynchronous: bool,
    ) -> Result<Value> {
        ensure!(!actions.is_empty(), "empty write");
        if self.writer.is_signed() {
            let write = |call: Call| async move {
                let handle = call.writer().submit(key, actions.to_vec()).await?;
                Ok(if asynchronous {
                    json!(handle.accepted)
                } else {
                    json!(handle.document().await?)
                })
            };
            return self.attempt(Aim { key, drive }, Kind::Write, write).await;
        }
        let (field, selection) = if asynchronous {
            ("executeAsync", JOB)
        } else {
            ("execute", DOCUMENT)
        };
        let q = format!(
            "mutation Execute($id:String!,$actions:[ActionInput!]!,$branch:String){{{field}(documentIdOrSlug:$id,branch:$branch,actions:$actions){{{selection}}}}}"
        );
        let req = Request::new(
            field,
            q,
            json!({"id":key.document_id,"actions":actions,"branch":key.branch}),
        );
        self.dispatch(key, drive, req).await
    }
    /// Read a job.
    pub async fn job(&self, id: &str) -> Result<Value> {
        ph_wire::validate_name(id)?;
        let q = Request::new(
            "jobStatus",
            format!("query Status($id:String!){{jobStatus(jobId:$id){{{JOB}}}}}"),
            json!({"id":id}),
        );
        let preferred = self.table().jobs.get(id).cloned();
        let mut backends = self.backends.iter().collect::<Vec<_>>();
        backends.sort_by_key(|b| Some(&b.name) != preferred.as_ref());
        let mut failures = vec![];
        for b in backends {
            match b.execute(&q).await {
                Ok(v) if v["documentId"].as_str().is_some_and(|s| !s.is_empty()) => {
                    self.table().jobs.put(id.to_owned(), b.name.clone());
                    return Ok(v);
                }
                Err(e) => failures.push(crate::Failure {
                    backend: b.name.clone(),
                    reason: e.to_string(),
                }),
                _ => {}
            }
        }
        if !failures.is_empty() {
            return Err(Error::Partial(failures).into());
        }
        anyhow::bail!("JOB_NOT_FOUND")
    }
    /// Follow an accepted job until its result can be read.
    pub async fn wait(&self, id: &str, timeout: Duration) -> Result<Job> {
        self.job(id).await?;
        let name = self.table().jobs.get(id).cloned();
        let backend = self.backend(&name.context(Error::Unavailable)?)?;
        self.call(backend).client().wait(id, timeout).await
    }
    /// One batch runs on one backend, or not at all.
    pub async fn batch(&self, plans: &[Plan]) -> Result<Value> {
        ensure!(!plans.is_empty(), "empty batch");
        let mut created = vec![];
        let mut existing = vec![];
        let mut types = vec![];
        for plan in plans {
            let branch = plan.branch.as_deref().unwrap_or("main");
            let key = DocumentKey::new(&plan.document_id_or_slug, branch);
            let mut creations = plan.actions.iter().filter(|a| a.kind == "CREATE_DOCUMENT");
            if let Some(create) = creations.next() {
                types.extend(create.input["model"].as_str().map(str::to_owned));
                created.push(key);
            } else {
                existing.push(key);
            }
        }
        let types = &types;
        self.attempt_all(&existing, &created, false, |call| async move {
            self.check_models(&call.backend, types).await?;
            if self.writer.is_signed() {
                let plans = plans.iter().map(remote_plan).collect();
                let handles = call.writer().batch(plans).await?;
                let jobs = handles.iter().map(|(key, h)| json!({"key":key,"job":h.accepted}));
                return Ok(json!({"jobs":jobs.collect::<Vec<_>>()}));
            }
            let q = format!(
                "mutation Batch($plans:[ExecutionJobInput!]!){{executeBatch(jobs:$plans){{jobs{{key job{{{JOB}}}}}}}}}"
            );
            call.send(Request::new("executeBatch", q, json!({"plans":plans})))
                .await
        })
        .await
    }

    /// Both ends of a relationship must be on one backend.
    async fn related_write<T, Fut>(
        &self,
        documents: &[DocumentKey],
        run: impl Fn(ph_remote::Client) -> Fut,
    ) -> Result<T>
    where
        Fut: Future<Output = Result<T>>,
    {
        let one = documents.iter().all(|d| d.branch == documents[0].branch);
        ensure!(one, Error::CrossBackendRelationship);
        let run = &run;
        let result = self.attempt_all(documents, &[], true, |call| run(call.client()));
        result.await.map_err(|error| match error.downcast_ref() {
            Some(Error::CrossBackendBatch) => Error::CrossBackendRelationship.into(),
            _ => error,
        })
    }
    /// Add a relationship. Both documents must be on one backend.
    pub async fn link(
        &self,
        source: &DocumentKey,
        target: &DocumentKey,
        kind: &str,
        metadata: Value,
    ) -> Result<Value> {
        let edge = &edge(source, target, kind, metadata);
        let ends = [source.clone(), target.clone()];
        let doc = self.related_write(&ends, |client| async move { client.link(edge).await });
        Ok(json!(doc.await?))
    }
    /// Replace the metadata of a relationship.
    pub async fn update_link(
        &self,
        source: &DocumentKey,
        target: &DocumentKey,
        kind: &str,
        metadata: Value,
    ) -> Result<Document> {
        let edge = &edge(source, target, kind, metadata);
        let ends = [source.clone(), target.clone()];
        self.related_write(
            &ends,
            |client| async move { client.update_link(edge).await },
        )
        .await
    }
    /// The target may be gone already.
    pub async fn unlink(
        &self,
        source: &DocumentKey,
        target: &DocumentKey,
        kind: &str,
    ) -> Result<Document> {
        let edge = &edge(source, target, kind, Value::Null);
        let mut ends = vec![source.clone()];
        if self.cached(target).is_some() || self.has(target).await? {
            ends.push(target.clone());
        }
        self.related_write(&ends, |client| async move { client.unlink(edge).await })
            .await
    }
    /// Move a document from one parent to another. All three must be on one
    /// backend, because this is one write.
    pub async fn move_link(
        &self,
        source: &DocumentKey,
        destination: &DocumentKey,
        target: &DocumentKey,
        kind: &str,
    ) -> Result<MoveResult> {
        let edge = &edge(source, target, kind, Value::Null);
        let ends = [source.clone(), destination.clone(), target.clone()];
        let to = destination.document_id.as_str();
        self.related_write(
            &ends,
            |client| async move { client.move_link(edge, to).await },
        )
        .await
    }
    /// Delete a document.
    pub async fn delete(&self, id: &str, mode: Propagation) -> Result<bool> {
        let key = DocumentKey::main(id);
        let delete = |call: Call| async move { call.client().delete(id, mode).await };
        let deleted = self
            .attempt(Aim::document(&key), Kind::Write, delete)
            .await?;
        self.table().forget_document(&key.storage_key());
        Ok(deleted)
    }
    /// Delete documents of one backend. If they are on more than one, nothing
    /// is deleted.
    pub async fn delete_many(&self, ids: &[String], mode: Propagation) -> Result<bool> {
        let keys: Vec<_> = ids.iter().map(DocumentKey::main).collect();
        ensure!(!keys.is_empty(), "expected document IDs");
        let delete = |call: Call| async move { call.client().delete_many(ids, mode).await };
        let deleted = self.attempt_all(&keys, &[], true, delete).await?;
        for key in &keys {
            self.table().forget_document(&key.storage_key());
        }
        Ok(deleted)
    }

    async fn edit<Fut>(
        &self,
        key: &DocumentKey,
        run: impl Fn(ph_remote::Writer) -> Fut,
    ) -> Result<Document>
    where
        Fut: Future<Output = Result<Document>>,
    {
        let run = &run;
        let edit = |call: Call| run(call.writer());
        self.attempt(Aim::document(key), Kind::Write, edit).await
    }
    /// Rename a document.
    pub async fn rename(&self, key: &DocumentKey, name: &str) -> Result<Document> {
        self.edit(key, |writer| async move { writer.rename(key, name).await })
            .await
    }
    /// Set the editor of a document or of a file of a drive.
    pub async fn editor(&self, key: &DocumentKey, editor: Option<&str>) -> Result<Document> {
        self.edit(
            key,
            |writer| async move { writer.editor(key, editor).await },
        )
        .await
    }
    /// Undo the last edit of a scope that can be undone.
    pub async fn undo(&self, key: &DocumentKey, scope: &str) -> Result<Document> {
        self.edit(key, |writer| async move { writer.undo(key, scope).await })
            .await
    }
    /// Apply the last undone edit of a scope again.
    pub async fn redo(&self, key: &DocumentKey, scope: &str) -> Result<Document> {
        self.edit(key, |writer| async move { writer.redo(key, scope).await })
            .await
    }
    /// Upgrade a document to a later version of its model.
    pub async fn upgrade(
        &self,
        key: &DocumentKey,
        to: u32,
        options: UpgradeOptions,
    ) -> Result<Document> {
        self.edit(key, |writer| async move {
            writer.upgrade(key, to, options).await
        })
        .await
    }

    async fn ask<T, Fut>(
        &self,
        key: &DocumentKey,
        run: impl Fn(ph_remote::Client) -> Fut,
    ) -> Result<T>
    where
        Fut: Future<Output = Result<T>>,
    {
        let run = &run;
        let ask = |call: Call| run(call.client());
        self.attempt(Aim::document(key), Kind::Read, ask).await
    }
    /// Read some scopes of a document. `after` waits for an earlier write.
    pub async fn read(
        &self,
        key: &DocumentKey,
        scopes: Option<&[String]>,
        after: Option<&ConsistencyToken>,
    ) -> Result<WithChildren> {
        self.ask(key, |client| async move {
            client.read(key, scopes, after).await
        })
        .await
    }
    /// The documents in the given order, from any number of backends.
    pub async fn get_many(
        &self,
        keys: &[DocumentKey],
        scopes: Option<&[String]>,
    ) -> Result<Vec<Document>> {
        let reads: Vec<_> = keys
            .iter()
            .map(|key| self.read(key, scopes, None))
            .collect();
        let found: Vec<_> = stream::iter(reads).buffered(8).try_collect().await?;
        Ok(found.into_iter().map(|found| found.document).collect())
    }
    /// Find the document ID for a slug.
    pub async fn resolve_id_or_slug(&self, key: &DocumentKey) -> Result<String> {
        self.ask(
            key,
            |client| async move { client.resolve_id_or_slug(key).await },
        )
        .await
    }
    /// What undo and redo would change now.
    pub async fn targets(&self, key: &DocumentKey, scope: &str) -> Result<Targets> {
        self.ask(
            key,
            |client| async move { client.targets(key, scope).await },
        )
        .await
    }
    /// Ask which actions the backend would accept. It changes nothing.
    pub async fn evaluate(
        &self,
        key: &DocumentKey,
        candidates: &[ActionCandidate],
    ) -> Result<ActionEvaluations> {
        self.ask(key, |client| async move {
            client.evaluate(key, candidates).await
        })
        .await
    }
    /// List the documents at the other end of a type of relationship, page by
    /// page.
    pub async fn related(
        &self,
        key: &DocumentKey,
        incoming: bool,
        kind: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<Page<Document>> {
        self.ask(key, |client| async move {
            client.related(key, incoming, kind, cursor, limit).await
        })
        .await
    }
    /// List the relationships of a document, page by page.
    pub async fn edges(
        &self,
        key: &DocumentKey,
        incoming: bool,
        kind: Option<&str>,
        cursor: &str,
        limit: u32,
    ) -> Result<Page<Edge>> {
        self.ask(key, |client| async move {
            client.edges(key, incoming, kind, cursor, limit).await
        })
        .await
    }
    /// List files and folders of a drive, page by page.
    pub async fn nodes(
        &self,
        key: &DocumentKey,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Value> {
        ensure!(key.branch == "main", "driveNodes requires main");
        let q = "query Nodes($id:ID!,$paging:PagingInput){driveNodes(driveId:$id,paging:$paging){results{__typename ... on DriveFolderNode{id driveId name parentFolder} ... on DriveFileNode{id driveId name documentType parentFolder}}nextCursor hasMore}}";
        self.dispatch(
            key,
            Some(key),
            Request::new(
                "driveNodes",
                q,
                json!({"id":key.document_id,"paging":{"limit":limit,"cursor":cursor}}),
            ),
        )
        .await
    }
}
fn edge(source: &DocumentKey, target: &DocumentKey, kind: &str, metadata: Value) -> Relationship {
    let edge = Relationship::new(source, &target.document_id, kind);
    if metadata.is_null() {
        edge
    } else {
        edge.metadata(metadata)
    }
}
fn remote_plan(plan: &Plan) -> ph_remote::Plan {
    ph_remote::Plan {
        key: plan.key.clone(),
        document_id_or_slug: plan.document_id_or_slug.clone(),
        branch: plan.branch.clone().unwrap_or_else(|| "main".into()),
        scope: plan.scope.clone(),
        actions: plan.actions.clone(),
        depends_on: plan.depends_on.clone(),
    }
}
