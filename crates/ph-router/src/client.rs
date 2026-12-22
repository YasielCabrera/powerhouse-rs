use crate::{
    Action, DocumentKey, Error, OperationFilter, Plan, Request, Result, Router, Value, json,
};
use anyhow::{Context, ensure};
use ph_wire::ConsistencyToken;

pub(crate) const DOCUMENT: &str = "id slug preferredEditor meta protocolVersions name documentType state revisionsList{scope revision} createdAtUtcIso lastModifiedAtUtcIso";
const JOB: &str = "id documentId status result error errorName createdAt completedAt consistencyToken{version createdAtUtcIso coordinates{documentId scope branch operationIndex}}meta{batchId batchJobIds}";
const OP: &str = "id index timestampUtcMs hash skip error deniedReason action{id type scope input timestampUtcMs context{signer{user{address networkId chainId}app{name key}signatures}}}";

impl Router {
    pub async fn get(&self, key: &DocumentKey) -> Result<Value> {
        self.at(key, None, None).await
    }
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
    pub async fn create(&self, model: &str, parent: Option<&DocumentKey>) -> Result<Value> {
        let backend = match parent {
            Some(key) => {
                ensure!(
                    key.branch == "main",
                    "createEmptyDocument only supports main"
                );
                self.locate(key).await?
            }
            None => match &self.options.default_backend {
                Some(n) => self.backend(n)?,
                None => self.primary(),
            },
        };
        ensure!(
            backend
                .facts
                .document_types
                .as_ref()
                .is_none_or(|types| types.contains(model)),
            "model unavailable on selected backend"
        );
        let query = format!(
            "mutation createEmptyDocument($kind:String!,$parent:String){{createEmptyDocument(documentType:$kind,parentIdOrSlug:$parent){{{DOCUMENT}}}}}"
        );
        let req = Request::new(
            "createEmptyDocument",
            query,
            json!({"kind":model,"parent":parent.map(|k|k.document_id.as_str())}),
        );
        let doc = backend.execute(&req).await?;
        let key = DocumentKey::main(doc["id"].as_str().context("missing new document id")?);
        self.remember(&key, backend);
        Ok(doc)
    }
    pub async fn execute(&self, key: &DocumentKey, actions: &[Action]) -> Result<Value> {
        self.write(key, None, actions, false).await
    }
    pub async fn submit(&self, key: &DocumentKey, actions: &[Action]) -> Result<Value> {
        self.write(key, None, actions, true).await
    }
    pub async fn write(
        &self,
        key: &DocumentKey,
        drive: Option<&DocumentKey>,
        actions: &[Action],
        asynchronous: bool,
    ) -> Result<Value> {
        ensure!(!actions.is_empty(), "empty write");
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
        let value = self.dispatch(key, drive, req).await?;
        if asynchronous
            && let Some(id) = value["id"].as_str()
            && let Some(backend) = self.cached(key)
        {
            self.table().jobs.put(id.to_owned(), backend.name.clone());
        }
        Ok(value)
    }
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
    pub async fn batch(&self, plans: &[Plan]) -> Result<Value> {
        let mut target = None;
        for plan in plans {
            let k = DocumentKey::new(
                &plan.document_id_or_slug,
                plan.branch.as_deref().unwrap_or("main"),
            );
            let b = self.locate(&k).await?;
            if target.is_some_and(|v: &crate::Backend| v.name != b.name) {
                return Err(Error::CrossBackendBatch.into());
            }
            target = Some(b);
        }
        let backend = target.context("empty batch")?;
        let q = format!(
            "mutation Batch($jobs:[ExecutionJobInput!]!){{executeBatch(jobs:$jobs){{jobs{{key job{{{JOB}}}}}}}}}"
        );
        let result = backend
            .execute(&Request::new("executeBatch", q, json!({"jobs":plans})))
            .await?;
        for item in result["jobs"].as_array().into_iter().flatten() {
            if let Some(id) = item["job"]["id"].as_str() {
                self.table().jobs.put(id.into(), backend.name.clone());
            }
        }
        Ok(result)
    }
    pub async fn link(
        &self,
        source: &DocumentKey,
        target: &DocumentKey,
        kind: &str,
        metadata: Value,
    ) -> Result<Value> {
        let a = self.locate(source).await?;
        let b = self.locate(target).await?;
        if a.name != b.name || source.branch != target.branch {
            return Err(Error::CrossBackendRelationship.into());
        }
        let q = format!(
            "mutation Link($s:String!,$t:String!,$kind:String!,$data:JSONObject,$b:String!){{addRelationship(sourceIdOrSlug:$s,targetIdOrSlug:$t,relationshipType:$kind,metadata:$data,branch:$b){{{DOCUMENT}}}}}"
        );
        a.execute(&Request::new("addRelationship",q,json!({"s":source.document_id,"t":target.document_id,"kind":kind,"data":metadata,"b":source.branch}))).await
    }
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
