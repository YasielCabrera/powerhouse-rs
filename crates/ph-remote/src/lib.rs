//! The online-only Reactor client. A caller can use a rotating bearer provider
//! and signed actions without a local store, model registry or sync channel.
use anyhow::{Context, Result, ensure};
pub use ph_drive as drive;
#[cfg(not(target_arch = "wasm32"))]
pub use ph_sync_graphql::Changes;
pub use ph_sync_graphql::{DriveInfo, Graphql};
pub use ph_wire::{Action, ConsistencyToken, DocumentKey, Operation};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

mod catalog;
mod commands;
mod handle;
mod link;
mod placements;
mod prediction;
pub use commands::{UpgradeOptions, Writer};
pub use handle::WriteHandle;
pub use link::Link;
use link::Wire;
pub use ph_history::Creation;
pub use ph_signing::Identity;
pub use placements::Drive;
mod drives;
mod edits;
pub use catalog::{
    ActionCandidate, ActionEvaluation, ActionEvaluations, CreateDefaults, Decision, DocumentModel,
    Hold, Limit, Member, PeerAgreement, Targets,
};
pub use drives::{DriveNode, DriveNodes, Kind, Parent};
pub use edits::{MoveResult, Propagation, Relationship};

const DOCUMENT: &str = "id slug preferredEditor meta protocolVersions name documentType state revisionsList{scope revision} createdAtUtcIso lastModifiedAtUtcIso";
const JOB: &str = "id documentId status result error errorName createdAt completedAt consistencyToken{version createdAtUtcIso coordinates{documentId branch scope operationIndex}} meta{batchId batchJobIds}";
const OPERATION: &str = "index timestampUtcMs hash skip error deniedReason id action{id type timestampUtcMs input scope context{signer{user{address networkId chainId} app{name key} signatures}}}";
const PAGE: &str = "cursor hasNextPage hasPreviousPage";
const EDGE: &str = "sourceId targetId relationshipType metadata createdAt updatedAt";
fn query(template: &str) -> String {
    template
        .replace("@doc", DOCUMENT)
        .replace("@job", JOB)
        .replace("@op", OPERATION)
        .replace("@page", PAGE)
        .replace("@edge", EDGE)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Revision {
    pub scope: String,
    pub revision: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Document {
    pub id: String,
    pub slug: Option<String>,
    pub preferred_editor: Option<String>,
    pub meta: Value,
    pub protocol_versions: Value,
    pub name: String,
    pub document_type: String,
    pub state: Value,
    pub revisions_list: Vec<Revision>,
    pub created_at_utc_iso: String,
    pub last_modified_at_utc_iso: String,
}
impl Document {
    pub fn state_as<T: serde::de::DeserializeOwned>(&self, scope: &str) -> Result<T> {
        let value = self.state.get(scope).context("scope unavailable")?;
        Ok(serde_json::from_value(value.clone())?)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WithChildren {
    pub document: Document,
    pub child_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Edge {
    pub source_id: String,
    pub target_id: String,
    pub relationship_type: String,
    pub metadata: Value,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Page<T> {
    pub items: Vec<T>,
    pub cursor: Option<String>,
    pub has_next_page: bool,
    pub has_previous_page: bool,
}
impl<T> Page<T> {
    pub fn next(&self, previous: &str) -> Result<Option<&str>> {
        let cursor = self.cursor.as_deref().filter(|c| !c.is_empty());
        ensure!(
            cursor.is_some() == self.has_next_page && cursor != Some(previous),
            "peer supplied a non-progressing cursor"
        );
        Ok(cursor)
    }
}

#[derive(Default, Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Filter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action_types: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_revision: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp_from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp_to: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Job {
    pub id: String,
    pub document_id: String,
    pub status: String,
    pub result: Option<Value>,
    pub error: Option<String>,
    pub error_name: Option<String>,
    pub created_at: String,
    pub completed_at: Option<String>,
    pub consistency_token: ConsistencyToken,
    pub meta: Value,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Plan {
    pub key: String,
    pub document_id_or_slug: String,
    pub branch: String,
    pub scope: String,
    pub actions: Vec<Action>,
    pub depends_on: Vec<String>,
}
#[derive(Debug, Deserialize, Serialize)]
pub struct JobResult {
    pub key: String,
    pub job: Job,
}

fn actions(input: &[Action]) -> Result<Value> {
    ensure!(!input.is_empty(), "empty action batch");
    let mut values = vec![];
    for a in input {
        a.validate()?;
        let mut v = json!(a);
        ph_wire::normalize_signatures(&mut v)?;
        if let Some(context) = v["context"].as_object_mut() {
            context.retain(|k, _| k == "signer");
        }
        values.push(v);
    }
    Ok(Value::Array(values))
}
fn paging(cursor: &str, limit: u32) -> Result<Value> {
    ensure!(
        cursor.len() <= 4096 && (1..=10000).contains(&limit),
        "invalid page request"
    );
    Ok(json!({"cursor":cursor,"limit":limit}))
}

#[derive(Clone)]
pub struct Client(Wire);
impl Client {
    pub async fn from_drive_link(url: &str) -> Result<(Self, DriveInfo)> {
        let (peer, info) = Graphql::new(url)?.discover_drive().await?;
        Ok((peer.for_drive(&info.id)?.into(), info))
    }
    pub fn new(url: &str) -> Result<Self> {
        Ok(Graphql::new(url)?.into())
    }
    /// A client whose requests the caller carries itself.
    pub fn over(link: impl Link + 'static) -> Self {
        Self(Wire::Link(Arc::new(link)))
    }
    /// The connection to the server, unless the client was made with
    /// [`Self::over`].
    pub fn transport(&self) -> Option<&Graphql> {
        match &self.0 {
            Wire::Http(http) => Some(http),
            Wire::Link(_) => None,
        }
    }
    pub fn for_drive(&self, drive: &str) -> Result<Self> {
        Ok(Self(self.0.for_drive(drive)?))
    }
    pub async fn get(&self, key: &DocumentKey) -> Result<Document> {
        Ok(self.read(key, None, None).await?.document)
    }
    pub async fn read(
        &self,
        key: &DocumentKey,
        scopes: Option<&[String]>,
        after: Option<&ConsistencyToken>,
    ) -> Result<WithChildren> {
        key.validate()?;
        self.0.request(&query("query($id:String!,$view:ViewFilterInput,$token:ConsistencyTokenInput){document(idOrSlug:$id,view:$view,consistency:$token){document{@doc} childIds}}"),
            json!({"id":key.document_id,"view":{"branch":key.branch,"scopes":scopes},"token":after}),"document").await
    }
    pub async fn find(
        &self,
        model: Option<&str>,
        parent: Option<&str>,
        branch: &str,
        cursor: &str,
        limit: u32,
    ) -> Result<Page<Document>> {
        self.0.request(&query("query($search:SearchFilterInput,$view:ViewFilterInput,$paging:PagingInput){findDocuments(search:$search,view:$view,paging:$paging){items{@doc} @page}}"),
            json!({"search":{"type":model,"parentId":parent},"view":{"branch":branch},"paging":paging(cursor,limit)?}),"findDocuments").await
    }
    pub async fn operations(
        &self,
        key: &DocumentKey,
        filter: &Filter,
        cursor: &str,
        limit: u32,
    ) -> Result<Page<Operation>> {
        key.validate()?;
        let mut filter = json!(filter);
        filter["documentIdOrSlug"] = json!(key.document_id);
        filter["branch"] = json!(key.branch);
        self.0.request(&query("query($filter:OperationsFilterInput!,$paging:PagingInput){documentOperations(filter:$filter,paging:$paging){items{@op} @page}}"),
            json!({"filter":filter,"paging":paging(cursor,limit)?}),"documentOperations").await
    }
    pub async fn edges(
        &self,
        key: &DocumentKey,
        incoming: bool,
        kind: Option<&str>,
        cursor: &str,
        limit: u32,
    ) -> Result<Page<Edge>> {
        key.validate()?;
        let query = if incoming {
            "query($id:String!,$view:ViewFilterInput,$type:String,$paging:PagingInput){edges:documentIncomingRelationshipEdges(targetIdOrSlug:$id,view:$view,relationshipType:$type,paging:$paging){items{@edge} @page}}"
        } else {
            "query($id:String!,$view:ViewFilterInput,$type:String,$paging:PagingInput){edges:documentOutgoingRelationshipEdges(sourceIdOrSlug:$id,view:$view,relationshipType:$type,paging:$paging){items{@edge} @page}}"
        };
        self.0.request(&self::query(query),json!({"id":key.document_id,"view":{"branch":key.branch},"type":kind,"paging":paging(cursor,limit)?}),"edges").await
    }
    pub async fn create_empty(&self, model: &str, parent: Option<&str>) -> Result<Document> {
        self.0.request(&query("mutation($model:String!,$parent:String){createEmptyDocument(documentType:$model,parentIdOrSlug:$parent){@doc}}"),
            json!({"model":model,"parent":parent}),"createEmptyDocument").await
    }
    pub async fn execute(&self, key: &DocumentKey, input: &[Action]) -> Result<Document> {
        key.validate()?;
        self.0.request(&query("mutation($id:String!,$branch:String!,$actions:[ActionInput!]!){execute(documentIdOrSlug:$id,branch:$branch,actions:$actions){@doc}}"),
            json!({"id":key.document_id,"branch":key.branch,"actions":actions(input)?}),"execute").await
    }
    pub async fn submit(&self, key: &DocumentKey, input: &[Action]) -> Result<Job> {
        key.validate()?;
        self.0.request(&query("mutation($id:String!,$branch:String!,$actions:[ActionInput!]!){executeAsync(documentIdOrSlug:$id,branch:$branch,actions:$actions){@job}}"),
            json!({"id":key.document_id,"branch":key.branch,"actions":actions(input)?}),"executeAsync").await
    }
    pub async fn batch(&self, input: &[Plan]) -> Result<Vec<JobResult>> {
        let mut plans = vec![];
        for plan in input {
            let mut v = json!(plan);
            v["actions"] = actions(&plan.actions)?;
            plans.push(v);
        }
        #[derive(Deserialize)]
        struct Batch {
            jobs: Vec<JobResult>,
        }
        let result:Batch=self.0.request(&query("mutation($plans:[ExecutionJobInput!]!){executeBatch(jobs:$plans){jobs{key job{@job}}}}"),
            json!({"plans":plans}),"executeBatch").await?;
        Ok(result.jobs)
    }
    pub async fn job(&self, id: &str) -> Result<Job> {
        self.0
            .request(
                &query("query($id:String!){jobStatus(jobId:$id){@job}}"),
                json!({"id":id}),
                "jobStatus",
            )
            .await
    }
    pub async fn wait(&self, id: &str, timeout: std::time::Duration) -> Result<Job> {
        self.observe(id, timeout, true).await
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn changes(&self, model: Option<&str>, parent: Option<&str>) -> Result<Changes> {
        self.0.subscribe(&query("subscription($search:SearchFilterInput){documentChanges(search:$search){type context{parentId childId} documents{@doc}}}"),
            json!({"search":{"type":model,"parentId":parent}}),"documentChanges").await
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn job_changes(&self, id: &str) -> Result<Changes> {
        self.0
            .subscribe(
                "subscription($id:String!){jobChanges(jobId:$id){jobId status result error}}",
                json!({"id":id}),
                "jobChanges",
            )
            .await
    }
}
impl From<Graphql> for Client {
    fn from(peer: Graphql) -> Self {
        Self(Wire::Http(peer))
    }
}
