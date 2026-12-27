//! The online-only Reactor client. A caller can use a rotating bearer provider
//! and signed actions without a local store, model registry or sync channel.
#![warn(missing_docs)]
use anyhow::{Context, Result, ensure};
pub use ph_drive as drive;
#[cfg(not(target_arch = "wasm32"))]
pub use ph_sync_graphql::{Changes, Followed};
pub use ph_sync_graphql::{DriveInfo, Graphql, Refused};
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

#[cfg(not(target_arch = "wasm32"))]
const CHANGES: &str = "subscription($search:SearchFilterInput){documentChanges(search:$search){type context{parentId childId} documents{@doc}}}";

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

/// The number of operations in one scope.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct Revision {
    /// The scope.
    pub scope: String,
    /// The revision.
    pub revision: u32,
}

/// A document, as the server returns it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Document {
    /// The ID.
    pub id: String,
    /// The slug.
    pub slug: Option<String>,
    /// The editor that opens the document.
    pub preferred_editor: Option<String>,
    /// More metadata.
    pub meta: Value,
    /// The protocols of the document.
    pub protocol_versions: Value,
    /// The name.
    pub name: String,
    /// The document type.
    pub document_type: String,
    /// The state by scope, without the scopes that you cannot read.
    pub state: Value,
    /// The revision of each scope.
    pub revisions_list: Vec<Revision>,
    /// When the document was created.
    pub created_at_utc_iso: String,
    /// When it changed last.
    pub last_modified_at_utc_iso: String,
}
impl Document {
    /// Read the state of a scope as a Rust type.
    pub fn state_as<T: serde::de::DeserializeOwned>(&self, scope: &str) -> Result<T> {
        let value = self.state.get(scope).context("scope unavailable")?;
        Ok(serde_json::from_value(value.clone())?)
    }
}
/// A document with the IDs of its children.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WithChildren {
    /// The document.
    pub document: Document,
    /// The IDs of the children.
    pub child_ids: Vec<String>,
}

/// A relationship between two documents.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Edge {
    /// The document that has the relationship.
    pub source_id: String,
    /// The other document.
    pub target_id: String,
    /// The type of the relationship, such as `child`.
    pub relationship_type: String,
    /// Data of the application.
    pub metadata: Value,
    /// When the relationship was made.
    pub created_at: String,
    /// When it changed last.
    pub updated_at: String,
}

/// One page of a list.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Page<T> {
    /// The items.
    pub items: Vec<T>,
    /// Where the next page starts.
    pub cursor: Option<String>,
    /// Whether there is another page.
    pub has_next_page: bool,
    /// Whether there is an earlier page.
    pub has_previous_page: bool,
}
impl<T> Page<T> {
    /// The cursor of the next page. A server that repeats a cursor is an
    /// error.
    pub fn next(&self, previous: &str) -> Result<Option<&str>> {
        let cursor = self.cursor.as_deref().filter(|c| !c.is_empty());
        ensure!(
            cursor.is_some() == self.has_next_page && cursor != Some(previous),
            "peer supplied a non-progressing cursor"
        );
        Ok(cursor)
    }
}

/// Which operations to read. An empty field permits all.
#[derive(Default, Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Filter {
    /// Only these scopes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scopes: Option<Vec<String>>,
    /// Only these action types.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action_types: Option<Vec<String>>,
    /// Only operations from this revision.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_revision: Option<u32>,
    /// Only operations at or after this time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp_from: Option<String>,
    /// Only operations at or before this time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp_to: Option<String>,
}

/// A write that the server accepted.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Job {
    /// The ID.
    pub id: String,
    /// The document.
    pub document_id: String,
    /// The state of the job, such as `PENDING` or `READ_READY`.
    pub status: String,
    /// The operations of the job.
    pub result: Option<Value>,
    /// The reason for a failure.
    pub error: Option<String>,
    /// The name of the error.
    pub error_name: Option<String>,
    /// When the job was accepted.
    pub created_at: String,
    /// When it ended.
    pub completed_at: Option<String>,
    /// Give this to a read to wait for the result of the job.
    pub consistency_token: ConsistencyToken,
    /// More data of the job.
    pub meta: Value,
}
/// One job of a batch.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Plan {
    /// A name for the job in this batch.
    pub key: String,
    /// The document.
    pub document_id_or_slug: String,
    /// The branch.
    pub branch: String,
    /// The scope of the actions.
    pub scope: String,
    /// The actions.
    pub actions: Vec<Action>,
    /// The names of the jobs that must run before.
    pub depends_on: Vec<String>,
}
/// One accepted job of a batch.
#[derive(Debug, Deserialize, Serialize)]
pub struct JobResult {
    /// The name of the job in the batch.
    pub key: String,
    /// The job.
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

/// Reads and writes documents on a server over GraphQL.
#[derive(Clone)]
pub struct Client(Wire);
impl Client {
    /// Connect with the `/d/` link of a drive.
    pub async fn from_drive_link(url: &str) -> Result<(Self, DriveInfo)> {
        let (peer, info) = Graphql::new(url)?.discover_drive().await?;
        Ok((peer.for_drive(&info.id)?.into(), info))
    }
    /// Connect to a GraphQL address.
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
    /// Send the requests for one drive, so that a balancer can find its
    /// server.
    pub fn for_drive(&self, drive: &str) -> Result<Self> {
        Ok(Self(self.0.for_drive(drive)?))
    }
    /// Read a document.
    pub async fn get(&self, key: &DocumentKey) -> Result<Document> {
        Ok(self.read(key, None, None).await?.document)
    }
    /// Read some scopes of a document. `after` waits for an earlier write.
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
    /// Find documents, page by page.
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
    /// Read the operations of a document, page by page.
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
    /// List the relationships of a document, page by page.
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
    /// Create a document without content. The server signs it.
    pub async fn create_empty(&self, model: &str, parent: Option<&str>) -> Result<Document> {
        self.0.request(&query("mutation($model:String!,$parent:String){createEmptyDocument(documentType:$model,parentIdOrSlug:$parent){@doc}}"),
            json!({"model":model,"parent":parent}),"createEmptyDocument").await
    }
    /// Send actions and read the document after them.
    pub async fn execute(&self, key: &DocumentKey, input: &[Action]) -> Result<Document> {
        key.validate()?;
        self.0.request(&query("mutation($id:String!,$branch:String!,$actions:[ActionInput!]!){execute(documentIdOrSlug:$id,branch:$branch,actions:$actions){@doc}}"),
            json!({"id":key.document_id,"branch":key.branch,"actions":actions(input)?}),"execute").await
    }
    /// Send actions as one job.
    pub async fn submit(&self, key: &DocumentKey, input: &[Action]) -> Result<Job> {
        key.validate()?;
        self.0.request(&query("mutation($id:String!,$branch:String!,$actions:[ActionInput!]!){executeAsync(documentIdOrSlug:$id,branch:$branch,actions:$actions){@job}}"),
            json!({"id":key.document_id,"branch":key.branch,"actions":actions(input)?}),"executeAsync").await
    }
    /// Send several jobs together.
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
    /// Read a job.
    pub async fn job(&self, id: &str) -> Result<Job> {
        self.0
            .request(
                &query("query($id:String!){jobStatus(jobId:$id){@job}}"),
                json!({"id":id}),
                "jobStatus",
            )
            .await
    }
    /// Wait until reads have the result of a job.
    pub async fn wait(&self, id: &str, timeout: std::time::Duration) -> Result<Job> {
        self.observe(id, timeout, true).await
    }
    /// Follow the changes of documents. The stream ends with its connection.
    #[cfg(not(target_arch = "wasm32"))]
    pub async fn changes(&self, model: Option<&str>, parent: Option<&str>) -> Result<Changes> {
        let filter = json!({"search":{"type":model,"parentId":parent}});
        self.0
            .subscribe(&query(CHANGES), filter, "documentChanges")
            .await
    }
    /// Follow the changes of documents over as many connections as it takes.
    /// Read the current state after each [`Followed::Listens`]. A client that
    /// was made with [`Self::over`] cannot do this.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn follow(
        &self,
        model: Option<&str>,
        parent: Option<&str>,
    ) -> Result<impl futures::Stream<Item = Result<Followed>> + Send + Unpin + use<>> {
        let http = self.transport();
        let http = http.context("this link cannot follow changes. Use changes()")?;
        let filter = json!({"search":{"type":model,"parentId":parent}});
        Ok(http.follow(query(CHANGES), filter, "documentChanges"))
    }
    /// Follow a job.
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
