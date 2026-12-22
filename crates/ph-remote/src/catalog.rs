//! Discovery and policy queries for a remote authority. Catalog responses
//! describe models. They never install or execute an advertised package.
use super::*;
use ph_wire::{HoldReason, Supports, validate_name};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DocumentModel {
    pub id: String,
    pub name: String,
    pub namespace: Option<String>,
    pub version: Option<String>,
    pub specification: Value,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateDefaults {
    pub signature_policy: String,
    pub protocol_versions: BTreeMap<String, u32>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActionCandidate {
    pub scope: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
}
impl From<&Action> for ActionCandidate {
    fn from(action: &Action) -> Self {
        Self {
            scope: action.scope.clone(),
            kind: action.kind.clone(),
            input: Some(action.input.clone()),
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Decision {
    Allow,
    Deny,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActionEvaluation {
    pub decision: Decision,
    pub reason: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActionEvaluations {
    pub evaluations: Vec<ActionEvaluation>,
    pub all_allowed: bool,
    pub any_allowed: bool,
    pub all_denied: bool,
    pub any_denied: bool,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Targets {
    pub undo_target: Option<String>,
    pub redo_target: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Hold {
    pub remote_name: String,
    pub document_id: String,
    pub branch: String,
    pub reason: HoldReason,
    pub held_at_utc_ms: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Member {
    pub remote_name: String,
    pub announced: bool,
    pub protocols: Supports,
    pub features: Supports,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Limit {
    pub protocol: String,
    pub remote_names: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerAgreement {
    pub collection_id: String,
    pub local: Value,
    pub members: Vec<Member>,
    pub limited_by: Vec<Limit>,
}

impl Client {
    pub async fn models(
        &self,
        namespace: Option<&str>,
        cursor: &str,
        limit: u32,
    ) -> Result<Page<DocumentModel>> {
        self.0.request(&query("query Models($namespace:String,$page:PagingInput){documentModels(namespace:$namespace,paging:$page){items{id name namespace version specification} @page}}"),
            json!({"namespace":namespace,"page":paging(cursor,limit)?}),"documentModels").await
    }

    pub async fn create_defaults(
        &self,
        model: Option<&str>,
        parent: Option<&str>,
    ) -> Result<CreateDefaults> {
        self.0.request("query Defaults($type:String,$parent:String){createDefaults(documentType:$type,parentIdOrSlug:$parent){signaturePolicy protocolVersions}}",
            json!({"type":model,"parent":parent}),"createDefaults").await
    }

    pub async fn is_served(&self, key: &DocumentKey, scopes: Option<&[String]>) -> Result<bool> {
        key.validate()?;
        self.0.request("query Served($id:String!,$view:ViewFilterInput){documentServed(idOrSlug:$id,view:$view)}",
            json!({"id":key.document_id,"view":{"branch":key.branch,"scopes":scopes}}),"documentServed").await
    }
    pub async fn resolve_id_or_slug(&self, key: &DocumentKey) -> Result<String> {
        #[derive(Deserialize)]
        struct Resolved {
            document: Id,
        }
        #[derive(Deserialize)]
        struct Id {
            id: String,
        }
        key.validate()?;
        let resolved:Resolved=self.0.request("query Resolve($id:String!,$branch:String!){document(idOrSlug:$id,view:{branch:$branch}){document{id}}}",
            json!({"id":key.document_id,"branch":key.branch}),"document").await?;
        Ok(resolved.document.id)
    }

    pub async fn get_many(
        &self,
        keys: &[DocumentKey],
        scopes: Option<&[String]>,
        after: Option<&ConsistencyToken>,
    ) -> Result<Vec<Document>> {
        use futures::{StreamExt, TryStreamExt, stream};
        stream::iter(keys.iter().map(|key| async move {
            let doc = self.read(key, scopes, after).await?.document;
            ensure!(
                doc.id == key.document_id,
                "get_many requires canonical document IDs"
            );
            Ok(doc)
        }))
        .buffered(8)
        .try_collect()
        .await
    }

    pub async fn targets(&self, key: &DocumentKey, scope: &str) -> Result<Targets> {
        key.validate()?;
        validate_name(scope)?;
        self.0.request("query Targets($id:String!,$branch:String!,$scope:String!){undoRedoTargets(documentIdOrSlug:$id,branch:$branch,scope:$scope){undoTarget redoTarget}}",
            json!({"id":key.document_id,"branch":key.branch,"scope":scope}),"undoRedoTargets").await
    }

    pub async fn evaluate(
        &self,
        key: &DocumentKey,
        candidates: &[ActionCandidate],
    ) -> Result<ActionEvaluations> {
        key.validate()?;
        let result:ActionEvaluations=self.0.request("query Decisions($id:String!,$branch:String!,$candidates:[ActionCandidateInput!]!){evaluateActions(documentIdOrSlug:$id,branch:$branch,candidates:$candidates){evaluations{decision reason} allAllowed allDenied anyAllowed anyDenied}}",
            json!({"id":key.document_id,"branch":key.branch,"candidates":candidates}),"evaluateActions").await?;
        ensure!(
            result.evaluations.len() == candidates.len(),
            "incomplete evaluation"
        );
        Ok(result)
    }

    pub async fn sync_holds(
        &self,
        remote: Option<&str>,
        document: Option<&str>,
    ) -> Result<Vec<Hold>> {
        self.0.request("query Holds($remote:String,$id:String){syncHolds(remoteName:$remote,documentId:$id){remoteName documentId branch heldAtUtcMs reason{protocol version peerSupports}}}",
            json!({"remote":remote,"id":document}),"syncHolds").await
    }

    pub async fn agreement(&self, collection: &str) -> Result<PeerAgreement> {
        validate_name(collection)?;
        self.0.request("query Agreement($collection:String!){peerAgreement(collectionId:$collection){collectionId local members{remoteName announced protocols features} limitedBy{protocol remoteNames}}}",
            json!({"collection":collection}),"peerAgreement").await
    }
}
