//! Discovery and policy queries for a remote authority. Catalog responses
//! describe models. They never install or execute an advertised package.
use super::*;
use ph_wire::{HoldReason, Supports, validate_name};
use std::collections::BTreeMap;

/// A document model that the server has.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DocumentModel {
    /// The document type.
    pub id: String,
    /// The name for people.
    pub name: String,
    /// The first part of the document type, such as `powerhouse`.
    pub namespace: Option<String>,
    /// The latest version.
    pub version: Option<String>,
    /// The whole definition.
    pub specification: Value,
}
/// What the server uses for a new document.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateDefaults {
    /// The signature that it needs.
    pub signature_policy: String,
    /// The versions of its protocols.
    pub protocol_versions: BTreeMap<String, u32>,
}
/// An action that you want to ask about.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActionCandidate {
    /// The scope of the action.
    pub scope: String,
    /// The type of the action.
    #[serde(rename = "type")]
    pub kind: String,
    /// The input. Without it, a permission that depends on the input is a
    /// refusal.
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
/// Whether the server would accept an action.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Decision {
    /// It would.
    Allow,
    /// It would not.
    Deny,
}
/// The answer for one action.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActionEvaluation {
    /// The decision.
    pub decision: Decision,
    /// The reason for a refusal.
    pub reason: Option<String>,
}
/// The answers for several actions, in their order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActionEvaluations {
    /// One answer for each action.
    pub evaluations: Vec<ActionEvaluation>,
    /// Whether all actions are allowed.
    pub all_allowed: bool,
    /// Whether at least one action is allowed.
    pub any_allowed: bool,
    /// Whether all actions are refused.
    pub all_denied: bool,
    /// Whether at least one action is refused.
    pub any_denied: bool,
}
/// What undo and redo would change now.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Targets {
    /// The operation that undo would take back.
    pub undo_target: Option<String>,
    /// The operation that redo would apply again.
    pub redo_target: Option<String>,
}
/// A document that the server does not send to a peer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Hold {
    /// The name of the channel to the peer.
    pub remote_name: String,
    /// The document.
    pub document_id: String,
    /// The branch.
    pub branch: String,
    /// The protocol that the peer lacks.
    pub reason: HoldReason,
    /// When the server stopped sending it, in milliseconds since 1970.
    pub held_at_utc_ms: String,
}
/// One peer of a drive.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Member {
    /// The name of the channel to the peer.
    pub remote_name: String,
    /// Whether the peer said what it supports.
    pub announced: bool,
    /// The protocols of the peer.
    pub protocols: Supports,
    /// The features of the peer.
    pub features: Supports,
}
/// A protocol that some peers lack.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Limit {
    /// The name of the protocol.
    pub protocol: String,
    /// The channels of these peers.
    pub remote_names: Vec<String>,
}
/// What all peers of a drive can do together.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerAgreement {
    /// The drive, with its branch.
    pub collection_id: String,
    /// What the server itself supports.
    pub local: Value,
    /// The peers.
    pub members: Vec<Member>,
    /// What limits them.
    pub limited_by: Vec<Limit>,
}

impl Client {
    /// List the document models, page by page.
    pub async fn models(
        &self,
        namespace: Option<&str>,
        cursor: &str,
        limit: u32,
    ) -> Result<Page<DocumentModel>> {
        self.0.request(&query("query Models($namespace:String,$page:PagingInput){documentModels(namespace:$namespace,paging:$page){items{id name namespace version specification} @page}}"),
            json!({"namespace":namespace,"page":paging(cursor,limit)?}),"documentModels").await
    }

    /// What the server would use for a new document of this type below this
    /// parent.
    pub async fn create_defaults(
        &self,
        model: Option<&str>,
        parent: Option<&str>,
    ) -> Result<CreateDefaults> {
        self.0.request("query Defaults($type:String,$parent:String){createDefaults(documentType:$type,parentIdOrSlug:$parent){signaturePolicy protocolVersions}}",
            json!({"type":model,"parent":parent}),"createDefaults").await
    }

    /// Whether the server has the document and lets you read it.
    pub async fn is_served(&self, key: &DocumentKey, scopes: Option<&[String]>) -> Result<bool> {
        key.validate()?;
        self.0.request("query Served($id:String!,$view:ViewFilterInput){documentServed(idOrSlug:$id,view:$view)}",
            json!({"id":key.document_id,"view":{"branch":key.branch,"scopes":scopes}}),"documentServed").await
    }
    /// Find the document ID for a slug.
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

    /// Read several documents by their IDs.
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

    /// What undo and redo would change now.
    pub async fn targets(&self, key: &DocumentKey, scope: &str) -> Result<Targets> {
        key.validate()?;
        validate_name(scope)?;
        self.0.request("query Targets($id:String!,$branch:String!,$scope:String!){undoRedoTargets(documentIdOrSlug:$id,branch:$branch,scope:$scope){undoTarget redoTarget}}",
            json!({"id":key.document_id,"branch":key.branch,"scope":scope}),"undoRedoTargets").await
    }

    /// Ask which actions the server would accept. It changes nothing.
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

    /// The documents that the server holds back, for a peer or for a document.
    pub async fn sync_holds(
        &self,
        remote: Option<&str>,
        document: Option<&str>,
    ) -> Result<Vec<Hold>> {
        self.0.request("query Holds($remote:String,$id:String){syncHolds(remoteName:$remote,documentId:$id){remoteName documentId branch heldAtUtcMs reason{protocol version peerSupports}}}",
            json!({"remote":remote,"id":document}),"syncHolds").await
    }

    /// What the peers of a drive can do together.
    pub async fn agreement(&self, collection: &str) -> Result<PeerAgreement> {
        validate_name(collection)?;
        self.0.request("query Agreement($collection:String!){peerAgreement(collectionId:$collection){collectionId local members{remoteName announced protocols features} limitedBy{protocol remoteNames}}}",
            json!({"collection":collection}),"peerAgreement").await
    }
}
