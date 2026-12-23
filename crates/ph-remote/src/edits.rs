use super::*;
pub use ph_wire::Relationship;
/// The two parents after a move.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MoveResult {
    /// The earlier parent.
    pub source: Document,
    /// The new parent.
    pub target: Document,
}
/// What a deletion does with the children of a document.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Propagation {
    /// Keep them.
    Orphan,
    /// Delete them too.
    Cascade,
}

impl Client {
    /// Create a document from its JSON. The server signs it.
    pub async fn create(&self, draft: &Value, parent: Option<&str>) -> Result<Document> {
        ensure!(draft.is_object(), "expected a document");
        self.0.request(&query("mutation Create($doc:JSONObject!,$parent:String){createDocument(document:$doc,parentIdOrSlug:$parent){@doc}}"),
            json!({"doc":draft,"parent":parent}),"createDocument").await
    }
    /// Rename a document. The server signs the change.
    pub async fn rename(&self, key: &DocumentKey, name: &str) -> Result<Document> {
        key.validate()?;
        self.0.request(&query("mutation Rename($id:String!,$branch:String!,$name:String!){renameDocument(documentIdOrSlug:$id,branch:$branch,name:$name){@doc}}"),
            json!({"id":key.document_id,"branch":key.branch,"name":name}),"renameDocument").await
    }
    /// Choose the editor that opens the document. The server signs the change.
    pub async fn editor(&self, key: &DocumentKey, editor: Option<&str>) -> Result<Document> {
        key.validate()?;
        self.0.request(&query("mutation Editor($id:String!,$branch:String!,$editor:String){setPreferredEditor(documentIdOrSlug:$id,branch:$branch,preferredEditor:$editor){@doc}}"),
            json!({"id":key.document_id,"branch":key.branch,"editor":editor}),"setPreferredEditor").await
    }
    /// Add a relationship. The server signs the change.
    pub async fn link(&self, edge: &Relationship) -> Result<Document> {
        self.change("addRelationship", edge).await
    }
    /// Replace the metadata of a relationship. The server signs the change.
    pub async fn update_link(&self, edge: &Relationship) -> Result<Document> {
        self.change("updateRelationship", edge).await
    }
    /// Remove a relationship. The server signs the change.
    pub async fn unlink(&self, edge: &Relationship) -> Result<Document> {
        self.change("removeRelationship", edge).await
    }
    async fn change(&self, field: &str, edge: &Relationship) -> Result<Document> {
        edge.source.validate()?;
        let mut variables = json!({"source":edge.source.document_id,"target":edge.target,"branch":edge.source.branch,"type":edge.kind});
        let (arg, metadata) = if field == "removeRelationship" {
            ("", "")
        } else {
            variables["meta"] = json!(edge.metadata);
            (",$meta:JSONObject", ",metadata:$meta")
        };
        let request = query(&format!(
            "mutation Link($source:String!,$target:String!,$branch:String!,$type:String!{arg}){{{field}(sourceIdOrSlug:$source,targetIdOrSlug:$target,branch:$branch,relationshipType:$type{metadata}){{@doc}}}}"
        ));
        self.0.request(&request, variables, field).await
    }
    /// Move a child to another parent. The server signs the change.
    pub async fn move_link(&self, edge: &Relationship, destination: &str) -> Result<MoveResult> {
        edge.source.validate()?;
        self.0.request(&query("mutation Move($source:String!,$dest:String!,$target:String!,$branch:String!,$type:String!){moveRelationship(sourceParentIdOrSlug:$source,targetParentIdOrSlug:$dest,targetIdOrSlug:$target,branch:$branch,relationshipType:$type){source{@doc} target{@doc}}}"),
            json!({"source":edge.source.document_id,"target":edge.target,"branch":edge.source.branch,"type":edge.kind,"dest":destination}),"moveRelationship").await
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
        key.validate()?;
        let operation = if incoming {
            "query Incoming($id:String!,$view:ViewFilterInput,$type:String!,$page:PagingInput){items:documentIncomingRelationships(targetIdOrSlug:$id,view:$view,relationshipType:$type,paging:$page){items{@doc} @page}}"
        } else {
            "query Outgoing($id:String!,$view:ViewFilterInput,$type:String!,$page:PagingInput){items:documentOutgoingRelationships(sourceIdOrSlug:$id,view:$view,relationshipType:$type,paging:$page){items{@doc} @page}}"
        };
        self.0.request(&query(operation),json!({"id":key.document_id,"view":{"branch":key.branch},"type":kind,"page":paging(cursor,limit)?}),"items").await
    }
    /// Delete a document.
    pub async fn delete(&self, id: &str, mode: Propagation) -> Result<bool> {
        ph_wire::validate_name(id)?;
        self.0.request("mutation Delete($id:String!,$mode:PropagationMode){deleteDocument(idOrSlug:$id,propagate:$mode)}",json!({"id":id,"mode":mode}),"deleteDocument").await
    }
    /// Delete several documents.
    pub async fn delete_many(&self, ids: &[String], mode: Propagation) -> Result<bool> {
        ensure!(!ids.is_empty(), "expected document IDs");
        for id in ids {
            ph_wire::validate_name(id)?;
        }
        self.0.request("mutation DeleteMany($ids:[String!]!,$mode:PropagationMode){deleteDocuments(idsOrSlugs:$ids,propagate:$mode)}",json!({"ids":ids,"mode":mode}),"deleteDocuments").await
    }
}
