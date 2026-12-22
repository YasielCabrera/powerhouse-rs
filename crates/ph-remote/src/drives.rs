use super::*;

const NODE: &str = "__typename ... on DriveFileNode{id driveId name parentFolder documentType} ... on DriveFolderNode{id driveId name parentFolder}";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "__typename", rename_all_fields = "camelCase")]
pub enum DriveNode {
    #[serde(rename = "DriveFileNode")]
    File {
        id: String,
        drive_id: String,
        name: String,
        parent_folder: Option<String>,
        document_type: String,
    },
    #[serde(rename = "DriveFolderNode")]
    Folder {
        id: String,
        drive_id: String,
        name: String,
        parent_folder: Option<String>,
    },
}
impl DriveNode {
    pub fn id(&self) -> &str {
        match self {
            Self::File { id, .. } | Self::Folder { id, .. } => id,
        }
    }
    pub fn name(&self) -> &str {
        match self {
            Self::File { name, .. } | Self::Folder { name, .. } => name,
        }
    }
}
impl From<DriveNode> for drive::Node {
    fn from(node: DriveNode) -> Self {
        match node {
            DriveNode::Folder {
                id,
                name,
                drive_id,
                parent_folder,
            } => Self {
                id,
                name,
                drive_id,
                parent_folder,
                kind: drive::Kind::Folder,
                document_type: None,
                created: 0,
            },
            DriveNode::File {
                id,
                name,
                drive_id,
                parent_folder,
                document_type,
            } => Self {
                id,
                name,
                drive_id,
                parent_folder,
                kind: drive::Kind::File,
                document_type: Some(document_type),
                created: 0,
            },
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveNodes {
    pub results: Vec<DriveNode>,
    pub next_cursor: Option<String>,
    pub has_more: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Kind {
    File,
    Folder,
}

/// Omitting a parent, passing explicit null and naming a folder are
/// three different operations in the Drive API.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Parent<'a> {
    Any,
    Root,
    Folder(&'a str),
}
impl Client {
    pub async fn drive_node(&self, drive: &str, id: &str) -> Result<Option<DriveNode>> {
        self.0
            .request(
                &"query Node($drive:ID!,$id:ID!){driveNode(driveId:$drive,id:$id){@node}}"
                    .replace("@node", NODE),
                json!({"drive":drive,"id":id}),
                "driveNode",
            )
            .await
    }
    /// Return the subtree including the selected root, as on Switchboard.
    pub async fn descendants(&self, drive: &str, root: &str) -> Result<Vec<DriveNode>> {
        self.0
            .request(
                &"query Tree($drive:ID!,$id:ID!){driveDescendants(driveId:$drive,root:$id){@node}}"
                    .replace("@node", NODE),
                json!({"drive":drive,"id":root}),
                "driveDescendants",
            )
            .await
    }
    pub async fn drive_nodes(
        &self,
        drive: &str,
        parent: Parent<'_>,
        kind: Option<Kind>,
        cursor: &str,
        limit: u32,
    ) -> Result<DriveNodes> {
        let mut vars = json!({"drive":drive,"kind":kind,"page":paging(cursor,limit)?});
        let (arg, field) = match parent {
            Parent::Any => ("", ""),
            Parent::Root => ("", ",parentFolder:null"),
            Parent::Folder(id) => {
                vars["parent"] = json!(id);
                (",$parent:ID!", ",parentFolder:$parent")
            }
        };
        let request = format!(
            "query Nodes($drive:ID!,$kind:DriveNodeKind,$page:PagingInput{arg}){{driveNodes(driveId:$drive,kind:$kind,paging:$page{field}){{results{{{NODE}}} nextCursor hasMore}}}}"
        );
        self.0.request(&request, vars, "driveNodes").await
    }
}
