use super::*;

const NODE: &str = "__typename ... on DriveFileNode{id driveId name parentFolder documentType} ... on DriveFolderNode{id driveId name parentFolder}";

/// A file or a folder of a drive.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "__typename", rename_all_fields = "camelCase")]
pub enum DriveNode {
    /// A document in the drive.
    #[serde(rename = "DriveFileNode")]
    File {
        /// The ID of the document.
        id: String,
        /// The drive.
        drive_id: String,
        /// The name.
        name: String,
        /// The folder that holds it. None is the top of the drive.
        parent_folder: Option<String>,
        /// The type of the document.
        document_type: String,
    },
    /// A folder.
    #[serde(rename = "DriveFolderNode")]
    Folder {
        /// The ID of the folder.
        id: String,
        /// The drive.
        drive_id: String,
        /// The name.
        name: String,
        /// The folder that holds it. None is the top of the drive.
        parent_folder: Option<String>,
    },
}
impl DriveNode {
    /// The ID.
    pub fn id(&self) -> &str {
        match self {
            Self::File { id, .. } | Self::Folder { id, .. } => id,
        }
    }
    /// The name.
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
/// One page of files and folders.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DriveNodes {
    /// The files and folders.
    pub results: Vec<DriveNode>,
    /// Where the next page starts.
    pub next_cursor: Option<String>,
    /// Whether there is another page.
    pub has_more: bool,
}
/// Files or folders.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Kind {
    /// Files.
    File,
    /// Folders.
    Folder,
}

/// Omitting a parent, passing explicit null and naming a folder are
/// three different operations in the Drive API.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Parent<'a> {
    /// The whole drive.
    Any,
    /// The top of the drive.
    Root,
    /// One folder, by its ID.
    Folder(&'a str),
}
impl Client {
    /// Find a file or a folder by its ID.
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
    /// List files and folders, page by page.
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
