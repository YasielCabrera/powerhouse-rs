use crate::{
    Action, Client, Creation, Document, DocumentKey, DrivePages, Relationship, View, WriteHandle,
    WriteSet,
};
use anyhow::{Context, Result, ensure};
use ph_drive::{Kind, Listing, Node};
use ph_wire::Fault;
mod drafts;
mod tree;
pub use ph_reactor::{DriveLayout, detach_file};
pub use tree::Unplaced;

/// The nodes of a drive that the reader may see, named and ordered as
/// TypeScript does. A file whose document is hidden or missing is left out.
pub async fn listing(view: &View, key: &DocumentKey) -> Result<Listing> {
    listing_for(view, key, |_| true).await
}
/// Also leave out the files that `visible` refuses. Do not filter the result
/// instead: the number in another name would show that a hidden file exists.
pub async fn listing_for(
    view: &View,
    key: &DocumentKey,
    visible: impl Fn(&str) -> bool + Send + Sync,
) -> Result<Listing> {
    let pages = view.drive_pages(key, visible).await?;
    let pages = pages.with_context(|| Fault::not_found(&key.document_id))?;
    pages.listing().await
}

/// The node and everything below it. A folder comes before its content.
pub(crate) async fn below(drive: &DrivePages<'_>, id: &str) -> Result<Vec<Node>> {
    let nodes: Listing = drive.descendants(id).await?.into_iter().collect();
    Ok(nodes.descendants(id).into_iter().cloned().collect())
}
/// What goes with a node when a person removes it. A file can also be named by
/// its slug. A document can belong to the drive without a node, for example when
/// the drive refused its name, and then counts as a file.
pub(crate) async fn removed(view: &View, drive: &DrivePages<'_>, id: &str) -> Result<Vec<Node>> {
    let nodes = below(drive, id).await?;
    if !nodes.is_empty() {
        return Ok(nodes);
    }
    let key = drive.key();
    let document = view.get(&DocumentKey::new(id, &key.branch)).await?;
    let document = document.filter(|document| !document.deleted());
    let document = document.context("NodeNotFoundError")?;
    let id = &document.header.id;
    let nodes = below(drive, id).await?;
    if !nodes.is_empty() {
        return Ok(nodes);
    }
    let file = Node {
        id: id.clone(),
        name: document.header.name.clone(),
        drive_id: key.document_id.clone(),
        kind: Kind::File,
        parent_folder: None,
        document_type: Some(document.header.document_type.clone()),
        created: 0,
    };
    let edges = links(view, &key, &file).await?;
    let is_child = |kind: &String| ["child", ph_drive::CHILD].contains(&kind.as_str());
    ensure!(edges.iter().any(is_child), "NodeNotFoundError");
    Ok(vec![file])
}

/// The kinds of the relationships from the drive to this file.
async fn links(view: &View, drive: &DocumentKey, file: &Node) -> Result<Vec<String>> {
    let key = DocumentKey::new(&file.id, &drive.branch);
    let edges = view.sources(&key, None).await?.into_iter();
    let edges = edges.filter(|edge| edge.source_id == drive.document_id);
    Ok(edges.map(|edge| edge.relationship_type).collect())
}

async fn layout(drive: &DrivePages<'_>, ids: &[&str], parent: Option<&str>) -> Result<DriveLayout> {
    let document = &drive.document;
    ensure!(
        document.header.document_type != crate::system_models::document_drive::ID
            || document.state.get(crate::GLOBAL).is_some(),
        "missing drive scope"
    );
    if let Some(parent) = parent {
        let folder = drive.node(parent).await?.context("NodeNotFoundError")?;
        ensure!(folder.kind == Kind::Folder, "expected parent folder");
    }
    drive.layout(ids, parent).await
}

/// The files and folders of one drive.
#[derive(Clone)]
pub struct Drive {
    client: Client,
    /// The drive document.
    pub key: DocumentKey,
}
impl Drive {
    /// Use a document as a drive.
    pub fn new(client: Client, key: DocumentKey) -> Self {
        Self { client, key }
    }
    /// Read all files and folders.
    pub async fn listing(&self) -> Result<Listing> {
        listing(&self.client.read(), &self.key).await
    }
    /// The nodes of this drive, for a caller that needs only a few of them.
    pub async fn pages<'a>(&self, view: &'a View) -> Result<DrivePages<'a>> {
        let pages = view.drive_pages(&self.key, |_| true).await?;
        pages.with_context(|| Fault::not_found(&self.key.document_id))
    }
    /// Find a file or a folder by its ID.
    pub async fn node(&self, id: &str) -> Result<Node> {
        let view = self.client.read();
        let node = self.pages(&view).await?.node(id).await?;
        node.context("NodeNotFoundError")
    }
    /// Whether the drive has this folder now.
    pub async fn has_folder(&self, id: &str) -> Result<bool> {
        let view = self.client.read();
        let node = self.pages(&view).await?.node(id).await?;
        Ok(node.is_some_and(|node| node.kind == Kind::Folder))
    }
    /// Whether the drive has this document now.
    pub async fn has_file(&self, id: &str) -> Result<bool> {
        let view = self.client.read();
        let node = self.pages(&view).await?.node(id).await?;
        Ok(node.is_some_and(|node| node.kind == Kind::File))
    }
    /// What a command on these nodes needs. It also checks the folder that they
    /// go to.
    async fn layout(&self, ids: &[&str], parent: Option<&str>) -> Result<DriveLayout> {
        let view = self.client.read();
        let pages = self.pages(&view).await?;
        layout(&pages, ids, parent).await
    }
    async fn check(&self, actions: &[Action]) -> Result<()> {
        ensure!(
            self.client.actions_allowed(&self.key, actions).await?,
            Fault::ACTION_DENIED.because("cannot change drive placement")
        );
        Ok(())
    }
    async fn commit(&self, actions: Vec<Action>) -> Result<WriteHandle> {
        ensure!(!actions.is_empty(), "empty drive write");
        self.check(&actions).await?;
        let handle = self.client.execute(&self.key, actions).await?;
        handle.readable().await?.ensure_applied()?;
        Ok(handle)
    }
    /// Add a folder.
    pub async fn mkdir(&self, name: &str, parent: Option<&str>) -> Result<Node> {
        Ok(self.mkdir_with_receipt(name, parent).await?.0)
    }
    /// As [`Self::mkdir`], with the jobs of the write.
    pub async fn mkdir_with_receipt(
        &self,
        name: &str,
        parent: Option<&str>,
    ) -> Result<(Node, WriteSet)> {
        let id = uuid::Uuid::now_v7().to_string();
        self.mkdir_as(&id, name, parent).await
    }
    pub(crate) async fn mkdir_as(
        &self,
        id: &str,
        name: &str,
        parent: Option<&str>,
    ) -> Result<(Node, WriteSet)> {
        let receipt = self.put_folder(id, name, parent).await?;
        Ok((self.node(id).await?, receipt))
    }
    /// Add a folder with a new ID. Like [`Self::put`], [`Self::set_name`] and
    /// [`Self::set_parent`], this does not answer with the node, because its
    /// name can depend on the nodes with an equal name.
    pub async fn put_folder(&self, id: &str, name: &str, parent: Option<&str>) -> Result<WriteSet> {
        let layout = self.layout(&[], parent).await?;
        ensure!(!name.trim().is_empty(), "missing folder name");
        Ok(self
            .commit(vec![layout.mkdir(id, name, parent)])
            .await?
            .into())
    }
    /// Add an existing document as a file.
    pub async fn add(&self, child: &Document, parent: Option<&str>) -> Result<Node> {
        Ok(self.add_with_receipt(child, parent).await?.0)
    }
    /// As [`Self::add`], with the jobs of the write.
    pub async fn add_with_receipt(
        &self,
        child: &Document,
        parent: Option<&str>,
    ) -> Result<(Node, WriteSet)> {
        let receipt = self.put(child, parent).await?;
        Ok((self.node(&child.header.id).await?, receipt))
    }
    /// Add an existing document without reading the others.
    pub async fn put(&self, child: &Document, parent: Option<&str>) -> Result<WriteSet> {
        ensure!(
            self.key.branch == child.header.branch,
            "drive and document branch mismatch"
        );
        let layout = self.layout(&[&child.header.id], parent).await?;
        let key = self.client.reactor().resolve(&self.key).await?;
        let child = self.client.read().require(&child.key()).await?;
        ensure!(key != child.key(), "cannot add drive to itself");
        let h = &child.header;
        let actions = layout.attach(&h.id, &h.name, &h.document_type, parent)?;
        Ok(self.commit(actions).await?.into())
    }
    /// Create a document as a file of this drive.
    pub async fn create(&self, model: &str, name: &str, parent: Option<&str>) -> Result<Document> {
        self.create_at(model, None, name, parent).await
    }
    /// As [`Self::create`], with a version of the model.
    pub async fn create_at(
        &self,
        model: &str,
        version: Option<u32>,
        name: &str,
        parent: Option<&str>,
    ) -> Result<Document> {
        self.create_file(model, version, name, parent, false).await
    }
    /// As [`Self::create`], with permissions for this app key alone.
    pub async fn create_protected(
        &self,
        model: &str,
        name: &str,
        parent: Option<&str>,
    ) -> Result<Document> {
        self.create_protected_at(model, None, name, parent).await
    }
    /// As [`Self::create_protected`], with a version of the model.
    pub async fn create_protected_at(
        &self,
        model: &str,
        version: Option<u32>,
        name: &str,
        parent: Option<&str>,
    ) -> Result<Document> {
        self.create_file(model, version, name, parent, true).await
    }
    async fn create_file(
        &self,
        model: &str,
        version: Option<u32>,
        name: &str,
        parent: Option<&str>,
        protected: bool,
    ) -> Result<Document> {
        let layout = self.layout(&[], parent).await?;
        let options = Creation {
            name: name.into(),
            branch: self.key.branch.clone(),
            ..Default::default()
        };
        let registry = self.client.reactor().registry();
        let descriptor = match version {
            Some(v) => registry.get(model, v),
            None => registry.latest(model),
        }
        .context(Fault::MODEL_UNAVAILABLE)?;
        let options = if protected {
            self.client
                .protected_options(descriptor, options, vec![self.client.owner_grant()])?
        } else {
            options
        };
        let created = options.prepare(descriptor, self.client.reactor().identity())?;
        let changes = layout.attach(&created.key.document_id, name, model, parent)?;
        // The relationship writes to the drive in the same durable ticket
        // as the child's genesis. A structured drive's file-node operation
        // follows only once that ticket has been applied.
        self.check(&changes).await?;
        let (edges, changes): (Vec<_>, Vec<_>) = changes
            .into_iter()
            .partition(|a| a.kind == "ADD_RELATIONSHIP");
        let mut actions = created.actions;
        actions.extend(edges);
        let doc = self
            .client
            .execute(&created.key, actions)
            .await?
            .document()
            .await?;
        if !changes.is_empty() {
            self.commit(changes).await.with_context(|| {
                format!("child {} created, retry drive.add", created.key.document_id)
            })?;
        }
        Ok(doc)
    }
    /// Rename a file or a folder.
    pub async fn rename(&self, id: &str, name: &str) -> Result<Node> {
        Ok(self.rename_with_receipt(id, name).await?.0)
    }
    /// As [`Self::rename`], with the jobs of the write.
    pub async fn rename_with_receipt(&self, id: &str, name: &str) -> Result<(Node, WriteSet)> {
        let receipt = self.set_name(id, name).await?;
        Ok((self.node(id).await?, receipt))
    }
    /// Rename a file or a folder without reading the others.
    pub async fn set_name(&self, id: &str, name: &str) -> Result<WriteSet> {
        let view = self.client.read();
        let pages = self.pages(&view).await?;
        let node = pages.node(id).await?.context("NodeNotFoundError")?;
        let layout = layout(&pages, &[id], None).await?;
        ensure!(!name.trim().is_empty(), "missing node name");
        let changes: Vec<_> = layout.rename(&node, name).into_iter().collect();
        if node.kind == Kind::Folder {
            return Ok(self.commit(changes).await?.into());
        }
        self.check(&changes).await?;
        let key = DocumentKey::new(id, &self.key.branch);
        let action = Action::new("SET_NAME", serde_json::json!({"name":name}));
        let job = self.client.execute(&key, vec![action]).await?;
        job.readable().await?.ensure_applied()?;
        let mut result = WriteSet::from(job);
        if !changes.is_empty() {
            result.related.push(self.commit(changes).await?);
        }
        Ok(result)
    }
    /// Give the entry of a document the name that the document has already.
    pub async fn follow_name(&self, id: &str, name: &str) -> Result<()> {
        let view = self.client.read();
        let pages = self.pages(&view).await?;
        let node = pages.node(id).await?.context("NodeNotFoundError")?;
        let layout = layout(&pages, &[id], None).await?;
        let changes: Vec<_> = layout.rename(&node, name).into_iter().collect();
        if !changes.is_empty() {
            self.commit(changes).await?;
        }
        Ok(())
    }
    /// Move a file or a folder. No parent is the top of the drive.
    pub async fn move_node(&self, id: &str, parent: Option<&str>) -> Result<Node> {
        Ok(self.move_with_receipt(id, parent).await?.0)
    }
    /// As [`Self::move_node`], with the jobs of the write.
    pub async fn move_with_receipt(
        &self,
        id: &str,
        parent: Option<&str>,
    ) -> Result<(Node, WriteSet)> {
        let receipt = self.set_parent(id, parent).await?;
        Ok((self.node(id).await?, receipt))
    }
    /// Move a file or a folder without reading the others.
    pub async fn set_parent(&self, id: &str, parent: Option<&str>) -> Result<WriteSet> {
        let view = self.client.read();
        let pages = self.pages(&view).await?;
        let layout = layout(&pages, &[id], parent).await?;
        let node = pages.node(id).await?.context("NodeNotFoundError")?;
        let edges = links(&view, &pages.key(), &node).await?;
        let edges = edges.iter().map(String::as_str);
        let changes = layout.relocate(&node, parent, edges)?;
        Ok(self.commit(changes).await?.into())
    }
}
