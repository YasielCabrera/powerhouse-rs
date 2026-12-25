use crate::{
    Action, Client, Creation, Document, DocumentKey, Filter, Relationship, View, WriteHandle,
    WriteSet,
};
use anyhow::{Context, Result, ensure};
use ph_drive::{Kind, Listing, Node};
use ph_wire::Fault;
use std::collections::BTreeMap;
mod drafts;
mod tree;
pub use ph_reactor::{DriveLayout, detach_file};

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
    visible: impl Fn(&str) -> bool,
) -> Result<Listing> {
    let layout = DriveLayout::read(&view.require(key).await?)?;
    let ids = layout.files().into_iter().filter(|id| visible(id));
    let filter = Filter {
        branch: Some(key.branch.clone()),
        include_deleted: true,
        ..Default::default()
    };
    let mut children = BTreeMap::new();
    let mut failed = None;
    let each = |doc: Document| match doc.child() {
        Ok(child) => drop(children.insert(doc.header.id, child)),
        Err(error) => failed = Some(error),
    };
    view.each_of(ids, &filter, each).await?;
    failed.map_or(Ok(()), Err)?;
    layout.nodes(children)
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
    /// Find a file or a folder by its ID.
    pub async fn node(&self, id: &str) -> Result<Node> {
        self.listing()
            .await?
            .get(id)
            .cloned()
            .context("NodeNotFoundError")
    }
    /// Whether the drive has this folder now.
    pub async fn has_folder(&self, id: &str) -> Result<bool> {
        Ok(self.records().await?.folders().get(id).is_some())
    }
    /// Whether the drive has this document now.
    pub async fn has_file(&self, id: &str) -> Result<bool> {
        Ok(self.records().await?.files().contains(id))
    }
    /// Check a parent folder without the documents of the drive.
    async fn parent(&self, layout: &DriveLayout, folder: Option<&str>) -> Result<()> {
        if let Some(folder) = folder
            && layout.folders().get(folder).is_none()
        {
            ensure!(
                self.node(folder).await?.kind == Kind::Folder,
                "expected parent folder"
            )
        }
        Ok(())
    }
    /// Find a file or a folder without the other documents of the drive. The
    /// number in its name can be another one.
    async fn alone(&self, layout: &DriveLayout, id: &str) -> Result<Node> {
        if let Some(folder) = layout.folders().get(id) {
            return Ok(folder.clone());
        }
        let key = DocumentKey::new(id, &self.key.branch);
        let document = match layout.files().contains(id) {
            true => self.client.read().bare(&key, true).await?,
            false => None,
        };
        let document = document.map(|doc| Ok((id.to_owned(), doc.child()?)));
        let children = document.into_iter().collect::<Result<_>>()?;
        let nodes = layout.nodes(children)?;
        nodes.get(id).cloned().context("NodeNotFoundError")
    }
    async fn records(&self) -> Result<DriveLayout> {
        let doc = self.client.read().require(&self.key).await?;
        Self::layout(&doc)
    }
    fn layout(doc: &Document) -> Result<DriveLayout> {
        if doc.header.document_type == crate::system_models::document_drive::ID {
            ensure!(
                doc.state.get(crate::GLOBAL).is_some(),
                "missing drive scope"
            );
        }
        DriveLayout::read(doc)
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
    /// name can depend on all documents of the drive. A caller that keeps a
    /// listing then waits less in a large drive.
    pub async fn put_folder(&self, id: &str, name: &str, parent: Option<&str>) -> Result<WriteSet> {
        let layout = self.records().await?;
        self.parent(&layout, parent).await?;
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
        let records = self.records().await?;
        self.parent(&records, parent).await?;
        let key = self.client.reactor().resolve(&self.key).await?;
        let child = self.client.read().require(&child.key()).await?;
        ensure!(key != child.key(), "cannot add drive to itself");
        let h = &child.header;
        let actions = records.attach(&h.id, &h.name, &h.document_type, parent)?;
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
        let records = self.records().await?;
        self.parent(&records, parent).await?;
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
        let changes = records.attach(&created.key.document_id, name, model, parent)?;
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
        let layout = self.records().await?;
        let node = self.alone(&layout, id).await?;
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
        let layout = self.records().await?;
        let node = self.alone(&layout, id).await?;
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
        let doc = self.client.read().require(&self.key).await?;
        let layout = Self::layout(&doc)?;
        self.parent(&layout, parent).await?;
        let node = self.alone(&layout, id).await?;
        let edges = doc.relationships.iter().filter(|e| e.target_id == id);
        let edges = edges.map(|e| e.relationship_type.as_str());
        let changes = layout.relocate(&node, parent, edges)?;
        Ok(self.commit(changes).await?.into())
    }
}
