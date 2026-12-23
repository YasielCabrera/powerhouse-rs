use crate::{
    Action, Client, Creation, Document, DocumentKey, Relationship, View, WriteHandle, WriteSet,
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
    let mut documents = BTreeMap::new();
    for id in layout.files() {
        let child = DocumentKey::new(id, &key.branch);
        if visible(id)
            && let Some(doc) = view.get_scopes(&child, None, true).await?
        {
            documents.insert(id.to_owned(), doc);
        }
    }
    layout.listing(&documents)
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
    async fn parent(&self, folder: Option<&str>) -> Result<()> {
        if let Some(folder) = folder {
            ensure!(
                self.node(folder).await?.kind == Kind::Folder,
                "expected parent folder"
            )
        }
        Ok(())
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
        self.parent(parent).await?;
        ensure!(!name.trim().is_empty(), "missing folder name");
        let h = self
            .commit(vec![self.records().await?.mkdir(id, name, parent)])
            .await?;
        Ok((self.node(id).await?, h.into()))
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
        ensure!(
            self.key.branch == child.header.branch,
            "drive and document branch mismatch"
        );
        self.parent(parent).await?;
        let key = self.client.reactor().resolve(&self.key).await?;
        let child = self.client.read().require(&child.key()).await?;
        ensure!(key != child.key(), "cannot add drive to itself");
        let records = self.records().await?;
        let h = &child.header;
        let actions = records.attach(&h.id, &h.name, &h.document_type, parent)?;
        let h = self.commit(actions).await?;
        Ok((self.node(&child.header.id).await?, h.into()))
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
        self.parent(parent).await?;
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
        let changes =
            self.records()
                .await?
                .attach(&created.key.document_id, name, model, parent)?;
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
        let node = self.node(id).await?;
        ensure!(!name.trim().is_empty(), "missing node name");
        let changes = self
            .records()
            .await?
            .rename(&node, name)
            .into_iter()
            .collect::<Vec<_>>();
        let result = if node.kind == Kind::File {
            self.check(&changes).await?;
            let key = DocumentKey::new(id, &self.key.branch);
            let h = self
                .client
                .execute(
                    &key,
                    vec![Action::new("SET_NAME", serde_json::json!({"name":name}))],
                )
                .await?;
            h.readable().await?.ensure_applied()?;
            let mut result = WriteSet::from(h);
            if !changes.is_empty() {
                result.related.push(self.commit(changes).await?);
            }
            result
        } else {
            self.commit(changes).await?.into()
        };
        Ok((self.node(id).await?, result))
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
        self.parent(parent).await?;
        let node = self.node(id).await?;
        let doc = self.client.read().require(&self.key).await?;
        let changes = Self::layout(&doc)?.relocate(
            &node,
            parent,
            doc.relationships
                .iter()
                .filter(|e| e.target_id == id)
                .map(|e| e.relationship_type.as_str()),
        )?;
        let h = self.commit(changes).await?;
        Ok((self.node(id).await?, h.into()))
    }
}
