//! Online commands use the server's readable drive projection. Resolve every
//! placement and validate the parent before signing an edit.
use super::*;
use ph_history::DriveLayout;
use ph_wire::Fault;
use ph_wire::{DOCUMENT, GLOBAL, validate_name};
use std::collections::{BTreeMap, BTreeSet};

/// The files and folders of one drive on a server.
#[derive(Clone)]
pub struct Drive {
    writer: Writer,
    drive: String,
}

impl Writer {
    /// The files and folders of a drive.
    pub fn drive(&self, id: &str) -> Drive {
        Drive {
            writer: self.clone(),
            drive: id.to_owned(),
        }
    }
}

impl Drive {
    async fn layout(&self) -> Result<(DocumentKey, DriveLayout)> {
        let (key, doc) = self.writer.resolve(&DocumentKey::main(&self.drive)).await?;
        ensure!(
            matches!(
                doc.document_type.as_str(),
                drive::DRIVE | drive::document_drive::ID
            ),
            "expected a code-first drive"
        );
        let global = doc.state.get(GLOBAL);
        if doc.document_type == drive::document_drive::ID {
            ensure!(global.is_some(), "drive global state is unavailable");
        }
        let layout = DriveLayout::from_parts(key.clone(), &doc.document_type, global)?;
        Ok((key, layout))
    }

    async fn parent(&self, key: &DocumentKey, id: Option<&str>) -> Result<()> {
        if let Some(id) = id {
            validate_name(id)?;
            ensure!(
                matches!(self.writer.client.drive_node(&key.document_id,id).await?,
                Some(DriveNode::Folder{drive_id,id:resolved,..}) if drive_id==key.document_id && resolved==id),
                "unknown folder"
            );
        }
        Ok(())
    }

    /// Create a document from its JSON as a file of the drive.
    pub async fn add_draft(&self, draft: &Value, parent: Option<&str>) -> Result<Document> {
        let (key, layout) = self.layout().await?;
        self.parent(&key, parent).await?;
        let h = &draft["header"];
        let id = h["id"].as_str().context("missing id")?;
        let mut actions = layout.attach(
            id,
            h["name"].as_str().unwrap_or_default(),
            h["documentType"]
                .as_str()
                .context("missing document type")?,
            parent,
        )?;
        self.writer.check(&key, &actions).await?;
        let edge = actions.remove(0);
        ensure!(
            edge.scope == DOCUMENT && edge.kind == "ADD_RELATIONSHIP",
            "missing drive membership"
        );
        let file = self
            .writer
            .create_linked(draft, Some(edge))
            .await?
            .document()
            .await?;
        if !actions.is_empty() {
            self.commit(&key, actions)
                .await
                .with_context(|| format!("document {id} created, placement incomplete"))?;
        }
        Ok(file)
    }
}

impl Writer {
    async fn check(&self, key: &DocumentKey, actions: &[Action]) -> Result<()> {
        if actions.is_empty() {
            return Ok(());
        }
        let candidates = actions
            .iter()
            .map(ActionCandidate::from)
            .collect::<Vec<_>>();
        let verdict = self.client.evaluate(key, &candidates).await?;
        ensure!(
            verdict.all_allowed,
            Fault::ACTION_DENIED.because("cannot change drive placement")
        );
        Ok(())
    }
}

impl Drive {
    async fn lookup(&self, key: &DocumentKey, id: &str) -> Result<drive::Node> {
        validate_name(id)?;
        let node: drive::Node = self
            .writer
            .client
            .drive_node(&key.document_id, id)
            .await?
            .context("NodeNotFoundError")?
            .into();
        ensure!(
            node.drive_id == key.document_id && node.id == id,
            "mismatched drive node"
        );
        Ok(node)
    }
    /// Find a file or a folder by its ID.
    pub async fn node(&self, id: &str) -> Result<drive::Node> {
        self.lookup(&self.layout().await?.0, id).await
    }

    /// Resolve the visible relationships once for an entire subtree.
    async fn memberships(&self, key: &DocumentKey) -> Result<BTreeMap<String, Vec<String>>> {
        let mut links = BTreeMap::<String, Vec<String>>::new();
        let mut visited = BTreeSet::new();
        let mut cursor = String::new();
        loop {
            ensure!(
                visited.insert(cursor.clone()),
                "relationship cursor repeated"
            );
            let page = self
                .writer
                .client
                .edges(key, false, None, &cursor, 256)
                .await?;
            let next = page.next(&cursor)?.map(str::to_owned);
            for e in page.items {
                ensure!(e.source_id == key.document_id, "wrong relationship source");
                if matches!(e.relationship_type.as_str(), drive::CHILD | "child") {
                    links
                        .entry(e.target_id)
                        .or_default()
                        .push(e.relationship_type);
                }
            }
            let Some(next) = next else {
                break;
            };
            cursor = next;
        }
        Ok(links)
    }
    // A GraphQL job has one scope. Keep consecutive edits together (in
    // particular a remove/add pair) and preserve the declared order across
    // membership and global node records. Every job has its own receipt.
    async fn commit(&self, key: &DocumentKey, actions: Vec<Action>) -> Result<()> {
        ensure!(!actions.is_empty(), "empty drive write");
        self.writer.check(key, &actions).await?;
        let mut plans = Vec::<Plan>::new();
        for action in actions {
            if let Some(p) = plans.last_mut()
                && p.scope == action.scope
            {
                p.actions.push(action);
                continue;
            }
            plans.push(Plan {
                key: format!("placement-{}", plans.len()),
                document_id_or_slug: key.document_id.clone(),
                branch: key.branch.clone(),
                scope: action.scope.clone(),
                actions: vec![action],
                depends_on: plans.last().map(|p| p.key.clone()).into_iter().collect(),
            });
        }
        let count = plans.len();
        let mut handles = self.writer.batch(plans).await?;
        for i in 0..count {
            let receipt = handles
                .remove(&format!("placement-{i}"))
                .context("missing drive receipt")?;
            receipt
                .readable()
                .await?
                .ensure_applied()
                .with_context(|| {
                    format!(
                        "drive placement {}/{} failed, job {}",
                        i + 1,
                        count,
                        receipt.accepted.id
                    )
                })?;
        }
        Ok(())
    }
    /// Add a folder.
    pub async fn mkdir(&self, name: &str, parent: Option<&str>) -> Result<drive::Node> {
        ensure!(!name.trim().is_empty(), "missing folder name");
        let (key, layout) = self.layout().await?;
        self.parent(&key, parent).await?;
        let id = uuid::Uuid::now_v7().to_string();
        self.commit(&key, vec![layout.mkdir(&id, name, parent)])
            .await?;
        self.lookup(&key, &id).await
    }
    /// Create an empty document and file it. The server creates it only if the
    /// caller may change the drive.
    pub async fn create(&self, model: &str, name: &str, folder: Option<&str>) -> Result<Document> {
        ensure!(!name.trim().is_empty(), "missing document name");
        let (key, _) = self.layout().await?;
        self.parent(&key, folder).await?;
        let client = &self.writer.client;
        let id = client.create_empty(model, Some(&key.document_id)).await?.id;
        let place = async {
            self.rename(&id, name).await?;
            if folder.is_some() {
                self.move_node(&id, folder).await?;
            }
            client.get(&DocumentKey::main(&id)).await
        };
        let incomplete = || format!("document {id} exists, but its name or folder is incomplete");
        place.await.with_context(incomplete)
    }
    /// Link an existing readable file. This can also repair a structured
    /// drive whose file record was interrupted after child creation.
    pub async fn add(&self, id: &str, parent: Option<&str>) -> Result<drive::Node> {
        let (key, layout) = self.layout().await?;
        self.parent(&key, parent).await?;
        let (_, file) = self.writer.resolve(&DocumentKey::main(id)).await?;
        let changes = layout.attach(&file.id, &file.name, &file.document_type, parent)?;
        self.commit(&key, changes).await?;
        self.lookup(&key, &file.id).await
    }
    /// Rename a file or a folder.
    pub async fn rename(&self, id: &str, name: &str) -> Result<drive::Node> {
        ensure!(!name.trim().is_empty(), "missing node name");
        let (key, layout) = self.layout().await?;
        let node = self.lookup(&key, id).await?;
        let changes = layout.rename(&node, name).into_iter().collect::<Vec<_>>();
        if node.kind == drive::Kind::File {
            self.writer.check(&key, &changes).await?;
            self.writer.rename(&DocumentKey::main(id), name).await?;
        }
        if !changes.is_empty() {
            self.commit(&key, changes)
                .await
                .with_context(|| format!("placement rename failed for {id}"))?;
        }
        self.lookup(&key, id).await
    }
    /// Move a file or a folder. No parent is the top of the drive.
    pub async fn move_node(&self, id: &str, parent: Option<&str>) -> Result<drive::Node> {
        let (key, layout) = self.layout().await?;
        self.parent(&key, parent).await?;
        let node = self.lookup(&key, id).await?;
        let mut edges = Vec::new();
        if node.kind == drive::Kind::Folder {
            if let Some(parent) = parent {
                let tree = self.writer.client.descendants(&key.document_id, id).await?;
                ensure!(
                    parent != id && !tree.iter().any(|n| n.id() == parent),
                    "FolderCycleError"
                );
            }
        } else {
            edges = self
                .memberships(&key)
                .await?
                .remove(id)
                .context("missing drive relationship")?;
        }
        let changes = layout.relocate(&node, parent, edges.iter().map(String::as_str))?;
        self.commit(&key, changes).await?;
        self.lookup(&key, id).await
    }
    /// Detach this placement and its descendants. This preserves the file
    /// documents and the links through which other drives can reach them.
    pub async fn detach(&self, id: &str) -> Result<usize> {
        let (key, layout) = self.layout().await?;
        self.lookup(&key, id).await?;
        let nodes = self
            .writer
            .client
            .descendants(&key.document_id, id)
            .await?
            .into_iter()
            .map(drive::Node::from)
            .collect::<Vec<_>>();
        ensure!(
            nodes.first().is_some_and(|n| n.id == id),
            "missing drive subtree"
        );
        let mut seen = BTreeSet::new();
        for node in &nodes {
            ensure!(
                node.drive_id == key.document_id
                    && (node.id == id
                        || node
                            .parent_folder
                            .as_ref()
                            .is_some_and(|p| seen.contains(p)))
                    && seen.insert(node.id.clone()),
                "invalid drive subtree"
            );
        }
        let links = self.memberships(&key).await?;
        let mut changes = vec![];
        for node in nodes.iter().rev() {
            match node.kind {
                drive::Kind::File => changes.extend(
                    layout.detach(
                        &node.id,
                        links
                            .get(&node.id)
                            .context("missing drive link")?
                            .iter()
                            .map(String::as_str),
                    )?,
                ),
                drive::Kind::Folder => changes.push(
                    layout
                        .remove(&node.id)
                        .unwrap_or_else(|| drive::remove_folder(&node.id)),
                ),
            }
        }
        self.commit(&key, changes).await?;
        Ok(nodes.len())
    }
}
