use super::*;
use std::collections::BTreeMap;

impl Drive {
    /// Copy a file, or a folder with its content.
    pub async fn copy(&self, id: &str, parent: Option<&str>, name: Option<&str>) -> Result<Node> {
        Ok(self.copy_with_receipt(id, parent, name).await?.0)
    }
    /// Validate every source and the destination before publishing the
    /// first copy. Commit all the destination's folder and link edits together.
    pub async fn copy_with_receipt(
        &self,
        id: &str,
        parent: Option<&str>,
        name: Option<&str>,
    ) -> Result<(Node, WriteSet)> {
        let (copy, receipt) = self.copy_nodes(id, parent, name).await?;
        Ok((self.node(&copy).await?, receipt))
    }
    /// Copy a file, or a folder with its content, without an answer with the
    /// node. See [`Self::put_folder`]. It gives the ID of the copy.
    pub async fn put_copy(
        &self,
        id: &str,
        parent: Option<&str>,
        name: &str,
    ) -> Result<(String, WriteSet)> {
        self.copy_nodes(id, parent, Some(name)).await
    }
    async fn copy_nodes(
        &self,
        id: &str,
        parent: Option<&str>,
        name: Option<&str>,
    ) -> Result<(String, WriteSet)> {
        // A node that is already there can have an empty name.
        ensure!(
            name.is_none_or(|name| !name.trim().is_empty()),
            "missing node name"
        );
        let view = self.client.read();
        let pages = self.pages(&view).await?;
        let layout = layout(&pages, &[], parent).await?;
        let items = below(&pages, id).await?;
        ensure!(!items.is_empty(), "NodeNotFoundError");
        ensure!(
            !items.iter().any(|n| Some(n.id.as_str()) == parent),
            "FolderCycleError"
        );
        let mut copied = BTreeMap::<String, String>::new();
        let mut files = vec![];
        let mut changes = vec![];
        for node in items {
            let target = if node.id == id {
                parent
            } else {
                let folder = node
                    .parent_folder
                    .as_ref()
                    .context("missing source folder")?;
                Some(
                    copied
                        .get(folder)
                        .context("unmapped source folder")?
                        .as_str(),
                )
            };
            let title = if node.id == id {
                name.unwrap_or(&node.name)
            } else {
                &node.name
            };
            let next = match node.kind {
                Kind::Folder => {
                    let new_id = uuid::Uuid::now_v7().to_string();
                    changes.push(layout.mkdir(&new_id, title, target));
                    new_id
                }
                Kind::File => {
                    let (key, actions) = self
                        .client
                        .prepare_copy(&DocumentKey::new(&node.id, &self.key.branch), title)
                        .await?;
                    let ty = node.document_type.as_deref().context("missing model")?;
                    changes.extend(layout.attach(&key.document_id, title, ty, target)?);
                    let new_id = key.document_id.clone();
                    files.push((key, actions));
                    new_id
                }
            };
            copied.insert(node.id.clone(), next);
        }
        self.check(&changes).await?;
        let mut related = vec![];
        for (key, actions) in files {
            let handle = self.client.execute(&key, actions).await?;
            handle.readable().await?.ensure_applied()?;
            related.push(handle);
        }
        let primary = self.commit(changes).await?;
        let root = copied.remove(id).context("copy failed")?;
        Ok((root, WriteSet { primary, related }))
    }

    /// Detach only when `delete_files` is false. A file deletion is visible
    /// to peers before its link disappears from their collection.
    pub async fn remove(&self, id: &str, delete_files: bool) -> Result<usize> {
        Ok(self.remove_with_receipt(id, delete_files).await?.0)
    }
    /// As [`Self::remove`], with the jobs of the write.
    pub async fn remove_with_receipt(
        &self,
        id: &str,
        delete_files: bool,
    ) -> Result<(usize, WriteSet)> {
        let view = self.client.read();
        let pages = self.pages(&view).await?;
        let nodes = removed(&view, &pages, id).await?;
        let receipt = if delete_files {
            let plans = crate::removal_plan(&view, &pages, id).await?;
            let primary = plans
                .iter()
                .rev()
                .find(|p| p.document_id_or_slug == pages.document.header.id)
                .context("missing drive cleanup")?
                .key
                .clone();
            WriteSet::for_batch(self.client.delete_batch(plans).await?, &primary)?
        } else {
            let layout = pages.planned(nodes.iter().cloned()).await?;
            let mut changes = vec![];
            for node in nodes.iter().rev() {
                if node.kind == Kind::Folder {
                    changes.extend(layout.remove(&node.id));
                    continue;
                }
                let edges = links(&view, &pages.key(), node).await?;
                changes.extend(layout.detach(&node.id, edges.iter().map(String::as_str))?);
            }
            self.commit(changes).await?.into()
        };
        Ok((nodes.len(), receipt))
    }
}
