use super::*;
use crate::CancellationToken;
use std::collections::BTreeMap;

/// The nodes of a copy. A folder comes before its content.
struct CopyPlan<'a> {
    items: &'a [Node],
    /// The name and the folder of the first node.
    name: Option<&'a str>,
    parent: Option<&'a str>,
    /// The ID of the copy of each node.
    ids: BTreeMap<String, String>,
}
impl CopyPlan<'_> {
    fn is_first(&self, node: &Node) -> bool {
        self.items.first().is_some_and(|first| first.id == node.id)
    }
    fn title<'a>(&'a self, node: &'a Node) -> &'a str {
        let name = self.name.filter(|_| self.is_first(node));
        name.unwrap_or(&node.name)
    }
    /// What the drive has to do.
    fn changes(&self, layout: &DriveLayout) -> Result<Vec<Action>> {
        let mut changes = vec![];
        for node in self.items {
            let folder = if self.is_first(node) {
                self.parent
            } else {
                let folder = node.parent_folder.as_ref();
                let folder = folder.context("missing source folder")?;
                let folder = self.ids.get(folder).context("unmapped source folder")?;
                Some(folder.as_str())
            };
            let id = self.ids.get(&node.id).context("unmapped source")?;
            let title = self.title(node);
            match node.kind {
                Kind::Folder => changes.push(layout.mkdir(id, title, folder)),
                Kind::File => {
                    let ty = node.document_type.as_deref().context("missing model")?;
                    changes.extend(layout.attach(id, title, ty, folder)?);
                }
            }
        }
        Ok(changes)
    }
}
/// The text of an error, with the documents of a copy that can be without a place
/// in the drive.
#[derive(Debug)]
pub struct Unplaced(String);
impl std::fmt::Display for Unplaced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Unplaced {}
fn unplaced(error: anyhow::Error, documents: &[(DocumentKey, String)]) -> anyhow::Error {
    if documents.is_empty() {
        return error;
    }
    let names = documents
        .iter()
        .map(|(key, name)| format!("\"{name}\" ({})", key.document_id));
    let names = names.collect::<Vec<_>>().join(", ");
    let message = format!(
        "{error}. These documents of the copy can be without a place in the drive: {names}"
    );
    error.context(Unplaced(message))
}

impl Drive {
    /// Copy a file, or a folder with its content.
    pub async fn copy(&self, id: &str, parent: Option<&str>, name: Option<&str>) -> Result<Node> {
        Ok(self.copy_with_receipt(id, parent, name).await?.0)
    }
    /// As [`Self::copy`], with the jobs of the write.
    pub async fn copy_with_receipt(
        &self,
        id: &str,
        parent: Option<&str>,
        name: Option<&str>,
    ) -> Result<(Node, WriteSet)> {
        let never = CancellationToken::new();
        let (copy, receipt) = self.copy_nodes(id, parent, name, &never).await?;
        Ok((self.node(&copy).await?, receipt))
    }
    /// Copy a file, or a folder with its content, without an answer with the
    /// node. See [`Self::put_folder`]. It gives the ID of the copy. `stop` ends
    /// it before the drive has anything of the copy.
    pub async fn put_copy(
        &self,
        id: &str,
        parent: Option<&str>,
        name: &str,
        stop: &CancellationToken,
    ) -> Result<(String, WriteSet)> {
        self.copy_nodes(id, parent, Some(name), stop).await
    }
    /// It checks all sources before the first write, and then has the content
    /// of only one document at a time: together they can be larger than the
    /// memory. The drive gets all folders and links at the end in one write, as
    /// in TypeScript, so nobody sees a part of a copy.
    async fn copy_nodes(
        &self,
        id: &str,
        parent: Option<&str>,
        name: Option<&str>,
        stop: &CancellationToken,
    ) -> Result<(String, WriteSet)> {
        // A node that is already there can have an empty name.
        ensure!(
            name.is_none_or(|name| !name.trim().is_empty()),
            "missing node name"
        );
        let view = self.client.read();
        let pages = self.pages(&view).await?;
        let items = below(&pages, id).await?;
        ensure!(!items.is_empty(), "NodeNotFoundError");
        ensure!(
            !items.iter().any(|n| Some(n.id.as_str()) == parent),
            "FolderCycleError"
        );
        let mut plan = CopyPlan {
            name,
            parent,
            ids: items
                .iter()
                .map(|node| (node.id.clone(), uuid::Uuid::now_v7().to_string()))
                .collect(),
            items: &items,
        };
        let files = || items.iter().filter(|node| node.kind == Kind::File);
        let source = |node: &Node| DocumentKey::new(&node.id, &self.key.branch);
        for node in files() {
            self.client.check_copy(&source(node)).await?;
        }
        let layout = layout(&pages, &[], parent).await?;
        self.check(&plan.changes(&layout)?).await?;

        let mut made = vec![];
        let mut related = vec![];
        let placed = async {
            for node in files() {
                ensure!(!stop.is_cancelled(), "The copy was cancelled");
                let title = plan.title(node).to_owned();
                let (key, actions) = self.client.prepare_copy(&source(node), &title).await?;
                let copy = key.document_id.clone();
                plan.ids.insert(node.id.clone(), copy);
                made.push((key.clone(), title));
                let handle = self.client.execute(&key, actions).await?;
                handle.readable().await?.ensure_applied()?;
                related.push(handle);
            }
            ensure!(!stop.is_cancelled(), "The copy was cancelled");
            // The drive can have changed since the start.
            let changes = plan.changes(&self.layout(&[], parent).await?)?;
            self.check(&changes).await?;
            self.client.execute(&self.key, changes).await
        };
        let placed: Result<WriteHandle> = placed.await;
        let primary = match placed {
            Ok(primary) => primary,
            // The store can have the change of the drive.
            Err(error) if ph_reactor::is_outage(&error) => return Err(unplaced(error, &made)),
            Err(error) => return Err(self.take_back(made, error).await),
        };
        let done = primary.readable().await;
        if let Err(error) = done.and_then(|job| job.ensure_applied()) {
            // The drive can still get its links, or has them already.
            if ph_reactor::is_outage(&error) || Fault::JOB_TIMEOUT.caused(&error) {
                return Err(unplaced(error, &made));
            }
            return Err(self.take_back(made, error).await);
        }
        let root = plan.ids.remove(id).context("copy failed")?;
        Ok((root, WriteSet { primary, related }))
    }
    /// Delete the documents of a copy that has no place in the drive. The
    /// error names the ones that stay.
    async fn take_back(
        &self,
        made: Vec<(DocumentKey, String)>,
        error: anyhow::Error,
    ) -> anyhow::Error {
        let mut left = vec![];
        let last = made.last().map(|(key, _)| key.clone());
        // The last one can still come.
        let late = last.filter(|_| Fault::JOB_TIMEOUT.caused(&error));
        for (key, name) in made {
            // The write of the last one can have failed.
            let stored = self.client.reactor().is_stored(&key).await;
            if stored.is_ok_and(|stored| !stored) && late.as_ref() != Some(&key) {
                continue;
            }
            let deleted = self.client.delete(&key, crate::Propagation::Orphan).await;
            if deleted.is_err() {
                left.push((key, name));
            }
        }
        unplaced(error, &left)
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
