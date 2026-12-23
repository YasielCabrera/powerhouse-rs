//! TypeScript gives a drive with a chosen id an earlier document format, which
//! this port does not support. Its documents can have the current format, so
//! they need a new drive that lists them.
use crate::{Client, DocumentKey, seed::DriveDeclaration, seed::DriveReport};
use anyhow::{Context, Result, ensure};
use ph_store::Commit;
use serde::Deserialize;
use serde_json::json;
use std::collections::BTreeSet;

/// A drive in the format of an earlier protocol.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EarlierDrive {
    /// The ID of the earlier drive.
    pub id: String,
    /// The slug.
    pub slug: Option<String>,
    /// The name.
    pub name: String,
    /// The document type.
    #[serde(rename = "type")]
    pub document_type: String,
    /// The icon.
    pub icon: Option<String>,
    /// The editor that opens the drive.
    pub preferred_editor: Option<String>,
    /// The files and folders.
    pub nodes: Vec<EarlierNode>,
}
/// A file or a folder of an earlier drive.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EarlierNode {
    /// The ID. For a file it is the ID of the document.
    pub id: String,
    /// The name.
    pub name: String,
    /// `file` or `folder`.
    pub kind: String,
    /// The folder that holds it.
    pub parent_folder: Option<String>,
}

const NS: &str = "earlier.drives";

impl EarlierDrive {
    /// Whether `rebuild` ran to its end before.
    pub async fn is_rebuilt(&self, client: &Client) -> Result<bool> {
        let receipt = client.reactor().store().get(NS, &self.id).await?;
        Ok(receipt.value.is_some())
    }
    /// Make a drive with the same address, name and folders, and add the
    /// documents that this store has. Returns the id of the new drive.
    ///
    /// A second call adds only what the first one did not have. It does not
    /// bring back a node that a user removed since then.
    pub async fn rebuild(&self, client: &Client) -> Result<String> {
        let store = client.reactor().store();
        let receipt = store.get(NS, &self.id).await?;
        let mut done: BTreeSet<String> = match receipt.value {
            Some(value) => serde_json::from_value(value)?,
            None => BTreeSet::new(),
        };
        // A configured drive of the site has the same address. Fill that one.
        let slug = self.slug.as_ref().filter(|slug| !slug.is_empty());
        let mut declaration = DriveDeclaration::new(slug.unwrap_or(&self.id));
        declaration.id = Some(self.id.clone());
        declaration.name = Some(self.name.clone());
        declaration.document_type = Some(self.document_type.clone());
        declaration.icon.clone_from(&self.icon);
        declaration
            .preferred_editor
            .clone_from(&self.preferred_editor);
        let mut report = DriveReport::default();
        declaration.seed(client, &mut report).await?;
        let id = report.ids.remove(&declaration.slug);
        let id = id.context("a deleted drive has the address of this drive")?;

        let drive = client.drive(&DocumentKey::main(&id));
        let mut pending: Vec<_> = self
            .nodes
            .iter()
            .filter(|node| !done.contains(&node.id))
            .collect();
        let known: BTreeSet<_> = self.nodes.iter().map(|node| &node.id).collect();
        while !pending.is_empty() {
            let count = pending.len();
            let mut waiting = vec![];
            for node in pending {
                // A node in a missing folder goes to the top of the drive.
                let parent = node.parent_folder.as_ref().filter(|p| known.contains(p));
                if parent.is_some_and(|folder| !done.contains(folder)) {
                    waiting.push(node);
                    continue;
                }
                let present = drive.listing().await?.get(&node.id).is_some();
                let parent = match parent {
                    // A user can have removed the folder after an earlier call.
                    Some(folder) if drive.listing().await?.get(folder).is_some() => Some(folder),
                    _ => None,
                };
                let parent = parent.map(String::as_str);
                if !present && node.kind == "folder" {
                    drive.mkdir_as(&node.id, &node.name, parent).await?;
                } else if !present {
                    let key = DocumentKey::main(&node.id);
                    match client.read().get(&key).await? {
                        Some(document) if !document.deleted() => {
                            drive.add(&document, parent).await?;
                        }
                        // It can arrive with a later call.
                        _ => continue,
                    }
                }
                done.insert(node.id.clone());
            }
            ensure!(waiting.len() < count, "folders contain each other");
            pending = waiting;
        }
        let mut commit = Commit::default();
        commit
            .guard(NS, &self.id, receipt.revision)
            .put(NS, &self.id, json!(done));
        store.commit(commit).await?;
        Ok(id)
    }
}
