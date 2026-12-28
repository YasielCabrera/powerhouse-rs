use crate::{
    Action, Batch, Client, DOCUMENT, DocumentKey, DrivePages, Plan, Propagation, Relationship,
    View, WriteSet, system_models::document_drive,
};
use anyhow::{Context, Result, ensure};
use ph_wire::Fault;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

fn append(plans: &mut Vec<Plan>, key: &DocumentKey, action: Action) {
    let name = if action.kind == "DELETE_DOCUMENT" {
        "delete"
    } else {
        "remove"
    };
    plans.push(Plan {
        key: format!("{name}:{}", plans.len()),
        document_id_or_slug: key.document_id.clone(),
        scope: action.scope.clone(),
        branch: Some(key.branch.clone()),
        actions: vec![action],
        depends_on: plans
            .last()
            .map(|job| vec![job.key.clone()])
            .unwrap_or_default(),
    });
}

/// Build ordered jobs for a local or service-hosted deletion. A placement in
/// structured drive state is distinct from a collection relationship. A peer
/// must still see the delete while its file is a member. For a cycle remove
/// an edge *before* its own source is deleted if that source must go first.
pub async fn deletion_plan(
    view: &View,
    roots: &[DocumentKey],
    propagation: Propagation,
    keep_slug: bool,
) -> Result<Vec<Plan>> {
    let targets = view.deletion_targets(roots, propagation).await?;
    let order = targets.iter().rev();
    let positions: BTreeMap<_, _> = order
        .clone()
        .enumerate()
        .map(|(i, doc)| (&doc.key, i))
        .collect();
    let mut leading: BTreeMap<DocumentKey, Vec<(DocumentKey, Action)>> = BTreeMap::new();
    let mut following: BTreeMap<DocumentKey, Vec<(DocumentKey, Action)>> = BTreeMap::new();
    let mut placements = BTreeSet::new();
    let mut parents = BTreeMap::new();
    for (index, doc) in order.clone().enumerate() {
        for (source, kind) in &doc.incoming {
            let id = &doc.key.document_id;
            let before = positions.get(source).is_some_and(|pos| *pos <= index);
            if matches!(kind.as_str(), "child" | ph_drive::CHILD)
                && placements.insert((source.clone(), id.clone()))
            {
                if !parents.contains_key(source) {
                    let parent = view.drive_pages(source, |_| true).await?;
                    let parent = parent.context(Fault::DOCUMENT_NOT_FOUND)?;
                    parents.insert(source.clone(), parent);
                }
                let parent = &parents[source];
                if parent.document.header.document_type == document_drive::ID
                    && let Some(action) = parent.layout(&[id], None).await?.remove(id)
                {
                    leading
                        .entry(if before {
                            source.clone()
                        } else {
                            doc.key.clone()
                        })
                        .or_default()
                        .push((source.clone(), action));
                }
            }
            let remove = Relationship::new(source, id, kind).action("REMOVE_RELATIONSHIP");
            if before {
                leading
                    .entry(source.clone())
                    .or_default()
                    .push((source.clone(), remove));
            } else {
                following
                    .entry(doc.key.clone())
                    .or_default()
                    .push((source.clone(), remove));
            }
        }
    }
    let mut plans = vec![];
    for doc in order {
        let key = &doc.key;
        for (source, action) in leading.remove(key).unwrap_or_default() {
            append(&mut plans, &source, action);
        }
        let mut input = json!({"documentId":key.document_id});
        if keep_slug && targets.first().is_some_and(|root| root.key == *key) {
            input["keepSlug"] = json!(true);
        }
        append(
            &mut plans,
            key,
            Action::scoped(DOCUMENT, "DELETE_DOCUMENT", input),
        );
        for (source, action) in following.remove(key).unwrap_or_default() {
            append(&mut plans, &source, action);
        }
    }
    Ok(plans)
}

/// A folder owns its descendant files. A file selected alone is orphan-deleted.
/// The caller's pages say what it may see, never a drive's raw state.
pub async fn removal_plan(view: &View, drive: &DrivePages<'_>, id: &str) -> Result<Vec<Plan>> {
    let items = crate::drives::removed(view, drive, id).await?;
    let root = items.first().context("NodeNotFoundError")?;
    let propagation = if root.kind == ph_drive::Kind::Folder {
        Propagation::Cascade
    } else {
        Propagation::Orphan
    };
    let mut files = vec![];
    let mut folders = vec![];
    let layout = drive.planned(items.iter().cloned()).await?;
    let key = drive.key();
    for n in items.into_iter().rev() {
        match n.kind {
            ph_drive::Kind::File => files.push(DocumentKey::new(&n.id, &key.branch)),
            ph_drive::Kind::Folder => folders.extend(layout.remove(&n.id)),
        }
    }
    let mut plans = deletion_plan(view, &files, propagation, false).await?;
    ensure!(
        !plans
            .iter()
            .any(|p| p.key.starts_with("delete:") && p.document_id_or_slug == key.document_id),
        "drive cannot be its own descendant"
    );
    for action in folders {
        append(&mut plans, &key, action);
    }
    ensure!(
        plans
            .iter()
            .any(|p| p.document_id_or_slug == key.document_id),
        "missing drive cleanup job"
    );
    Ok(plans)
}

impl Client {
    /// Delete a document and, with [`Propagation::Cascade`], its children.
    /// Gives the number of documents.
    pub async fn delete(&self, key: &DocumentKey, propagation: Propagation) -> Result<usize> {
        self.delete_with_options(key, propagation, false).await
    }
    /// Reserve the root's slug on deletion. Descendants never inherit that option.
    pub async fn delete_with_options(
        &self,
        key: &DocumentKey,
        propagation: Propagation,
        keep_slug: bool,
    ) -> Result<usize> {
        Ok(self
            .delete_with_receipt(key, propagation, keep_slug)
            .await?
            .0)
    }

    /// Return the number of deleted documents and the root's write including
    /// every descendant and incoming relationship cleanup in the same batch.
    pub async fn delete_with_receipt(
        &self,
        key: &DocumentKey,
        propagation: Propagation,
        keep_slug: bool,
    ) -> Result<(usize, WriteSet)> {
        let root = self.read().require(key).await?.key();
        let plans = deletion_plan(
            &self.read(),
            std::slice::from_ref(&root),
            propagation,
            keep_slug,
        )
        .await?;
        let primary = plans
            .iter()
            .find(|p| p.key.starts_with("delete:") && p.document_id_or_slug == root.document_id)
            .context("missing root deletion")?
            .key
            .clone();
        let count = plans
            .iter()
            .filter(|p| p.key.starts_with("delete:"))
            .count();
        let batch = self.delete_batch(plans).await?;
        Ok((count, WriteSet::for_batch(batch, &primary)?))
    }

    pub(crate) async fn delete_batch(&self, plans: Vec<Plan>) -> Result<Batch> {
        for plan in &plans {
            let target = DocumentKey::new(
                &plan.document_id_or_slug,
                plan.branch.as_deref().unwrap_or("main"),
            );
            ensure!(
                self.actions_allowed(&target, &plan.actions).await?,
                Fault::FORBIDDEN
            );
        }
        let batch = self.execute_batch(plans).await?;
        for job in batch.wait().await?.values() {
            job.ensure_applied()?;
        }
        Ok(batch)
    }
}
