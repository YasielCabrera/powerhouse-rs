//! The effective history of one document in pages. It needs a replay of the
//! whole document, so its reader keeps the rows until the document changes.
use crate::{
    DocumentKey, Operation, OperationFilter, View,
    view::{Selection, may_send},
};
use anyhow::Result;
use ph_model::Registry;
use ph_wire::Weight;
use std::{collections::BTreeSet, sync::Arc};

/// What the rows may count for if they stay in memory between two pages.
const MOST: usize = 128 << 20;

/// The effective operations of one document at one revision.
pub struct Effective {
    key: DocumentKey,
    /// The one of the head.
    revision: u64,
    allowed: BTreeSet<String>,
    models: Arc<Registry>,
    rows: Vec<Operation>,
}
/// Operations from an offset, and how many there are in all.
#[derive(Debug)]
pub struct EffectivePage {
    pub items: Vec<Operation>,
    pub total: usize,
}

impl View {
    /// One page of what [`View::operations`] finds with `effective`. Give the
    /// same `kept` for each page: only a change of the document, of the models
    /// or of the rights of the reader then needs another replay. Rows that are
    /// too large do not stay in it.
    pub async fn effective_page(
        &self,
        key: &DocumentKey,
        filter: &OperationFilter,
        offset: usize,
        limit: usize,
        kept: &mut Option<Effective>,
    ) -> Result<EffectivePage> {
        let selection = Selection::new(filter)?;
        let mut page = EffectivePage {
            items: vec![],
            total: 0,
        };
        let key = self.resolve(key).await?;
        let models = self.reactor.registry();
        let head = self.reactor.head(&key).await;
        // After the revision, so that no earlier right covers a later row.
        let allowed = self.access(&key).await?;
        // Only its readers learn of a damaged document.
        if allowed.is_empty() {
            *kept = None;
            return Ok(page);
        }
        let (revision, _) = head?;
        let current = |rows: &Effective| {
            rows.key == key
                && rows.revision == revision
                && rows.allowed == allowed
                && Arc::ptr_eq(&rows.models, &models)
        };
        let (rows, stays) = match kept.take().filter(current) {
            Some(rows) => (rows, true),
            None => {
                let all = OperationFilter {
                    effective: true,
                    ..Default::default()
                };
                let rows = self.operations(&key, &all).await?;
                let rows: Vec<_> = rows.into_iter().map(|row| row.operation).collect();
                let stays = are_small(&rows)?;
                let rows = Effective {
                    key,
                    revision,
                    allowed,
                    models,
                    rows,
                };
                (rows, stays)
            }
        };
        for op in &rows.rows {
            // The rights can have changed between the two reads.
            if !may_send(&rows.allowed, op) || !selection.contains(op)? {
                continue;
            }
            if page.total >= offset && page.items.len() < limit {
                page.items.push(op.clone());
            }
            page.total += 1;
        }
        *kept = stays.then_some(rows);
        Ok(page)
    }
}
fn are_small(rows: &[Operation]) -> Result<bool> {
    let mut left = MOST;
    for op in rows {
        let Some(rest) = left.checked_sub(Weight::measure(op)?.total()) else {
            return Ok(false);
        };
        left = rest;
    }
    Ok(true)
}
