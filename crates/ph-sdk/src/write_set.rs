//! A high-level write may span a file, a drive and other parents. Keep
//! every durable job ID, with one primary job for document read-back.
use crate::{Batch, ConsistencyToken, Document, WriteHandle};
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;

/// The jobs of one write that changes several documents.
#[derive(Clone)]
pub struct WriteSet {
    /// The job of the main document.
    pub primary: WriteHandle,
    /// The other jobs.
    pub related: Vec<WriteHandle>,
}

impl From<WriteHandle> for WriteSet {
    fn from(primary: WriteHandle) -> Self {
        Self {
            primary,
            related: Vec::new(),
        }
    }
}

impl WriteSet {
    /// Choose the main job of a batch by its key.
    pub fn for_batch(mut batch: Batch, primary_key: &str) -> Result<Self> {
        let i = batch
            .jobs
            .iter()
            .position(|(key, _)| key == primary_key)
            .context("missing primary job")?;
        let (_, primary) = batch.jobs.remove(i);
        Ok(Self {
            primary,
            related: batch.jobs.into_iter().map(|(_, h)| h).collect(),
        })
    }
    /// All jobs, the main one first.
    pub fn handles(&self) -> impl Iterator<Item = &WriteHandle> {
        std::iter::once(&self.primary).chain(&self.related)
    }
    /// Wait until all jobs are stored.
    pub async fn written(&self) -> Result<ConsistencyToken> {
        self.wait(false).await
    }
    /// Wait until reads have the results of all jobs.
    pub async fn readable(&self) -> Result<ConsistencyToken> {
        self.wait(true).await
    }
    async fn wait(&self, readable: bool) -> Result<ConsistencyToken> {
        let mut tokens = Vec::with_capacity(1 + self.related.len());
        for handle in self.handles() {
            let job = if readable {
                handle.readable().await?
            } else {
                handle.written().await?
            };
            job.ensure_applied()?;
            let token = job.consistency_token;
            tokens.push(token);
        }
        Self::merge_tokens(tokens)
    }

    /// Combine tokens obtained through an authorized read view. Services
    /// use this after redaction so no private coordinate escapes the view.
    pub fn merge_tokens(
        tokens: impl IntoIterator<Item = ConsistencyToken>,
    ) -> Result<ConsistencyToken> {
        let mut tokens = tokens.into_iter().peekable();
        let Some(first) = tokens.next() else {
            return Ok(ConsistencyToken::default());
        };
        if tokens.peek().is_none() {
            return Ok(first);
        }
        let mut versions = BTreeMap::new();
        let mut result = ConsistencyToken::default();
        for token in std::iter::once(first).chain(tokens) {
            ensure!(
                token.version == result.version,
                "incompatible consistency token"
            );
            for coordinate in token.coordinates {
                let key = (
                    coordinate.document_id.clone(),
                    coordinate.branch.clone(),
                    coordinate.scope.clone(),
                );
                let index = coordinate.operation_index;
                let latest = versions.entry(key).or_insert(coordinate);
                latest.operation_index = latest.operation_index.max(index);
            }
        }
        result.coordinates = versions.into_values().collect();
        Ok(result)
    }
    /// Wait, and read the main document.
    pub async fn document(&self) -> Result<Document> {
        self.readable().await?;
        self.primary.document().await
    }
}
