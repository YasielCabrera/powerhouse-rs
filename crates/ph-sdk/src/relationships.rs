use crate::{Client, Document, DocumentKey, WriteHandle};
use anyhow::{Result, ensure};
use ph_wire::Fault;

pub use ph_wire::Relationship;

impl Client {
    /// Send a relationship action by its type, such as `ADD_RELATIONSHIP`.
    pub async fn relate(&self, edge: &Relationship, mutation: &str) -> Result<Document> {
        ensure!(
            matches!(
                mutation,
                "ADD_RELATIONSHIP" | "REMOVE_RELATIONSHIP" | "UPDATE_RELATIONSHIP"
            ),
            "invalid relationship operation"
        );
        let mut edge = edge.clone();
        edge.source = self.reactor().resolve(&edge.source).await?;
        let target = self
            .reactor()
            .resolve(&DocumentKey::new(&edge.target, &edge.source.branch))
            .await?;
        edge.target = target.document_id;
        if mutation == "UPDATE_RELATIONSHIP" {
            self.reactor().require_relationship(&edge).await?;
        }
        self.apply(&edge.source, edge.action(mutation)).await
    }
    /// Add a relationship. One that is already there keeps its metadata.
    pub async fn link(&self, edge: &Relationship) -> Result<Document> {
        self.relate(edge, "ADD_RELATIONSHIP").await
    }
    /// Replace the metadata of a relationship. Without one, this fails with
    /// `RelationshipNotFoundError`.
    pub async fn update_link(&self, edge: &Relationship) -> Result<Document> {
        self.relate(edge, "UPDATE_RELATIONSHIP").await
    }
    /// Remove a relationship.
    pub async fn unlink(&self, edge: &Relationship) -> Result<Document> {
        self.relate(edge, "REMOVE_RELATIONSHIP").await
    }
    /// Move a relationship to another parent. Gives the earlier and the new
    /// parent.
    pub async fn move_link(
        &self,
        edge: &Relationship,
        destination: &DocumentKey,
    ) -> Result<(Document, Document)> {
        let (removed, added) = self.move_link_handles(edge, destination).await?;
        Ok((removed.document().await?, added.document().await?))
    }

    /// Resolve and authorize both ends before submitting either write. Link
    /// first, so the child remains reachable during an interrupted move. A move
    /// that is already done succeeds again. With one parent for both ends, both
    /// handles are the same.
    pub async fn move_link_handles(
        &self,
        edge: &Relationship,
        destination: &DocumentKey,
    ) -> Result<(WriteHandle, WriteHandle)> {
        let view = self.read();
        let source = view.require(&edge.source).await?;
        let dest = view.require(destination).await?.key();
        let child = view
            .require(&DocumentKey::new(&edge.target, &edge.source.branch))
            .await?
            .key();
        ensure!(source.header.branch == dest.branch, "invalid move");
        let old = source
            .relationships
            .iter()
            .find(|e| e.target_id == child.document_id && e.relationship_type == edge.kind);
        let mut added = Relationship::new(&dest, &child.document_id, &edge.kind);
        added.metadata = edge
            .metadata
            .clone()
            .or_else(|| old.map(|old| old.metadata.clone()));
        let removed = Relationship::new(&source.key(), &child.document_id, &edge.kind);
        let add = added.action("ADD_RELATIONSHIP");
        let remove = removed.action("REMOVE_RELATIONSHIP");
        for (target, action) in [(&added.source, &add), (&removed.source, &remove)] {
            ensure!(
                self.actions_allowed(target, std::slice::from_ref(action))
                    .await?,
                Fault::FORBIDDEN
            );
        }
        let added = self.execute(&dest, vec![add]).await?;
        added.readable().await?.ensure_applied()?;
        if removed.source == dest {
            return Ok((added.clone(), added));
        }
        let removed = self.execute(&removed.source, vec![remove]).await?;
        removed.readable().await?.ensure_applied()?;
        Ok((removed, added))
    }
}
