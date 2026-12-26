use super::*;
use crate::{DOCUMENT, Plan};
use ph_wire::Fault;
use serde_json::Value;

impl Client {
    /// A normal document parent uses the "child" edge even when the
    /// parent happens to be a drive. Drive placements use Drive::add_draft.
    pub async fn create_under(&self, draft: &Value, parent: &DocumentKey) -> Result<WriteSet> {
        let (child, genesis) = self.prepare_document(draft)?;
        let found = self.read().outline(parent, false).await?;
        let found = found.with_context(|| Fault::not_found(&parent.document_id))?;
        let parent = found.key();
        let edge = Relationship::new(&parent, &child.document_id, "child");
        self.drive(&parent)
            .linked(child, genesis, vec![edge.action("ADD_RELATIONSHIP")])
            .await
    }
}

impl Drive {
    /// Create a previously minted draft and link it at a checked location.
    /// The file job is primary. All parent jobs contribute to its receipt.
    pub async fn add_draft(&self, draft: &Value, folder: Option<&str>) -> Result<WriteSet> {
        let (child, genesis) = self.client.prepare_document(draft)?;
        let layout = self.layout(&[&child.document_id], folder).await?;
        let header = &draft["header"];
        let changes = layout.attach(
            &child.document_id,
            header["name"].as_str().unwrap_or_default(),
            header["documentType"].as_str().context("missing model")?,
            folder,
        )?;
        self.linked(child, genesis, changes).await
    }

    async fn linked(
        &self,
        child: DocumentKey,
        genesis: Vec<Action>,
        changes: Vec<Action>,
    ) -> Result<WriteSet> {
        let parent = self.client.read().outline(&self.key, false).await?;
        let parent = parent.with_context(|| Fault::not_found(&self.key.document_id))?;
        let parent = parent.key();
        ensure!(
            parent != child && parent.branch == child.branch,
            "invalid parent"
        );
        ensure!(
            !self.client.is_document_id_taken(&child.document_id).await?,
            Fault::DOCUMENT_ALREADY_EXISTS
        );
        self.check(&changes).await?;
        let mut plans = vec![Plan {
            key: "create".into(),
            document_id_or_slug: child.document_id,
            scope: DOCUMENT.into(),
            branch: Some(child.branch),
            actions: genesis,
            depends_on: vec![],
        }];
        // A plan contains one scope. Structured drives carry the file node
        // and the relationship on separate scopes.
        for (i, actions) in changes.chunk_by(|a, b| a.scope == b.scope).enumerate() {
            let previous = plans.last().context("missing create")?.key.clone();
            plans.push(Plan {
                key: if i == 0 {
                    "parent".into()
                } else {
                    format!("placement:{i}")
                },
                document_id_or_slug: parent.document_id.clone(),
                scope: actions[0].scope.clone(),
                branch: Some(parent.branch.clone()),
                actions: actions.to_vec(),
                depends_on: vec![previous],
            });
        }
        WriteSet::for_batch(self.client.execute_batch(plans).await?, "create")
    }
}
