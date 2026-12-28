//! Predict the complete state chain of a signed execute request. This is
//! distinct from executeBatch, whose jobs can include an unborn document.
use super::*;
use ph_history::Header;
use ph_wire::DOCUMENT;

pub(super) fn scope_hash(doc: &Document, scope: &str) -> Result<String> {
    // Mirrors hashDocumentStateForScope's fallback on a falsy JS value.
    let state = &doc.state[scope];
    if state.is_null() || state == false || state == "" || state.as_f64() == Some(0.0) {
        ph_wire::state_hash(&json!(""))
    } else {
        ph_wire::state_hash(state)
    }
}

impl Writer {
    pub(super) fn predict(
        &self,
        key: &DocumentKey,
        actions: &mut [Action],
        mut doc: Document,
    ) -> Result<()> {
        let scope = actions.first().context("empty push")?.scope.clone();
        let version = doc.state[DOCUMENT]["version"]
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .context("missing document version")?;
        let model = ph_history::model_at(&self.models, &doc.document_type, version)?;
        // It only checks the actions that change it.
        let mut header = Header {
            id: doc.id.clone(),
            slug: doc.slug.clone().unwrap_or_default(),
            name: doc.name.clone(),
            meta: if doc.meta.is_null() {
                json!({})
            } else {
                doc.meta.clone()
            },
            document_type: doc.document_type.clone(),
            branch: key.branch.clone(),
            created_at_utc_iso: doc.created_at_utc_iso.clone(),
            last_modified_at_utc_iso: doc.last_modified_at_utc_iso.clone(),
            sig: json!({"publicKey":{},"nonce":""}),
            protocol_versions: doc.protocol_versions.clone(),
        };
        for action in actions {
            ensure!(action.scope == scope, "cannot sign a push spanning scopes");
            ensure!(
                !matches!(
                    action.kind.as_str(),
                    "UNDO"
                        | "REDO"
                        | "NOOP"
                        | "RETRACT"
                        | "CREATE_DOCUMENT"
                        | "DELETE_DOCUMENT"
                        | "UPGRADE_DOCUMENT"
                        | "ADD_RELATIONSHIP"
                        | "REMOVE_RELATIONSHIP"
                        | "UPDATE_RELATIONSHIP"
                ),
                "{} requires operation history or a separate job",
                action.kind
            );
            self.sign(key, std::slice::from_mut(action), Some(&doc))?;
            if ph_history::is_header(&action.kind) {
                header.apply(action)?;
            } else {
                let scoped = doc.state.get(&scope).context("missing scope state")?;
                let context = json!({"state": doc.state});
                let next = model
                    .reduce(scoped, &json!(action), &context)
                    .with_context(|| format!("cannot predict {}", action.kind))?;
                doc.state[&scope] = next.state;
            }
        }
        Ok(())
    }
}
