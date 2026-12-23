use crate::{Action, Client, Document, DocumentKey, Job};
use anyhow::Result;
use serde::Serialize;
use serde_json::{Value, json};

/// An action that had no effect.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RejectedAction {
    /// The document.
    pub document_id: String,
    /// The ID of the action.
    pub action_id: String,
    /// The type of the action.
    pub action_type: String,
    /// The scope of the action.
    pub scope: String,
    /// The index of its operation in the scope.
    pub index: u32,
    /// `denied` by a permission, or `reducer-error`.
    pub kind: &'static str,
    /// The reason.
    pub message: String,
    /// The name of the error.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_name: Option<String>,
    /// The code that the model declares for the error.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
}
/// The result of a write, with the actions that were refused.
#[derive(Clone, Debug)]
pub struct DispatchOutcome {
    /// The document after the write.
    pub document: Document,
    /// The actions without an effect.
    pub rejected: Vec<RejectedAction>,
}
impl DispatchOutcome {
    /// Read the refused actions from a finished job.
    pub fn from_job(document: Document, job: &Job) -> Self {
        let rejected = job
            .result
            .iter()
            .flat_map(|r| r.operations.iter())
            .filter_map(|op| {
                let (kind, message) = match (&op.denied_reason, &op.error) {
                    (Some(reason), _) => ("denied", reason),
                    (_, Some(message)) => ("reducer-error", message),
                    _ => return None,
                };
                Some(RejectedAction {
                    document_id: job.document_id.clone(),
                    action_id: op.action.id.clone(),
                    action_type: op.action.kind.clone(),
                    scope: op.action.scope.clone(),
                    index: op.index,
                    kind,
                    message: message.clone(),
                    error_code: op.error_code.clone(),
                    error_name: op.error_name.clone(),
                })
            })
            .collect();
        Self { document, rejected }
    }
    /// The result in the form that a TypeScript editor expects.
    pub fn editor_result(&self) -> Value {
        json!({"document":self.document.as_ph_document(),"rejected":self.rejected})
    }
}
impl Client {
    /// Editors need the readable document even if a reducer rejected an
    /// operation. Admission, transport and storage failures remain errors.
    pub async fn dispatch(
        &self,
        key: &DocumentKey,
        actions: Vec<Action>,
    ) -> Result<DispatchOutcome> {
        let job = self.execute(key, actions).await?.readable().await?;
        job.ensure_success()?;
        let doc = self.read().require(&job.key()).await?;
        Ok(DispatchOutcome::from_job(doc, &job))
    }
}
