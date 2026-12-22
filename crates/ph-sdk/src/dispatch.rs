use crate::{Action, Client, Document, DocumentKey, Job};
use anyhow::Result;
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RejectedAction {
    pub document_id: String,
    pub action_id: String,
    pub action_type: String,
    pub scope: String,
    pub index: u32,
    pub kind: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
}
#[derive(Clone, Debug)]
pub struct DispatchOutcome {
    pub document: Document,
    pub rejected: Vec<RejectedAction>,
}
impl DispatchOutcome {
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
