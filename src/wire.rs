use anyhow::Result;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::{SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha1::{Digest, Sha1};
use uuid::Uuid;

/// Powerhouse's state checksum is over sorted JSON of the selected scope.
pub fn state_hash(global: &Value) -> Result<String> {
    let bytes = serde_json_canonicalizer::to_vec(global)?;
    Ok(STANDARD.encode(Sha1::digest(bytes)))
}

/// Shared's deriveOperationId uses the first 32 hex characters.
pub fn operation_id(document: &str, scope: &str, branch: &str, action_id: &str) -> String {
    let source = format!("{document}:{scope}:{branch}:{action_id}");
    hex::encode(&Sha1::digest(source)[..16])
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Action {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub input: Value,
    pub scope: String,
    pub timestamp_utc_ms: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<Value>,
}

impl Action {
    pub fn new(kind: &str, input: Value) -> Self {
        Self {
            id: Uuid::now_v7().to_string(),
            kind: kind.into(),
            input,
            scope: "global".into(),
            timestamp_utc_ms: Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true),
            context: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Operation {
    pub id: String,
    pub index: u32,
    pub timestamp_utc_ms: String,
    pub hash: String,
    pub skip: u32,
    pub action: Action,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub denied_reason: Option<String>,
}
