//! What a failed tool call reports. The codes are those of TypeScript, so a
//! client can decide without reading the text.
use ph_api::Unconfirmed;
use ph_sdk::Fault;
use rmcp::model::{CallToolResult, ContentBlock, MetaObject};
use serde_json::{Value, json};
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Code {
    NotFound,
    Forbidden,
    InvalidAction,
    ReducerError,
    Conflict,
    /// Only of this server. The write can be done.
    WriteUnconfirmed,
}
impl Code {
    pub fn name(self) -> &'static str {
        match self {
            Self::NotFound => "NOT_FOUND",
            Self::Forbidden => "FORBIDDEN",
            Self::InvalidAction => "INVALID_ACTION",
            Self::ReducerError => "REDUCER_ERROR",
            Self::Conflict => "CONFLICT",
            Self::WriteUnconfirmed => ph_api::WRITE_UNCONFIRMED,
        }
    }
}

/// One rejected action: its position in the batch and why.
#[derive(Clone, Debug)]
pub struct Failure {
    pub index: usize,
    pub kind: String,
    pub code: Code,
    pub error: String,
}

#[derive(Clone, Debug)]
pub struct ToolError {
    pub code: Code,
    pub message: String,
    pub failures: Vec<Failure>,
    /// What to look for before the write is sent again.
    pub unconfirmed: Option<Unconfirmed>,
}
impl fmt::Display for ToolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for ToolError {}

impl ToolError {
    pub fn new(code: Code, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            failures: vec![],
            unconfirmed: None,
        }
    }
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(Code::NotFound, message)
    }
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self::new(Code::Forbidden, message)
    }
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(Code::InvalidAction, message)
    }
    /// A batch with rejected actions has the code of the most severe one.
    /// `types` are the action types of the model, for a wrong one.
    pub fn batch(failures: Vec<Failure>, types: &[&str]) -> Self {
        let forbidden = failures.iter().any(|f| f.code == Code::Forbidden);
        let plural = if failures.len() == 1 { "" } else { "s" };
        let mut message = format!("{} action{plural} failed:", failures.len());
        for f in &failures {
            message += &format!("\n  [{}] {}: {}", f.index, f.kind, f.error);
        }
        if failures
            .iter()
            .any(|f| f.code == Code::InvalidAction && !types.contains(&f.kind.as_str()))
        {
            message += &format!("\n\nValid action types:\n  {}", types.join(", "));
        }
        Self {
            code: if forbidden {
                Code::Forbidden
            } else {
                Code::InvalidAction
            },
            message,
            failures,
            unconfirmed: None,
        }
    }
    /// The code of any error. The text is what GraphQL would show.
    pub fn of(error: &anyhow::Error) -> Self {
        if let Some(own) = error.downcast_ref::<Self>() {
            return own.clone();
        }
        let conflict = error.chain().any(|e| {
            e.downcast_ref()
                .is_some_and(ph_store::StoreError::is_conflict)
        });
        let unconfirmed = ph_api::unconfirmed(error);
        let code = match Fault::of(error) {
            _ if unconfirmed.is_some() => Code::WriteUnconfirmed,
            None if conflict => Code::Conflict,
            None => Code::ReducerError,
            Some(fault) => {
                let is = |known: &[Fault]| known.iter().any(|k| k.name() == fault.name());
                if is(&[
                    Fault::DOCUMENT_DELETED,
                    Fault::DOCUMENT_NOT_FOUND,
                    Fault::DOCUMENT_PURGED,
                    Fault::MODEL_UNAVAILABLE,
                    Fault::RELATIONSHIP_NOT_FOUND,
                ]) {
                    Code::NotFound
                } else if is(&[
                    Fault::ACTION_DENIED,
                    Fault::FORBIDDEN,
                    Fault::INVALID_SIGNATURE,
                    Fault::SIGNED_ACTION_REQUIRED,
                    Fault::UNAUTHENTICATED,
                ]) {
                    Code::Forbidden
                } else if is(&[Fault::BAD_USER_INPUT]) {
                    Code::InvalidAction
                } else if is(&[
                    Fault::EXCESSIVE_RESHUFFLE,
                    Fault::UPGRADE_PRECONDITION_FAILED,
                ]) {
                    Code::Conflict
                } else {
                    Code::ReducerError
                }
            }
        };
        Self {
            unconfirmed,
            ..Self::new(code, ph_api::Refusal::of(error).to_string())
        }
    }
}
impl ToolError {
    fn json(&self) -> Value {
        let mut error = json!({"code":self.code.name(),"message":self.message});
        if !self.failures.is_empty() {
            let failure = |f: &Failure| json!({"index":f.index,"type":f.kind,"code":f.code.name(),"errors":[f.error]});
            error["failures"] = self.failures.iter().map(failure).collect();
        }
        for (name, value) in self.unconfirmed.iter().flat_map(Unconfirmed::fields) {
            error[name] = value;
        }
        error
    }
    /// The error is in `_meta`, as in TypeScript. Structured content must have
    /// the form that the tool declares for its answers, also in a failed call.
    pub fn result(&self) -> CallToolResult {
        let error = json!({"error":self.json()});
        let text = format!("Error: {}: {}", self.code.name(), self.message);
        let result = CallToolResult::error(vec![ContentBlock::text(text)]);
        let meta = error.as_object().cloned().map(MetaObject);
        result.with_meta(meta)
    }
}
