use std::fmt;

/// Why a signature is refused, with the names that TypeScript reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalCode {
    UnsignedRequired,
    KeyMismatch,
    /// The signer or its last signature has the wrong shape.
    MalformedTuple,
    /// The operation and its action name different times.
    TimestampMismatch,
    HashMismatch,
    BadSignature,
    /// The signature uses a scheme older than v2.
    SchemeBelowPolicy,
    /// A new document's id does not follow from its content.
    IdMismatch,
    /// The stream already has another action with this id.
    DuplicateAction,
    /// The key may not sign as the account that the action names.
    SignerUnauthorized,
}

impl RefusalCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::UnsignedRequired => "UNSIGNED_REQUIRED",
            Self::KeyMismatch => "KEY_MISMATCH",
            Self::MalformedTuple => "MALFORMED_TUPLE",
            Self::TimestampMismatch => "TIMESTAMP_MISMATCH",
            Self::HashMismatch => "HASH_MISMATCH",
            Self::BadSignature => "BAD_SIGNATURE",
            Self::SchemeBelowPolicy => "SCHEME_BELOW_POLICY",
            Self::IdMismatch => "ID_MISMATCH",
            Self::DuplicateAction => "DUPLICATE_ACTION",
            Self::SignerUnauthorized => "SIGNER_UNAUTHORIZED",
        }
    }
}

impl fmt::Display for RefusalCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A refused signature. It never holds the input or the signature itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignatureError {
    pub document_id: String,
    pub action_id: String,
    pub code: RefusalCode,
    pub reason: String,
}

impl SignatureError {
    pub fn new(
        document_id: &str,
        action_id: &str,
        code: RefusalCode,
        reason: impl fmt::Display,
    ) -> Self {
        Self {
            document_id: document_id.into(),
            action_id: action_id.into(),
            code,
            reason: reason.to_string(),
        }
    }
}

impl fmt::Display for SignatureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Invalid signature in document {} [{}]: action {} {}",
            self.document_id, self.code, self.action_id, self.reason
        )
    }
}

impl std::error::Error for SignatureError {}
