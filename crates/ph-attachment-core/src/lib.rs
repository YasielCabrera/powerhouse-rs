//! Attachment protocol shared by Switchboard, native applications and Wasm.
//! Only stored, authorized operation inputs establish read access to a blob.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod index;
pub use index::{Files, UNUSED, Uses, names, records};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("attachment already exists")]
    AlreadyExists(String),
    #[error("attachment hash mismatch")]
    HashMismatch { claimed: String, actual: String },
    #[error("attachment size mismatch")]
    SizeMismatch { declared: u64, actual: u64 },
    #[error("attachment too large")]
    TooLarge,
    #[error("attachment not found")]
    Missing,
    #[error("Reservation not found: {0}")]
    NoReservation(String),
    /// What is wrong with the request.
    #[error("{0}")]
    Invalid(&'static str),
    #[error("Authentication required")]
    Unauthenticated,
    /// The caller has a token, and it is not valid.
    #[error("Authentication failed")]
    Unverified,
    /// The storage gives no address for this step.
    #[error("Attachment {0} target unavailable")]
    NoTarget(&'static str),
    /// The bucket did not do its work.
    #[error("Attachment storage unavailable")]
    NoStorage,
    #[error("too many open reservations, at most {0} for one account")]
    TooManyReservations(usize),
    #[error("No room for attachments. {}", .of.advice(*.limit))]
    StorageFull { of: Room, limit: u64 },
    #[error("forbidden")]
    Forbidden,
}

/// What has no room for another file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Room {
    Account,
    /// Everybody without an account together.
    Anonymous,
    Server,
}
impl Room {
    pub fn name(self) -> &'static str {
        match self {
            Self::Account => "account",
            Self::Anonymous => "anonymous",
            Self::Server => "server",
        }
    }
    fn advice(self, limit: u64) -> String {
        let (whose, advice, setting) = match self {
            Self::Account => ("One account", "Ask", "maxAccountBytes"),
            Self::Anonymous => (
                "All callers without an account together",
                "Sign in, or ask",
                "maxAnonymousBytes",
            ),
            Self::Server => ("All accounts together", "Ask", "maxTotalBytes"),
        };
        format!(
            "{whose} can store {limit} bytes here. {advice} the operator to raise attachments.{setting}."
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Options {
    pub mime_type: String,
    pub file_name: String,
    pub extension: Option<String>,
    pub client_hash: Option<String>,
    pub size_bytes: Option<u64>,
    pub document_id: Option<String>,
}
impl Options {
    pub fn new(name: &str, mime: &str) -> Self {
        Self {
            file_name: name.into(),
            mime_type: mime.into(),
            extension: None,
            client_hash: None,
            size_bytes: None,
            document_id: None,
        }
    }
    pub fn hash_first(mut self, hash: &str, size: u64) -> Self {
        self.client_hash = Some(hash.into());
        self.size_bytes = Some(size);
        self
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.mime_type.parse::<mime::Mime>().is_ok(),
            Error::Invalid("Invalid attachment mimeType")
        );
        let name = &self.file_name;
        ensure!(
            !name.trim().is_empty()
                && name.chars().count() <= 255
                && !name.chars().any(char::is_control),
            Error::Invalid("Invalid attachment fileName")
        );
        ensure!(
            self.extension
                .as_ref()
                .is_none_or(|s| s.len() <= 64 && !s.chars().any(char::is_control)),
            Error::Invalid("Invalid attachment extension")
        );
        ensure!(
            self.client_hash.is_some() == self.size_bytes.is_some(),
            Error::Invalid("clientHash and sizeBytes are only valid together")
        );
        if let Some(hash) = &self.client_hash {
            validate_hash(hash)?;
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Reservation {
    pub reservation_id: String,
    #[serde(flatten)]
    pub options: Options,
    pub created_at_utc: String,
    pub expires_at_utc: String,
    #[serde(rename = "ref")]
    pub reference: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Status {
    Available,
    Pending,
    Evicted,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Header {
    pub hash: String,
    pub file_name: String,
    pub mime_type: String,
    pub extension: Option<String>,
    pub size_bytes: u64,
    pub source: String,
    pub status: Status,
    pub created_at_utc: String,
    pub last_accessed_at_utc: String,
    pub expires_at_utc: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Upload {
    pub hash: String,
    #[serde(rename = "ref")]
    pub reference: String,
    pub header: Header,
}

pub fn hash(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
pub fn validate_hash(hash: &str) -> Result<()> {
    ensure!(
        hash.len() == 64
            && hash
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        Error::Invalid("Invalid attachment hash")
    );
    Ok(())
}
/// V1 references name content. Only typed inputs that were stored without an
/// error give access to it through a document, never any JSON string.
pub fn reference(hash: &str) -> Result<String> {
    validate_hash(hash)?;
    Ok(format!("attachment://v1:{hash}"))
}
pub fn parse_ref(value: &str) -> Result<String> {
    let invalid = || Error::Invalid("Invalid attachment ref");
    let digest = value.strip_prefix("attachment://v1:").ok_or_else(invalid)?;
    let digest = digest.to_ascii_lowercase();
    validate_hash(&digest).map_err(|_| invalid())?;
    Ok(digest)
}
