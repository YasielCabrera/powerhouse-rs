//! Attachment protocol shared by Switchboard, native applications and Wasm.
//! Only stored, authorized operation inputs establish read access to a blob.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod index;
pub use index::{Files, UNUSED, Uses, named_by, names, records, scan_all};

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
    /// Others wait for the memory of this upload.
    #[error("The upload was too slow while others waited. Try again")]
    TooSlow,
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

fn is_type(text: &str) -> bool {
    text.len() <= 255 && text.parse::<mime::Mime>().is_ok()
}
fn is_extension(text: &str) -> bool {
    !text.is_empty() && !text.contains(['/', '\\'])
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
    /// For a file that another server took already. An earlier version did not
    /// have all the rules, and the file must not stay away because of its name.
    #[must_use]
    pub fn mended(mut self) -> Self {
        if !is_type(&self.mime_type) {
            self.mime_type = "application/octet-stream".into();
        }
        self.extension = self.extension.filter(|end| is_extension(end));
        let mut units = 0;
        self.file_name.retain(|c| {
            units += c.len_utf16();
            units <= 255 && !c.is_ascii_control()
        });
        if self.file_name.is_empty() {
            self.file_name = "file".into();
        }
        self
    }
    /// Apply the rules of TypeScript, for every way to announce a file.
    pub fn validate(&mut self) -> Result<()> {
        ensure!(
            is_type(&self.mime_type),
            Error::Invalid("Invalid attachment mimeType")
        );
        let name = &self.file_name;
        ensure!(
            (1..=255).contains(&name.encode_utf16().count())
                && !name.chars().any(|c| c.is_ascii_control()),
            Error::Invalid("Invalid attachment fileName")
        );
        ensure!(
            self.extension.as_deref().is_none_or(is_extension),
            Error::Invalid("Invalid attachment extension")
        );
        let Some(hash) = &mut self.client_hash else {
            // A size alone announces nothing.
            self.size_bytes = None;
            return Ok(());
        };
        hash.make_ascii_lowercase();
        validate_hash(hash)?;
        ensure!(
            self.size_bytes.is_some(),
            Error::Invalid("clientHash needs sizeBytes")
        );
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reservation_has_the_rules_of_typescript() {
        type Change = fn(&mut Options);
        let hash = "AB".repeat(32);
        let announced = Options::new("a.txt", "text/plain").hash_first(&hash, 3);
        let table: &[(&str, bool, Change)] = &[
            ("a complete announcement", true, |_| {}),
            ("a size alone", true, |o| o.client_hash = None),
            ("a hash alone", false, |o| o.size_bytes = None),
            ("no hash", false, |o| o.client_hash = Some("ab".into())),
            ("a MIME type of 255", true, |o| {
                o.mime_type = format!("text/{}", "a".repeat(250));
            }),
            ("a longer MIME type", false, |o| {
                o.mime_type = format!("text/{}", "a".repeat(251));
            }),
            ("no MIME type", false, |o| o.mime_type = "text".into()),
            ("an extension", true, |o| o.extension = Some("txt".into())),
            ("a long extension", true, |o| {
                o.extension = Some("a".repeat(300));
            }),
            ("an empty extension", false, |o| {
                o.extension = Some("".into())
            }),
            ("a folder", false, |o| o.extension = Some("../b".into())),
            ("a Windows folder", false, |o| {
                o.extension = Some("b\\c".into())
            }),
            ("an empty name", false, |o| o.file_name = "".into()),
            ("a name of a space", true, |o| o.file_name = " ".into()),
            ("a line in a name", false, |o| o.file_name = "a\nb".into()),
            // JavaScript counts two for each of these.
            ("a name of 254", true, |o| o.file_name = "😀".repeat(127)),
            ("a name of 256", false, |o| o.file_name = "😀".repeat(128)),
        ];
        for (name, is_valid, change) in table {
            let mut options = announced.clone();
            change(&mut options);
            assert_eq!(options.validate().is_ok(), *is_valid, "{name}");
            // Another server can have such a file, unless its digest is wrong.
            if options.client_hash.is_none() || options.size_bytes == Some(3) {
                options.client_hash = None;
                options.mended().validate().expect(name);
            }
        }
        let mut options = announced;
        options.validate().unwrap();
        assert_eq!(options.client_hash, Some(hash.to_lowercase()));
        options.client_hash = None;
        options.validate().unwrap();
        assert_eq!(options.size_bytes, None);
    }
}
