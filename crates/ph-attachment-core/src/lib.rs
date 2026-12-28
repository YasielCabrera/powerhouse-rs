//! Attachment protocol shared by Switchboard, native applications and Wasm.
//! Only active, authorized operation inputs establish read access to a blob.
use anyhow::{Context, Result, ensure};
use ph_model::Model;
use ph_sdk::{Action, DOCUMENT, DocumentKey, Reactor};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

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
/// V1 references name content. Only successfully applied, typed inputs can
/// establish reachability from a document. Never scan arbitrary JSON strings.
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

pub fn references(model: &Model, action: &Action) -> Result<BTreeSet<String>> {
    let mut out = BTreeSet::new();
    if let Some(op) = model.operation(&action.kind)
        && op["scope"] == action.scope
    {
        visit(
            model.specification(),
            &op["input"],
            &action.input,
            0,
            &mut out,
        )?;
    }
    Ok(out)
}

fn visit(
    spec: &Value,
    ty: &Value,
    value: &Value,
    depth: usize,
    out: &mut BTreeSet<String>,
) -> Result<()> {
    ensure!(depth <= 128, "attachment input too deep");
    if value.is_null() || ty.is_null() {
        return Ok(());
    }
    match ty["kind"].as_str() {
        Some("list") => {
            for element in value.as_array().context("invalid attachment list")? {
                visit(spec, &ty["item"], element, depth + 1, out)?;
            }
        }
        Some("scalar" | "named") if ty["name"] == "AttachmentRef" => {
            out.insert(parse_ref(value.as_str().unwrap_or_default())?);
        }
        Some("named") => {
            let types = spec["types"].as_array().context("missing types")?;
            if let Some(resolved) = types.iter().find(|t| t["name"] == ty["name"]) {
                visit(spec, resolved, value, depth + 1, out)?;
            }
        }
        Some("object" | "input") => {
            for field in ty["fields"].as_array().context("invalid input type")? {
                let key = field["key"]
                    .as_str()
                    .or(field["name"].as_str())
                    .context("missing input field")?;
                visit(spec, &field["type"], &value[key], depth + 1, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// The boolean marks a reference signed by this particular application.
/// A remote action containing a known hash cannot prompt this app to
/// upload bytes from its cache to another peer.
pub async fn applied_references(
    reactor: &Reactor,
    key: &DocumentKey,
    scopes: Option<&BTreeSet<String>>,
) -> Result<BTreeMap<String, bool>> {
    let projection = reactor.replay(key).await?;
    let mut out = BTreeMap::new();
    if !projection.document.ready() || projection.document.deleted() {
        return Ok(out);
    }
    let mut version = 0;
    for op in projection.rows {
        if op.error.is_some() || op.denied_reason.is_some() {
            continue;
        }
        let a = &op.action;
        if a.scope == DOCUMENT && a.kind == "UPGRADE_DOCUMENT" {
            version = u32::try_from(
                a.input["toVersion"]
                    .as_u64()
                    .context("invalid upgrade version")?,
            )?;
        }
        if !projection.applied.contains(&a.id) || scopes.is_some_and(|s| !s.contains(&a.scope)) {
            continue;
        }
        let registry = reactor.registry();
        let model = registry
            .get(&projection.document.header.document_type, version)
            .context("missing model for attachment")?;
        // A browser profile can keep its app key while switching wallets.
        // Only an action from this account can initiate a background upload.
        let user = reactor.identity().user();
        let local = a.signer_key() == Some(reactor.identity().did())
            && a.context.as_ref().is_some_and(|context| {
                let signer = &context["signer"]["user"];
                signer["address"]
                    .as_str()
                    .is_some_and(|a| a.eq_ignore_ascii_case(&user.address))
                    && signer["networkId"] == user.network_id
                    && signer["chainId"] == user.chain_id
            });
        for digest in references(model, a)? {
            *out.entry(digest).or_insert(false) |= local;
        }
    }
    Ok(out)
}
