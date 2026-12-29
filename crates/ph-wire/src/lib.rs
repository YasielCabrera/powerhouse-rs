use anyhow::{Result, bail};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::{SecondsFormat, Utc};
use ph_policy::AuthClock;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha1::{Digest, Sha1};
use std::sync::{LazyLock, Mutex, PoisonError};
use uuid::Uuid;

#[cfg(debug_assertions)]
thread_local! {
    static HASHED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
/// The bytes that this thread hashed for states since the last call. For a
/// test about the work of a write.
#[cfg(debug_assertions)]
#[doc(hidden)]
pub fn take_hashed() -> usize {
    HASHED.take()
}
#[derive(Default)]
struct StateSum(Sha1);
impl std::io::Write for StateSum {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        #[cfg(debug_assertions)]
        HASHED.set(HASHED.get().wrapping_add(bytes.len()));
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
/// Powerhouse's state checksum is over sorted JSON of the selected scope.
pub fn state_hash(global: &Value) -> Result<String> {
    state_hash_of(global.into())
}
/// The `state_hash` of a value in pieces. Nobody needs its text, so it goes
/// into the sum in small parts.
pub fn state_hash_of(state: Canonical<'_>) -> Result<String> {
    let mut sum = std::io::BufWriter::with_capacity(4096, StateSum::default());
    state.write(&mut sum)?;
    let sum = sum.into_inner().map_err(|error| error.into_error())?;
    Ok(STANDARD.encode(sum.0.finalize()))
}
/// The `state_hash` of a state whose list `key` is elsewhere, as one canonical
/// text for each item. It needs no copy of the list.
pub fn state_hash_with<'a>(
    rest: &'a serde_json::Map<String, Value>,
    key: &'a str,
    items: impl IntoIterator<Item = &'a str> + 'a,
) -> Result<String> {
    let mut fields = Canonical::fields(rest);
    fields.retain(|(name, _)| *name != key);
    fields.push((key, Canonical::Texts(Box::new(items.into_iter()))));
    state_hash_of(Canonical::Object(fields))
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
    #[serde(skip)]
    made: Made,
}

/// When this process made an action. Nothing about the action depends on it.
#[derive(Debug, Clone, Copy, Default)]
struct Made(Option<i64>);
impl PartialEq for Made {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl Eq for Made {}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Relationship {
    pub source: DocumentKey,
    pub target: String,
    pub kind: String,
    pub metadata: Option<Value>,
}
impl Relationship {
    pub fn new(source: &DocumentKey, target: impl Into<String>, kind: impl Into<String>) -> Self {
        Self {
            source: source.clone(),
            target: target.into(),
            kind: kind.into(),
            metadata: None,
        }
    }
    pub fn metadata(mut self, meta: Value) -> Self {
        self.metadata = Some(meta);
        self
    }
    pub fn action(&self, mutation: &str) -> Action {
        let mut input = json!({"sourceId":self.source.document_id,"targetId":self.target,"relationshipType":self.kind});
        if mutation == "UPDATE_RELATIONSHIP"
            || (mutation == "ADD_RELATIONSHIP" && self.metadata.is_some())
        {
            input["metadata"] = json!(self.metadata);
        }
        Action::scoped(DOCUMENT, mutation, input)
    }
}

impl Action {
    /// The field of the input that names the document, for the operations of the
    /// `document` scope that a Reactor reduces itself. A model reduces the
    /// others, such as the folders of a drive.
    pub fn target_field(&self) -> Option<&'static str> {
        match self.kind.as_str() {
            "ADD_RELATIONSHIP" | "REMOVE_RELATIONSHIP" | "UPDATE_RELATIONSHIP" => Some("sourceId"),
            "CREATE_DOCUMENT" | "DELETE_DOCUMENT" | "UPGRADE_DOCUMENT" | "PURGE_DOCUMENT" => {
                Some("documentId")
            }
            _ => None,
        }
    }
    /// The job id selects the default stream. Document operations can write
    /// to another stream, most commonly a new file's parent relationship.
    /// The signature and operation id cover that physical target.
    pub fn write_key(&self, job: &DocumentKey) -> DocumentKey {
        let Some(key) = self.target_field().filter(|_| self.scope == DOCUMENT) else {
            return job.clone();
        };
        match self.input[key].as_str().filter(|id| !id.is_empty()) {
            Some(id) => DocumentKey::new(id, &job.branch),
            None => job.clone(),
        }
    }
    /// A `child` link conveys host grants. Other relationships, including
    /// drive file placement, require a readable target without granting access.
    pub fn link_target(&self) -> Option<(&str, bool)> {
        if self.scope != DOCUMENT || self.kind != "ADD_RELATIONSHIP" {
            return None;
        }
        let target = self.input["targetId"].as_str()?;
        Some((
            target,
            self.input["relationshipType"]
                .as_str()
                .is_none_or(|kind| kind == "child"),
        ))
    }
    /// The time, if this process made the action and nobody chose the time.
    /// Such an action can get a later time until somebody relies on it.
    pub fn own_time(&self) -> Option<i64> {
        let made = self.made.0?;
        (parse_millis(&self.timestamp_utc_ms).ok()? == made).then_some(made)
    }
    /// Give an action of this process another time. It needs a new signature.
    pub fn set_own_time(&mut self, millis: i64) -> Result<()> {
        self.timestamp_utc_ms = millis_iso(millis)?;
        self.made = Made(Some(millis));
        Ok(())
    }
    /// From now on the time of this action belongs to it.
    pub fn keep_time(&mut self) {
        self.made = Made(None);
    }
    pub fn new(kind: &str, input: Value) -> Self {
        let now = Utc::now();
        Self {
            id: Uuid::now_v7().to_string(),
            kind: kind.into(),
            input,
            scope: match kind {
                "SET_PREFERRED_EDITOR" | "SET_SLUG" => HEADER,
                _ => GLOBAL,
            }
            .into(),
            timestamp_utc_ms: now.to_rfc3339_opts(SecondsFormat::Millis, true),
            context: None,
            made: Made(Some(now.timestamp_millis())),
        }
    }
}

/// The time of a change of rights that this process makes.
fn auth_millis() -> i64 {
    static CLOCK: LazyLock<Mutex<AuthClock>> = LazyLock::new(Mutex::default);
    let mut clock = CLOCK.lock().unwrap_or_else(PoisonError::into_inner);
    // Another thread must not come with an older time after a newer one.
    clock.next(Utc::now().timestamp_millis())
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
    pub error_code: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub denied_reason: Option<String>,
}

mod canonical;
mod channel;
mod fault;
mod formats;
mod reason;
mod weight;
use anyhow::{Context, ensure};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
pub use canonical::{Canonical, canonical};
pub use channel::*;
pub use fault::Fault;
pub use formats::{action_from_json, expand_signatures, graphql_operation, normalize_signatures};
pub use reason::{reason, redact, redact_entry};
use serde_json::json;
use sha2::Sha256;
use std::cmp::Ordering;
pub use weight::Weight;

pub const MAIN: &str = "main";
pub const DOCUMENT: &str = "document";
pub const HEADER: &str = "header";
pub const AUTH: &str = "auth";
pub const GLOBAL: &str = "global";
pub const LOCAL: &str = "local";

/// This key is also safe for stores whose keys are plain text. A separator
/// inside a user's identifier cannot alias another document or branch.
#[derive(Clone, Debug, Hash, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DocumentKey {
    pub document_id: String,
    pub branch: String,
}

impl DocumentKey {
    pub fn new(id: impl Into<String>, branch: impl Into<String>) -> Self {
        Self {
            document_id: id.into(),
            branch: branch.into(),
        }
    }

    pub fn main(id: impl Into<String>) -> Self {
        Self::new(id, MAIN)
    }

    pub fn storage_key(&self) -> String {
        format!(
            "{}:{}",
            URL_SAFE_NO_PAD.encode(&self.branch),
            URL_SAFE_NO_PAD.encode(&self.document_id)
        )
    }

    pub fn from_storage_key(key: &str) -> Result<Self> {
        let part = |s: &str| Ok::<_, anyhow::Error>(String::from_utf8(URL_SAFE_NO_PAD.decode(s)?)?);
        let (branch, id) = key.split_once(':').context("invalid document key")?;
        Ok(Self::new(part(id)?, part(branch)?))
    }

    pub fn validate(&self) -> Result<()> {
        validate_name(&self.branch)?;
        validate_name(&self.document_id)
    }
}

pub fn validate_name(s: &str) -> Result<()> {
    ensure!(
        !s.trim().is_empty() && s.len() <= 512 && !s.chars().any(char::is_control),
        "invalid or missing identifier"
    );
    Ok(())
}

pub fn timestamp() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// The end of a day can be hour 24, as in JavaScript.
pub fn parse_millis(s: &str) -> Result<i64> {
    let parse = chrono::DateTime::parse_from_rfc3339;
    let instant = parse(s).or_else(|error| {
        let Some((day, rest)) = s.split_once("T24:00:00") else {
            return Err(error);
        };
        let start = parse(&format!("{day}T00:00:00{rest}"))?;
        match start.timestamp_subsec_nanos() {
            0 => Ok(start + chrono::Duration::days(1)),
            _ => Err(error),
        }
    });
    Ok(instant
        .context("invalid operation time")?
        .timestamp_millis())
}

/// Whether a new operation can have this time: UTC with a `Z`, and with or
/// without a part of a second. TypeScript refuses every other form. Stored
/// operations can have another one, and [`parse_millis`] reads them.
pub fn is_operation_time(s: &str) -> bool {
    let Some(time) = s.strip_suffix('Z') else {
        return false;
    };
    let (time, part) = match time.split_once('.') {
        Some((time, part)) => (time, Some(part)),
        None => (time, None),
    };
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    let form = time.bytes().map(|b| match b {
        b'0'..=b'9' => b'0',
        other => other,
    });
    form.eq(*b"0000-00-00T00:00:00")
        && part.is_none_or(digits)
        // Neither has a leap second.
        && !time.ends_with("60")
        && parse_millis(s).is_ok()
}

pub fn millis_iso(ms: i64) -> Result<String> {
    Ok(chrono::DateTime::from_timestamp_millis(ms)
        .context("time out of range")?
        .to_rfc3339_opts(SecondsFormat::Millis, true))
}

pub fn digest(value: &Value) -> Result<String> {
    Ok(URL_SAFE_NO_PAD.encode(Sha256::digest(canonical(value)?)))
}

pub fn document_id(model: &str, created: &str, nonce: &str, versions: &Value) -> Result<String> {
    digest(
        &json!({"documentType":model, "createdAtUtcIso":created, "nonce":nonce, "protocolVersions":versions}),
    )
}

pub fn protocols() -> Value {
    json!({"base-reducer":3,"signature":2})
}

/// Refuse a document of another protocol. `versions` are the ones that its
/// creation names. A document without them has the first protocol.
pub fn check_protocol(versions: &Value) -> Result<()> {
    if *versions == protocols() {
        return Ok(());
    }
    let base = versions["base-reducer"].as_u64().unwrap_or(1);
    let signature = match versions["signature"].as_u64() {
        Some(version) => format!("signature {version}"),
        None => "legacy signatures".into(),
    };
    bail!(Fault::UNSUPPORTED_PROTOCOL_VERSION.because(format!(
        "the document has base-reducer {base} and {signature}, and this version supports base-reducer 3 and signature 2. {PROTOCOL_GUIDE}"
    )))
}
/// The next step for a document of another protocol.
pub const PROTOCOL_GUIDE: &str = "Copy the document in TypeScript first, see \"Copy documents of an earlier protocol\" in docs/operations.md";

pub fn check_genesis(key: &DocumentKey, action: &Action) -> Result<()> {
    let input = &action.input;
    ensure!(
        action.kind == "CREATE_DOCUMENT"
            && action.scope == DOCUMENT
            && input["documentId"] == key.document_id
            && input["version"] == 0
            && input["branch"].as_str().unwrap_or(MAIN) == key.branch,
        "invalid creation target"
    );
    let model = input["model"].as_str().context("missing creation model")?;
    validate_name(model)?;
    let signing = &input["signing"];
    let stamp = signing["createdAtUtcIso"]
        .as_str()
        .context("missing creation time")?;
    parse_millis(stamp)?;
    let nonce = signing["nonce"]
        .as_str()
        .context("missing creation nonce")?;
    validate_name(nonce)?;
    check_protocol(&input["protocolVersions"])?;
    ensure!(
        signing["documentType"] == model
            && signing["signature"] == key.document_id
            && document_id(model, stamp, nonce, &input["protocolVersions"])? == key.document_id,
        "creation id mismatch"
    );
    Ok(())
}

impl Action {
    /// Each action of the `auth` scope gets a later time than the one before it
    /// in this process, because a document takes no other one. The exception is
    /// after the clock of the computer went back, which it follows. See
    /// [`AuthClock`].
    pub fn scoped(scope: &str, kind: &str, input: Value) -> Self {
        let mut action = Self {
            scope: scope.to_owned(),
            ..Self::new(kind, input)
        };
        if scope == AUTH {
            // The present time always has a text.
            let _ = action.set_own_time(auth_millis());
        }
        action
    }

    pub fn validate(&self) -> Result<()> {
        validate_name(&self.id)?;
        validate_name(&self.kind)?;
        validate_name(&self.scope)?;
        check_time(&self.timestamp_utc_ms)?;
        ensure!(!self.input.is_null(), "missing action input");
        if self.scope == DOCUMENT {
            for member in ["documentId", "sourceId", "targetId"] {
                if let Some(value) = self.input.get(member) {
                    ensure!(
                        value.as_str().is_some_and(|id| validate_name(id).is_ok()),
                        "{} input {member} must be a non-empty string",
                        self.kind
                    );
                }
            }
        }
        Ok(())
    }

    pub fn operation_id(&self, key: &DocumentKey) -> String {
        operation_id(&key.document_id, &self.scope, &key.branch, &self.id)
    }

    pub fn signer_key(&self) -> Option<&str> {
        self.context.as_ref()?["signer"]["app"]["key"].as_str()
    }

    /// The GraphQL output omits unsigned prevOpHash, prevOpIndex and nonce.
    pub fn same_signed_payload(&self, other: &Self) -> bool {
        self.id == other.id
            && self.kind == other.kind
            && self.scope == other.scope
            && self.timestamp_utc_ms == other.timestamp_utc_ms
            && self.input == other.input
            && self.context.as_ref().and_then(|v| v.get("signer"))
                == other.context.as_ref().and_then(|v| v.get("signer"))
    }
}

impl Operation {
    /// Whether the empty hash of this row says nothing. An earlier version left
    /// it empty in each row of the `document` scope.
    pub fn lacks_hash(&self) -> bool {
        self.action.scope == DOCUMENT && self.hash.is_empty()
    }
    pub fn new(key: &DocumentKey, action: Action) -> Self {
        Self {
            id: action.operation_id(key),
            index: 0,
            timestamp_utc_ms: action.timestamp_utc_ms.clone(),
            hash: String::new(),
            skip: 0,
            action,
            error: None,
            error_code: None,
            error_name: None,
            denied_reason: None,
        }
    }
    pub fn validate(&self, key: &DocumentKey) -> Result<()> {
        self.validate_target(key)?;
        ensure!(self.has_action_time()?, "operation timestamp mismatch");
        Ok(())
    }
    /// The operation and its action have the same time.
    pub fn has_action_time(&self) -> Result<bool> {
        Ok(parse_millis(&self.timestamp_utc_ms)? == parse_millis(&self.action.timestamp_utc_ms)?)
    }
    /// Everything of `validate` but the comparison of the times.
    pub fn validate_target(&self, key: &DocumentKey) -> Result<()> {
        key.validate()?;
        self.action.validate()?;
        ensure!(
            self.id == self.action.operation_id(key),
            "operation id mismatch"
        );
        check_time(&self.timestamp_utc_ms)
    }
}
/// The text can be long, and it can come from a peer.
fn check_time(time: &str) -> Result<()> {
    if parse_millis(time).is_err() {
        let start: String = time.chars().take(64).collect();
        bail!(
            Fault::INVALID_OPERATION_TIMESTAMP
                .because(format!("{start:?} is not a time of an operation"))
        );
    }
    Ok(())
}

/// ECMAScript string comparisons order UTF-16 code units.
pub fn compare_ids(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

pub fn compare_operations(a: &Operation, b: &Operation) -> Ordering {
    parse_millis(&a.timestamp_utc_ms)
        .ok()
        .cmp(&parse_millis(&b.timestamp_utc_ms).ok())
        .then_with(|| compare_ids(&a.action.id, &b.action.id))
        .then_with(|| compare_ids(&a.id, &b.id))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Coordinate {
    pub document_id: String,
    pub branch: String,
    pub scope: String,
    pub operation_index: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsistencyToken {
    pub version: u32,
    pub created_at_utc_iso: String,
    pub coordinates: Vec<Coordinate>,
}

impl Default for ConsistencyToken {
    fn default() -> Self {
        Self {
            version: 1,
            created_at_utc_iso: timestamp(),
            coordinates: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn signatures_follow_ecmascript_order_and_unique_coordinates() {
        assert_eq!(compare_ids("😀", "\u{e000}"), Ordering::Less);
        assert_ne!(
            DocumentKey::new("b:c", "a").storage_key(),
            DocumentKey::new("c", "a:b").storage_key()
        );
        let key = DocumentKey::new("example", "other");
        let op = Operation::new(&key, Action::new("GO", json!({})));
        op.validate(&key).unwrap();
        assert!(op.validate(&DocumentKey::main("example")).is_err());
    }
    #[test]
    fn changes_of_rights_never_have_the_same_time() {
        let times = || {
            let actions = [(); 1_000].map(|()| Action::scoped(AUTH, "SET_GRANT", json!({})));
            actions.map(|action| action.own_time().unwrap())
        };
        let threads = [(); 4].map(|()| std::thread::spawn(times));
        let mut all = vec![];
        for thread in threads {
            let own = thread.join().unwrap();
            assert!(own.is_sorted_by(|a, b| a < b));
            all.extend(own);
        }
        all.sort_unstable();
        assert!(all.is_sorted_by(|a, b| a < b), "two have the same time");
    }
    #[test]
    fn midnight_has_two_texts() {
        let midnight = parse_millis("2026-01-02T00:00:00Z").unwrap();
        for time in [
            "2026-01-01T24:00:00Z",
            "2026-01-01T24:00:00.000Z",
            "2026-01-02T00:00:00.000Z",
            "2026-01-01T24:00:00+00:00",
            "2026-01-02T01:00:00+01:00",
            "2026-01-01T23:00:00-01:00",
        ] {
            assert_eq!(parse_millis(time).unwrap(), midnight, "{time}");
        }
        assert_eq!(
            parse_millis("2026-12-31T24:00:00+02:00").unwrap(),
            parse_millis("2026-12-31T22:00:00Z").unwrap()
        );
        for time in [
            "2026-01-01T24:00:01Z",
            "2026-01-01T24:01:00Z",
            "2026-01-01T24:00:00.0009Z",
            "2026-01-01T24:00:00.5Z",
            "2026-02-30T24:00:00Z",
            "2026-01-01T25:00:00Z",
        ] {
            assert!(parse_millis(time).is_err(), "{time}");
        }
    }
    /// The answers of `isValidISOTimestamp` in TypeScript.
    #[test]
    fn a_new_operation_has_a_time_that_typescript_accepts() {
        for time in [
            "2026-01-02T03:04:05Z",
            "2026-01-02T03:04:05.6Z",
            "2026-01-02T03:04:05.678Z",
            "2026-01-02T03:04:05.678901234Z",
            "2026-01-02T03:04:05.6789012345678Z",
            "0000-01-01T00:00:00Z",
            "9999-12-31T23:59:59.999Z",
            "2026-01-02T24:00:00Z",
        ] {
            assert!(is_operation_time(time), "{time}");
        }
        for time in [
            "2026-01-02T03:04:05+00:00",
            "2026-01-02T03:04:05.678+02:00",
            "2026-01-02t03:04:05z",
            "2026-01-02 03:04:05Z",
            "2026-01-02T03:04Z",
            "2026-01-02",
            "2026-01-02T03:04:05",
            "2026-01-02T03:04:05.Z",
            "+002026-01-02T03:04:05Z",
            " 2026-01-02T03:04:05Z",
            "2026-01-02T03:04:05Z\n",
            "2026-13-02T03:04:05Z",
            "2026-00-10T00:00:00Z",
            "2026-01-00T00:00:00Z",
            "2026-02-32T03:04:05Z",
            "2026-01-02T24:00:01Z",
            "2026-01-02T03:60:05Z",
            "2026-01-02T03:04:60Z",
            "1767323045678",
            "",
        ] {
            assert!(!is_operation_time(time), "{time}");
        }
        // JavaScript moves this to March.
        assert!(!is_operation_time("2026-02-30T03:04:05Z"));
    }
    #[test]
    fn increasing_ids() {
        let mut id = Action::new("GO", json!({})).id;
        for _ in 0..5000 {
            let next = Action::new("GO", json!({})).id;
            assert!(next > id);
            id = next;
        }
    }
    #[test]
    fn a_refused_protocol_names_both_versions_and_the_next_step() {
        check_protocol(&protocols()).unwrap();
        for (versions, found) in [
            (json!(null), "base-reducer 1 and legacy signatures"),
            (
                json!({"base-reducer":2,"signature":2}),
                "base-reducer 2 and signature 2",
            ),
            (
                json!({"base-reducer":3}),
                "base-reducer 3 and legacy signatures",
            ),
        ] {
            let error = check_protocol(&versions).unwrap_err().to_string();
            assert!(error.contains(&format!("has {found}")), "{error}");
            assert!(error.contains("supports base-reducer 3 and signature 2"));
            assert!(error.contains("Copy documents of an earlier protocol"));
        }
    }
}
