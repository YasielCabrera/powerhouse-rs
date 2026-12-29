//! Powerhouse signature protocol 2, over standard P-256 library operations.
//! A valid tuple identifies a key. This lab does not bind it to a user account.
use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use p256::{
    ecdsa::{Signature, SigningKey, VerifyingKey, signature::Signer as _},
    elliptic_curve::rand_core::OsRng,
};
use ph_wire::Action;
pub use ph_wire::digest;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Mutex, PoisonError},
};

mod curve;
mod refusal;
pub use refusal::{RefusalCode, SignatureError};

/// The most signatures that one action can carry. Clients append one each time
/// they sign an action again, and only the last one is verified.
pub const MAX_SIGNATURES: usize = 16;

const P256_PREFIX: [u8; 2] = [0x80, 0x24];
const DID_PREFIX: &str = "did:key:z";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct User {
    pub address: String,
    pub network_id: String,
    pub chain_id: i32,
}

#[derive(Debug, Clone, Serialize)]
struct App {
    key: String,
    name: String,
}

#[derive(Debug, Clone, Serialize)]
struct Signer {
    app: App,
    user: User,
    signatures: Vec<String>,
}

fn action_hash(doc: &str, branch: &str, action: &Action, user: &User, key: &str) -> Result<String> {
    let preimage = json!([
        "v2",
        doc,
        branch,
        action.scope,
        action.kind,
        action.id,
        action.timestamp_utc_ms,
        action.input,
        user.address,
        user.network_id,
        user.chain_id,
        key,
    ]);
    Ok(format!("v2:{}", digest(&preimage)?))
}

fn message(parts: [&str; 4]) -> Vec<u8> {
    let body = parts.concat();
    // JavaScript's string.length counts UTF-16 code units.
    format!(
        "\x19Signed Operation:\n{}{body}",
        body.encode_utf16().count()
    )
    .into_bytes()
}

/// A host-owned key and the public signer attributes it supplies.
#[derive(Clone)]
pub struct Identity {
    key: SigningKey,
    signer: Signer,
}

impl Identity {
    pub fn ephemeral() -> Self {
        let key = SigningKey::random(&mut OsRng);
        Self::from_key(
            key,
            "Rust demo",
            User {
                address: "0xdef".into(),
                network_id: "eip155".into(),
                chain_id: 1,
            },
        )
    }

    pub fn from_key(key: SigningKey, name: &str, user: User) -> Self {
        let point = key.verifying_key().to_encoded_point(true);
        let encoded = bs58::encode([&P256_PREFIX[..], point.as_bytes()].concat()).into_string();
        let signer = Signer {
            app: App {
                key: format!("{DID_PREFIX}{encoded}"),
                name: name.into(),
            },
            user,
            signatures: vec![],
        };
        Self { key, signer }
    }

    pub fn did(&self) -> &str {
        &self.signer.app.key
    }

    pub fn user(&self) -> &User {
        &self.signer.user
    }
    /// An unsigned local draft can name the exact app, key and user expected
    /// to sign it. Never use this match as evidence of a signature.
    pub fn matches_draft(&self, signer: &Value) -> bool {
        signer == &json!(self.signer)
    }

    pub fn public_jwk(&self) -> Value {
        let point = self.key.verifying_key().to_encoded_point(false);
        json!({"kty":"EC","crv":"P-256","x":URL_SAFE_NO_PAD.encode(point.x().unwrap()),"y":URL_SAFE_NO_PAD.encode(point.y().unwrap()),"ext":true,"key_ops":["verify"]})
    }

    pub fn sign(&self, doc: &str, action: &mut Action, previous: &str) -> Result<()> {
        self.sign_for(doc, "main", action, previous)
    }
    pub fn sign_for(
        &self,
        doc: &str,
        branch: &str,
        action: &mut Action,
        previous: &str,
    ) -> Result<()> {
        ensure!(!branch.is_empty(), "missing signing branch");
        action.validate()?;
        ensure!(
            !doc.is_empty() && !previous.contains(", "),
            "invalid signing target"
        );
        let mut signer = self.signer.clone();
        let hash = action_hash(doc, branch, action, &signer.user, &signer.app.key)?;
        let time = ((Utc::now().timestamp_millis() + 500) / 1000).to_string();
        let params = [time.as_str(), &signer.app.key, &hash, previous];
        let sig: Signature = self.key.sign(&message(params));
        let wire = format!("{}, 0x{}", params.join(", "), hex::encode(sig.to_bytes()));
        signer.signatures.push(wire);
        let context = action
            .context
            .get_or_insert_with(|| json!({}))
            .as_object_mut()
            .context("expected an object context")?;
        context.insert("signer".into(), serde_json::to_value(signer)?);
        Ok(())
    }
    /// Replace the signature that this identity made, after a change of the
    /// action.
    pub fn sign_again(&self, doc: &str, branch: &str, action: &mut Action) -> Result<()> {
        let (did, _, last) = signed(action).map_err(|(_, reason)| anyhow::anyhow!(reason))?;
        ensure!(did == self.did(), "another key signed the action");
        let previous = last.split(", ").nth(3).unwrap_or_default().to_owned();
        self.sign_for(doc, branch, action, &previous)
    }
    /// The second in which this identity signed the action, in milliseconds.
    /// Nothing if somebody else signed it, too.
    pub fn signed_at(&self, action: &Action) -> Option<i64> {
        let (did, _, last) = signed(action).ok()?;
        let signer = &action.context.as_ref()?["signer"];
        let alone = signer["signatures"].as_array()?.len() == 1;
        let seconds: i64 = last.split(", ").next()?.parse().ok()?;
        (alone && did == self.did()).then(|| seconds.checked_mul(1000))?
    }
}

/// Verify the last signature against the document and the signed action.
pub fn verify(doc: &str, action: &Action) -> Result<(), SignatureError> {
    verify_for(doc, "main", action)
}

/// Verify the last signature, as TypeScript does. A client that signs an
/// action again appends to the list, so earlier entries prove nothing. One of
/// them can be a delegation, and the caller must check its authority with
/// `ph_identity::verify_delegated_action`.
pub fn verify_for(doc: &str, branch: &str, action: &Action) -> Result<(), SignatureError> {
    check(doc, branch, action, curve::FASTEST)
        .map_err(|(code, reason)| SignatureError::new(doc, &action.id, code, reason))
}

/// The form of the last signature of an action, with the names that TypeScript
/// reports. Every form but `v2` is refused.
pub fn scheme(action: &Action) -> &'static str {
    let last = match signed(action) {
        Ok((_, _, last)) => last,
        Err((RefusalCode::UnsignedRequired, _)) => return "unsigned",
        Err(_) => return "legacy-unknown",
    };
    match last.split(", ").nth(2) {
        Some(hash) if hash.starts_with("v2:") => "v2",
        Some(hash) if hash.len() == 44 => "legacy-renown",
        Some(hash) if hash.len() == 28 => "legacy-shared",
        _ => "legacy-unknown",
    }
}

type Checked<T> = Result<T, (RefusalCode, String)>;

fn refuse<T>(code: RefusalCode, reason: impl Into<String>) -> Checked<T> {
    Err((code, reason.into()))
}

/// The key, the claimed account and the last signature. Peers send arbitrary
/// JSON, so nothing about its shape is assumed.
fn signed(action: &Action) -> Checked<(&str, &Value, &str)> {
    use RefusalCode::{MalformedTuple, UnsignedRequired};
    let absent = |value: &Value| value.is_null();
    let signer = action.context.as_ref().map(|c| &c["signer"]);
    let Some(signer) = signer.filter(|s| !absent(s)) else {
        return refuse(UnsignedRequired, "is unsigned but requires a v2 signature");
    };
    if !signer.is_object() {
        return refuse(MalformedTuple, "has a signer that is not an object");
    }
    let app = &signer["app"];
    if !absent(app) && !app.is_object() {
        return refuse(MalformedTuple, "has a signer.app that is not an object");
    }
    let key = &app["key"];
    if !absent(key) && !key.is_string() {
        return refuse(MalformedTuple, "has a signer.app.key that is not a string");
    }
    let Some(key) = key.as_str().filter(|k| !k.is_empty()) else {
        return refuse(UnsignedRequired, "is unsigned but requires a v2 signature");
    };
    // GraphQL cannot carry an app without a name.
    if !app["name"].is_string() {
        return refuse(MalformedTuple, "has a signer.app without a name");
    }
    if !signer["user"]["address"].is_string() {
        return refuse(MalformedTuple, "has a signer without a user address");
    }
    let Some(signatures) = signer["signatures"].as_array() else {
        return refuse(
            MalformedTuple,
            "has a signer whose signatures are not a list",
        );
    };
    if signatures.len() > MAX_SIGNATURES {
        return refuse(
            MalformedTuple,
            format!(
                "carries {} signatures, more than the maximum of {MAX_SIGNATURES}",
                signatures.len()
            ),
        );
    }
    let Some(last) = signatures.last() else {
        return refuse(MalformedTuple, "has a signer but no signatures");
    };
    // A tuple without a key names another key than the signer.
    let named = last.as_str().map(|last| last.split(", ").nth(1));
    if named.is_some_and(|named| named != Some(key)) {
        return refuse(
            RefusalCode::KeyMismatch,
            "tuple key does not match signer.app.key",
        );
    }
    // Readers split every entry, so none may have another shape.
    let complete = |entry: &Value| {
        entry
            .as_str()
            .is_some_and(|entry| entry.split(", ").count() == 5)
    };
    match last.as_str() {
        Some(last) if signatures.iter().all(complete) => Ok((key, &signer["user"], last)),
        _ => refuse(MalformedTuple, "carries a malformed signature tuple"),
    }
}

fn check(doc: &str, branch: &str, action: &Action, signed_by: curve::Check) -> Checked<()> {
    use RefusalCode::*;
    let (signer, user, last) = signed(action)?;
    let Ok::<[&str; 5], _>([time, did, hash, previous, sig]) =
        last.split(", ").collect::<Vec<_>>().try_into()
    else {
        return refuse(MalformedTuple, "carries a malformed signature tuple");
    };
    let Some(encoded) = hash.strip_prefix("v2:") else {
        return refuse(
            SchemeBelowPolicy,
            "carries a legacy tuple but requires a v2 signature",
        );
    };
    if time.is_empty() || !time.bytes().all(|b| b.is_ascii_digit()) {
        return refuse(MalformedTuple, "signing time is not decimal seconds");
    }
    if URL_SAFE_NO_PAD
        .decode(encoded)
        .map_or(true, |digest| digest.len() != 32)
    {
        return refuse(
            MalformedTuple,
            "hash is not v2: and 43 base64url characters",
        );
    }
    let raw = sig.strip_prefix("0x").filter(|raw| {
        raw.len() == 128 && raw.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    });
    let Some(bytes) = raw.and_then(|raw| hex::decode(raw).ok()) else {
        return refuse(
            MalformedTuple,
            "signature is not 0x and 128 lowercase hex digits",
        );
    };
    let expected = || -> Result<String> {
        ensure!(
            !doc.is_empty() && !branch.is_empty(),
            "missing signing target"
        );
        action.validate()?;
        action_hash(doc, branch, action, &User::deserialize(user)?, signer)
    };
    match expected() {
        Ok(expected) if expected == hash => {}
        Ok(_) => {
            return refuse(HashMismatch, "does not match the hash its signature covers");
        }
        Err(error) => return refuse(HashMismatch, format!("has no v2 hash: {error}")),
    }
    let Some(key) = verifying_key(did) else {
        return refuse(MalformedTuple, "key is not a compressed P-256 did:key");
    };
    match signed_by(&key, &message([time, did, hash, previous]), &bytes) {
        true => Ok(()),
        false => refuse(BadSignature, "signature does not verify under its key"),
    }
}

/// The keys of the last signatures. Most operations of a page have the same
/// few keys. TypeScript keeps as many.
static KEYS: Mutex<BTreeMap<Box<str>, VerifyingKey>> = Mutex::new(BTreeMap::new());
const KEPT_KEYS: usize = 1024;

fn verifying_key(did: &str) -> Option<VerifyingKey> {
    let keys = || KEYS.lock().unwrap_or_else(PoisonError::into_inner);
    let known = keys().get(did).copied();
    known.or_else(|| {
        let key = decoded_key(did)?;
        let mut keys = keys();
        if keys.len() >= KEPT_KEYS {
            keys.clear();
        }
        keys.insert(did.into(), key);
        Some(key)
    })
}
fn decoded_key(did: &str) -> Option<VerifyingKey> {
    let encoded = did.strip_prefix(DID_PREFIX).filter(|e| e.len() <= 50)?;
    let bytes = bs58::decode(encoded).into_vec().ok()?;
    if bytes.len() != 35 {
        return None;
    }
    VerifyingKey::from_sec1_bytes(bytes.strip_prefix(&P256_PREFIX)?).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_known_key_is_the_decoded_one() {
        let bytes = |n: usize| {
            let mut secret = [1; 32];
            secret[..8].copy_from_slice(&n.to_be_bytes());
            secret
        };
        for n in 0..KEPT_KEYS + 5 {
            let key = SigningKey::from_slice(&bytes(n)).unwrap();
            let point = key.verifying_key().to_encoded_point(true);
            let did = bs58::encode([&P256_PREFIX, point.as_bytes()].concat()).into_string();
            let did = format!("{DID_PREFIX}{did}");
            for _ in 0..2 {
                assert_eq!(verifying_key(&did).as_ref(), Some(key.verifying_key()));
            }
            let other = did.replace(&did[did.len() - 1..], "0");
            assert_eq!(verifying_key(&other), None);
            let keys = KEYS.lock().unwrap();
            assert!(keys.len() <= KEPT_KEYS);
            assert!(!keys.contains_key(other.as_str()));
        }
    }

    /// The operations of the released contract, as they are and with each part
    /// of the signature changed.
    #[test]
    fn both_libraries_decide_the_contract_cases_equally() -> Result<()> {
        let page: ph_wire::Page =
            serde_json::from_str(include_str!("../../../contracts/v1/ledger.json"))?;
        let refusals: Value = serde_json::from_str(include_str!(
            "../../../contracts/operations/signatures.json"
        ))?;
        let mut refused = 0;
        for step in refusals["steps"].as_array().unwrap() {
            let (sent, expected) = (&step["send"], &step["expect"]["refused"]);
            let Ok(action) = Action::deserialize(&sent["operation"]["action"]) else {
                continue;
            };
            let doc = sent["documentId"].as_str().unwrap();
            let ring = check(doc, "main", &action, curve::with_ring);
            assert_eq!(ring, check(doc, "main", &action, curve::with_p256));
            let code = ring.err().map(|(code, _)| code.as_str());
            // The other refusals are not about the signature, and come first.
            let others = ["ID_MISMATCH", "TIMESTAMP_MISMATCH", "DUPLICATE_ACTION"];
            match code {
                Some(code) => {
                    refused += 1;
                    let first = expected.as_str().unwrap();
                    assert!(first == code || others.contains(&first), "{expected}");
                }
                None => {
                    let other = expected.as_str();
                    assert!(
                        other.is_none_or(|code| others.contains(&code)),
                        "{expected}"
                    );
                }
            }
        }
        assert!(refused > 0);
        let mut codes = std::collections::BTreeMap::new();
        for row in page.envelopes.iter().flat_map(|envelope| envelope.rows()) {
            let (doc, branch) = (&row.context.document_id, &row.context.branch);
            let mut decide = |action: &Action| {
                let ring = check(doc, branch, action, curve::with_ring);
                assert_eq!(ring, check(doc, branch, action, curve::with_p256));
                let code = ring.err().map(|(code, _)| code.as_str());
                *codes.entry(code).or_insert(0) += 1;
                code
            };
            let action = &row.operation.action;
            assert_eq!(decide(action), None);
            let list =
                |action: &Action| action.context.as_ref().unwrap()["signer"]["signatures"].clone();
            let entry = list(action).as_array().unwrap().last().unwrap().clone();
            let parts: Vec<_> = entry.as_str().unwrap().split(", ").collect();
            for at in 0..parts.len() {
                let part = parts[at];
                let shorter = &part[..part.len().saturating_sub(1)];
                let (upper, longer) = (part.to_uppercase(), format!("{part}0"));
                let other = part.replace(['1', 'b'], "2");
                for changed in ["", "0x", shorter, &upper, &longer, &other] {
                    let mut parts = parts.clone();
                    parts[at] = changed;
                    let mut action = action.clone();
                    let context = action.context.as_mut().unwrap();
                    context["signer"]["signatures"] = json!([parts.join(", ")]);
                    if changed != part {
                        assert!(decide(&action).is_some(), "{at}: {changed}");
                    }
                }
            }
            let mut other = action.clone();
            other.input["changed"] = json!(true);
            let mismatch = RefusalCode::HashMismatch.as_str();
            assert_eq!(decide(&other), Some(mismatch));
        }
        let bad = RefusalCode::BadSignature.as_str();
        assert!(codes[&None] > 0 && codes[&Some(bad)] > 0, "{codes:?}");
        Ok(())
    }

    #[test]
    fn every_entry_of_the_list_has_the_shape_of_a_signature() -> Result<()> {
        let identity = Identity::ephemeral();
        let mut action = Action::new("EDIT", json!({"text":"x"}));
        identity.sign("doc", &mut action, "")?;
        let valid = action.context.as_ref().unwrap()["signer"]["signatures"][0].clone();
        let code = |signatures: Value| {
            let mut action = action.clone();
            action.context.as_mut().unwrap()["signer"]["signatures"] = signatures;
            verify("doc", &action).err().map(|error| error.code)
        };
        let many = |count: usize| Value::Array(vec![valid.clone(); count]);
        assert_eq!(code(many(MAX_SIGNATURES)), None);
        let malformed = Some(RefusalCode::MalformedTuple);
        assert_eq!(code(many(MAX_SIGNATURES + 1)), malformed);
        assert_eq!(code(json!(["a, b, c, d, e", valid])), None);
        for junk in [json!("junk"), json!(1), json!(null), json!(["a"])] {
            assert_eq!(code(json!([junk, valid])), malformed, "{junk}");
        }
        assert_eq!(code(json!({"0": valid})), malformed);
        assert_eq!(code(json!(["junk"])), Some(RefusalCode::KeyMismatch));
        // A signer with another form has no scheme, also with a v2 signature.
        assert_eq!(scheme(&action), "v2");
        let user = &mut action.context.as_mut().unwrap()["signer"]["user"];
        user.as_object_mut().unwrap().remove("address");
        assert_eq!(scheme(&action), "legacy-unknown");
        Ok(())
    }
}
