//! Powerhouse signature protocol 2, over standard P-256 library operations.
//! A valid tuple identifies a key. This lab does not bind it to a user account.
use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use p256::{
    ecdsa::{
        Signature, SigningKey, VerifyingKey,
        signature::{Signer as _, Verifier as _},
    },
    elliptic_curve::rand_core::OsRng,
};
use ph_wire::Action;
pub use ph_wire::digest;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct App {
    key: String,
    name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Signer {
    app: App,
    user: User,
    signatures: Vec<String>,
}

fn action_hash(doc: &str, branch: &str, action: &Action, signer: &Signer) -> Result<String> {
    let preimage = json!([
        "v2",
        doc,
        branch,
        action.scope,
        action.kind,
        action.id,
        action.timestamp_utc_ms,
        action.input,
        signer.user.address,
        signer.user.network_id,
        signer.user.chain_id,
        signer.app.key,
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
        let hash = action_hash(doc, branch, action, &signer)?;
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
}

/// Verify one GraphQL-serialized tuple against the document and the signed action.
pub fn verify(doc: &str, action: &Action) -> Result<()> {
    verify_for(doc, "main", action)
}

/// Verify the last signature, as TypeScript does. A client that signs an
/// action again appends to the list, so earlier entries prove nothing. One of
/// them can be a delegation, and the caller must check its authority with
/// `ph_identity::verify_delegated_action`.
pub fn verify_for(doc: &str, branch: &str, action: &Action) -> Result<()> {
    ensure!(
        !doc.is_empty() && !branch.is_empty(),
        "missing signing target"
    );
    action.validate()?;
    let context = action.context.as_ref().context("unsigned v2 action")?;
    let signer: Signer =
        serde_json::from_value(context["signer"].clone()).context("invalid signer")?;
    ensure!(
        signer.signatures.len() <= MAX_SIGNATURES,
        "too many signatures"
    );
    // Readers split every entry, so none may have another shape.
    ensure!(
        signer
            .signatures
            .iter()
            .all(|entry| entry.split(", ").count() == 5),
        "expected five signature fields"
    );
    let last = signer.signatures.last().context("missing signature")?;
    let parts: Vec<_> = last.split(", ").collect();
    let [time, did, hash, previous, sig]: [&str; 5] = parts
        .try_into()
        .map_err(|_| anyhow::anyhow!("expected five signature fields"))?;
    ensure!(
        !time.is_empty() && time.bytes().all(|b| b.is_ascii_digit()),
        "invalid signing time"
    );
    ensure!(did == signer.app.key, "mismatched signing key");
    ensure!(
        hash == action_hash(doc, branch, action, &signer)?,
        "signed action hash mismatch"
    );
    let public = did
        .strip_prefix(DID_PREFIX)
        .context("expected a base58btc did:key")?;
    ensure!(public.len() <= 50, "invalid did:key length");
    let bytes = bs58::decode(public).into_vec()?;
    ensure!(
        bytes.len() == 35 && bytes.starts_with(&P256_PREFIX),
        "expected a P-256 key"
    );
    let key = VerifyingKey::from_sec1_bytes(&bytes[2..])?;
    let raw = sig.strip_prefix("0x").context("expected 0x signature")?;
    ensure!(
        raw.len() == 128 && !raw.bytes().any(|b| b.is_ascii_uppercase()),
        "invalid v2 signature"
    );
    let signature = Signature::from_slice(&hex::decode(raw)?)?;
    key.verify(&message([time, did, hash, previous]), &signature)
        .context("P-256 verification failed")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_entry_of_the_list_has_the_shape_of_a_signature() -> Result<()> {
        let identity = Identity::ephemeral();
        let mut action = Action::new("EDIT", json!({"text":"x"}));
        identity.sign("doc", &mut action, "")?;
        let valid = action.context.as_ref().unwrap()["signer"]["signatures"][0].clone();
        let valid_list = |signatures: Value| {
            let mut action = action.clone();
            action.context.as_mut().unwrap()["signer"]["signatures"] = signatures;
            verify("doc", &action).is_ok()
        };
        let many = |count: usize| Value::Array(vec![valid.clone(); count]);
        assert!(valid_list(many(MAX_SIGNATURES)));
        assert!(!valid_list(many(MAX_SIGNATURES + 1)));
        assert!(valid_list(json!(["a, b, c, d, e", valid])));
        for junk in [json!("junk"), json!(1), json!(null), json!(["a"])] {
            assert!(!valid_list(json!([junk, valid])), "{junk}");
        }
        assert!(!valid_list(json!({"0": valid})));
        assert!(!valid_list(json!(["junk"])));
        Ok(())
    }
}
