//! Powerhouse signature protocol 2, over standard P-256 library operations.
//! A valid tuple identifies a key. This lab does not bind it to a user account.
use crate::Action;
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
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const P256_PREFIX: [u8; 2] = [0x80, 0x24];
const DID_PREFIX: &str = "did:key:z";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct User {
    address: String,
    network_id: String,
    chain_id: i32,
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

pub(crate) fn digest(value: &Value) -> Result<String> {
    let bytes = serde_json_canonicalizer::to_vec(value)?;
    Ok(URL_SAFE_NO_PAD.encode(Sha256::digest(bytes)))
}

fn action_hash(doc: &str, action: &Action, signer: &Signer) -> Result<String> {
    let preimage = json!([
        "v2",
        doc,
        "main",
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

/// A throwaway lab identity. The journal contains no private keys.
pub struct Identity {
    key: SigningKey,
    signer: Signer,
}

impl Identity {
    pub fn ephemeral() -> Self {
        let key = SigningKey::random(&mut OsRng);
        let point = key.verifying_key().to_encoded_point(true);
        let encoded = bs58::encode([&P256_PREFIX[..], point.as_bytes()].concat()).into_string();
        let signer = Signer {
            app: App {
                key: format!("{DID_PREFIX}{encoded}"),
                name: "Rust demo".into(),
            },
            user: User {
                address: "0xdef".into(),
                network_id: "eip155".into(),
                chain_id: 1,
            },
            signatures: vec![],
        };
        Self { key, signer }
    }

    pub fn sign(&self, doc: &str, action: &mut Action, previous: &str) -> Result<()> {
        ensure!(
            !doc.is_empty() && !previous.contains(", "),
            "invalid signing target"
        );
        let mut signer = self.signer.clone();
        let hash = action_hash(doc, action, &signer)?;
        let time = ((Utc::now().timestamp_millis() + 500) / 1000).to_string();
        let params = [time.as_str(), &signer.app.key, &hash, previous];
        let sig: Signature = self.key.sign(&message(params));
        let wire = format!("{}, 0x{}", params.join(", "), hex::encode(sig.to_bytes()));
        signer.signatures.push(wire);
        action.context = Some(json!({"signer":signer}));
        Ok(())
    }
}

/// Verify one GraphQL-serialized tuple against the document and the signed action.
pub fn verify(doc: &str, action: &Action) -> Result<()> {
    let context = action.context.as_ref().context("unsigned v2 action")?;
    let signer: Signer =
        serde_json::from_value(context["signer"].clone()).context("invalid signer")?;
    ensure!(
        signer.signatures.len() == 1,
        "expected exactly one signature"
    );
    let parts: Vec<_> = signer.signatures[0].split(", ").collect();
    let [time, did, hash, previous, sig]: [&str; 5] = parts
        .try_into()
        .map_err(|_| anyhow::anyhow!("expected five signature fields"))?;
    ensure!(
        !time.is_empty() && time.bytes().all(|b| b.is_ascii_digit()),
        "invalid signing time"
    );
    ensure!(did == signer.app.key, "mismatched signing key");
    ensure!(
        hash == action_hash(doc, action, &signer)?,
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
