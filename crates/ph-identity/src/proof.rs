//! The Renown EIP-712 schema is pinned locally. A proof cannot choose its
//! own message types, domain chain, primary type or verification method.
use crate::{Claims, IdentityError, Result};
use chrono::{DateTime, FixedOffset};
use k256::ecdsa::{RecoveryId, Signature, VerifyingKey};
use serde::Deserialize;
use serde_json::Value;
use sha3::{Digest, Keccak256};

const DOMAIN: &str = "EIP712Domain(string version,uint256 chainId)";
const SUBJECT: &str = "CredentialSubject(string app,string id)";
const ISSUER: &str = "Issuer(string id,string ethereumAddress)";
const SCHEMA: &str = "CredentialSchema(string id,string type)";
const VC: &str = concat!(
    "VerifiableCredential(string[] @context,string[] type,string id,Issuer issuer,",
    "CredentialSubject credentialSubject,CredentialSchema credentialSchema,",
    "string issuanceDate,string expirationDate)",
    "CredentialSchema(string id,string type)",
    "CredentialSubject(string app,string id)",
    "Issuer(string id,string ethereumAddress)"
);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Message {
    #[serde(rename = "@context")]
    context: Vec<String>,
    #[serde(rename = "type")]
    types: Vec<String>,
    id: String,
    issuer: Issuer,
    credential_subject: Subject,
    credential_schema: Schema,
    issuance_date: String,
    expiration_date: String,
    proof: Proof,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Issuer {
    id: String,
    ethereum_address: String,
}

#[derive(Deserialize)]
struct Subject {
    id: String,
    app: String,
}

#[derive(Deserialize)]
struct Schema {
    id: String,
    #[serde(rename = "type")]
    kind: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Proof {
    #[serde(rename = "type")]
    kind: String,
    verification_method: String,
    proof_purpose: String,
    proof_value: String,
    ethereum_address: String,
    eip712: Option<TypedData>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TypedData {
    domain: Option<Domain>,
    primary_type: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Domain {
    version: String,
    chain_id: u64,
}

type Word = [u8; 32];

fn hash(s: &str) -> Word {
    Keccak256::digest(s.as_bytes()).into()
}

fn hash_words(words: impl IntoIterator<Item = Word>) -> Word {
    let mut hasher = Keccak256::new();
    for word in words {
        hasher.update(word);
    }
    hasher.finalize().into()
}

fn typed_digest(message: &Message, chain: u64) -> Word {
    let mut encoded_chain = [0; 32];
    encoded_chain[24..].copy_from_slice(&chain.to_be_bytes());
    let domain = hash_words([hash(DOMAIN), hash("1"), encoded_chain]);
    let issuer = &message.issuer;
    let subject = &message.credential_subject;
    let schema = &message.credential_schema;
    let body = hash_words([
        hash(VC),
        hash_words(message.context.iter().map(|v| hash(v))),
        hash_words(message.types.iter().map(|v| hash(v))),
        hash(&message.id),
        hash_words([
            hash(ISSUER),
            hash(&issuer.id),
            hash(&issuer.ethereum_address),
        ]),
        hash_words([hash(SUBJECT), hash(&subject.app), hash(&subject.id)]),
        hash_words([hash(SCHEMA), hash(&schema.id), hash(&schema.kind)]),
        hash(&message.issuance_date),
        hash(&message.expiration_date),
    ]);
    Keccak256::new()
        .chain_update([0x19, 1])
        .chain_update(domain)
        .chain_update(body)
        .finalize()
        .into()
}

fn verify_signature(message: &Message, chain: u64) -> Result<()> {
    check_wallet_signature(
        &message.issuer.ethereum_address,
        &typed_digest(message, chain),
        &message.proof.proof_value,
    )
}

/// Verify the SDK's personal_sign message with the issuer's wallet address.
pub(crate) fn check_message(address: &str, text: &str, signature: &str) -> Result<()> {
    let digest = hash(&format!(
        "\x19Ethereum Signed Message:\n{}{text}",
        text.len()
    ));
    check_wallet_signature(address, &digest, signature)
}
#[cfg(test)]
thread_local! {
    /// How many wallet signatures this thread verified.
    pub(crate) static VERIFIED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
fn check_wallet_signature(wallet: &str, digest: &Word, value: &str) -> Result<()> {
    #[cfg(test)]
    VERIFIED.set(VERIFIED.get() + 1);
    let encoded = value.strip_prefix("0x").ok_or(IdentityError::Proof)?;
    let mut bytes = [0; 65];
    hex::decode_to_slice(encoded, &mut bytes).map_err(|_| IdentityError::Proof)?;
    let signature = Signature::from_slice(&bytes[..64]).map_err(|_| IdentityError::Proof)?;
    let recovery = match bytes[64] {
        27 | 0 => RecoveryId::new(false, false),
        28 | 1 => RecoveryId::new(true, false),
        _ => return Err(IdentityError::Proof),
    };
    let key = VerifyingKey::recover_from_prehash(digest, &signature, recovery)
        .map_err(|_| IdentityError::Proof)?;
    let point = key.to_encoded_point(false);
    let address = Keccak256::digest(&point.as_bytes()[1..]);
    let mut expected = [0; 20];
    hex::decode_to_slice(
        wallet.strip_prefix("0x").ok_or(IdentityError::Proof)?,
        &mut expected,
    )
    .map_err(|_| IdentityError::Proof)?;
    if address[12..] != expected {
        return Err(IdentityError::Proof);
    }
    Ok(())
}

/// The seconds in which a credential is valid.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Window {
    start: i64,
    end: i64,
}
impl Window {
    fn new(start: DateTime<FixedOffset>, end: DateTime<FixedOffset>) -> Self {
        let last = if start < end { end } else { start };
        Self {
            start: start.timestamp(),
            end: last.timestamp(),
        }
    }
    pub fn contains(self, now: i64) -> bool {
        (self.start..self.end).contains(&now)
    }
}

/// The account and the key of a credential, and when it is valid. `now` refuses
/// one that is not valid at that time before its signature is verified.
pub(crate) fn verify(value: &Value, now: Option<i64>) -> Result<(Claims, Window)> {
    let message = Message::deserialize(value).map_err(|_| IdentityError::Proof)?;
    let issuer = &message.issuer;
    let proof = &message.proof;
    let (chain, address) = issuer
        .id
        .strip_prefix("did:pkh:eip155:")
        .and_then(|pkh| pkh.split_once(':'))
        .ok_or(IdentityError::Proof)?;
    let chain_id = chain.parse::<u64>().map_err(|_| IdentityError::Proof)?;
    if chain_id.to_string() != chain
        || !address.eq_ignore_ascii_case(&issuer.ethereum_address)
        || !address.eq_ignore_ascii_case(&proof.ethereum_address)
        || proof.verification_method != issuer.id
        || proof.proof_purpose != "assertionMethod"
        || proof.kind != "EthereumEip712Signature2021"
        || message.context != ["https://www.w3.org/2018/credentials/v1"]
        || message.types != ["VerifiableCredential", "RenownCredential"]
        || message.credential_schema.id != "https://renown.id/schemas/renown-credential/v1"
        || message.credential_schema.kind != "JsonSchemaValidator2018"
        || message.id.is_empty()
        || message.credential_subject.app.is_empty()
    {
        return Err(IdentityError::Proof);
    }
    // Some Renown services omit the canonical domain; reconstruct it from
    // the signed issuer DID. Reject contradictory metadata if present.
    if let Some(data) = &proof.eip712
        && (data
            .primary_type
            .as_deref()
            .is_some_and(|t| t != "VerifiableCredential")
            || data
                .domain
                .as_ref()
                .is_some_and(|d| d.version != "1" || d.chain_id != chain_id))
    {
        return Err(IdentityError::Proof);
    }
    let start =
        DateTime::parse_from_rfc3339(&message.issuance_date).map_err(|_| IdentityError::Time)?;
    let end =
        DateTime::parse_from_rfc3339(&message.expiration_date).map_err(|_| IdentityError::Time)?;
    let window = Window::new(start, end);
    if now.is_some_and(|now| !window.contains(now)) {
        return Err(IdentityError::Time);
    }
    let claims = Claims {
        address: issuer.ethereum_address.clone(),
        chain_id,
        network_id: "eip155".into(),
        app_key: message.credential_subject.id.clone(),
        expires_at: Some(end.timestamp()),
    };
    claims.validate()?;
    verify_signature(&message, chain_id)?;
    Ok((claims, window))
}

/// Verify the wallet's signed Renown credential and its time window. Admission
/// also requires a current authority lookup, since credentials can be revoked.
pub fn verify_credential(credential: &Value, now_seconds: i64) -> Result<Claims> {
    verify(credential, Some(now_seconds)).map(|(claims, _)| claims)
}

/// Verify the original proof for a replicated delegation. Does not evaluate
/// today's expiry or revocation, so historical verdicts remain deterministic.
pub fn verify_issued_credential(credential: &Value) -> Result<Claims> {
    verify(credential, None).map(|(claims, _)| claims)
}

#[cfg(all(feature = "wallet", not(target_arch = "wasm32")))]
pub(crate) fn sign_credential(
    message: &Value,
    chain: u64,
    wallet: &k256::ecdsa::SigningKey,
) -> Result<String> {
    let message = Message::deserialize(message).map_err(|_| IdentityError::Proof)?;
    let (signature, id) = wallet
        .sign_prehash_recoverable(&typed_digest(&message, chain))
        .map_err(|_| IdentityError::Signature)?;
    if id.is_x_reduced() {
        return Err(IdentityError::Signature);
    }
    Ok(format!(
        "0x{}{:02x}",
        hex::encode(signature.to_bytes()),
        27 + id.to_byte()
    ))
}
