use crate::{
    AppKey, Claims, IdentityError, Result,
    bearer::{MAX_JWS_BYTES, sign_jws, verify_jws},
    key::verifying_key,
    verify_credential, verify_issued_credential,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

const TYPE: &str = "ph-delegation+jwt";
const OPERATION: &str = "PUBLISH_WORKFLOW";
const TAG: &str = "dlg1";
const BINDING: &str = "dlg1-";
const TOLERANCE_SECONDS: i64 = 300;

/// A statement can only authorize PUBLISH_WORKFLOW. The host must also check
/// that the action addresses this specific resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delegation {
    pub issuer: String,
    pub delegate: String,
    /// Verified address, with the action signer's original casing.
    pub person: String,
    /// The signed did:pkh identifier binding network, chain and account.
    pub subject_did: String,
    pub environment: String,
    pub resource: String,
    pub id: String,
    pub issued_at: i64,
    pub expires_at: i64,
}

impl Delegation {
    /// The resource is a whole document or one workflow in it. An action that
    /// names a workflow must name the same one.
    pub fn covers(&self, document_id: &str, workflow_id: Option<&str>) -> bool {
        let Some(rest) = self.resource.strip_prefix(document_id) else {
            return false;
        };
        rest.is_empty()
            || rest.strip_prefix("/workflow:").is_some_and(|id| {
                !id.is_empty() && !id.contains('/') && workflow_id.is_none_or(|target| target == id)
            })
    }
}

#[derive(Deserialize, Serialize)]
struct Scope {
    ops: Vec<String>,
    res: String,
}

#[derive(Deserialize, Serialize)]
struct Statement {
    iss: String,
    aud: String,
    sub: String,
    env: String,
    scp: Scope,
    jti: String,
    prf: Value,
}

impl AppKey {
    /// Create an offline-verifiable, resource-specific workflow delegation
    /// from a current Renown credential. Confirm revocation status first.
    pub fn delegate(
        &self,
        credential: &Value,
        delegate: &str,
        environment: &str,
        resource: &str,
        now_seconds: i64,
        lifetime_seconds: u64,
    ) -> Result<String> {
        let proof = verify_credential(credential, now_seconds)?;
        if proof.app_key != self.did() || resource.is_empty() {
            return Err(IdentityError::Delegation);
        }
        verifying_key(delegate)?;
        verifying_key(environment)?;
        let statement = Statement {
            iss: self.did().into(),
            aud: delegate.into(),
            sub: credential["issuer"]["id"]
                .as_str()
                .ok_or(IdentityError::Proof)?
                .into(),
            env: environment.into(),
            scp: Scope {
                ops: vec![OPERATION.into()],
                res: resource.into(),
            },
            jti: Uuid::new_v4().to_string(),
            prf: credential.clone(),
        };
        sign_jws(self, TYPE, statement, now_seconds, lifetime_seconds)
    }
}

/// Use as the signed previous-state-hash field of the v2 outer action.
pub fn delegation_binding(statement: &str) -> String {
    format!(
        "{BINDING}{}",
        URL_SAFE_NO_PAD.encode(Sha256::digest(statement))
    )
}

/// Check the statement against the actual delegate, person, operation and
/// signing instant. The caller separately verifies the v2 action signature.
pub fn verify_delegation(
    statement: &str,
    signer: &Claims,
    action_type: &str,
    signed_at: i64,
    mutation_environment: Option<&str>,
) -> Result<Delegation> {
    let jwt = verify_jws::<Statement>(statement, TYPE)?;
    let issued_at = jwt.issued_at.ok_or(IdentityError::Time)?.timestamp();
    let expires_at = jwt.expiration.ok_or(IdentityError::Time)?.timestamp();
    if signed_at < issued_at.saturating_sub(TOLERANCE_SECONDS)
        || signed_at >= expires_at
        || expires_at <= issued_at
        || jwt.not_before.is_some_and(|t| signed_at < t.timestamp())
    {
        return Err(IdentityError::Time);
    }
    let statement = jwt.custom;
    if statement.aud != signer.app_key
        || statement.scp.ops.is_empty()
        || !statement.scp.ops.iter().all(|op| op == OPERATION)
        || statement.scp.res.is_empty()
        || statement.jti.is_empty()
        || action_type != OPERATION
        || mutation_environment.is_some_and(|env| env != statement.env)
        || statement.prf["issuer"]["id"] != statement.sub
    {
        return Err(IdentityError::Delegation);
    }
    verifying_key(&statement.aud)?;
    verifying_key(&statement.env)?;
    let proof = verify_issued_credential(&statement.prf)?;
    if proof.app_key != statement.iss
        || !proof.address.eq_ignore_ascii_case(&signer.address)
        || proof.chain_id != signer.chain_id
        || proof.network_id != signer.network_id
    {
        return Err(IdentityError::Proof);
    }
    Ok(Delegation {
        issuer: statement.iss,
        delegate: statement.aud,
        person: signer.address.clone(),
        subject_did: statement.sub,
        environment: statement.env,
        resource: statement.scp.res,
        id: statement.jti,
        issued_at,
        expires_at,
    })
}

fn tuple(value: &Value) -> Result<[&str; 5]> {
    if let Some(joined) = value.as_str() {
        joined
            .splitn(6, ", ")
            .collect::<Vec<_>>()
            .try_into()
            .map_err(|_| IdentityError::Delegation)
    } else {
        <[&str; 5]>::deserialize(value).map_err(|_| IdentityError::Delegation)
    }
}

/// The tag of an entry that holds a statement, whatever else is wrong with it.
fn is_statement(entry: &Value) -> bool {
    let tag = match entry {
        Value::String(joined) => joined.split(", ").next(),
        other => other[0].as_str(),
    };
    tag == Some(TAG)
}

/// The signing tuple is the last entry. Any other entry with the delegation
/// tag, or a tuple that names a statement, makes the action a delegated one.
/// The number of entries says nothing, because clients sign actions again.
fn carried(action: &Value) -> Result<([&str; 5], Option<[&str; 5]>)> {
    let (last, earlier) = action["context"]["signer"]["signatures"]
        .as_array()
        .and_then(|list| list.split_last())
        .ok_or(IdentityError::Delegation)?;
    let signed = tuple(last)?;
    let mut statements = earlier.iter().filter(|entry| is_statement(entry));
    match (statements.next(), statements.next()) {
        (None, _) if !is_statement(last) && !signed[3].starts_with(BINDING) => Ok((signed, None)),
        (Some(entry), None) => Ok((signed, Some(tuple(entry)?))),
        _ => Err(IdentityError::Delegation),
    }
}

/// The key of an action that carries no part of a delegation.
pub(crate) fn ordinary_key(action: &Value) -> Result<&str> {
    match carried(action)? {
        (signed, None) => Ok(signed[1]),
        _ => Err(IdentityError::Delegation),
    }
}

/// Call after the outer action signature has been verified. `None` as the
/// environment is for replicated loads only. A direct mutation must supply
/// the host's DID. `Ok(None)` requires ordinary signer authorization instead.
pub fn verify_delegated_action(
    action: &Value,
    mutation_environment: Option<&str>,
) -> Result<Option<Delegation>> {
    let (signed, Some(entry)) = carried(action)? else {
        return Ok(None);
    };
    let signer = Claims::from_action(action)?;
    if !entry[2].is_empty()
        || !entry[4].is_empty()
        || entry[3].len() > MAX_JWS_BYTES
        || signed[1] != signer.app_key
        || signed[3] != delegation_binding(entry[3])
    {
        return Err(IdentityError::Delegation);
    }
    let signed_at = signed[0].parse().map_err(|_| IdentityError::Time)?;
    let op = action["type"].as_str().ok_or(IdentityError::Delegation)?;
    let delegation = verify_delegation(entry[3], &signer, op, signed_at, mutation_environment)?;
    if entry[1] != delegation.issuer {
        return Err(IdentityError::Delegation);
    }
    Ok(Some(delegation))
}
