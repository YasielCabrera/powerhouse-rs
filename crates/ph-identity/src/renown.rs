//! Transport-independent Renown read-model requests and proof verification.
//! The caller supplies responses from its configured, trusted endpoint only.
use crate::{Claims, IdentityError, Result, verify_credential, verify_issued_credential};
use chrono::DateTime;
use serde_json::{Value, json};

const CREDENTIALS_QUERY: &str = r#"
query RenownCredentials($input: RenownCredentialsInput!) {
  renownCredentials(input: $input) {
    documentId credentialId context type issuerId issuerEthereumAddress
    issuanceDate expirationDate credentialSubjectId credentialSubjectApp
    credentialStatusId credentialStatusType credentialSchemaId credentialSchemaType
    proofVerificationMethod proofEthereumAddress proofCreated proofPurpose
    proofType proofValue proofEip712Domain proofEip712PrimaryType revoked
  }
}"#;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenownSource {
    Rest,
    Switchboard,
}

pub(crate) fn renown_account(claims: &Claims) -> Result<()> {
    claims.validate()?;
    let address = claims
        .address
        .strip_prefix("0x")
        .ok_or(IdentityError::Subject)?;
    if claims.network_id != "eip155"
        || address.len() != 40
        || !address.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(IdentityError::Subject);
    }
    Ok(())
}

/// Request body for the Renown read-model endpoint. Use `include_revoked`
/// only for historical signer trust, never to admit a live session.
pub fn switchboard_credentials_query(claims: &Claims, include_revoked: bool) -> Result<Value> {
    renown_account(claims)?;
    let address = claims.address.to_ascii_lowercase();
    Ok(json!({
        "query": CREDENTIALS_QUERY,
        "variables": {"input":{
            "driveId": format!("renown-{address}"),
            "ethAddress": address,
            "did": claims.app_key,
            "includeRevoked": include_revoked
        }}
    }))
}

fn reshape(row: &Value) -> Result<Value> {
    let domain: Value = serde_json::from_str(
        row["proofEip712Domain"]
            .as_str()
            .ok_or(IdentityError::Proof)?,
    )
    .map_err(|_| IdentityError::Proof)?;
    if !domain.is_object() {
        return Err(IdentityError::Proof);
    }
    Ok(json!({
        "@context": row["context"],
        "type": row["type"],
        "id": row["credentialId"],
        "issuer": {
            "id": row["issuerId"], "ethereumAddress": row["issuerEthereumAddress"]
        },
        "credentialSubject": { "id": row["credentialSubjectId"], "app": row["credentialSubjectApp"] },
        "credentialSchema": { "id": row["credentialSchemaId"], "type": row["credentialSchemaType"] },
        "issuanceDate": row["issuanceDate"],
        "expirationDate": row["expirationDate"],
        "proof": {
            "type": row["proofType"],
            "created": row["proofCreated"],
            "verificationMethod": row["proofVerificationMethod"],
            "proofPurpose": row["proofPurpose"],
            "proofValue": row["proofValue"],
            "ethereumAddress": row["proofEthereumAddress"],
            "eip712": { "domain": domain, "primaryType":"VerifiableCredential" }
        }
    }))
}

fn matches_row(claims: &Claims, row: &Value) -> bool {
    row["credentialSubjectId"] == claims.app_key
        && row["issuerEthereumAddress"]
            .as_str()
            .is_some_and(|a| a.eq_ignore_ascii_case(&claims.address))
        && row["issuerId"].as_str().is_some_and(|did| {
            did.eq_ignore_ascii_case(&format!(
                "did:pkh:eip155:{}:{}",
                claims.chain_id, claims.address
            ))
        })
}

fn rows(body: &Value) -> Result<&[Value]> {
    if body
        .get("errors")
        .is_some_and(|errors| !errors.as_array().is_some_and(Vec::is_empty))
    {
        return Err(IdentityError::Unavailable);
    }
    body["data"]["renownCredentials"]
        .as_array()
        .map(Vec::as_slice)
        .ok_or(IdentityError::Unavailable)
}

fn rest_credential(body: &Value) -> Result<&Value> {
    body.get("credential")
        .ok_or(IdentityError::Unavailable)
        .and_then(|vc| {
            (!vc.is_null())
                .then_some(vc)
                .ok_or(IdentityError::NotAdmitted)
        })
}

/// Check a trusted authority response for a live bearer. Its authenticated
/// binding expires as soon as either the token or wallet proof expires.
pub fn verify_renown_response(
    source: RenownSource,
    claims: &Claims,
    body: &Value,
    now_seconds: i64,
) -> Result<Claims> {
    active_credential(source, claims, body, now_seconds).map(|(accepted, _)| accepted)
}

/// Like [`verify_renown_response`], with the credential that proves it.
pub(crate) fn active_credential(
    source: RenownSource,
    claims: &Claims,
    body: &Value,
    now_seconds: i64,
) -> Result<(Claims, Value)> {
    renown_account(claims)?;
    if claims.expires_at.is_some_and(|exp| exp <= now_seconds) {
        return Err(IdentityError::Time);
    }
    let proof = match source {
        RenownSource::Rest => rest_credential(body)?.clone(),
        RenownSource::Switchboard => {
            let parse_date = |value: &Value| DateTime::parse_from_rfc3339(value.as_str()?).ok();
            let latest = rows(body)?
                .iter()
                .filter(|row| row["revoked"] == false && matches_row(claims, row))
                .filter(|row| {
                    parse_date(&row["expirationDate"])
                        .is_some_and(|date| date.timestamp() > now_seconds)
                })
                .max_by_key(|row| parse_date(&row["issuanceDate"]))
                .ok_or(IdentityError::NotAdmitted)?;
            reshape(latest)?
        }
    };
    let credential = verify_credential(&proof, now_seconds)?;
    if !credential.same_binding(claims) {
        return Err(IdentityError::NotAdmitted);
    }
    let mut accepted = claims.clone();
    accepted.expires_at = claims
        .expires_at
        .into_iter()
        .chain(credential.expires_at)
        .min();
    Ok((accepted, proof))
}

/// Verify an original issuer signature when admitting an ordinary historical
/// action. A REST authority only serves active credentials. Switchboard also
/// answers for historical credentials, including expired and revoked proofs.
pub fn verify_issued_response(
    source: RenownSource,
    claims: &Claims,
    body: &Value,
) -> Result<Claims> {
    issued_credential(source, claims, body).map(|(found, _)| found)
}

/// Like [`verify_issued_response`], with the credential that proves it. A host
/// can keep it, and needs no answer for the same signer again.
pub fn issued_credential(
    source: RenownSource,
    claims: &Claims,
    body: &Value,
) -> Result<(Claims, Value)> {
    renown_account(claims)?;
    let check = |credential: Value| Ok((verify_issued_credential(&credential)?, credential));
    let (found, credential) = match source {
        RenownSource::Rest => check(rest_credential(body)?.clone())?,
        RenownSource::Switchboard => rows(body)?
            .iter()
            .filter(|row| matches_row(claims, row))
            .find_map(|row| reshape(row).and_then(check).ok())
            .ok_or(IdentityError::NotAdmitted)?,
    };
    found
        .same_binding(claims)
        .then_some((found, credential))
        .ok_or(IdentityError::NotAdmitted)
}
