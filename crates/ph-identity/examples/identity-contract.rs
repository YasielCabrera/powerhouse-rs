//! Offline two-way Renown interoperability driver. Reads no local credentials.
use ph_identity::{
    AppKey, Credentials, IdentityError, TokenRules, verify_bearer, verify_delegated_action,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::io::{self, Write};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Challenge {
    now: i64,
    bearer: String,
    undated: String,
    credential: Value,
    rust_credential: Value,
    action: Value,
    transported: Value,
    environment: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = AppKey::generate();
    println!("{}", json!({ "did": key.did(), "jwk": key.public_jwk() }));
    io::stdout().flush()?;
    let case: Challenge = serde_json::from_reader(io::stdin().lock())?;
    let registry = Credentials::default();
    let granted = registry.grant_credential(&case.credential, case.now)?;
    let caller = registry.authenticate(&case.bearer, case.now, &TokenRules::audience("reactor"))?;
    assert!(caller.same_binding(&granted));
    // TypeScript accepts a token without an end time, and this port does not.
    assert!(matches!(
        verify_bearer(&case.undated, case.now, &TokenRules::default()),
        Err(IdentityError::Unlimited)
    ));
    assert!(registry.revoke(&granted)?);
    assert!(
        registry
            .authenticate(&case.bearer, case.now, &TokenRules::audience("reactor"))
            .is_err()
    );
    let verified = verify_delegated_action(&case.action, Some(&case.environment))?.unwrap();
    assert_eq!(verified.issuer, caller.app_key);
    assert_eq!(
        Some(verified.clone()),
        verify_delegated_action(&case.transported, None)?
    );
    let token = key.bearer(
        &caller.address,
        &caller.network_id,
        caller.chain_id,
        case.now,
        300,
        Some("reactor"),
    )?;
    let statement = key.delegate(
        &case.rust_credential,
        &verified.delegate,
        &verified.environment,
        &verified.resource,
        case.now,
        3600,
    )?;
    println!("{}", json!({ "token": token, "statement": statement }));
    Ok(())
}
