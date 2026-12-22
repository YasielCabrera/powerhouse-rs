use crate::grants::can_administer;
use crate::{MAX_AUTH_GRANTS, validate_grant, validate_initial_grants};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PolicyError {
    #[error("Invalid grant \"{0}\": {1}")]
    InvalidGrant(String, String),
    #[error(
        "Grant \"{0}\" uses a group principal on a group document: a group's auth scope cannot reference other groups"
    )]
    GroupPrincipalNotAllowed(String),
    #[error(
        "Initial grants include no reachable grant permitting execute on the auth scope: a policy with no creator must always include one"
    )]
    MissingAdmin,
    #[error(
        "Change to grant \"{0}\" would leave no reachable grant permitting execute on the auth scope: a policy with no creator must always retain one"
    )]
    Lockout(String),
    #[error("Invalid action input: {{\n  \"{0}\": \"{1}\"\n}}")]
    InvalidInput(&'static str, &'static str),
    #[error(
        "Invalid auth policy version {1} for document {0}: INITIALIZE_AUTH requires an integer version >= 1"
    )]
    InvalidVersion(String, String),
    #[error(
        "Auth scope already initialized for document {0}: INITIALIZE_AUTH is valid only at auth revision zero"
    )]
    AlreadyInitialized(String),
    #[error("INITIALIZE_AUTH for document {0} must be signed by the document creator")]
    NotCreator(String),
    #[error("Grant not found in auth scope: {0}")]
    GrantNotFound(String),
    #[error("{0} is not permitted on the auth scope")]
    ActionNotAllowed(String),
    #[error(
        "Duplicating document {0} would not preserve its auth policy: the copy loses the policy version or its creator binding"
    )]
    NotPreserved(String),
}

impl PolicyError {
    pub(crate) fn grant_limit(id: &str) -> Self {
        Self::InvalidGrant(
            id.into(),
            format!("policy exceeds {MAX_AUTH_GRANTS} grants"),
        )
    }

    pub const fn name(&self) -> &'static str {
        match self {
            Self::InvalidGrant(..) => "InvalidGrantError",
            Self::GroupPrincipalNotAllowed(_) => "GroupPrincipalNotAllowedError",
            Self::MissingAdmin => "AuthAdministrationMissingError",
            Self::Lockout(_) => "AuthAdministrationLockoutError",
            Self::InvalidInput(..) => "InvalidActionInputError",
            Self::InvalidVersion(..) => "InvalidAuthVersionError",
            Self::AlreadyInitialized(_) => "AuthAlreadyInitializedError",
            Self::NotCreator(_) => "AuthInitializerNotCreatorError",
            Self::GrantNotFound(_) => "GrantNotFoundError",
            Self::ActionNotAllowed(_) => "AuthActionNotAllowedError",
            Self::NotPreserved(_) => "AuthPolicyNotPreservedError",
        }
    }
}

pub fn default_auth() -> Value {
    json!({"version":0,"grants":[]})
}

pub fn is_document_creator(jwk: &Value, signer_did: &str) -> bool {
    let Some(raw) = signer_did
        .strip_prefix("did:key:z")
        .filter(|s| s.len() <= 50)
    else {
        return false;
    };
    let mut bytes = [0_u8; 35];
    if bs58::decode(raw).onto(&mut bytes).ok() != Some(bytes.len())
        || !matches!(bytes, [0x80, 0x24, 0x02 | 0x03, ..])
    {
        return false;
    }
    let point = |field: &str| {
        let raw = jwk[field].as_str().filter(|s| s.len() == 43)?;
        let mut value = [0_u8; 32];
        let n = URL_SAFE_NO_PAD.decode_slice(raw, &mut value).ok()?;
        (n == 32).then_some(value)
    };
    match (point("x"), point("y")) {
        (Some(x), Some(y)) => bytes[3..] == x && (bytes[2] & 1) == (y[31] & 1),
        _ => false,
    }
}

fn js_string(value: Option<&Value>) -> String {
    match value {
        None => "undefined".into(),
        Some(Value::String(v)) => v.clone(),
        Some(Value::Array(values)) => values
            .iter()
            .map(|v| {
                if v.is_null() {
                    String::new()
                } else {
                    js_string(Some(v))
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        Some(Value::Object(_)) => "[object Object]".into(),
        Some(Value::Number(v)) => {
            serde_json_canonicalizer::to_string(v).unwrap_or_else(|_| v.to_string())
        }
        Some(value) => value.to_string(),
    }
}

fn version(document_id: &str, policy: &Value) -> Result<u64, PolicyError> {
    policy["version"]
        .as_f64()
        .filter(|&n| n >= 1. && n.fract() == 0. && n <= 9_007_199_254_740_991.)
        .map(|n| n as u64)
        .ok_or_else(|| {
            PolicyError::InvalidVersion(document_id.into(), js_string(policy.get("version")))
        })
}

fn grants(policy: &Value) -> Result<&Vec<Value>, PolicyError> {
    policy["grants"]
        .as_array()
        .ok_or(PolicyError::InvalidInput("grants", "must be an array"))
}

/// Apply an already authorized auth action. Keep grant failures as operation
/// errors, distinct from access denials recorded by the decision walk.
pub fn apply_auth(
    document_id: &str,
    document_type: &str,
    creator_jwk: &Value,
    auth: &Value,
    action: &Value,
) -> Result<Value, PolicyError> {
    let action_type = action["type"].as_str().unwrap_or_default();
    if matches!(action_type, "UNDO" | "REDO") {
        return Err(PolicyError::ActionNotAllowed(action_type.into()));
    }
    if !crate::AUTH_ACTION_TYPES.contains(&action_type) {
        return Ok(auth.clone());
    }
    let input = &action["input"];
    if !input.is_object() {
        return Err(PolicyError::InvalidInput("input", "must be an object"));
    }
    if action_type == "INITIALIZE_AUTH" {
        let version = version(document_id, input)?;
        if auth["version"].as_f64() != Some(0.0) {
            return Err(PolicyError::AlreadyInitialized(document_id.into()));
        }
        let grants = grants(input)?;
        let has_creator = ["kty", "x", "y"].iter().any(|&name| {
            creator_jwk
                .get(name)
                .is_some_and(|key| !key.is_null() && key != "")
        });
        let creator = if has_creator {
            Some(
                action["context"]["signer"]["app"]["key"]
                    .as_str()
                    .filter(|key| is_document_creator(creator_jwk, key))
                    .ok_or_else(|| PolicyError::NotCreator(document_id.into()))?,
            )
        } else {
            None
        };
        validate_initial_grants(grants, document_type, creator)?;
        let mut next = json!({"version":version,"grants":grants});
        if let Some(key) = creator {
            next["creator"] = Value::from(key);
        }
        return Ok(next);
    }
    let previous = grants(auth)?;
    let mut next = previous.clone();
    let id = if action_type == "SET_GRANT" {
        let grant = &input["grant"];
        validate_grant(grant, document_type)?;
        let id = grant["id"].as_str().unwrap_or_default();
        let mut replaced = false;
        for item in &mut next {
            if item["id"] == id {
                *item = grant.clone();
                replaced = true;
            }
        }
        if !replaced {
            if next.len() >= MAX_AUTH_GRANTS {
                return Err(PolicyError::grant_limit(id));
            }
            next.push(grant.clone());
        }
        id
    } else {
        let Some(idx) = next.iter().position(|g| g["id"] == input["id"]) else {
            return Err(PolicyError::GrantNotFound(js_string(input.get("id"))));
        };
        if action_type == "REMOVE_GRANT" {
            next.retain(|g| g["id"] != input["id"]);
        } else {
            let item = next.remove(idx);
            let dest = (input["index"].as_f64().unwrap_or_default() as usize).min(next.len());
            next.insert(dest, item);
        }
        input["id"].as_str().unwrap_or_default()
    };
    if auth["creator"].as_str().is_none() && can_administer(previous) && !can_administer(&next) {
        return Err(PolicyError::Lockout(id.into()));
    }
    let mut result = auth.clone();
    result["grants"] = Value::Array(next);
    Ok(result)
}

pub fn verify_duplicated_policy(
    document_id: &str,
    source: &Value,
    copy: &Value,
) -> Result<(), PolicyError> {
    if !source.is_null()
        && source["version"].as_f64() != Some(0.0)
        && (copy["version"].as_f64() != source["version"].as_f64()
            || copy.get("creator") != source.get("creator"))
    {
        return Err(PolicyError::NotPreserved(document_id.into()));
    }
    Ok(())
}

pub fn resolve_snapshot_auth(
    document_id: &str,
    document_type: &str,
    current: &Value,
    incoming: &Value,
) -> Result<Value, PolicyError> {
    let initial = default_auth();
    let current = if current.is_null() || current.as_object().is_some_and(|o| o.is_empty()) {
        &initial
    } else {
        current
    };
    if incoming.is_null()
        || incoming.get("version").is_none()
        || incoming["version"].as_f64() == Some(0.)
    {
        return Ok(current.clone());
    }
    if current["version"].as_f64() != Some(0.) {
        // A round trip through a JSON store can change 1 into 1.0 and reorder
        // object fields. Compare the same canonical JSON as a JS peer.
        let equivalent = current == incoming
            || matches!(
                (serde_json_canonicalizer::to_vec(current), serde_json_canonicalizer::to_vec(incoming)),
                (Ok(a), Ok(b)) if a == b
            );
        return if equivalent {
            Ok(current.clone())
        } else {
            Err(PolicyError::NotPreserved(document_id.into()))
        };
    }
    version(document_id, incoming)?;
    let creator = match incoming.get("creator") {
        None => None,
        Some(value) => Some(value.as_str().filter(|s| !s.is_empty()).ok_or(
            PolicyError::InvalidInput("creator", "must be a non-empty string"),
        )?),
    };
    validate_initial_grants(grants(incoming)?, document_type, creator)?;
    Ok(incoming.clone())
}
