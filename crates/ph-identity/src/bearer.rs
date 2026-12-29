use crate::{
    AppKey, IdentityError, Result,
    key::verifying_key,
    signed::{Name, name, signed},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::DateTime;
use jwt_compact::{AlgorithmExt, Claims as JwtClaims, Header, UntrustedToken, alg::Es256};
use ph_policy::Subject;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

const VC_CONTEXT: &str = "https://www.w3.org/2018/credentials/v1";
const VC_TYPE: &str = "VerifiableCredential";
const JWT_TYPE: &str = "JWT";
pub(crate) const MAX_JWS_BYTES: usize = 16 * 1024;

/// Extract a GraphQL WebSocket connection_init Authorization value. An absent
/// identity stays anonymous. Conflicting or non-string values are malformed.
pub fn websocket_authorization(params: &serde_json::Value) -> Result<Option<&str>> {
    if params.is_null() {
        return Ok(None);
    }
    let mut headers = params
        .as_object()
        .ok_or(IdentityError::Carrier)?
        .iter()
        .filter(|(k, _)| k.eq_ignore_ascii_case("authorization"));
    let Some((_, header)) = headers.next() else {
        return Ok(None);
    };
    if headers.next().is_some() {
        return Err(IdentityError::Carrier);
    }
    header.as_str().map(Some).ok_or(IdentityError::Carrier)
}

/// Claims signed by the app key. Possession of this key alone does not prove
/// control of the named account. Use `Credentials::authenticate` at ingress.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Claims {
    pub address: String,
    pub chain_id: u64,
    pub network_id: String,
    pub app_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
}

/// The address of an application key without an account. It follows from the
/// key, so it changes with the key, and no wallet can have it.
pub fn device_address(app_key: &str) -> String {
    let digest = Sha256::digest(app_key.as_bytes());
    format!("0x{}", hex::encode(&digest[..20]))
}

impl Claims {
    /// Whether the key signs without an account. Nobody can have a credential
    /// for such an address, so there is nothing to ask.
    pub fn is_device(&self) -> bool {
        let own = device_address(&self.app_key);
        self.address.eq_ignore_ascii_case(&own)
    }
    pub fn subject(&self) -> Subject {
        Subject {
            address: Some(self.address.clone()),
            key: Some(self.app_key.clone()),
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        self.account().validate()?;
        verifying_key(&self.app_key)?;
        Ok(())
    }

    pub(crate) fn account(&self) -> Account {
        Account {
            address: self.address.clone(),
            chain_id: self.chain_id,
            network_id: self.network_id.clone(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Account {
    pub address: String,
    pub chain_id: u64,
    pub network_id: String,
}

impl Account {
    fn validate(&self) -> Result<()> {
        if self.address.is_empty()
            || self.address.len() > 512
            || !self.address.bytes().all(|b| b.is_ascii_graphic())
            || self.network_id.is_empty()
            || self.network_id.len() > 128
            || !self.network_id.bytes().all(|b| b.is_ascii_graphic())
            || self.chain_id == 0
            || self.chain_id > (1 << 53) - 1
        {
            return Err(IdentityError::Subject);
        }
        Ok(())
    }
}

#[derive(Deserialize, Serialize)]
struct Carrier {
    iss: String,
    sub: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    aud: Option<String>,
    vc: Credential,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Credential {
    #[serde(rename = "@context")]
    context: Vec<String>,
    #[serde(rename = "type")]
    types: Vec<String>,
    credential_subject: Account,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Protected {
    alg: String,
    typ: String,
}

#[derive(Deserialize)]
struct Issuer {
    iss: String,
}

/// The parts of a token with a header that we accept. Nothing proves them yet.
fn parse_jws<'a>(token: &'a str, expected_type: &str) -> Result<UntrustedToken<'a>> {
    if token.len() > MAX_JWS_BYTES
        || !token
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(IdentityError::Carrier);
    }
    let (header, _) = token.split_once('.').ok_or(IdentityError::Carrier)?;
    let bytes = URL_SAFE_NO_PAD
        .decode(header)
        .map_err(|_| IdentityError::Carrier)?;
    let protected: Protected =
        serde_json::from_slice(&bytes).map_err(|_| IdentityError::Carrier)?;
    if protected.typ != expected_type || protected.alg != "ES256" {
        return Err(IdentityError::Carrier);
    }
    UntrustedToken::new(token).map_err(|_| IdentityError::Carrier)
}

/// The untrusted issuer selects only a local public key. No URI or issuer
/// supplied by a request can cause an outgoing network call.
pub(crate) fn verify_jws<T: DeserializeOwned>(
    token: &str,
    expected_type: &str,
) -> Result<JwtClaims<T>> {
    let token = parse_jws(token, expected_type)?;
    let issuer = token
        .deserialize_claims_unchecked::<Issuer>()
        .map_err(|_| IdentityError::Carrier)?;
    let key = verifying_key(&issuer.custom.iss)?;
    let signed = Es256
        .validator::<T>(&key)
        .validate(&token)
        .map_err(|_| IdentityError::Signature)?;
    Ok(signed.into_parts().1)
}

pub(crate) fn sign_jws<T: Serialize>(
    key: &AppKey,
    typ: &str,
    fields: T,
    now: i64,
    lifetime: u64,
) -> Result<String> {
    let exp = now
        .checked_add_unsigned(lifetime)
        .filter(|end| *end > now)
        .ok_or(IdentityError::Time)?;
    let mut claims = JwtClaims::new(fields);
    claims.expiration = Some(DateTime::from_timestamp(exp, 0).ok_or(IdentityError::Time)?);
    claims.issued_at = Some(DateTime::from_timestamp(now, 0).ok_or(IdentityError::Time)?);
    let token = Es256
        .token(
            &Header::empty().with_token_type(typ),
            &claims,
            &key.signing_key(),
        )
        .map_err(|_| IdentityError::Carrier)?;
    (token.len() <= MAX_JWS_BYTES)
        .then_some(token)
        .ok_or(IdentityError::Carrier)
}

impl AppKey {
    /// Produce the complete HTTP Authorization header used by Renown clients.
    pub fn bearer(
        &self,
        address: &str,
        network_id: &str,
        chain_id: u64,
        now_seconds: i64,
        lifetime_seconds: u64,
        audience: Option<&str>,
    ) -> Result<String> {
        let account = Account {
            address: address.into(),
            network_id: network_id.into(),
            chain_id,
        };
        account.validate()?;
        if audience.is_some_and(str::is_empty) {
            return Err(IdentityError::Audience);
        }
        let fields = Carrier {
            iss: self.did().into(),
            sub: self.did().into(),
            aud: audience.map(str::to_owned),
            vc: Credential {
                context: vec![VC_CONTEXT.into()],
                types: vec![VC_TYPE.into()],
                credential_subject: account,
            },
        };
        let token = sign_jws(self, JWT_TYPE, fields, now_seconds, lifetime_seconds)?;
        Ok(format!("Bearer {token}"))
    }
}

/// The clock of a client can be this far ahead of the clock of the server. It
/// never moves the end of a token.
const CLOCK_SKEW_SECONDS: i64 = 300;
/// The routes below the address of a server that clients name as the audience.
const ROUTES: [&str; 4] = ["graphql", "attachments", "mcp", "d"];

/// Which tokens a server accepts. A token always needs an end time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TokenRules {
    /// A token must name exactly this audience.
    pub audience: Option<String>,
    /// The public address of the server, with its mount path. Without an
    /// `audience`, a token can name this address, the address of one of the
    /// server's routes, or no audience.
    pub address: Option<String>,
    /// The longest time from now to the end of a token.
    pub max_seconds: u32,
}
impl TokenRules {
    /// The longest token that the TypeScript CLI and the Renown session hook
    /// create without an option of the user.
    pub const DEFAULT_MAX_SECONDS: u32 = 7 * 24 * 60 * 60;

    pub fn audience(audience: impl Into<String>) -> Self {
        Self {
            audience: Some(audience.into()),
            ..Default::default()
        }
    }
    fn check_audience(&self, named: Option<&str>) -> Result<()> {
        let accepted = match (&self.audience, named) {
            (Some(own), named) => !own.is_empty() && named == Some(own),
            (None, None) => true,
            // Without an address, the server cannot know whether it is meant.
            (None, Some(named)) => self.address.as_deref().is_some_and(|own| {
                let own = own.trim_end_matches('/');
                named.strip_prefix(own).is_some_and(|rest| {
                    let mut parts = rest.split('/');
                    parts.next() == Some("")
                        && parts
                            .next()
                            .is_none_or(|route| route.is_empty() || ROUTES.contains(&route))
                })
            }),
        };
        accepted.then_some(()).ok_or(IdentityError::Audience)
    }
}
impl Default for TokenRules {
    fn default() -> Self {
        Self {
            audience: None,
            address: None,
            max_seconds: Self::DEFAULT_MAX_SECONDS,
        }
    }
}

/// Verify the Renown VC-JWT header, signature, clock bounds and app DID.
/// This authenticates the carrier only. The VC subject is still a claim.
pub fn verify_bearer(authorization: &str, now_seconds: i64, rules: &TokenRules) -> Result<Claims> {
    Ok(check_bearer(authorization, now_seconds, rules)?.claims)
}

/// A token that is right. Its account can still have no access.
pub(crate) struct Bearer {
    pub(crate) claims: Claims,
    /// Its name and its end, if its signature was checked now.
    new: Option<(Name, i64)>,
}
impl Bearer {
    /// The account has access, so its next request needs no check of the
    /// signature. Only these tokens are remembered, so that a client without
    /// access cannot push out the others.
    pub(crate) fn admitted(self, now_seconds: i64) -> Claims {
        if let Some((name, end)) = self.new {
            signed().add(name, end, now_seconds);
        }
        self.claims
    }
}

/// Like [`verify_bearer`]. The signature of an admitted token is checked once,
/// and the rest each time.
pub(crate) fn check_bearer(
    authorization: &str,
    now_seconds: i64,
    rules: &TokenRules,
) -> Result<Bearer> {
    let (scheme, token) = authorization
        .split_once(' ')
        .ok_or(IdentityError::Carrier)?;
    if !scheme.eq_ignore_ascii_case("Bearer") {
        return Err(IdentityError::Carrier);
    }
    let name = name(token);
    let known = signed().has(&name, now_seconds);
    let claims = match known {
        true => parse_jws(token, JWT_TYPE)?
            .deserialize_claims_unchecked::<Carrier>()
            .map_err(|_| IdentityError::Carrier)?,
        false => verify_jws(token, JWT_TYPE)?,
    };
    let end = claims
        .expiration
        .ok_or(IdentityError::Unlimited)?
        .timestamp();
    let started = [claims.issued_at, claims.not_before]
        .into_iter()
        .flatten()
        .all(|start| start.timestamp() <= now_seconds.saturating_add(CLOCK_SKEW_SECONDS));
    if now_seconds >= end || !started {
        return Err(IdentityError::Time);
    }
    // The pinned SDK leaves out the time of issue, so count from now.
    let longest = i64::from(rules.max_seconds) + CLOCK_SKEW_SECONDS;
    if end.saturating_sub(now_seconds) > longest {
        return Err(IdentityError::TooLong(rules.max_seconds));
    }
    let carrier = claims.custom;
    rules.check_audience(carrier.aud.as_deref())?;
    if carrier.sub != carrier.iss
        || carrier.vc.context != [VC_CONTEXT]
        || carrier.vc.types != [VC_TYPE]
    {
        return Err(IdentityError::Subject);
    }
    let account = carrier.vc.credential_subject;
    account.validate()?;
    Ok(Bearer {
        claims: Claims {
            address: account.address,
            chain_id: account.chain_id,
            network_id: account.network_id,
            app_key: carrier.iss,
            expires_at: Some(end),
        },
        new: (!known).then_some((name, end)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Credentials;

    #[test]
    fn only_the_signature_of_a_known_token_is_not_checked_again() {
        const NOW: i64 = 1_800_000_000;
        let rules = TokenRules::audience("host");
        let bearer = |key: &AppKey| {
            let header = key.bearer("0x1", "eip155", 1, NOW, 60, Some("host"));
            header.unwrap()
        };
        let token = |header: &str| header.trim_start_matches("Bearer ").to_owned();
        let header = bearer(&AppKey::generate());
        assert!(!signed().has(&name(&token(&header)), NOW));
        let accounts = Credentials::default();
        let refused = accounts.authenticate(&header, NOW, &rules);
        assert!(matches!(refused, Err(IdentityError::NotAdmitted)));
        assert!(!signed().has(&name(&token(&header)), NOW));
        let claims = verify_bearer(&header, NOW, &rules).unwrap();
        accounts.grant(&claims, None).unwrap();
        accounts.authenticate(&header, NOW, &rules).unwrap();
        assert!(signed().has(&name(&token(&header)), NOW));
        assert_eq!(verify_bearer(&header, NOW, &rules).unwrap(), claims);
        let refused = |now, rules| verify_bearer(&header, now, rules).unwrap_err();
        assert!(matches!(refused(NOW + 60, &rules), IdentityError::Time));
        let other = TokenRules::audience("other");
        assert!(matches!(refused(NOW, &other), IdentityError::Audience));

        // Each byte belongs to the name, also those of the signature.
        let place = header.len() - 10;
        let byte = if header.as_bytes()[place] == b'A' {
            "B"
        } else {
            "A"
        };
        let mut changed = header.clone();
        changed.replace_range(place..=place, byte);
        for _ in 0..2 {
            let answer = verify_bearer(&changed, NOW, &rules);
            assert!(matches!(answer, Err(IdentityError::Signature)));
        }
        // The memory answers in place of the check.
        signed().add(name(&token(&changed)), NOW + 60, NOW);
        assert!(verify_bearer(&changed, NOW, &rules).is_ok());
    }
}
