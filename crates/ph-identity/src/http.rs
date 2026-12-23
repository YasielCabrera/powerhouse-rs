//! Async Renown authority adapter for native hosts. The endpoint is configured
//! by the operator and never taken from a bearer or document.
use crate::{
    Claims, IdentityError, RenownSource, Result, TokenRules, renown::active_credential,
    switchboard_credentials_query, verify_bearer, verify_issued_response,
};
use reqwest::{Client, Response, StatusCode, Url, redirect::Policy};
use serde_json::Value;
use std::time::Duration;

const MAX_BODY_BYTES: usize = 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(5);

/// Why there is no active credential now.
pub(crate) struct Refusal {
    pub error: IdentityError,
    /// The authority itself said so. Otherwise it gave no usable answer.
    pub decided: bool,
}
impl From<IdentityError> for Refusal {
    fn from(error: IdentityError) -> Self {
        let decided = matches!(error, IdentityError::NotAdmitted | IdentityError::Time);
        Self { error, decided }
    }
}

fn is_local(endpoint: &Url) -> bool {
    matches!(
        endpoint.host_str(),
        Some("localhost" | "127.0.0.1" | "[::1]")
    )
}
/// An address that an operator or user chose, without any secret in it.
pub(crate) fn endpoint(address: &str) -> Result<Url> {
    let endpoint = Url::parse(address).map_err(|_| IdentityError::Endpoint)?;
    if !(endpoint.scheme() == "https" || (endpoint.scheme() == "http" && is_local(&endpoint)))
        || endpoint.host().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err(IdentityError::Endpoint);
    }
    Ok(endpoint)
}
pub(crate) fn client(endpoint: &Url) -> Result<Client> {
    let mut client = Client::builder().redirect(Policy::none()).timeout(TIMEOUT);
    if is_local(endpoint) {
        // A proxy cannot reach a service on this computer.
        client = client.no_proxy();
    }
    client.build().map_err(|_| IdentityError::Unavailable)
}

#[derive(Clone)]
pub struct RenownClient {
    client: Client,
    endpoint: Url,
    source: RenownSource,
}

impl RenownClient {
    /// Use the supplied Renown origin's `/api/auth/credential` endpoint.
    pub fn rest(origin: &str) -> Result<Self> {
        Self::new(RenownSource::Rest, origin)
    }

    /// Use the supplied endpoint of the Renown read-model subgraph.
    pub fn switchboard(endpoint: &str) -> Result<Self> {
        Self::new(RenownSource::Switchboard, endpoint)
    }

    fn new(source: RenownSource, address: &str) -> Result<Self> {
        let mut endpoint = endpoint(address)?;
        if source == RenownSource::Rest {
            endpoint.set_path("/api/auth/credential");
        }
        Ok(Self {
            client: client(&endpoint)?,
            endpoint,
            source,
        })
    }

    /// What this client asks, without a secret.
    pub(crate) fn endpoint(&self) -> &str {
        self.endpoint.as_str()
    }

    async fn request(&self, claims: &Claims, issued: bool) -> Result<(StatusCode, Value)> {
        let request = match self.source {
            RenownSource::Rest => {
                crate::renown::renown_account(claims)?;
                let mut url = self.endpoint.clone();
                url.query_pairs_mut()
                    .append_pair("address", &claims.address)
                    .append_pair("chainId", &claims.chain_id.to_string())
                    .append_pair("connectId", &claims.app_key)
                    .append_pair("appId", &claims.app_key);
                self.client.get(url)
            }
            RenownSource::Switchboard => self
                .client
                .post(self.endpoint.clone())
                .json(&switchboard_credentials_query(claims, issued)?),
        };
        let response = request
            .send()
            .await
            .map_err(|_| IdentityError::Unavailable)?;
        let status = response.status();
        let missing = self.source == RenownSource::Rest && status == StatusCode::NOT_FOUND;
        if missing && issued {
            return Err(IdentityError::NotAdmitted);
        }
        if !status.is_success() && !missing {
            return Err(IdentityError::Unavailable);
        }
        Ok((status, read_json(response).await?))
    }

    /// The active credential of a binding, and the claims that it admits.
    pub(crate) async fn check(
        &self,
        claims: &Claims,
        now_seconds: i64,
    ) -> Result<(Claims, Value), Refusal> {
        if claims
            .expires_at
            .is_some_and(|expiry| expiry <= now_seconds)
        {
            return Err(IdentityError::Time.into());
        }
        let (status, body) = self.request(claims, false).await?;
        // Renown's REST endpoint has no other answer for a credential that
        // expired, was revoked or never existed. The caller can ask again,
        // because the credential of a login can still arrive. The page of a
        // proxy is no JSON object and decides nothing.
        let none =
            self.source == RenownSource::Rest && body.is_object() && body["credential"].is_null();
        let active = match status {
            StatusCode::NOT_FOUND => Err(IdentityError::Unavailable),
            _ => active_credential(self.source, claims, &body, now_seconds),
        };
        active.map_err(|error| {
            let refusal = Refusal::from(error);
            Refusal {
                decided: refusal.decided || none,
                ..refusal
            }
        })
    }

    /// Verify the signed bearer locally, then confirm the account grant with
    /// Renown. Only public binding parameters are sent to the authority.
    pub async fn authenticate(
        &self,
        authorization: &str,
        now_seconds: i64,
        rules: &TokenRules,
    ) -> Result<Claims> {
        let candidate = verify_bearer(authorization, now_seconds, rules)?;
        self.recheck(&candidate, now_seconds).await
    }

    /// Refresh authorization for a subscriber. An outage, malformed response,
    /// absent proof, revoked grant or expired bearer all withhold access.
    pub async fn recheck(&self, claims: &Claims, now_seconds: i64) -> Result<Claims> {
        match self.check(claims, now_seconds).await {
            Ok((accepted, _)) => Ok(accepted),
            Err(refusal) => Err(refusal.error),
        }
    }

    /// Check a previously v2-verified ordinary action against historical
    /// wallet proofs. Do not use this method to admit a transport session.
    pub async fn authorize_issued_action(&self, action: &Value) -> Result<Claims> {
        let candidate = Claims::ordinary(action)?;
        let (_, body) = self.request(&candidate, true).await?;
        verify_issued_response(self.source, &candidate, &body)
    }
}

pub(crate) async fn read_json(mut response: Response) -> Result<Value> {
    if response
        .content_length()
        .is_some_and(|size| size > MAX_BODY_BYTES as u64)
    {
        return Err(IdentityError::Unavailable);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| IdentityError::Unavailable)?
    {
        if chunk.len() > MAX_BODY_BYTES - bytes.len() {
            return Err(IdentityError::Unavailable);
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| IdentityError::Unavailable)
}
