//! Async Renown authority adapter for native hosts. The endpoint is configured
//! by the operator and never taken from a bearer or document.
use crate::{
    Claims, IdentityError, RenownSource, Result, TokenRules, switchboard_credentials_query,
    verify_bearer, verify_issued_response, verify_renown_response,
};
use reqwest::{Client, StatusCode, Url, redirect::Policy};
use serde_json::Value;
use std::time::Duration;

const MAX_BODY_BYTES: usize = 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(5);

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

    fn new(source: RenownSource, endpoint: &str) -> Result<Self> {
        let mut endpoint = Url::parse(endpoint).map_err(|_| IdentityError::Endpoint)?;
        let local = matches!(
            endpoint.host_str(),
            Some("localhost" | "127.0.0.1" | "[::1]")
        );
        if !(endpoint.scheme() == "https" || (endpoint.scheme() == "http" && local))
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(IdentityError::Endpoint);
        }
        if source == RenownSource::Rest {
            endpoint.set_path("/api/auth/credential");
        }
        let client = Client::builder()
            .redirect(Policy::none())
            .timeout(TIMEOUT)
            .build()
            .map_err(|_| IdentityError::Unavailable)?;
        Ok(Self {
            client,
            endpoint,
            source,
        })
    }

    async fn request(&self, claims: &Claims, issued: bool) -> Result<Value> {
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
        let mut response = request
            .send()
            .await
            .map_err(|_| IdentityError::Unavailable)?;
        // Renown's REST endpoint has no other answer for a credential that
        // expired, was revoked or never existed. A login asks again instead,
        // because its credential can still arrive.
        if issued && self.source == RenownSource::Rest && response.status() == StatusCode::NOT_FOUND
        {
            return Err(IdentityError::NotAdmitted);
        }
        if !response.status().is_success()
            || response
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
        if claims
            .expires_at
            .is_some_and(|expiry| expiry <= now_seconds)
        {
            return Err(IdentityError::Time);
        }
        let body = self.request(claims, false).await?;
        verify_renown_response(self.source, claims, &body, now_seconds)
    }

    /// Check a previously v2-verified ordinary action against historical
    /// wallet proofs. Do not use this method to admit a transport session.
    pub async fn authorize_issued_action(&self, action: &Value) -> Result<Claims> {
        let candidate = Claims::ordinary(action)?;
        let body = self.request(&candidate, true).await?;
        verify_issued_response(self.source, &candidate, &body)
    }
}
