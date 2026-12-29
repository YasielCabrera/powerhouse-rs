//! Async Renown authority adapter for native hosts. The endpoint is configured
//! by the operator and never taken from a bearer or document.
use crate::{
    Claims, IdentityError, RenownSource, Result, TokenRules, bearer::check_bearer,
    renown::active_credential, switchboard_credentials_query, verify_issued_response,
};
use ph_http::{Client, Options, Request, Response, StatusCode, Url};
use ph_rt::time::{Instant, sleep};
use serde_json::Value;
use std::{fmt::Display, sync::Arc, time::Duration};

const MAX_BODY_BYTES: usize = 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(5);
/// The time before the second try after a connection that failed.
const PAUSE: Duration = Duration::from_millis(250);

/// Why there is no active credential now.
pub(crate) struct Refusal {
    pub error: IdentityError,
    /// The authority itself said so. Otherwise it gave no usable answer.
    pub decided: bool,
}
impl From<IdentityError> for Refusal {
    fn from(error: IdentityError) -> Self {
        let decided = matches!(
            error,
            IdentityError::NotAdmitted | IdentityError::Time | IdentityError::Missing
        );
        Self { error, decided }
    }
}

/// Tell the operator why nobody can check a credential. The reason names the
/// service at most, and no account.
fn unanswered(reason: impl Display) -> IdentityError {
    tracing::warn!("the Renown service gives no usable answer: {reason}");
    IdentityError::Unavailable
}
/// An error with its causes.
fn full(error: ph_http::Error) -> String {
    let mut text = error.to_string();
    let mut cause = std::error::Error::source(&error);
    while let Some(error) = cause {
        text = format!("{text}: {error}");
        cause = error.source();
    }
    text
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
pub(crate) fn client(endpoint: &Url) -> Result<Arc<dyn Client>> {
    let options = Options {
        // A proxy cannot reach a service on this computer.
        direct: is_local(endpoint),
        ..Options::within(TIMEOUT)
    };
    ph_http::open(options).map_err(|_| IdentityError::Unavailable)
}

#[derive(Clone)]
pub struct RenownClient {
    client: Arc<dyn Client>,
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

    fn question(&self, claims: &Claims, issued: bool) -> Result<Request> {
        Ok(match self.source {
            RenownSource::Rest => {
                crate::renown::renown_account(claims)?;
                let mut url = self.endpoint.clone();
                url.query_pairs_mut()
                    .append_pair("address", &claims.address)
                    .append_pair("chainId", &claims.chain_id.to_string())
                    .append_pair("connectId", &claims.app_key)
                    .append_pair("appId", &claims.app_key);
                Request::get(url)
            }
            RenownSource::Switchboard => Request::post(self.endpoint.clone())
                .json(&switchboard_credentials_query(claims, issued)?)
                .map_err(|_| IdentityError::Unavailable)?,
        })
    }

    /// Ask, and once more if the connection failed at once. Both together have
    /// the time of one.
    async fn send(&self, claims: &Claims, issued: bool) -> Result<Response> {
        let began = Instant::now();
        let mut answer = self.client.send(self.question(claims, issued)?).await;
        if let Err(ph_http::Error::Unreachable(..) | ph_http::Error::Network(..)) = answer {
            let left = TIMEOUT.saturating_sub(began.elapsed() + PAUSE);
            if !left.is_zero() {
                sleep(PAUSE).await;
                let mut request = self.question(claims, issued)?;
                request.timeout = Some(left);
                answer = self.client.send(request).await;
            }
        }
        answer.map_err(|error| unanswered(full(error)))
    }

    async fn request(&self, claims: &Claims, issued: bool) -> Result<(StatusCode, Value)> {
        let response = self.send(claims, issued).await?;
        let status = response.status;
        let missing = self.source == RenownSource::Rest && status == StatusCode::NOT_FOUND;
        if !status.is_success() && !missing {
            return Err(unanswered(format_args!("it answered with {status}")));
        }
        let body = response.json(MAX_BODY_BYTES).await;
        let body: Value = body.map_err(|error| unanswered(full(error)))?;
        // The page of a proxy is no JSON object and decides nothing.
        if missing && issued && body.is_object() {
            return Err(IdentityError::NotAdmitted);
        }
        Ok((status, body))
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
        active.map_err(|error| match error {
            IdentityError::Unavailable if none => IdentityError::Missing.into(),
            IdentityError::Unavailable => unanswered("its answer is not about credentials").into(),
            error => error.into(),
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
        let bearer = check_bearer(authorization, now_seconds, rules)?;
        let accepted = self.recheck(&bearer.claims, now_seconds).await?;
        bearer.admitted(now_seconds);
        Ok(accepted)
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

pub(crate) async fn read_json(response: Response) -> Result<Value> {
    let body = response.json(MAX_BODY_BYTES).await;
    body.map_err(|_| IdentityError::Unavailable)
}
