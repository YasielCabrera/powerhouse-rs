//! Sign in through the console page of Renown. The user approves this app key
//! on a page in any browser, and this side only asks whether they finished.
use crate::{
    Claims, IdentityError, RenownClient,
    http::{client, endpoint, read_json},
};
use ph_http::{Client, Request, Url};
use ph_rt::time::{Duration, SystemTime, UNIX_EPOCH, sleep, timeout};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use thiserror::Error;

/// The public Renown service.
pub const RENOWN: &str = "https://www.renown.id";
/// How long the TypeScript SDK waits for a person.
pub const CONSOLE_LIMIT: Duration = Duration::from_secs(5 * 60);
/// The pace of the TypeScript SDK.
const POLL: Duration = Duration::from_millis(500);
/// How long the credential of a finished session can take to arrive.
const DELIVERY: Duration = Duration::from_secs(5);

#[derive(Debug, Error)]
pub enum ConsoleError {
    #[error("nobody finished the sign-in page within {0} seconds. Start the sign-in again")]
    TimedOut(u64),
    #[error(
        "the Renown service gave no usable answer within {0} seconds. Check its address and the network, and start the sign-in again"
    )]
    Silent(u64),
    #[error(
        "the Renown service ended the sign-in with the status {0:?}. Start the sign-in again and approve this app key"
    )]
    Refused(String),
    #[error(
        "the Renown service has no active credential for this app key, so the account did not approve it. Start the sign-in again"
    )]
    NoCredential,
    #[error("the Renown service finished the sign-in, but its answer cannot be used: {0}")]
    Answer(#[source] IdentityError),
}

/// One attempt to sign in an app key.
pub struct ConsoleLogin {
    client: Arc<dyn Client>,
    origin: Url,
    page: Url,
    session: Url,
    app_did: String,
}
impl ConsoleLogin {
    /// `origin` is the address of the Renown service. It needs HTTPS, except
    /// on this computer.
    pub fn new(origin: &str, app_did: &str) -> crate::Result<Self> {
        let origin = endpoint(origin)?;
        let id = uuid::Uuid::new_v4().to_string();
        let mut page = origin.clone();
        page.set_path("/console");
        page.query_pairs_mut()
            .append_pair("session", &id)
            .append_pair("connect", app_did)
            .append_pair("app", app_did);
        let mut session = origin.clone();
        session.set_path(&format!("/api/console/session/{id}"));
        Ok(Self {
            client: client(&origin)?,
            origin,
            page,
            session,
            app_did: app_did.into(),
        })
    }
    /// The page on which the user approves this app key.
    pub fn url(&self) -> &str {
        self.page.as_str()
    }
    /// Wait until the user finished, and return the verified credential.
    pub async fn wait(&self, limit: Duration) -> Result<Value, ConsoleError> {
        let heard = AtomicBool::new(false);
        let Ok(account) = timeout(limit, self.approval(&heard)).await else {
            let seconds = limit.as_secs();
            return Err(if heard.load(Ordering::Relaxed) {
                ConsoleError::TimedOut(seconds)
            } else {
                ConsoleError::Silent(seconds)
            });
        };
        self.credential(account?).await
    }
    /// Network failures and error pages do not end the wait, because the
    /// session outlives them.
    async fn approval(&self, heard: &AtomicBool) -> Result<Claims, ConsoleError> {
        loop {
            if let Some(body) = self.get(self.session.clone()).await {
                heard.fetch_or(body.is_object(), Ordering::Relaxed);
                match body["status"].as_str() {
                    Some("ready") => return self.account(&body).map_err(ConsoleError::Answer),
                    Some("pending") | None => {}
                    Some(other) => {
                        let status = other.chars().take(40).collect();
                        return Err(ConsoleError::Refused(status));
                    }
                }
            }
            sleep(POLL).await;
        }
    }
    async fn get(&self, url: Url) -> Option<Value> {
        let response = self.client.send(Request::get(url)).await.ok()?;
        if !response.status.is_success() {
            return None;
        }
        read_json(response).await.ok()
    }
    /// The account that approved, as `did:pkh:eip155:<chain>:<address>`.
    fn account(&self, body: &Value) -> crate::Result<Claims> {
        let parts = body["did"].as_str().and_then(|did| {
            let (chain, address) = did.strip_prefix("did:pkh:eip155:")?.split_once(':')?;
            Some((chain.parse().ok()?, address.to_owned()))
        });
        let (chain_id, address) = parts.ok_or(IdentityError::Subject)?;
        let claims = Claims {
            address,
            chain_id,
            network_id: "eip155".into(),
            app_key: self.app_did.clone(),
            expires_at: None,
        };
        crate::renown::renown_account(&claims)?;
        Ok(claims)
    }
    async fn credential(&self, account: Claims) -> Result<Value, ConsoleError> {
        let source = self.source().await.map_err(ConsoleError::Answer)?;
        let mut missing = ConsoleError::NoCredential;
        let fetch = async {
            loop {
                let now = SystemTime::now().duration_since(UNIX_EPOCH);
                let now = now.unwrap_or_default().as_secs() as i64;
                match source.check(&account, now).await {
                    Ok((_, credential)) => return credential,
                    Err(refusal) if refusal.decided => missing = ConsoleError::NoCredential,
                    Err(refusal) => missing = ConsoleError::Answer(refusal.error),
                }
                sleep(POLL).await;
            }
        };
        timeout(DELIVERY, fetch).await.map_err(|_| missing)
    }
    /// A service names the Switchboard that has its credentials. Otherwise it
    /// serves them itself.
    async fn source(&self) -> crate::Result<RenownClient> {
        let mut discovery = self.origin.clone();
        discovery.set_path("/api/switchboard");
        let named = self.get(discovery).await;
        let named = named.as_ref().and_then(|body| body["endpoint"].as_str());
        match named.map(RenownClient::switchboard) {
            Some(Ok(client)) => Ok(client),
            _ => RenownClient::rest(self.origin.as_str()),
        }
    }
}

/// How a person shows their account to others.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Person {
    pub username: Option<String>,
    /// The address of a picture.
    pub user_image: Option<String>,
}
impl Person {
    /// Ask the Renown service at `origin` for the person with this address. A
    /// person without a profile has no name and no picture.
    pub async fn find(origin: &str, address: &str) -> crate::Result<Self> {
        let mut url = endpoint(origin)?;
        url.set_path("/api/profile");
        let http = client(&url)?;
        let request = Request::post(url).json(&json!({"ethAddress": address}));
        let request = request.map_err(|_| IdentityError::Unavailable)?;
        let answer = http.send(request).await;
        let answer = answer.map_err(|_| IdentityError::Unavailable)?;
        if !answer.status.is_success() {
            return Err(IdentityError::Unavailable);
        }
        let body = read_json(answer).await?;
        Ok(serde_json::from_value(body["profile"].clone()).unwrap_or_default())
    }
}
