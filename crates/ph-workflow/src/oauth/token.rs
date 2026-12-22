use super::*;
use oauth2::{
    AuthType, AuthUrl, AuthorizationCode, ClientId, ClientSecret, EndpointNotSet, EndpointSet,
    HttpRequest, HttpResponse, PkceCodeVerifier, RedirectUrl, RefreshToken, TokenResponse,
    TokenUrl,
    basic::{BasicClient, BasicTokenResponse, BasicTokenType},
};
use ph_store::{Lease, StoreError};
use std::{io, time::Duration};
use zeroize::Zeroize;

type Client = BasicClient<EndpointSet, EndpointNotSet, EndpointNotSet, EndpointNotSet, EndpointSet>;

#[derive(Serialize, Deserialize)]
pub(super) struct Grant {
    binding: String,
    callback: String,
    access: String,
    refresh: Option<String>,
    renew_after: Option<u64>,
}
impl Drop for Grant {
    fn drop(&mut self) {
        self.access.zeroize();
        self.refresh.zeroize();
    }
}

pub(super) fn client(c: &Connection, app: &Registration) -> Result<Client> {
    Ok(BasicClient::new(ClientId::new(app.client_id.clone()))
        .set_auth_uri(AuthUrl::new(c.auth_url.clone())?)
        .set_token_uri(TokenUrl::new(app.token_url.clone())?)
        .set_redirect_uri(RedirectUrl::new(app.redirect_uri.clone())?)
        .set_auth_type(if c.basic_auth {
            AuthType::BasicAuth
        } else {
            AuthType::RequestBody
        }))
}

async fn request(http: reqwest::Client, request: HttpRequest) -> io::Result<HttpResponse> {
    let invalid = || io::Error::other("OAuth token service unavailable");
    let (parts, body) = request.into_parts();
    let mut reply = http
        .request(parts.method, parts.uri.to_string())
        .headers(parts.headers)
        .body(body)
        .send()
        .await
        .map_err(|_| invalid())?;
    let mut response = oauth2::http::Response::builder().status(reply.status());
    *response.headers_mut().ok_or_else(invalid)? = reply.headers().clone();
    let mut bytes = Vec::new();
    while let Some(part) = reply.chunk().await.map_err(|_| invalid())? {
        if bytes.len().saturating_add(part.len()) > 1024 * 1024 {
            return Err(invalid());
        }
        bytes.extend_from_slice(&part);
    }
    response.body(bytes).map_err(|_| invalid())
}

impl Manager {
    async fn token_client(&self, c: &Connection, app: &Registration) -> Result<Client> {
        let client = client(c, app)?;
        if let Some(label) = &app.secret_label {
            let (_, secret) = self
                .0
                .vault
                .setting(label)
                .await?
                .context("missing OAuth client registration")?;
            Ok(client.set_client_secret(ClientSecret::new(secret.expose().to_owned())))
        } else {
            Ok(client)
        }
    }
    async fn grant(
        &self,
        connection: &Connection,
        callback: &Url,
        app: &Registration,
        result: BasicTokenResponse,
        old: Option<&str>,
    ) -> Result<Grant> {
        ensure!(
            result.token_type() == &BasicTokenType::Bearer
                && !result.access_token().secret().is_empty(),
            "provider did not return a bearer token"
        );
        if let Some(scopes) = result.scopes() {
            ensure!(
                connection.scopes.iter().all(|s| scopes
                    .iter()
                    .any(|t| t.as_str().split(',').any(|part| part == s))),
                "provider withheld requested scopes"
            );
        }
        let refresh = result
            .refresh_token()
            .map(|r| r.secret().as_str())
            .or(old)
            .map(str::to_owned);
        let now = self.0.store.now_ms().await?;
        let renew_after = if let Some(ttl) = result.expires_in() {
            let ms = u64::try_from(ttl.as_millis())?;
            ensure!(ms > 0, "expired access token");
            let early = if refresh.is_some() {
                (ms / 2).min(900_000)
            } else {
                0
            };
            Some(now.saturating_add(ms - early))
        } else {
            None
        };
        Ok(Grant {
            binding: digest(&(connection, app))?,
            callback: callback.to_string(),
            access: result.access_token().secret().clone(),
            refresh,
            renew_after,
        })
    }
    pub(super) async fn exchange(
        &self,
        c: &Connection,
        callback: &Url,
        app: &Registration,
        code: &str,
        verifier: &str,
    ) -> Result<Grant> {
        let client = self.token_client(c, app).await?;
        let out = client
            .exchange_code(AuthorizationCode::new(code.into()))
            .set_pkce_verifier(PkceCodeVerifier::new(verifier.into()))
            .request_async(&|req| request(self.0.http.clone(), req))
            .await
            .map_err(|_| anyhow::anyhow!("token exchange failed"))?;
        self.grant(c, callback, app, out, None).await
    }
    async fn current(&self, c: &Connection) -> Result<(Grant, u64)> {
        let row = self.0.store.get(TOKENS, &c.id).await?;
        let grant: Grant =
            self.open_record(TOKENS, &c.id, &row.value.context("sign-in required")?)?;
        let app = self.registration(c, &self.redirect(Some(&grant.callback))?)?;
        ensure!(
            grant.binding == digest(&(c, &app))?,
            "connection changed, sign in again"
        );
        Ok((grant, row.revision))
    }
    async fn fresh(&self, grant: &Grant) -> Result<bool> {
        Ok(match grant.renew_after {
            Some(t) => self.0.store.now_ms().await? < t,
            None => true,
        })
    }
    async fn refresh(&self, c: &Connection, lease: &Lease) -> Result<Secret> {
        let (grant, revision) = self.current(c).await?;
        if self.fresh(&grant).await? {
            return Secret::new(grant.access.clone());
        }
        let callback = self.redirect(Some(&grant.callback))?;
        let app = self.registration(c, &callback)?;
        let refresh = grant.refresh.as_deref().context("sign-in expired")?;
        let client = self.token_client(c, &app).await?;
        let new = client
            .exchange_refresh_token(&RefreshToken::new(refresh.into()))
            .request_async(&|req| request(self.0.http.clone(), req))
            .await
            .map_err(|_| anyhow::anyhow!("token refresh failed"))?;
        let refreshed = self.grant(c, &callback, &app, new, Some(refresh)).await?;
        let mut commit = Commit::default();
        commit.fence(lease).guard(TOKENS, &c.id, revision).put(
            TOKENS,
            &c.id,
            self.sealed(TOKENS, &c.id, &refreshed)?,
        );
        self.0.store.commit(commit).await?;
        Secret::new(refreshed.access.clone())
    }
    pub(super) async fn credential(&self, c: &Connection) -> Result<Secret> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(18);
        let name = format!("workflow.oauth.refresh/{}", c.id);
        let actor = uuid::Uuid::new_v4().to_string();
        loop {
            let (grant, _) = self.current(c).await?;
            if self.fresh(&grant).await? {
                return Secret::new(grant.access.clone());
            }
            let lease = match self.0.store.acquire_lease(&name, &actor, 20_000).await {
                Ok(lease) => lease,
                Err(StoreError::Conflict(_)) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            let token = self.refresh(c, &lease).await;
            self.0.store.release_lease(&lease).await?;
            return token;
        }
    }
    pub async fn revoke(&self, id: &str) -> Result<()> {
        ensure!(self.connection(id).is_some(), "unknown OAuth connection");
        let row = self.0.store.get(TOKENS, id).await?;
        let mut commit = Commit::default();
        commit.guard(TOKENS, id, row.revision).delete(TOKENS, id);
        self.0.store.commit(commit).await?;
        Ok(())
    }
}
