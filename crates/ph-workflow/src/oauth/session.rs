use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use oauth2::{CsrfToken, PkceCodeChallenge, Scope};
use zeroize::Zeroize;

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Status {
    Pending,
    Exchanging,
    Ok,
    Error,
}

#[derive(Serialize, Deserialize)]
struct Attempt {
    connection: String,
    actor: String,
    callback: String,
    binding: String,
    token_revision: u64,
    return_url: Option<String>,
    verifier: String,
    expires: u64,
    status: Status,
    error: Option<String>,
}
impl Drop for Attempt {
    fn drop(&mut self) {
        self.verifier.zeroize();
    }
}
impl Attempt {
    fn expired(&self, now: u64) -> bool {
        match self.status {
            Status::Pending => now >= self.expires,
            Status::Exchanging => now >= self.expires.saturating_add(EXCHANGE_GRACE),
            _ => false,
        }
    }
}

pub(super) struct Outcome {
    pub ok: bool,
    pub back: Option<Url>,
}
impl Manager {
    /// Always return a fixed host callback. A relative callback may only be
    /// completed with a loopback authority by a local client.
    pub(crate) async fn start(
        &self,
        c: &Connection,
        actor: &str,
        origin: Option<&str>,
        args: &Value,
    ) -> Result<Value> {
        let callback = self.redirect(args["redirectUri"].as_str())?;
        let app = self.registration(c, &callback)?;
        let back = args["returnUrl"]
            .as_str()
            .map(|s| -> Result<String> {
                let url = Url::parse(s)?;
                ensure!(
                    matches!(url.scheme(), "http" | "https")
                        && url.username().is_empty()
                        && url.password().is_none()
                        && Some(url.origin().ascii_serialization().as_str()) == origin
                        && !url.query_pairs().any(|(name, _)| name == "ph_oauth"),
                    "returnUrl must be on the requesting page's origin"
                );
                Ok(url.to_string())
            })
            .transpose()?;
        let client = token::client(c, &app)?;
        let (challenge, verifier) = PkceCodeChallenge::new_random_sha256();
        let (authorization, state) = {
            let mut request = client
                .authorize_url(|| {
                    let nonce = CsrfToken::new_random_len(32);
                    if app.mode == "RELAY" {
                        CsrfToken::new(format!(
                            "{}.{}",
                            nonce.secret(),
                            URL_SAFE_NO_PAD.encode(callback.as_str())
                        ))
                    } else {
                        nonce
                    }
                })
                .set_pkce_challenge(challenge)
                .add_extra_param("access_type", "offline");
            let prompt = c.prompt.as_deref().unwrap_or("consent");
            if prompt != "omit" {
                request = request.add_extra_param("prompt", prompt);
            }
            for s in &c.scopes {
                request = request.add_scope(Scope::new(s.clone()));
            }
            request.url()
        };
        let now = self.0.store.now_ms().await?;
        let expires = now + ATTEMPT_LIFETIME;
        let row = Attempt {
            connection: c.id.clone(),
            actor: actor.to_lowercase(),
            callback: callback.to_string(),
            binding: digest(&(c, &app))?,
            token_revision: self.0.store.get(TOKENS, &c.id).await?.revision,
            return_url: back,
            verifier: verifier.secret().clone(),
            expires,
            status: Status::Pending,
            error: None,
        };
        let key = digest(state.secret())?;
        let mut batch = Commit::default();
        batch
            .guard(ATTEMPTS, &key, 0)
            .put(ATTEMPTS, &key, self.attempt_record(&key, &row)?);
        self.0.store.commit(batch).await?;
        self.prune(now).await?;
        Ok(
            json!({"authorizationUrl":authorization.as_str(),"state":state.secret(),"redirectUri":app.redirect_uri,
            "expiresAt":chrono::DateTime::from_timestamp_millis(expires.try_into()?).context("invalid attempt clock")?.to_rfc3339_opts(chrono::SecondsFormat::Millis,true)}),
        )
    }
    fn attempt_record(&self, key: &str, row: &Attempt) -> Result<Value> {
        let mut record = self.sealed(ATTEMPTS, key, row)?;
        record["expires"] = json!(row.expires);
        Ok(record)
    }
    async fn prune(&self, now: u64) -> Result<()> {
        let mut after = None;
        let mut batch = Commit::default();
        let mut count = 0;
        loop {
            let rows = self
                .0
                .store
                .scan(ATTEMPTS, "", after.as_deref(), 128)
                .await?;
            for entry in &rows {
                if entry.value["expires"]
                    .as_u64()
                    .is_some_and(|t| t.saturating_add(86_400_000) < now)
                {
                    batch
                        .guard(ATTEMPTS, &entry.key, entry.revision)
                        .delete(ATTEMPTS, &entry.key);
                    count += 1;
                    if count >= 64 {
                        break;
                    }
                }
            }
            if rows.len() < 128 || count >= 64 {
                break;
            }
            after = rows.last().map(|e| e.key.clone());
        }
        if count > 0 {
            match self.0.store.commit(batch).await {
                Ok(_) | Err(ph_store::StoreError::Conflict(_)) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
    async fn load(&self, key: &str) -> Result<Option<(u64, Attempt)>> {
        let row = self.0.store.get(ATTEMPTS, key).await?;
        let Some(value) = row.value else {
            return Ok(None);
        };
        Ok(Some((
            row.revision,
            self.open_record(ATTEMPTS, key, &value)?,
        )))
    }
    pub(crate) async fn view(&self, state: &str, actor: &str) -> Result<Value> {
        let Some((_, row)) = self.load(&digest(&state)?).await? else {
            return Ok(Value::Null);
        };
        if actor.to_lowercase() != row.actor || self.connection(&row.connection).is_none() {
            return Ok(Value::Null);
        }
        let expired = row.expired(self.0.store.now_ms().await?);
        let status = if expired { Status::Error } else { row.status };
        let error = if expired {
            Some("Sign-in expired")
        } else {
            row.error.as_deref()
        };
        Ok(json!({"connectionId":row.connection,"status":status,"error":error}))
    }
    async fn accept(&self, row: &Attempt, query: &callback::ResponseQuery) -> Result<Value> {
        let code = query
            .code
            .as_deref()
            .filter(|s| !s.is_empty())
            .context("missing authorization code")?;
        ensure!(query.error.is_none(), "sign-in was declined");
        let c = self
            .connection(&row.connection)
            .context("unregistered connection")?;
        ensure!(
            c.issuer
                .as_ref()
                .is_none_or(|iss| query.iss.as_ref() == Some(iss)),
            "wrong authorization server"
        );
        let callback = self.redirect(Some(&row.callback))?;
        let app = self.registration(c, &callback)?;
        ensure!(row.binding == digest(&(c, &app))?, "registration changed");
        let token = self
            .exchange(c, &callback, &app, code, &row.verifier)
            .await?;
        self.sealed(TOKENS, &c.id, &token)
    }
    pub(super) async fn complete(&self, query: callback::ResponseQuery) -> Result<Outcome> {
        let key = digest(&query.state)?;
        let (revision, mut row) = self.load(&key).await?.context("unknown sign-in")?;
        ensure!(
            row.status == Status::Pending && !row.expired(self.0.store.now_ms().await?),
            "sign-in expired or already consumed"
        );
        row.status = Status::Exchanging;
        let mut claim = Commit::default();
        claim
            .guard(ATTEMPTS, &key, revision)
            .put(ATTEMPTS, &key, self.attempt_record(&key, &row)?);
        self.0.store.commit(claim).await?;
        let response = self.accept(&row, &query).await;
        row.verifier.zeroize();
        let mut finish = Commit::default();
        if let Ok(token) = response {
            finish
                .guard(TOKENS, &row.connection, row.token_revision)
                .put(TOKENS, &row.connection, token);
            row.status = Status::Ok;
        } else {
            row.status = Status::Error;
            row.error = Some(
                if query.error.is_some() {
                    "Sign-in was declined"
                } else {
                    "Token exchange failed"
                }
                .into(),
            );
        }
        finish.guard(ATTEMPTS, &key, revision + 1).put(
            ATTEMPTS,
            &key,
            self.attempt_record(&key, &row)?,
        );
        match self.0.store.commit(finish).await {
            Ok(_) => {}
            Err(ph_store::StoreError::Conflict(_)) => {
                row.status = Status::Error;
                row.error = Some("Connection changed during sign-in".into());
                let mut changed = Commit::default();
                changed.guard(ATTEMPTS, &key, revision + 1).put(
                    ATTEMPTS,
                    &key,
                    self.attempt_record(&key, &row)?,
                );
                self.0.store.commit(changed).await?;
            }
            Err(e) => return Err(e.into()),
        }
        let back = row
            .return_url
            .as_deref()
            .map(Url::parse)
            .transpose()?
            .map(|mut u| {
                u.query_pairs_mut().append_pair("ph_oauth", &query.state);
                u
            });
        Ok(Outcome {
            ok: row.status == Status::Ok,
            back,
        })
    }
}
