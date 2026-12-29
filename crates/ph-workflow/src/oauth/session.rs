use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use oauth2::{
    AuthUrl, ClientId, CsrfToken, PkceCodeChallenge, RedirectUrl, Scope, basic::BasicClient,
};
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
    /// Set for a connection that is a document.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    document: Option<documents::SignIn>,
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

/// How a sign-in stands.
pub(crate) struct Seen {
    pub answer: Value,
    pub connection: String,
    /// Who started it, for a connection of the settings.
    pub actor: String,
    pub document: bool,
}
/// The page to go back to. It has to be the one that asks.
pub(super) fn back(args: &Value, origin: Option<&str>) -> Result<Option<String>> {
    let Some(requested) = args["returnUrl"].as_str() else {
        return Ok(None);
    };
    let url = Url::parse(requested)?;
    ensure!(
        matches!(url.scheme(), "http" | "https")
            && url.username().is_empty()
            && url.password().is_none()
            && Some(url.origin().ascii_serialization().as_str()) == origin
            && !url.query_pairs().any(|(name, _)| name == "ph_oauth"),
        "returnUrl must be on the requesting page's origin"
    );
    Ok(Some(url.to_string()))
}
/// What a person has to know before the server uses the code.
pub(super) struct Question {
    pub connection: String,
    pub person: String,
    /// The site of the page to go back to.
    pub next: Option<String>,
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
        let back = back(args, origin)?;
        let client = BasicClient::new(ClientId::new(app.client_id.clone()))
            .set_auth_uri(AuthUrl::new(c.sign_in_address()?)?)
            .set_redirect_uri(RedirectUrl::new(app.redirect_uri.clone())?);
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
            binding: token::binding(c, &app)?,
            token_revision: self.0.store.get(TOKENS, &c.id).await?.revision,
            return_url: back,
            verifier: verifier.secret().clone(),
            expires,
            status: Status::Pending,
            error: None,
            document: None,
        };
        let expires = self.open_attempt(state.secret(), &row, now).await?;
        Ok(
            json!({"authorizationUrl":authorization.as_str(),"state":state.secret(),"redirectUri":app.redirect_uri,
            "expiresAt":expires}),
        )
    }
    /// The same for a connection that is a document.
    pub(super) async fn keep_attempt(
        &self,
        connection: &str,
        callback: &str,
        return_url: Option<String>,
        state: &str,
        verifier: String,
        sign_in: documents::SignIn,
    ) -> Result<String> {
        let now = self.0.store.now_ms().await?;
        let row = Attempt {
            connection: connection.into(),
            actor: String::new(),
            callback: callback.into(),
            binding: String::new(),
            token_revision: 0,
            return_url,
            verifier,
            expires: now + ATTEMPT_LIFETIME,
            status: Status::Pending,
            error: None,
            document: Some(sign_in),
        };
        self.open_attempt(state, &row, now).await
    }
    /// Returns when the attempt ends.
    async fn open_attempt(&self, state: &str, row: &Attempt, now: u64) -> Result<String> {
        let key = digest(&state)?;
        let mut batch = Commit::default();
        batch
            .guard(ATTEMPTS, &key, 0)
            .put(ATTEMPTS, &key, self.attempt_record(&key, row)?);
        self.0.store.commit(batch).await?;
        self.prune(now).await?;
        crate::blocks::iso(row.expires)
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
    pub(crate) async fn view(&self, state: &str) -> Result<Option<Seen>> {
        let Some((_, row)) = self.load(&digest(&state)?).await? else {
            return Ok(None);
        };
        let expired = row.expired(self.0.store.now_ms().await?);
        let status = if expired { Status::Error } else { row.status };
        let error = if expired {
            Some("Sign-in expired")
        } else {
            row.error.as_deref()
        };
        Ok(Some(Seen {
            answer: json!({"connectionId":row.connection,"status":status,"error":error}),
            connection: row.connection.clone(),
            actor: row.actor.clone(),
            document: row.document.is_some(),
        }))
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
        ensure!(
            row.binding == token::binding(c, &app)?,
            "registration changed"
        );
        let token = self
            .exchange(c, &callback, &app, code, &row.verifier)
            .await?;
        self.sealed(TOKENS, &c.id, &token)
    }
    /// A sign-in that can still go on.
    async fn pending(&self, key: &str) -> Result<(u64, Attempt)> {
        let (revision, row) = self.load(key).await?.context("unknown sign-in")?;
        ensure!(
            row.status == Status::Pending && !row.expired(self.0.store.now_ms().await?),
            "sign-in expired or already consumed"
        );
        Ok((revision, row))
    }
    pub(super) async fn question(&self, engine: &crate::Engine, state: &str) -> Result<Question> {
        let (_, row) = self.pending(&digest(&state)?).await?;
        let id = &row.connection;
        let (connection, person) = match &row.document {
            Some(sign_in) => engine.signing_in(id, sign_in).await?,
            None => {
                let connection = self.connection(id).context("unregistered connection")?;
                (connection.name.clone(), row.actor.clone())
            }
        };
        let back = row.return_url.as_deref().map(Url::parse).transpose()?;
        Ok(Question {
            connection,
            person,
            next: back
                .map(|url| url.origin().ascii_serialization())
                // These two end a rule in the header of the page.
                .filter(|site| !site.contains([';', ','])),
        })
    }
    pub(super) async fn complete(
        &self,
        engine: &crate::Engine,
        query: callback::ResponseQuery,
    ) -> Result<Outcome> {
        let key = digest(&query.state)?;
        let (revision, mut row) = self.pending(&key).await?;
        row.status = Status::Exchanging;
        let mut claim = Commit::default();
        claim
            .guard(ATTEMPTS, &key, revision)
            .put(ATTEMPTS, &key, self.attempt_record(&key, &row)?);
        self.0.store.commit(claim).await?;
        let mut finish = Commit::default();
        if let Some(sign_in) = &row.document {
            let (connection, callback) = (&row.connection, &row.callback);
            let verifier = &row.verifier;
            let done = engine.finish_sign_in(self, connection, callback, verifier, sign_in, &query);
            let error = done.await.err();
            row.status = match error {
                None => Status::Ok,
                Some(_) => Status::Error,
            };
            row.error = error.map(|error| match ph_sdk::reactor::is_outage(&error) {
                true => "The server could not store the sign-in; try again".into(),
                false => error.to_string(),
            });
        } else if let Ok(token) = self.accept(&row, &query).await {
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
        row.verifier.zeroize();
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
