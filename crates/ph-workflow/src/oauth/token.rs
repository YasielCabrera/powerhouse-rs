use super::*;
use crate::egress::{Egress, post_form};
use documents::{Source, client_of, ends_sign_in, fields, token_set};
use oauth2::url::form_urlencoded::byte_serialize;
use ph_store::{Lease, StoreError};
use serde_json::Map;
use std::time::Duration;
use zeroize::Zeroize;

/// Which stored sign-ins the provider ended. Their tokens can still work for a
/// while. A row of its own does not disturb a new sign-in, which ends if the
/// row of the old one changes.
const REFUSED: &str = "workflow.oauth.refused";

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Grant {
    binding: String,
    callback: String,
    access: String,
    refresh: Option<String>,
    /// When to ask for the next token.
    renew_after: Option<u64>,
    /// When this one ends. A grant of an earlier version does not have this
    /// and the next fields. Its token is good until `renew_after`.
    #[serde(default)]
    ends: Option<u64>,
    /// What the provider answered, for the piece.
    #[serde(default)]
    tokens: Value,
}
impl Drop for Grant {
    fn drop(&mut self) {
        self.access.zeroize();
        self.refresh.zeroize();
    }
}
impl Grant {
    fn is_due(&self, now: u64) -> bool {
        self.renew_after.is_some_and(|due| now >= due)
    }
    fn is_over(&self, now: u64) -> bool {
        let ends = self.ends.or(self.renew_after);
        ends.is_some_and(|ends| now >= ends)
    }
    /// The same as from a connection document, but without the refresh token.
    fn secret(&self, c: &Connection) -> Result<Secret> {
        let mut tokens = self.tokens.clone();
        if tokens.is_null() {
            tokens = json!({"access_token":self.access});
        }
        let secrets = BTreeMap::from([("token".to_owned(), tokens.to_string())]);
        let whole = crate::connections::signed_in(&json!({"config":c.config}), secrets)?;
        Ok(whole.with_token(self.access.clone()))
    }
}

/// Which client and connection a grant is for. Another one needs a new sign-in.
pub(super) fn binding(c: &Connection, app: &Registration) -> Result<String> {
    // Another workflow uses the same sign-in.
    let mut c = c.clone();
    c.shared_workflow_ids.clear();
    digest(&(c, app))
}

impl Manager {
    /// Ask the provider for a token. The settings name its address, so the
    /// rules for the address of a connection document do not apply.
    async fn ask(
        &self,
        c: &Connection,
        app: &Registration,
        form: &[(&str, &str)],
    ) -> Result<Map<String, Value>> {
        let secret = match &app.secret_label {
            Some(label) => {
                let secret = self.0.vault.setting(label).await?;
                Some(secret.context("missing OAuth client registration")?.1)
            }
            None => None,
        };
        let secret = secret.as_ref().map(|secret| secret.expose());
        let mut sent: Vec<_> = form.iter().map(|(_, value)| *value).collect();
        sent.extend(secret);
        let mut form = form.to_vec();
        // RFC 6749 asks for this form of the two values in the header.
        let encoded = |text: &str| byte_serialize(text.as_bytes()).collect::<String>();
        let basic = secret.filter(|_| c.basic_auth);
        let basic = basic.map(|secret| (encoded(&app.client_id), encoded(secret)));
        if basic.is_none() {
            form.push(("client_id", &app.client_id));
            form.extend(secret.map(|secret| ("client_secret", secret)));
        }
        let basic = basic.as_ref().map(|(id, secret)| (&**id, &**secret));
        let url = Url::parse(&app.token_url)?;
        let answer = post_form(url, Egress::operator(), &form, basic).await?;
        fields(&answer, &sent)
    }
    async fn grant(
        &self,
        c: &Connection,
        callback: &Url,
        app: &Registration,
        answer: Map<String, Value>,
        old: Option<&Grant>,
    ) -> Result<Grant> {
        if let Some(granted) = answer.get("scope").and_then(Value::as_str) {
            let granted: Vec<_> = granted.split([' ', ',']).collect();
            ensure!(
                c.scopes.iter().all(|scope| granted.contains(&&**scope)),
                "provider withheld requested scopes"
            );
        }
        let now = self.0.store.now_ms().await?;
        let source = Source {
            client: client_of(app),
            client_id: app.client_id.clone(),
            token_url: app.token_url.clone(),
            method: c.basic_auth.then(|| "HEADER".into()),
        };
        let before = old.map(|old| &old.tokens);
        let mut tokens = token_set(answer, &source, &app.redirect_uri, before, now / 1000);
        let text = |name: &str| tokens[name].as_str().map(str::to_owned);
        let access = text("access_token").context("missing access token")?;
        let refresh = text("refresh_token").or_else(|| old?.refresh.clone());
        for path in ["", "/data"] {
            let fields = tokens.pointer_mut(path).and_then(Value::as_object_mut);
            fields.map(|fields| fields.remove("refresh_token"));
        }
        let life = tokens["expires_in"].as_f64();
        let life = life.map(|seconds| (seconds * 1000.) as u64);
        let early = |life: u64| match refresh {
            Some(_) => (life / 2).min(900_000),
            None => 0,
        };
        Ok(Grant {
            binding: binding(c, app)?,
            callback: callback.to_string(),
            access,
            renew_after: life.map(|life| now.saturating_add(life - early(life))),
            ends: life.map(|life| now.saturating_add(life)),
            refresh,
            tokens,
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
        let form = [
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", &app.redirect_uri),
            ("code_verifier", verifier),
        ];
        let answer = self.ask(c, app, &form).await?;
        self.grant(c, callback, app, answer, None).await
    }
    async fn current(&self, c: &Connection) -> Result<(Grant, u64)> {
        let row = self.0.store.get(TOKENS, &c.id).await?;
        let grant: Grant =
            self.open_record(TOKENS, &c.id, &row.value.context("sign-in required")?)?;
        let callback = self.redirect(Some(&grant.callback))?;
        let app = self.registration(c, &callback)?;
        if grant.binding != binding(c, &app)? {
            // The relay stands in for the client that signed in. That one can
            // come back, and then the sign-in is good again.
            if app.mode == "RELAY"
                && grant.tokens["relayed"] != true
                && let Some(reason) = self.left_out(&c.app_id, &callback)
            {
                bail!(reason);
            }
            bail!("connection changed, sign in again");
        }
        Ok((grant, row.revision))
    }
    /// Whether the provider no longer accepts the sign-in.
    pub(crate) async fn is_refused(&self, c: &Connection) -> bool {
        let store = &self.0.store;
        if self.current(c).await.is_err() {
            return false;
        }
        let mark = async {
            let mark = store.get(REFUSED, &c.id).await.ok()?.value?;
            let row = store.get(TOKENS, &c.id).await.ok()?.value?;
            Some(mark == json!(digest(&row).ok()?))
        };
        mark.await.unwrap_or(false)
    }
    /// Remember that the provider ended the sign-in with this revision.
    async fn refuse(&self, c: &Connection, revision: u64) -> Result<()> {
        let row = self.0.store.get(TOKENS, &c.id).await?;
        let mark = json!(digest(&row.value)?);
        if row.revision == revision && !self.is_refused(c).await {
            let mut commit = Commit::default();
            commit.put(REFUSED, &c.id, mark);
            self.0.store.commit(commit).await?;
        }
        Ok(())
    }
    async fn keep(
        &self,
        c: &Connection,
        grant: &Grant,
        revision: u64,
        lease: &Lease,
    ) -> Result<()> {
        let mut commit = Commit::default();
        commit.fence(lease).guard(TOKENS, &c.id, revision).put(
            TOKENS,
            &c.id,
            self.sealed(TOKENS, &c.id, grant)?,
        );
        self.0.store.commit(commit).await?;
        Ok(())
    }
    async fn refresh(&self, c: &Connection, lease: &Lease) -> Result<Secret> {
        let (grant, revision) = self.current(c).await?;
        if !grant.is_due(self.0.store.now_ms().await?) {
            return grant.secret(c);
        }
        let callback = self.redirect(Some(&grant.callback))?;
        let app = self.registration(c, &callback)?;
        let refresh = grant.refresh.as_deref().context("sign-in expired")?;
        let form = [("grant_type", "refresh_token"), ("refresh_token", refresh)];
        let renewed = async {
            let answer = self.ask(c, &app, &form).await?;
            self.grant(c, &callback, &app, answer, Some(&grant)).await
        };
        let error = match renewed.await {
            Ok(renewed) => {
                let kept = self.keep(c, &renewed, revision, lease).await;
                return match kept.err().map(|error| error.downcast::<StoreError>()) {
                    None => renewed.secret(c),
                    // Somebody signed in while the provider answered.
                    Some(Ok(error)) if error.is_conflict() => {
                        let (newer, now) = (self.current(c).await?.0, self.0.store.now_ms().await?);
                        ensure!(!newer.is_over(now), "token refresh failed: {error}");
                        newer.secret(c)
                    }
                    Some(Ok(error)) => Err(error.into()),
                    Some(Err(error)) => Err(error),
                };
            }
            Err(error) if ph_sdk::reactor::is_outage(&error) => return Err(error),
            Err(error) => error,
        };
        if ends_sign_in(&error)
            && let Err(error) = self.refuse(c, revision).await
        {
            tracing::warn!(connection = c.id, %error, "a refused sign-in could not be recorded");
        }
        if grant.is_over(self.0.store.now_ms().await?) {
            tracing::warn!(
                connection = c.id,
                "an OAuth2 token could not be refreshed: {error}"
            );
            return Err(error.context("token refresh failed"));
        }
        tracing::warn!(
            connection = c.id,
            "an OAuth2 token could not be refreshed and is used until it ends: {error}"
        );
        grant.secret(c)
    }
    pub(super) async fn credential(&self, c: &Connection) -> Result<Secret> {
        let deadline = ph_rt::time::Instant::now() + Duration::from_secs(18);
        let name = format!("workflow.oauth.refresh/{}", c.id);
        let actor = uuid::Uuid::new_v4().to_string();
        loop {
            let (grant, _) = self.current(c).await?;
            let now = self.0.store.now_ms().await?;
            if !grant.is_due(now) {
                return grant.secret(c);
            }
            let lease = match self.0.store.acquire_lease(&name, &actor, 20_000).await {
                Ok(lease) => lease,
                // Somebody else gets the next one.
                Err(StoreError::Conflict(_)) if !grant.is_over(now) => return grant.secret(c),
                Err(StoreError::Conflict(_)) if ph_rt::time::Instant::now() < deadline => {
                    ph_rt::time::sleep(Duration::from_millis(80)).await;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_grant_of_an_earlier_version_still_works() -> Result<()> {
        let stored =
            r#"{"binding":"b","callback":"c","access":"at","refresh":"rt","renew_after":5}"#;
        let grant: Grant = serde_json::from_str(stored)?;
        assert!(!grant.is_due(4) && grant.is_due(5) && grant.is_over(5));
        let connection = json!({"id":"mail","name":"Mail","workflowId":"w","connectorId":"p",
            "appId":"a","authUrl":"https://x.test/a","tokenUrl":"https://x.test/t"});
        let secret = grant.secret(&serde_json::from_value(connection)?)?;
        assert_eq!(secret.expose(), "at");
        let whole: Value = serde_json::from_str(secret.for_piece())?;
        assert_eq!(whole["access_token"], "at");
        assert_eq!(whole["refresh_token"], "");
        Ok(())
    }

    #[tokio::test]
    async fn a_relay_does_not_hide_that_a_client_is_not_usable() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let file = folder.path().join("web.json");
        let store: Arc<dyn Store> = Arc::new(ph_store::MemoryStore::default());
        let vault = Vault::open(store.clone(), ph_secrets::MasterKey::generate()).await?;
        let open = async |client: &str, name: &str| {
            std::fs::write(&file, client)?;
            let relay = json!({"clientId":"relay","redirectUri":"https://relay.test/back",
                "tokenUrl":"https://relay.test/token"});
            let connection = json!({"id":"mail","name":name,"workflowId":"w","connectorId":"p",
                "appId":"a","authUrl":"https://x.test/a","tokenUrl":"https://x.test/t"});
            let app = json!({"id":"a","clients":{"web":file},"relay":relay});
            let settings = json!({"apps":[app],"connections":[connection]});
            let settings = serde_json::from_value(settings)?;
            let public = Some("https://app.test");
            Manager::open(settings, store.clone(), vault.clone(), public, "").await
        };
        let error = async |manager: &Manager| {
            let c = manager.connection("mail").context("connection")?;
            anyhow::Ok(manager.current(c).await.err().map(|e| e.to_string()))
        };
        let web = r#"{"web":{"client_id":"one","client_secret":"hidden"}}"#;
        let sign_in = async |manager: &Manager| {
            let c = manager.connection("mail").context("connection")?;
            let callback = manager.redirect(None)?;
            let app = manager.registration(c, &callback)?;
            let answer = Map::from_iter([("access_token".to_owned(), json!("at"))]);
            let grant = manager.grant(c, &callback, &app, answer, None).await?;
            let mut commit = Commit::default();
            commit.put(TOKENS, &c.id, manager.sealed(TOKENS, &c.id, &grant)?);
            store.commit(commit).await?;
            anyhow::Ok(())
        };
        let manager = open(web, "Mail").await?;
        sign_in(&manager).await?;
        assert_eq!(error(&manager).await?, None);

        let reason = error(&open("{", "Mail").await?)
            .await?
            .context("no error")?;
        assert!(reason.contains("it is not valid JSON"), "{reason}");
        // The sign-in is still there.
        assert_eq!(error(&open(web, "Mail").await?).await?, None);
        let other = web.replace("one", "two");
        let changed = Some("connection changed, sign in again".to_owned());
        assert_eq!(error(&open(&other, "Mail").await?).await?, changed);

        // Only a new sign-in helps one that went through the relay.
        let relayed = open("{", "Mail").await?;
        sign_in(&relayed).await?;
        assert_eq!(error(&relayed).await?, None);
        assert_eq!(error(&open("{", "Post").await?).await?, changed);
        Ok(())
    }
}
