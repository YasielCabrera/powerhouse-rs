//! The sign-in of connection documents. The document names its client and has
//! references. The secret of the client and the tokens stay in the vault, and
//! the addresses come from the piece and the settings of the document.
use super::*;
use crate::{
    Engine,
    connections::piece_of,
    egress::{Answer, Egress, post_form},
    redact::Known,
};
use anyhow::bail;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use oauth2::CsrfToken;
use ph_api::{RequestContext, Right};
use ph_sdk::{Action, Fault, GLOBAL, Subject};
use ph_store::{Lease, StoreError};
use serde_json::Map;
use sha2::{Digest, Sha256};
use std::time::Duration;
use zeroize::Zeroizing;

/// The settings of a connection that are not fields of its piece.
const CLIENT_ID: &str = "client_id";
const APP: &str = "oauth_app";
const SCOPES: &str = "oauth_scopes";
const GRANTED: &str = "oauth_granted_scopes";
/// The names of its secrets.
const CLIENT_SECRET: &str = "client_secret";
const TOKEN: &str = "token";

const CHANGED: &str = "The connection changed during sign-in; try again";

/// Who vouches for the client.
#[derive(Serialize, Deserialize, Clone, PartialEq)]
pub(super) enum Client {
    /// The connection has an ID and a secret of its own.
    Own,
    /// An app of the server, and the name of its secret in the vault.
    App(Option<String>),
    /// The relay of an app adds the secret.
    Relay,
}
/// Where the server gets tokens for a connection.
#[derive(Serialize, Deserialize, Clone)]
pub(super) struct Source {
    pub client: Client,
    pub client_id: String,
    pub token_url: String,
    /// `HEADER` or `BODY`.
    pub method: Option<String>,
}
/// What an attempt keeps for the exchange of the code.
#[derive(Serialize, Deserialize, Clone)]
pub(super) struct SignIn {
    person: Subject,
    redirect_uri: String,
    source: Source,
}
/// The server refreshes a token only if it stored this version itself. Whoever
/// changes the secret cannot send the client of an app to another address.
#[derive(Serialize, Deserialize)]
struct Stored {
    reference: String,
    version: u64,
    source: Source,
}
fn grant_key(connection: &str) -> String {
    // No connection of the settings has a colon in its ID.
    format!("document:{connection}")
}
/// The provider answered with a refusal.
#[derive(Debug)]
struct Refused {
    code: Option<String>,
    message: String,
}
/// Whether the provider ended the sign-in, and not only this request.
pub(super) fn ends_sign_in(error: &anyhow::Error) -> bool {
    let refused = error.downcast_ref::<Refused>();
    refused.is_some_and(|error| error.code.as_deref() == Some("invalid_grant"))
}
impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Refused {}

fn secret_ref<'a>(state: &'a Value, name: &str) -> Option<&'a Value> {
    let refs = state["secretRefs"].as_array()?;
    refs.iter().find(|entry| entry["name"] == name)
}
fn filled(value: &Value) -> Option<&str> {
    value.as_str().filter(|text| !text.is_empty())
}
/// As `encodeURIComponent`.
fn encoded(text: &str) -> String {
    let plain = |b: &u8| b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(b);
    let bytes = text.bytes().map(|b| match plain(&b) {
        true => char::from(b).to_string(),
        false => format!("%{b:02X}"),
    });
    bytes.collect()
}
/// Put the settings of the connection into an address.
pub(super) fn complete(template: &str, props: &Map<String, Value>) -> Result<String> {
    let mut filled = String::new();
    let mut rest = template;
    while let Some((before, after)) = rest.split_once('{') {
        filled.push_str(before);
        let name = after.split_once('}').filter(|(name, _)| {
            !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        });
        let Some((name, after)) = name else {
            filled.push('{');
            rest = after;
            continue;
        };
        let value = match props.get(name) {
            Some(Value::String(text)) => text.clone(),
            Some(Value::Number(number)) => number.to_string(),
            _ => bail!("Set \"{name}\" before connecting"),
        };
        filled.push_str(&encoded(&value));
        rest = after;
    }
    filled.push_str(rest);
    Ok(filled)
}
/// The same for an address of the piece.
fn fill(template: &str, props: &Map<String, Value>) -> Result<Url> {
    let filled = complete(template, props)?;
    let url = Url::parse(&filled).ok();
    let url = url.filter(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.username().is_empty()
            && url.password().is_none()
    });
    url.with_context(|| format!("\"{filled}\" is not a valid URL"))
}
/// As `searchParams.set`: one value for each name.
fn set(url: &mut Url, params: &[(&str, &str)]) {
    let given = |name: &str| params.iter().any(|(key, _)| *key == name);
    let kept: Vec<_> = url.query_pairs().into_owned().collect();
    let kept = kept.iter().filter(|(name, _)| !given(name));
    let kept: Vec<_> = kept.collect();
    let mut query = url.query_pairs_mut();
    query.clear();
    query.extend_pairs(kept);
    query.extend_pairs(params);
}
fn scopes(value: &Value) -> Vec<String> {
    let words = |text: &str| {
        let words = text.split_whitespace().map(str::to_owned);
        words.collect::<Vec<_>>()
    };
    match value {
        Value::Array(items) => {
            let items = items.iter().filter_map(Value::as_str).map(str::trim);
            let items = items.filter(|scope| !scope.is_empty());
            items.map(str::to_owned).collect()
        }
        Value::String(text) => words(text),
        _ => vec![],
    }
}
/// The text of a provider for people. It must not repeat what the server sent.
fn shown(text: &str, sent: &[&str]) -> String {
    let text: String = text.chars().filter(|c| !c.is_control()).collect();
    let in_form = |secret: &&str| {
        let form = oauth2::url::form_urlencoded::byte_serialize(secret.as_bytes());
        form.collect::<String>()
    };
    let forms = sent.iter().map(in_form);
    let sent = sent.iter().map(|secret| (*secret).to_owned());
    let text = Known::of(sent.chain(forms)).text(&text);
    text.chars().take(300).collect()
}
/// The fields of a token answer, or why there is no token.
pub(super) fn fields(answer: &Answer, sent: &[&str]) -> Result<Map<String, Value>> {
    let status = answer.status;
    let form = "application/x-www-form-urlencoded";
    let fields = if answer.content_type.contains(form) {
        let pairs = oauth2::url::form_urlencoded::parse(&answer.body);
        let pairs = pairs.map(|(name, value)| (name.into_owned(), json!(value)));
        Some(pairs.collect())
    } else {
        serde_json::from_slice(&answer.body).ok()
    };
    let fields: Map<String, Value> = fields.with_context(|| {
        format!("Token endpoint answered {status} with a body that is not JSON")
    })?;
    // Some answer 200 with `ok: false` and an error.
    let refused = fields.get("ok") == Some(&json!(false));
    let error = fields.get("error").filter(|error| !error.is_null());
    if refused || error.is_some() || !(200..300).contains(&status) {
        let code = error.and_then(Value::as_str).filter(|code| {
            let plain = |b: u8| b.is_ascii_alphanumeric() || b"_-.".contains(&b);
            !code.is_empty() && code.len() <= 64 && code.bytes().all(plain)
        });
        let code = code.map(|code| shown(code, sent));
        let mut message = match &code {
            Some(code) => format!("Token endpoint refused ({code})"),
            None => format!("Token endpoint refused ({status})"),
        };
        if let Some(text) = fields.get("error_description").and_then(Value::as_str) {
            message = format!("{message}: {}", shown(text, sent));
        }
        return Err(Refused { code, message }.into());
    }
    let token = fields.get("access_token").and_then(filled);
    token.context("Token endpoint answered without an access_token")?;
    Ok(fields)
}
/// The stored form of TypeScript, which the pieces read.
pub(super) fn token_set(
    answer: Map<String, Value>,
    source: &Source,
    redirect_uri: &str,
    before: Option<&Value>,
    now: u64,
) -> Value {
    let kept = |name: &str| {
        let new = answer.get(name).filter(|value| value.is_string());
        new.or_else(|| before.and_then(|before| before.get(name)))
            .cloned()
    };
    let kind = answer.get("token_type").filter(|kind| kind.is_string());
    let mut set = json!({"access_token":answer["access_token"],"claimed_at":now,
        "token_type":kind.cloned().unwrap_or(json!("Bearer")),
        "token_url":source.token_url,"redirect_url":redirect_uri});
    for name in ["refresh_token", "scope"] {
        if let Some(value) = kept(name) {
            set[name] = value;
        }
    }
    let seconds = answer.get("expires_in").and_then(|value| match value {
        Value::String(text) => text.trim().parse().ok(),
        value => value.as_f64(),
    });
    if let Some(seconds) = seconds.filter(|seconds: &f64| seconds.is_finite() && *seconds > 0.) {
        set["expires_in"] = json!(seconds);
    }
    if let Some(method) = &source.method {
        set["authorization_method"] = json!(method);
    }
    if source.client != Client::Own {
        set["client_id"] = json!(source.client_id);
    }
    if source.client == Client::Relay {
        set["relayed"] = json!(true);
    }
    let mut data = before.and_then(|before| before["data"].as_object().cloned());
    let data = data.get_or_insert_default();
    data.extend(answer);
    set["data"] = json!(data);
    set
}
/// A token that the server can refresh, and when.
struct Grant {
    source: Source,
    version: u64,
    tokens: Value,
    ends: f64,
    due: f64,
}

impl Manager {
    fn is_app(&self, id: &str, callback: &Url, sign_in: &SignIn) -> bool {
        let source = &sign_in.source;
        let app = self.0.issuers.get(id);
        let app = app.and_then(|app| app.registration(callback, &source.token_url));
        app.is_some_and(|app| {
            app.client_id == source.client_id
                && app.token_url == source.token_url
                && client_of(&app) == source.client
        })
    }
    /// Check the address each time before the secret of an app goes there.
    fn may_send(&self, client: &Client, url: &Url) -> Result<()> {
        let Client::App(Some(label)) = client else {
            return Ok(());
        };
        let mut apps = self.0.issuers.iter();
        let app = apps.find(|(_, app)| app.has(label));
        let (id, app) = app.context("The app of this connection has no client on this host. The log of the last start has the reason")?;
        app.may_send(id, url)
    }
    async fn now(&self) -> Result<f64> {
        Ok(self.0.store.now_ms().await? as f64 / 1000.)
    }
}
pub(super) fn client_of(app: &Registration) -> Client {
    match app.mode {
        "RELAY" => Client::Relay,
        _ => Client::App(app.secret_label.clone()),
    }
}

impl Engine {
    /// The address where a person signs in to the service of a connection.
    pub(crate) async fn sign_in(
        &self,
        ctx: &RequestContext,
        id: &str,
        args: &Value,
    ) -> Result<Value> {
        let manager = self.oauth.as_ref();
        let manager = manager.context("This host serves no OAuth2 callback")?;
        let docs = self.documents.as_ref().context("no workflow documents")?;
        let doc = docs.connection(id, Some(&ctx.subject)).await?;
        let (id, state) = (&doc.header.id, &doc.state[GLOBAL]);
        // The sign-in stores a token on the connection.
        ensure!(ctx.authorize(id, Right::Write).await?, Fault::FORBIDDEN);
        ensure!(
            state["authType"] == "OAUTH2",
            "This connection does not sign in with OAuth2"
        );
        let callback = manager.redirect(args["redirectUri"].as_str())?;
        let back = session::back(args, ctx.origin())?;
        let config = &state["config"];
        let mut props = config.as_object().cloned().unwrap_or_default();
        props.retain(|name, _| ![CLIENT_ID, APP, SCOPES, GRANTED].contains(&name.as_str()));

        let piece = piece_of(state["connectorId"].as_str().unwrap_or_default());
        let block = self.newest(piece);
        let block =
            block.with_context(|| format!("This server does not have the piece \"{piece}\""))?;
        let auth = &block.piece()["auth"];
        let mut methods = match auth {
            Value::Array(methods) => methods.iter().collect(),
            method => vec![method],
        };
        methods.retain(|method| method["type"] == "OAUTH2" && method["oauth2"].is_object());
        let method = methods.first();
        let method = method.with_context(|| format!("\"{piece}\" does not sign in with OAuth2"))?;
        if let Some(reason) = method["unsupported"]["reason"].as_str() {
            bail!("Piece \"{piece}\": {reason}");
        }
        let method = &method["oauth2"];
        let mut url = fill(method["authUrl"].as_str().unwrap_or_default(), &props)?;

        let (app, client);
        if let Some(name) = filled(&config[APP]) {
            app = manager.registration_of(name, &callback, "")?;
            client = client_of(&app);
        } else {
            let client_id = filled(&config[CLIENT_ID]);
            let client_id = client_id.context("Set the client ID before connecting")?;
            secret_ref(state, CLIENT_SECRET).context("Save the client secret before connecting")?;
            client = Client::Own;
            app = Registration {
                client_id: client_id.into(),
                secret_label: None,
                redirect_uri: callback.to_string(),
                token_url: String::new(),
                mode: "OWN",
            };
        }
        let token_url = match client {
            Client::Relay => app.token_url.clone(),
            _ => fill(method["tokenUrl"].as_str().unwrap_or_default(), &props)?.into(),
        };
        // It fails here if the rules of the server allow no such address.
        let address = Url::parse(&token_url)?;
        self.egress(&address, client == Client::Relay)?;
        manager.may_send(&client, &address)?;

        let mut nonce = CsrfToken::new_random_len(32).secret().clone();
        if client == Client::Relay {
            nonce = format!("{nonce}.{}", URL_SAFE_NO_PAD.encode(callback.as_str()));
        }
        let state = nonce.as_str();
        let pkce = method["pkce"] == true || matches!(app.mode, "DESKTOP" | "RELAY");
        let verifier = pkce.then(|| CsrfToken::new_random_len(48).secret().clone());
        let verifier = verifier.unwrap_or_default();
        let plain = method["pkceMethod"] == "plain";
        let challenge = match plain {
            true => verifier.clone(),
            false => URL_SAFE_NO_PAD.encode(Sha256::digest(&verifier)),
        };
        let mut wanted = scopes(&config[SCOPES]);
        if wanted.is_empty() {
            wanted = scopes(&method["scope"]);
        }
        let scope = wanted.join(" ");
        // Without these two, Google gives no refresh token.
        let prompt = method["prompt"].as_str().unwrap_or("consent");
        let mut params = vec![
            ("response_type", "code"),
            ("client_id", app.client_id.as_str()),
            ("redirect_uri", app.redirect_uri.as_str()),
            ("state", state),
            ("access_type", "offline"),
        ];
        if !scope.is_empty() {
            params.push(("scope", &scope));
        }
        if prompt != "omit" {
            params.push(("prompt", prompt));
        }
        if pkce {
            params.push(("code_challenge", &challenge));
            let kind = if plain { "plain" } else { "S256" };
            params.push(("code_challenge_method", kind));
        }
        set(&mut url, &params);
        let extra = method["extra"].as_object().into_iter().flatten();
        let extra = extra.filter_map(|(name, value)| Some((name.as_str(), value.as_str()?)));
        set(&mut url, &extra.collect::<Vec<_>>());

        let sign_in = SignIn {
            person: ctx.subject.clone(),
            redirect_uri: app.redirect_uri.clone(),
            source: Source {
                client,
                client_id: app.client_id.clone(),
                token_url,
                method: method["authorizationMethod"].as_str().map(str::to_owned),
            },
        };
        let expires = manager
            .keep_attempt(id, callback.as_str(), back, state, verifier, sign_in)
            .await?;
        Ok(
            json!({"authorizationUrl":url.as_str(),"state":state,"redirectUri":app.redirect_uri,
            "expiresAt":expires}),
        )
    }
    fn egress(&self, url: &Url, trusted: bool) -> Result<Egress> {
        Egress::new(&self.limits.allow_addresses, url, trusted)
    }
    /// Ask the provider for a token, as the client of the connection.
    async fn token(
        &self,
        manager: &Manager,
        connection: (&str, &Value),
        source: &Source,
        form: &[(&str, &str)],
    ) -> Result<Map<String, Value>> {
        let (id, state) = connection;
        let url = Url::parse(&source.token_url)?;
        manager.may_send(&source.client, &url)?;
        let vault = &manager.0.vault;
        let secret = match &source.client {
            Client::Own => {
                let reference = secret_ref(state, CLIENT_SECRET);
                let reference = reference.and_then(|entry| entry["ref"].as_str());
                let reference = reference.context("Save the client secret before connecting")?;
                let secret = vault.get(reference, Some(id)).await.ok();
                Some(secret.context("The client secret of this connection is unavailable")?)
            }
            Client::App(Some(label)) => {
                let secret = vault.setting(label).await?;
                Some(secret.context("missing OAuth client registration")?.1)
            }
            Client::App(None) | Client::Relay => None,
        };
        let secret = secret.as_ref().map(|secret| secret.expose());
        let mut sent: Vec<_> = form.iter().map(|(_, value)| *value).collect();
        sent.extend(secret);
        let mut form = form.to_vec();
        let mut basic = None;
        match secret {
            Some(secret) if source.method.as_deref() == Some("HEADER") => {
                basic = Some((source.client_id.as_str(), secret));
            }
            _ => {
                form.push(("client_id", &source.client_id));
                form.extend(secret.map(|secret| ("client_secret", secret)));
            }
        }
        let egress = self.egress(&url, source.client == Client::Relay)?;
        fields(&post_form(url, egress, &form, basic).await?, &sent)
    }
    /// The name of the connection, and the account that started the sign-in.
    pub(super) async fn signing_in(&self, id: &str, sign_in: &SignIn) -> Result<(String, String)> {
        let docs = self.documents.as_ref().context("no workflow documents")?;
        let doc = docs.connection(id, None).await?;
        let name = filled(&doc.state[GLOBAL]["name"]).unwrap_or(id);
        let person = &sign_in.person;
        let person = person.address.as_ref().or(person.key.as_ref());
        Ok((name.into(), person.cloned().unwrap_or_default()))
    }
    /// Somebody confirmed the code that the browser came back with. Nobody
    /// signs this request in: the state vouches for the person who started it.
    pub(super) async fn finish_sign_in(
        &self,
        manager: &Manager,
        connection: &str,
        callback: &str,
        verifier: &str,
        sign_in: &SignIn,
        query: &callback::ResponseQuery,
    ) -> Result<()> {
        if let Some(error) = &query.error {
            let text = query.error_description.as_ref().unwrap_or(error);
            bail!("The provider refused the sign-in: {}", shown(text, &[]));
        }
        let code = query.code.as_deref().filter(|code| !code.is_empty());
        let code = code.context("The provider sent no authorization code")?;
        let docs = self.documents.as_ref().context("no workflow documents")?;
        let person = docs.acting_for(&sign_in.person).await?;
        ensure!(
            person.can_open(connection).await?
                && person.authorize(connection, Right::Write).await?,
            "You can no longer change this connection"
        );
        let doc = docs.connection(connection, None).await?;
        let state = &doc.state[GLOBAL];
        let config = &state["config"];
        let source = &sign_in.source;
        let same = match filled(&config[APP]) {
            Some(app) => manager.is_app(app, &Url::parse(callback)?, sign_in),
            None => source.client == Client::Own && config[CLIENT_ID] == source.client_id,
        };
        ensure!(same && state["authType"] == "OAUTH2", CHANGED);

        let mut form = vec![
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", sign_in.redirect_uri.as_str()),
        ];
        if !verifier.is_empty() {
            form.push(("code_verifier", verifier));
        }
        let answer = self
            .token(manager, (connection, state), source, &form)
            .await?;
        let now = manager.now().await?.round() as u64;
        let tokens = token_set(answer, source, &sign_in.redirect_uri, None, now);
        self.keep_token(manager, connection, sign_in, &tokens)
            .await?;
        // What an app can do, so that it knows when it has to ask for more.
        let granted = tokens["scope"].as_str().unwrap_or_default();
        let granted = granted.split(|c: char| c.is_whitespace() || c == ',');
        let mut granted: Vec<_> = granted
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        if granted.is_empty() {
            granted = scopes(&config[SCOPES]);
        }
        if !granted.is_empty() {
            let value = json!({"name":GRANTED,"value":granted});
            let action = Action::new("SET_CONFIG_VALUE", value);
            docs.write(connection, vec![action]).await?;
        }
        let checked = self.check_connection(connection).await?;
        ensure!(
            checked.ok,
            "{}",
            checked
                .detail
                .as_deref()
                .unwrap_or("Connection check failed")
        );
        Ok(())
    }
    async fn keep_token(
        &self,
        manager: &Manager,
        id: &str,
        sign_in: &SignIn,
        tokens: &Value,
    ) -> Result<()> {
        let docs = self.documents.as_ref().context("no workflow documents")?;
        let doc = docs.connection(id, None).await?;
        let state = &doc.state[GLOBAL];
        let vault = &manager.0.vault;
        let person = sign_in.person.address.as_deref();
        let value = Zeroizing::new(tokens.to_string());
        let grant = |stat: &ph_secrets::SecretStat, version| -> Result<Commit> {
            let key = grant_key(id);
            let stored = Stored {
                reference: stat.reference.clone(),
                version,
                source: sign_in.source.clone(),
            };
            let mut batch = Commit::default();
            batch.put(TOKENS, &key, manager.sealed(TOKENS, &key, &stored)?);
            Ok(batch)
        };
        let entry = secret_ref(state, TOKEN);
        let reference = entry.and_then(|entry| entry["ref"].as_str());
        if let Some(reference) = reference
            && let Ok(stat) = vault.stat(reference).await
            && stat.status == ph_secrets::Status::Active
            && stat.owned_by(Some(id))
            && (stat.created_by.is_none() || stat.can_change(person))
        {
            let batch = grant(&stat, stat.version + 1)?;
            vault
                .update_with(reference, Some(id), stat.version, Some(&value), batch)
                .await?;
            return Ok(());
        }
        // Nobody overwrites the secret of somebody else.
        let name = filled(&state["name"]).unwrap_or("connection");
        let label = format!("{name} · OAuth2 token");
        let stat = vault.create(Some(id), Some(&label), person, &value).await?;
        let kept = async {
            self.store.commit(grant(&stat, stat.version)?).await?;
            let entry = entry.and_then(|entry| entry["id"].as_str());
            let entry = entry.map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned);
            let input = json!({"id":entry,"name":TOKEN,"ref":stat.reference});
            let action = Action::new("SET_SECRET_REF", input);
            docs.write(id, vec![action]).await
        };
        if let Err(error) = kept.await {
            let reference = &stat.reference;
            let _ = vault.update(reference, Some(id), stat.version, None).await;
            return Err(error);
        }
        Ok(())
    }
    /// The token of a connection, if this server can refresh it.
    async fn grant_of(
        &self,
        manager: &Manager,
        id: &str,
        reference: &str,
    ) -> Result<Option<Grant>> {
        let key = grant_key(id);
        let Some(row) = self.store.get(TOKENS, &key).await?.value else {
            return Ok(None);
        };
        let stored: Stored = manager.open_record(TOKENS, &key, &row)?;
        // The credential says itself what is wrong with a secret.
        let Ok(stat) = manager.0.vault.stat(reference).await else {
            return Ok(None);
        };
        if stored.reference != reference || stored.version != stat.version {
            return Ok(None);
        }
        let Ok(secret) = manager.0.vault.get(reference, Some(id)).await else {
            return Ok(None);
        };
        let tokens: Value = serde_json::from_str(secret.expose()).unwrap_or_default();
        let (Some(_), Some(seconds), Some(claimed)) = (
            filled(&tokens["refresh_token"]),
            tokens["expires_in"].as_f64(),
            tokens["claimed_at"].as_f64(),
        ) else {
            return Ok(None);
        };
        let ends = claimed + seconds;
        Ok(Some(Grant {
            source: stored.source,
            version: stat.version,
            tokens,
            ends,
            // A short token would otherwise be due as soon as it exists.
            due: ends - f64::min(900., seconds / 2.),
        }))
    }
    /// Get a new token shortly before the old one ends. Without one, the old
    /// one is good until its end.
    pub(crate) async fn refresh_sign_in(&self, id: &str, state: &Value) -> Result<()> {
        let reference = secret_ref(state, TOKEN).and_then(|entry| entry["ref"].as_str());
        let (Some(manager), Some(reference)) = (&self.oauth, reference) else {
            return Ok(());
        };
        let name = format!("workflow.oauth.refresh/{reference}");
        let actor = uuid::Uuid::new_v4().to_string();
        let deadline = ph_rt::time::Instant::now() + Duration::from_secs(18);
        loop {
            let Some(grant) = self.grant_of(manager, id, reference).await? else {
                return Ok(());
            };
            let now = manager.now().await?;
            if now < grant.due {
                return Ok(());
            }
            let lease = match self.store.acquire_lease(&name, &actor, 20_000).await {
                Ok(lease) => lease,
                // Somebody else gets the new one.
                Err(StoreError::Conflict(_)) if now < grant.ends => return Ok(()),
                Err(StoreError::Conflict(_)) if ph_rt::time::Instant::now() < deadline => {
                    ph_rt::time::sleep(Duration::from_millis(80)).await;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let renewed = self
                .renew_token(manager, id, state, reference, &lease)
                .await;
            self.store.release_lease(&lease).await?;
            return renewed;
        }
    }
    async fn renew_token(
        &self,
        manager: &Manager,
        id: &str,
        state: &Value,
        reference: &str,
        lease: &Lease,
    ) -> Result<()> {
        let grant = self.grant_of(manager, id, reference).await?;
        let Some(grant) = grant else { return Ok(()) };
        if manager.now().await? < grant.due {
            return Ok(());
        }
        let mut source = grant.source;
        if source.client == Client::Own
            && let Some(client_id) = filled(&state["config"][CLIENT_ID])
        {
            source.client_id = client_id.into();
        }
        let refresh = grant.tokens["refresh_token"].as_str().unwrap_or_default();
        let form = [("grant_type", "refresh_token"), ("refresh_token", refresh)];
        let answer = self.token(manager, (id, state), &source, &form).await;
        let now = manager.now().await?;
        let answer = match answer {
            Ok(answer) => answer,
            Err(error) if ph_sdk::reactor::is_outage(&error) => return Err(error),
            Err(error) => {
                let message = format!("Refreshing the OAuth2 token failed; reconnect: {error}");
                if ends_sign_in(&error) {
                    self.note_refusal(id, &message).await;
                }
                if now < grant.ends {
                    tracing::warn!(
                        connection = id,
                        "an OAuth2 token could not be refreshed and is used until it ends: {error}"
                    );
                    return Ok(());
                }
                bail!("{message}");
            }
        };
        let redirect_uri = grant.tokens["redirect_url"].as_str().unwrap_or_default();
        let before = Some(&grant.tokens);
        let tokens = token_set(answer, &source, redirect_uri, before, now.round() as u64);
        let key = grant_key(id);
        let stored = Stored {
            reference: reference.to_owned(),
            version: grant.version + 1,
            source,
        };
        let mut batch = Commit::default();
        batch.fence(lease);
        batch.put(TOKENS, &key, manager.sealed(TOKENS, &key, &stored)?);
        let value = Zeroizing::new(tokens.to_string());
        let vault = &manager.0.vault;
        let kept = vault
            .update_with(reference, Some(id), grant.version, Some(&value), batch)
            .await;
        if let Err(error) = kept {
            // A sign-in in the meantime has a newer token.
            let now = vault.stat(reference).await?.version;
            ensure!(now != grant.version, error);
        }
        Ok(())
    }
    /// The provider ended the sign-in. Whoever sees the connection has to know,
    /// but a revocation stays one.
    async fn note_refusal(&self, id: &str, message: &str) {
        let Some(docs) = &self.documents else { return };
        let noted = async {
            let doc = docs.connection(id, None).await?;
            let state = &doc.state[GLOBAL];
            let known = state["status"] == "ERROR" && state["lastError"] == message;
            if known || state["status"] == "REVOKED" {
                return Ok(());
            }
            let at = crate::blocks::iso(self.store.now_ms().await?)?;
            let result = json!({"status":"ERROR","checkedAt":at,"error":message});
            let action = Action::new("RECORD_CHECK_RESULT", result);
            docs.write(id, vec![action]).await
        };
        if let Err(error) = noted.await {
            tracing::warn!(connection = id, %error, "a refused sign-in could not be recorded");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn answer(status: u16, content_type: &str, body: &str) -> Answer {
        Answer {
            status,
            content_type: content_type.into(),
            body: Zeroizing::new(body.into()),
        }
    }
    #[test]
    fn an_address_gets_the_settings_of_the_connection() -> Result<()> {
        let props = json!({"region":"eu west/1","port":5,"on":true});
        let props = props.as_object().context("props")?;
        assert_eq!(
            fill("https://x.test/{region}/{port}?a={}", props)?.path(),
            "/eu%20west%2F1/5"
        );
        let missing = fill("https://x.test/{on}", props).err().context("set")?;
        assert_eq!(missing.to_string(), "Set \"on\" before connecting");
        for wrong in ["javascript:alert(1)", "https://me:pw@x.test/", "x.test"] {
            assert!(fill(wrong, props).is_err(), "{wrong}");
        }
        Ok(())
    }
    #[test]
    fn a_refusal_does_not_repeat_what_the_server_sent() -> Result<()> {
        let json = "application/json";
        let body = r#"{"error":"invalid_grant","error_description":"bad a+b/c and a%2Bb%2Fc"}"#;
        let error = fields(&answer(400, json, body), &["a+b/c"]).err();
        let error = error.context("accepted")?;
        assert_eq!(
            error.to_string(),
            "Token endpoint refused (invalid_grant): bad [redacted:secret] and [redacted:secret]"
        );
        let slack = r#"{"ok":false,"error":"bad_code"}"#;
        for (status, kind, body, message) in [
            (200, json, slack, "Token endpoint refused (bad_code)"),
            (500, json, "{}", "Token endpoint refused (500)"),
            (
                302,
                json,
                "",
                "Token endpoint answered 302 with a body that is not JSON",
            ),
            (
                200,
                json,
                "{}",
                "Token endpoint answered without an access_token",
            ),
        ] {
            let error = fields(&answer(status, kind, body), &[]).err();
            assert_eq!(error.context("accepted")?.to_string(), message);
        }
        let form = "application/x-www-form-urlencoded; charset=utf-8";
        let fields = fields(&answer(200, form, "access_token=a%20b&expires_in=60"), &[])?;
        assert_eq!(fields["access_token"], "a b");
        Ok(())
    }
}
