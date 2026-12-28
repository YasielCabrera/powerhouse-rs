//! The credentials of connection documents. The document names its secrets and
//! never has their values. The vault gives a value only to the connection that
//! it was stored for.
use crate::{Engine, Failure, Result, Secret, Value, json};
use anyhow::{Context, bail, ensure};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use ph_sdk::{Action, GLOBAL, Subject, reactor::is_outage, system_models::connection};
use std::collections::BTreeMap;

/// The piece of a connector ID, which is `<package>[@version]#<short name>`.
pub(crate) fn piece_of(connector: &str) -> &str {
    let Some((package, _)) = connector.rsplit_once('#').filter(|(p, _)| !p.is_empty()) else {
        return connector;
    };
    // The first character of a package with a scope is also an `@`.
    match package.char_indices().skip(1).find(|(_, c)| *c == '@') {
        Some((at, _)) => &package[..at],
        None => package,
    }
}
/// What a piece gets as its sign-in, in the shape of TypeScript, and the parts
/// of it that are secret. None for a connection without credentials.
fn shape(state: &Value, secrets: BTreeMap<String, String>) -> Result<Option<Secret>> {
    let kind = state["authType"].as_str().unwrap_or_default();
    if kind == "OAUTH2" {
        return signed_in(state, secrets).map(Some);
    }
    let parts: Vec<_> = secrets.values().cloned().collect();
    let count = parts.len();
    let mut fields = state["config"].as_object().cloned().unwrap_or_default();
    let shaped = match kind {
        "NONE" => return Ok(None),
        "SECRET_TEXT" => {
            ensure!(
                count == 1,
                "SECRET_TEXT connection must have exactly one secret ref, got {count}"
            );
            json!({"type":kind,"secret_text":parts[0]})
        }
        "BASIC_AUTH" | "CUSTOM_AUTH" => {
            fields.extend(
                secrets
                    .into_iter()
                    .map(|(name, value)| (name, json!(value))),
            );
            if kind == "BASIC_AUTH" {
                json!({"type":kind,"username":fields.get("username"),"password":fields.get("password")})
            } else {
                json!({"type":kind,"props":fields})
            }
        }
        _ => bail!("Auth type \"{kind}\" is not supported yet"),
    };
    Secret::of(&shaped, parts).map(Some)
}
/// A connection keeps `client_id` in its settings. `client_secret` and the
/// tokens of the sign-in are secrets. The others are fields of the piece.
pub(crate) fn signed_in(state: &Value, mut secrets: BTreeMap<String, String>) -> Result<Secret> {
    let client_secret = secrets.remove("client_secret").unwrap_or_default();
    let token = secrets.remove("token");
    let token = token.context("This OAuth2 connection is not signed in; connect it first")?;
    let tokens: Value = serde_json::from_str(&token)
        .ok()
        .context("Stored OAuth2 token is malformed; reconnect")?;
    let mut props = state["config"].as_object().cloned().unwrap_or_default();
    let client = props.remove("client_id").unwrap_or_default();
    let text = |name: &str| tokens[name].as_str().unwrap_or_default();
    let mut shaped = json!({"type":"OAUTH2","client_id":client.as_str().unwrap_or_default(),
        "client_secret":client_secret,"redirect_url":text("redirect_url"),
        "access_token":text("access_token"),"refresh_token":text("refresh_token"),
        "token_type":tokens["token_type"].as_str().unwrap_or("Bearer"),
        "claimed_at":tokens["claimed_at"].as_f64().unwrap_or(0.),"scope":text("scope"),
        "token_url":text("token_url"),"data":tokens["data"].as_object().cloned().unwrap_or_default()});
    if tokens["expires_in"].is_number() {
        shaped["expires_in"] = tokens["expires_in"].clone();
    }
    let mut parts = vec![client_secret];
    parts.extend(["access_token", "refresh_token"].map(|name| text(name).to_owned()));
    parts.extend(secrets.values().cloned());
    tokens_in(&tokens["data"], "", &mut parts);
    props.extend(
        secrets
            .into_iter()
            .map(|(name, value)| (name, json!(value))),
    );
    shaped["props"] = json!(props);
    Secret::of(&shaped, parts)
}
/// Not each text: a scope or the name of a team is no secret.
fn tokens_in(value: &Value, key: &str, found: &mut Vec<String>) {
    match value {
        Value::String(text) => {
            let key = key.to_ascii_lowercase();
            if key.ends_with("token") || key.ends_with("secret") {
                found.push(text.clone());
            }
        }
        Value::Array(items) => items.iter().for_each(|item| tokens_in(item, key, found)),
        Value::Object(map) => map
            .iter()
            .for_each(|(key, item)| tokens_in(item, key, found)),
        _ => {}
    }
}

/// The account of a sign-in, if the provider names a verified address. It is
/// only shown to people, so nobody has to check the signature of the token.
fn account(credential: &Secret) -> Option<String> {
    let shaped: Value = serde_json::from_str(credential.expose()).ok()?;
    let claims = shaped["data"]["id_token"].as_str()?.split('.').nth(1)?;
    let claims = URL_SAFE_NO_PAD.decode(claims.trim_end_matches('=')).ok()?;
    let claims: Value = serde_json::from_slice(&claims).ok()?;
    if claims["email_verified"] == false || claims["email_verified"] == "false" {
        return None;
    }
    text(&claims["email"])
}
fn text(value: &Value) -> Option<String> {
    let text = value.as_str().filter(|text| !text.is_empty());
    text.map(str::to_owned)
}
/// What the check of a connection document found.
pub(crate) struct Checked {
    pub ok: bool,
    pub detail: Option<String>,
    pub label: Option<String>,
}

impl Engine {
    /// Ask the piece whether it accepts the connection, and write the result to
    /// the document. The caller decides who may do this.
    pub(crate) async fn check_connection(&self, id: &str) -> Result<Checked> {
        let docs = self.documents.as_ref().context("no workflow documents")?;
        let doc = docs.connection(id, None).await?;
        let (id, state) = (&doc.header.id, &doc.state[GLOBAL]);
        let before = text(&state["accountLabel"]);
        let revoked = |state: &Value| {
            (state["status"] == "REVOKED").then(|| Checked {
                ok: false,
                detail: Some("Connection is revoked".into()),
                label: before.clone(),
            })
        };
        if let Some(revoked) = revoked(state) {
            return Ok(revoked);
        }
        let checked = match self.probe(id, state).await {
            Ok((detail, label)) => Checked {
                ok: true,
                detail,
                label: label.or_else(|| before.clone()),
            },
            Err(error) if is_outage(&error) => return Err(error),
            Err(error) => Checked {
                ok: false,
                detail: Some(error.to_string()),
                label: before.clone(),
            },
        };
        // The piece took its time, and a result must not undo a revocation.
        let now = docs.connection(id, None).await?;
        if let Some(revoked) = revoked(&now.state[GLOBAL]) {
            return Ok(revoked);
        }
        let at = crate::blocks::iso(self.store.now_ms().await?)?;
        let mut result = json!({"status":if checked.ok{"OK"}else{"ERROR"},"checkedAt":at});
        if !checked.ok {
            result["error"] = json!(checked.detail);
        }
        let mut actions = vec![Action::new("RECORD_CHECK_RESULT", result)];
        if checked.label != before {
            let label = json!({"accountLabel":checked.label});
            actions.push(Action::new("SET_ACCOUNT_LABEL", label));
        }
        docs.write(id, actions).await?;
        Ok(checked)
    }
    /// What there is to say about a connection that works, and its account.
    async fn probe(&self, id: &str, state: &Value) -> Result<(Option<String>, Option<String>)> {
        let kind = state["authType"].as_str().unwrap_or_default();
        if kind == "REACTOR" {
            let config = connection::reactor_config(&state["config"]);
            let config = config.map_err(|error| anyhow::anyhow!("{error}"))?;
            let access = config["access"].as_str().unwrap_or("write");
            return Ok((Some(format!("Local reactor, {access} access")), None));
        }
        let filled = |key: &str| match &state[key] {
            Value::Array(items) => !items.is_empty(),
            Value::Object(fields) => !fields.is_empty(),
            _ => false,
        };
        ensure!(
            kind == "NONE" || filled("secretRefs") || filled("config"),
            "Connection is not configured"
        );
        ensure!(
            kind != "OIDC",
            "OIDC connections are not supported by the runtime yet"
        );
        let piece = piece_of(state["connectorId"].as_str().unwrap_or_default());
        let block = self.newest(piece);
        let block =
            block.with_context(|| format!("This server does not have the piece \"{piece}\""))?;
        let credential = self.connection_credential(id, state, piece).await?;
        let known = credential.as_ref().map(|c| c.known().clone());
        let known = known.unwrap_or_default();
        let safe = |text: &str| known.text(text);
        let found = block.check_auth(credential.as_ref()).await;
        let found = found.map_err(|failure| anyhow::anyhow!("{}", safe(&failure.message)))?;
        if found["ok"] == false {
            let detail = found["detail"].as_str();
            bail!("{}", safe(detail.unwrap_or("Connection check failed")));
        }
        let label = text(&found["label"]).map(|label| safe(&label));
        let label = label.or_else(|| account(credential.as_ref()?));
        let detail = (found["checked"] != true)
            .then(|| "piece declares no auth.validate; credentials resolved".into());
        Ok((detail, label))
    }
    /// The credential of a connection document, if this person may read it.
    pub(crate) async fn document_credential(
        &self,
        id: &str,
        piece: &str,
        person: Option<&Subject>,
    ) -> Result<Option<Secret>> {
        let docs = self.documents.as_ref().context("no workflow documents")?;
        // The document has to own its secrets, and `id` can be its slug.
        let doc = docs.connection(id, person).await?;
        self.connection_credential(&doc.header.id, &doc.state[GLOBAL], piece)
            .await
    }
    /// The credential of a step or trigger. In a workflow document it is a
    /// connection document, which the publisher must be able to read. Taking a
    /// trigger down needs no publisher: whoever registered it had this access.
    pub(crate) async fn credential(
        &self,
        flow: &str,
        piece: &str,
        id: &str,
        publisher: Option<&Subject>,
    ) -> Result<Option<Secret>, Failure> {
        let unavailable = |message: String| Failure::new("ConnectionUnavailable", message);
        if !self
            .documents
            .as_ref()
            .is_some_and(|docs| docs.covers(flow))
        {
            let secret = self.secrets.resolve(flow, piece, id).await;
            return secret.map(Some).map_err(|error| {
                tracing::warn!(connection = id, "a connection is unavailable: {error}");
                unavailable("connection unavailable".into())
            });
        }
        let found = self.document_credential(id, piece, publisher).await;
        found.map_err(|error| unavailable(error.to_string()))
    }
    async fn connection_credential(
        &self,
        id: &str,
        state: &Value,
        piece: &str,
    ) -> Result<Option<Secret>> {
        let connector = state["connectorId"].as_str().unwrap_or_default();
        ensure!(
            !connector.is_empty()
                && connector != connection::REACTOR_CONNECTOR
                && piece_of(connector) == piece,
            "Connection is not available to this block"
        );
        ensure!(
            state["status"] != "REVOKED",
            "Connection \"{}\" is revoked",
            state["name"]
                .as_str()
                .filter(|name| !name.is_empty())
                .unwrap_or(id)
        );
        if state["authType"] == "OAUTH2" {
            // This can take as long as the provider.
            Box::pin(self.refresh_sign_in(id, state)).await?;
        }
        let mut secrets = BTreeMap::new();
        for entry in state["secretRefs"].as_array().into_iter().flatten() {
            let (Some(name), Some(reference)) = (entry["name"].as_str(), entry["ref"].as_str())
            else {
                continue;
            };
            // The vault refuses a reference that belongs to something else.
            let secret = self.secrets.resolve(id, piece, reference).await;
            let secret = secret.map_err(|_| {
                anyhow::anyhow!("The secret \"{name}\" of this connection is unavailable")
            })?;
            secrets.insert(name.to_owned(), secret.expose().to_owned());
        }
        shape(state, secrets)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn shaped(state: Value, secrets: &[(&str, &str)]) -> Result<Value> {
        let secrets = secrets.iter().map(|(k, v)| (k.to_string(), v.to_string()));
        let secret = shape(&state, secrets.collect())?.context("no credential")?;
        Ok(serde_json::from_str(secret.expose())?)
    }
    #[test]
    fn a_connector_names_its_piece() {
        for (connector, piece) in [
            ("@acme/connector-imap#imap", "@acme/connector-imap"),
            ("@acme/connector-imap@1.2.3#imap", "@acme/connector-imap"),
            ("imap@1.2.3#imap", "imap"),
            ("imap", "imap"),
            ("#imap", "#imap"),
        ] {
            assert_eq!(piece_of(connector), piece);
        }
    }
    #[test]
    fn a_connection_has_the_shape_that_a_piece_expects() -> Result<()> {
        let text = json!({"authType":"SECRET_TEXT","config":null});
        assert_eq!(
            shaped(text.clone(), &[("key", "s3cret")])?,
            json!({"type":"SECRET_TEXT","secret_text":"s3cret"})
        );
        assert!(shaped(text, &[]).is_err());
        let basic = json!({"authType":"BASIC_AUTH","config":{"username":"me","other":1}});
        assert_eq!(
            shaped(basic, &[("password", "s3cret")])?,
            json!({"type":"BASIC_AUTH","username":"me","password":"s3cret"})
        );
        let custom = json!({"authType":"CUSTOM_AUTH","config":{"url":"https://x.test"}});
        assert_eq!(
            shaped(custom, &[("key", "s3cret")])?,
            json!({"type":"CUSTOM_AUTH","props":{"url":"https://x.test","key":"s3cret"}})
        );
        let oauth = json!({"authType":"OAUTH2","config":{"client_id":"app","region":"eu"}});
        assert!(shaped(oauth.clone(), &[]).is_err());
        let token =
            json!({"access_token":"at","token_url":"https://x.test/t","data":{"id_token":"it"}});
        let shaped = shaped(
            oauth,
            &[("client_secret", "cs"), ("token", &token.to_string())],
        )?;
        assert_eq!(shaped["access_token"], "at");
        assert_eq!(shaped["props"], json!({"region":"eu"}));
        assert_eq!(shaped["client_secret"], "cs");
        Ok(())
    }
    #[test]
    fn only_secret_values_are_removed_from_an_output() -> Result<()> {
        let state = json!({"authType":"CUSTOM_AUTH","config":{"url":"https://x.test"}});
        let secrets = BTreeMap::from([("key".to_owned(), "s3cret".to_owned())]);
        let secret = shape(&state, secrets)?.context("no credential")?;
        assert_eq!(
            secret.known().text("GET https://x.test?key=s3cret"),
            "GET https://x.test?key=[redacted:secret]"
        );
        Ok(())
    }
}
