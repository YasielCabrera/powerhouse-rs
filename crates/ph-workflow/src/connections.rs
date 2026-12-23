//! The credentials of connection documents. The document names its secrets and
//! never has their values. The vault gives a value only to the connection that
//! it was stored for.
use crate::{Engine, Failure, Result, Secret, Value, json};
use anyhow::{Context, bail, ensure};
use ph_sdk::{GLOBAL, Subject, system_models::connection};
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
fn signed_in(state: &Value, mut secrets: BTreeMap<String, String>) -> Result<Secret> {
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

impl Engine {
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
        let Some(docs) = self.documents.as_ref().filter(|docs| docs.covers(flow)) else {
            let secret = self.secrets.resolve(flow, piece, id).await;
            return secret
                .map(Some)
                .map_err(|_| unavailable("connection unavailable".into()));
        };
        let found = async {
            // The document has to own its secrets, and `id` can be its slug.
            let doc = docs.connection(id, publisher).await?;
            self.connection_credential(&doc.header.id, &doc.state[GLOBAL], piece)
                .await
        };
        found.await.map_err(|error| unavailable(error.to_string()))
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
