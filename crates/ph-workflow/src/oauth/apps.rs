use super::*;
use std::path::{Path, PathBuf};

/// Deployment-only client registrations. Client secrets live in files and in
/// the local encrypted vault. They never enter a workflow definition.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct App {
    pub id: String,
    #[serde(default)]
    pub clients: Clients,
    pub relay: Option<Relay>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Clients {
    pub desktop: Option<PathBuf>,
    pub web: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Relay {
    pub client_id: String,
    pub redirect_uri: String,
    pub token_url: String,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Settings {
    /// The OAuth applications.
    pub apps: Vec<App>,
    /// The connections that an account can authorize.
    pub connections: Vec<Connection>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Connection {
    pub id: String,
    pub name: String,
    pub workflow_id: String,
    pub connector_id: String,
    pub app_id: String,
    pub auth_url: String,
    pub token_url: String,
    #[serde(default)]
    pub scopes: Vec<String>,
    pub prompt: Option<String>,
    #[serde(default)]
    pub basic_auth: bool,
    /// Providers using a shared callback can supply the issuer response
    /// parameter. Require an exact match when an issuer is configured.
    pub issuer: Option<String>,
}

pub(super) fn loopback(url: &Url) -> bool {
    matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"))
}
pub(super) fn endpoint(source: &str) -> Result<Url> {
    let url = Url::parse(source).context("invalid OAuth endpoint")?;
    ensure!(
        url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
            && (url.scheme() == "https" || (url.scheme() == "http" && loopback(&url))),
        "OAuth endpoints must use HTTPS or local loopback"
    );
    Ok(url)
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._@/".contains(&b))
}

impl Settings {
    pub fn resolve_paths(&mut self, base: &Path) {
        for app in &mut self.apps {
            for path in [&mut app.clients.desktop, &mut app.clients.web]
                .into_iter()
                .flatten()
            {
                *path = base.join(&*path);
            }
        }
    }
    pub fn validate(&self) -> Result<()> {
        let mut apps = std::collections::BTreeSet::new();
        for app in &self.apps {
            ensure!(
                valid_id(&app.id) && apps.insert(&app.id),
                "invalid or duplicate OAuth app"
            );
            ensure!(
                app.clients.web.is_some() || app.clients.desktop.is_some() || app.relay.is_some(),
                "missing OAuth client"
            );
            if let Some(r) = &app.relay {
                ensure!(
                    !r.client_id.is_empty()
                        && endpoint(&r.redirect_uri)?.scheme() == "https"
                        && endpoint(&r.token_url)?.scheme() == "https",
                    "invalid OAuth relay"
                );
            }
        }
        let mut connections = std::collections::BTreeSet::new();
        for c in &self.connections {
            ensure!(
                valid_id(&c.id)
                    && connections.insert(&c.id)
                    && !c.name.is_empty()
                    && !c.workflow_id.is_empty()
                    && !c.connector_id.is_empty()
                    && apps.contains(&c.app_id),
                "invalid OAuth connection or unknown app"
            );
            ensure!(
                c.scopes.iter().all(|s| !s.is_empty()
                    && s.bytes()
                        .all(|b| b.is_ascii_graphic() && !matches!(b, b'"' | b'\\'))),
                "invalid OAuth scope"
            );
            let auth = endpoint(&c.auth_url)?;
            ensure!(
                !auth.query_pairs().any(|(k, _)| matches!(
                    k.as_ref(),
                    "state"
                        | "code_challenge"
                        | "code_challenge_method"
                        | "redirect_uri"
                        | "response_type"
                        | "client_id"
                        | "prompt"
                        | "scope"
                        | "access_type"
                        | "client_secret"
                )),
                "duplicate OAuth parameter"
            );
            let token = endpoint(&c.token_url)?;
            ensure!(
                loopback(&auth) == loopback(&token),
                "OAuth endpoints must agree on loopback"
            );
            if let Some(issuer) = &c.issuer {
                endpoint(issuer)?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Serialize)]
pub(super) struct Registration {
    pub client_id: String,
    pub secret_label: Option<String>,
    pub redirect_uri: String,
    pub token_url: String,
    pub mode: &'static str,
}

pub(super) struct Client {
    client_id: String,
    label: Option<String>,
}
pub(super) struct Publisher {
    desktop: Option<Client>,
    web: Option<Client>,
    relay: Option<Relay>,
}
impl Publisher {
    pub async fn load(app: App, vault: &Vault) -> Result<Self> {
        async fn load_client(
            path: Option<PathBuf>,
            id: &str,
            kind: &str,
            vault: &Vault,
        ) -> Result<Option<Client>> {
            let Some(path) = path else { return Ok(None) };
            let bytes = zeroize::Zeroizing::new(
                tokio::fs::read(&path)
                    .await
                    .context("cannot read OAuth client file")?,
            );
            ensure!(bytes.len() <= 1024 * 1024, "OAuth client file too large");
            let v: Value = serde_json::from_slice(&bytes)
                .map_err(|_| anyhow::anyhow!("invalid OAuth client file"))?;
            let client = v
                .get(if kind == "desktop" {
                    "installed"
                } else {
                    "web"
                })
                .unwrap_or(&v);
            let client_id = client["client_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .context("OAuth client file missing client_id")?
                .to_owned();
            let secret = client["client_secret"].as_str().filter(|s| !s.is_empty());
            let label = format!("oauth-app:{id}:{kind}");
            if let Some(secret) = secret {
                if vault
                    .setting(&label)
                    .await?
                    .as_ref()
                    .is_none_or(|(_, s)| s.expose() != secret)
                {
                    vault.set(&label, Some(secret), None).await?;
                }
            } else {
                ensure!(kind == "desktop", "web OAuth client requires a secret");
                vault.set(&label, None, None).await?;
            }
            Ok(Some(Client {
                client_id,
                label: secret.map(|_| label),
            }))
        }
        Ok(Self {
            desktop: load_client(app.clients.desktop, &app.id, "desktop", vault).await?,
            web: load_client(app.clients.web, &app.id, "web", vault).await?,
            relay: app.relay,
        })
    }
    pub fn registration(&self, callback: &Url, token_url: &str) -> Option<Registration> {
        let desktop = loopback(callback);
        let choice = if desktop { &self.desktop } else { &self.web };
        if let Some(client) = choice {
            return Some(Registration {
                client_id: client.client_id.clone(),
                secret_label: client.label.clone(),
                redirect_uri: callback.as_str().into(),
                token_url: token_url.into(),
                mode: if desktop { "DESKTOP" } else { "WEB" },
            });
        }
        if desktop {
            return None;
        }
        self.relay.as_ref().map(|r| Registration {
            client_id: r.client_id.clone(),
            secret_label: None,
            redirect_uri: r.redirect_uri.clone(),
            token_url: r.token_url.clone(),
            mode: "RELAY",
        })
    }
}
