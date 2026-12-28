use super::*;
use serde_json::Map;
use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
};
use zeroize::Zeroizing;

/// Deployment-only client registrations. Client secrets live in files and in
/// the local encrypted vault. They never enter a workflow definition.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct App {
    /// The name of the app. Connections use it.
    pub id: String,
    /// The clients of the app at its provider. An app needs one of them or a
    /// relay.
    #[serde(default)]
    pub clients: Clients,
    /// A service that signs in for this app and keeps its secret.
    pub relay: Option<Relay>,
    /// Where the secret of a client may go for a connection document, as
    /// `host` or `host:port`. Somebody who edits such a document can choose
    /// another provider, and the provider can take its host from the document.
    #[serde(default)]
    pub token_hosts: Vec<String>,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Clients {
    /// The JSON file of the client for a sign-in on this computer. In a Worker,
    /// the name of a secret that has this JSON.
    pub desktop: Option<PathBuf>,
    /// The JSON file of the client for any other sign-in. In a Worker, the name
    /// of a secret that has this JSON.
    pub web: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Relay {
    /// The ID of the client that the relay has at the provider.
    pub client_id: String,
    /// Where the provider sends the browser: an address of the relay, with
    /// HTTPS.
    pub redirect_uri: String,
    /// Where the relay gives out and refreshes the tokens, with HTTPS.
    pub token_url: String,
}

#[derive(Debug, Default, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Settings {
    /// The OAuth applications.
    pub apps: Vec<App>,
    /// The connections that an account can authorize.
    pub connections: Vec<Connection>,
    /// Keep the IDs of the clients in the store too, so that a later start
    /// works without their files. The host sets it.
    #[serde(skip)]
    pub keep_clients: bool,
    /// Where the files of the clients are, on a host without files.
    #[serde(skip)]
    pub clients: Option<ClientSource>,
}
/// Gives the JSON of a client for the name that the settings have as its path.
#[derive(Clone)]
pub struct ClientSource(pub Arc<ReadClient>);
type ReadClient = dyn Fn(&str) -> Option<String> + Send + Sync;
impl std::fmt::Debug for ClientSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClientSource")
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Connection {
    /// The ID that a step or trigger has as its `connectionId`.
    pub id: String,
    /// The name that an editor shows.
    pub name: String,
    /// The workflow that may use the connection.
    pub workflow_id: String,
    /// More workflows that may use it, with the same sign-in.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shared_workflow_ids: Vec<String>,
    /// The name of the piece that gets the token.
    pub connector_id: String,
    /// The app that signs in.
    pub app_id: String,
    /// Where a person signs in. `{shop}` stands for the field `shop` of
    /// `config`.
    pub auth_url: String,
    /// Where the server gets and refreshes the tokens. It can also have fields
    /// of `config`.
    pub token_url: String,
    /// The fields of the connection, such as the name of a shop. The piece gets
    /// them as `auth.props`. Do not put a secret here.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub config: Map<String, Value>,
    /// The scopes to ask for. The provider must grant all of them.
    #[serde(default)]
    pub scopes: Vec<String>,
    /// The `prompt` of the sign-in. `omit` sends none. The default is
    /// `consent`.
    pub prompt: Option<String>,
    /// Send the client ID and its secret in the `Authorization` header.
    #[serde(default)]
    pub basic_auth: bool,
    /// Providers using a shared callback can supply the issuer response
    /// parameter. Require an exact match when an issuer is configured.
    pub issuer: Option<String>,
}

impl Relay {
    /// What is wrong with these settings.
    fn problem(&self) -> Option<&'static str> {
        let secure = |text: &str| endpoint(text).is_ok_and(|url| url.scheme() == "https");
        if self.client_id.is_empty() {
            Some("it has no clientId")
        } else if !secure(&self.redirect_uri) {
            Some("its redirectUri is not an address with HTTPS")
        } else if !secure(&self.token_url) {
            Some("its tokenUrl is not an address with HTTPS")
        } else {
            None
        }
    }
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

/// The host of an address, and its port if it is not the usual one.
fn authority(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_owned(),
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._@/".contains(&b))
}

impl Connection {
    /// Every workflow that may use this connection.
    pub fn workflows(&self) -> impl Iterator<Item = &str> {
        let own = std::iter::once(&self.workflow_id);
        own.chain(&self.shared_workflow_ids).map(String::as_str)
    }
    /// The filled `auth_url`.
    pub(super) fn sign_in_address(&self) -> Result<String> {
        documents::complete(&self.auth_url, &self.config)
    }
    /// The filled `token_url`.
    pub(super) fn token_address(&self) -> Result<String> {
        documents::complete(&self.token_url, &self.config)
    }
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
            for host in &app.token_hosts {
                let url = Url::parse(&format!("https://{host}")).ok();
                ensure!(
                    !host.contains('*')
                        && url.is_some_and(|url| authority(&url) == host.to_lowercase()),
                    "invalid tokenHosts entry \"{host}\" of the OAuth app {}: write only a host, such as oauth2.example.com",
                    app.id
                );
            }
        }
        let mut connections = std::collections::BTreeSet::new();
        for c in &self.connections {
            ensure!(
                valid_id(&c.id)
                    && connections.insert(&c.id)
                    && !c.name.is_empty()
                    && c.workflows().all(|id| !id.is_empty())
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
            let auth = endpoint(&c.sign_in_address()?)?;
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
            let token = endpoint(&c.token_address()?)?;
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

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Client {
    client_id: String,
    label: Option<String>,
}
/// The clients of an earlier start. Their secrets are in the vault.
const KEPT: &str = "identity.oauth-clients";
pub(super) struct Publisher {
    desktop: Option<Client>,
    web: Option<Client>,
    relay: Option<Relay>,
    /// Why the server started without some of them. The callers see this, so it
    /// has no path.
    left_out: BTreeMap<&'static str, String>,
    token_hosts: Vec<String>,
}
/// What the file of a client has.
struct Registered {
    client_id: String,
    secret: Option<Zeroizing<String>>,
}
impl Registered {
    /// The error says what is wrong, and never quotes the file.
    fn parse(bytes: Vec<u8>, kind: &str) -> std::result::Result<Self, &'static str> {
        let bytes = Zeroizing::new(bytes);
        if bytes.len() > 1024 * 1024 {
            return Err("it is larger than 1 MiB");
        }
        let file: Value = serde_json::from_slice(&bytes).map_err(|_| "it is not valid JSON")?;
        // A provider can give out a file of the other kind.
        let keys = match kind {
            "desktop" => ["installed", "web"],
            _ => ["web", "installed"],
        };
        let found = keys.iter().find_map(|key| file.get(key));
        let client = found.unwrap_or(&file);
        let field = |name: &str| client[name].as_str().filter(|text| !text.is_empty());
        let client_id = field("client_id").ok_or("it has no client_id")?;
        let secret = field("client_secret");
        if secret.is_none() && kind != "desktop" {
            return Err("it has no client_secret");
        }
        Ok(Self {
            client_id: client_id.to_owned(),
            secret: secret.map(|secret| Zeroizing::new(secret.to_owned())),
        })
    }
    /// Store the secret, and with `kept` also the ID. None if the store moved.
    async fn keep(
        self,
        key: &str,
        vault: &Vault,
        kept: Option<&dyn Store>,
    ) -> Result<Option<Client>> {
        let label = format!("oauth-app:{key}");
        let secret = self.secret.as_ref().map(|secret| secret.as_str());
        let client = Client {
            client_id: self.client_id,
            label: secret.map(|_| label.clone()),
        };
        let store = async {
            match secret {
                Some(secret) => {
                    let stored = vault.setting(&label).await?;
                    if stored.is_none_or(|(_, stored)| stored.expose() != secret) {
                        vault.set(&label, Some(secret), None).await?;
                    }
                }
                None => {
                    vault.set(&label, None, None).await?;
                }
            }
            if let Some(store) = kept {
                let (found, client) = (store.get(KEPT, key).await?.value, json!(client));
                if found.as_ref() != Some(&client) {
                    let mut commit = Commit::default();
                    commit.put(KEPT, key, client);
                    store.commit(commit).await?;
                }
            }
            anyhow::Ok(())
        };
        let stored = store.await;
        match stored {
            Ok(()) => Ok(Some(client)),
            // The store moved, so it takes no secret, and nobody connects
            // here. The start after a way back does this again.
            Err(error) if matches!(error.downcast_ref(), Some(StoreError::Moved(_))) => {
                tracing::warn!(
                    "the OAuth client {key} is not stored, because the store of this server moved"
                );
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
}
impl Publisher {
    pub fn has(&self, label: &str) -> bool {
        let clients = self.desktop.iter().chain(&self.web);
        clients
            .filter_map(|c| c.label.as_deref())
            .any(|own| own == label)
    }
    /// Whether the secret of this app may go to an address that a connection
    /// document chose.
    pub fn may_send(&self, id: &str, url: &Url) -> Result<()> {
        let host = authority(url);
        ensure!(
            self.token_hosts
                .iter()
                .any(|own| own.eq_ignore_ascii_case(&host)),
            "The app \"{id}\" may not send its secret to {host}. An administrator can add this host to `tokenHosts` of the app"
        );
        Ok(())
    }
    /// With `kept`, a client whose file is gone comes from this store. As in
    /// TypeScript, one that cannot be used is left out, and does not stop the
    /// start.
    pub async fn load(
        app: App,
        source: Option<&ClientSource>,
        vault: &Vault,
        kept: Option<&dyn Store>,
    ) -> Result<Self> {
        let mut left_out = BTreeMap::new();
        let mut clients = [None, None];
        let files = [("desktop", app.clients.desktop), ("web", app.clients.web)];
        for (client, (kind, path)) in clients.iter_mut().zip(files) {
            let Some(path) = path else { continue };
            let key = format!("{}:{kind}", app.id);
            let found = match (read(&path, source).await, kept) {
                (Ok(bytes), _) => match Registered::parse(bytes, kind) {
                    Ok(registered) => Ok(registered.keep(&key, vault, kept).await?),
                    Err(problem) => Err(problem.to_owned()),
                },
                (Err(error), Some(store)) if error.kind() == ErrorKind::NotFound => {
                    match store.get(KEPT, &key).await?.value {
                        Some(client) => Ok(Some(serde_json::from_value(client)?)),
                        None => Err(
                            "it does not exist, and the store has no client of an earlier start"
                                .to_owned(),
                        ),
                    }
                }
                (Err(error), _) if error.kind() == ErrorKind::NotFound => {
                    Err("it does not exist".to_owned())
                }
                (Err(error), _) => Err(format!("it cannot be read ({})", error.kind())),
            };
            match found {
                Ok(found) => *client = found,
                Err(problem) => {
                    tracing::warn!(
                        "the OAuth app \"{}\" has no {kind} client, because of the file {}: {problem}. Correct it and start the server again",
                        app.id,
                        path.display()
                    );
                    left_out.insert(kind, format!("its client file is not usable: {problem}"));
                }
            }
        }
        let relay = app.relay.filter(|relay| {
            let Some(problem) = relay.problem() else {
                return true;
            };
            tracing::warn!(
                "the OAuth app \"{}\" has no relay, because its settings are not usable: {problem}. Correct them and start the server again",
                app.id
            );
            left_out.insert("relay", format!("its relay is not usable: {problem}"));
            false
        });
        let [desktop, web] = clients;
        Ok(Self {
            desktop,
            web,
            relay,
            left_out,
            token_hosts: app.token_hosts,
        })
    }
    /// Why there is no client for this callback, if the settings have one.
    pub fn problem(&self, callback: &Url) -> Option<&str> {
        let kinds: &[&str] = match loopback(callback) {
            true => &["desktop"],
            false => &["web", "relay"],
        };
        let found = kinds.iter().find_map(|kind| self.left_out.get(kind));
        found.map(String::as_str)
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

/// A host without files has only its own source and the clients in its store.
async fn read(path: &Path, source: Option<&ClientSource>) -> std::io::Result<Vec<u8>> {
    if let Some(ClientSource(read)) = source {
        let text = path.to_str().and_then(|name| read(name));
        return text
            .map(String::into_bytes)
            .ok_or(ErrorKind::NotFound.into());
    }
    #[cfg(feature = "native")]
    return tokio::fs::read(path).await;
    #[cfg(not(feature = "native"))]
    Err(std::io::Error::new(
        ErrorKind::NotFound,
        path.display().to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_host_is_only_a_host() {
        let accepts = |host: &str| {
            let app = json!({"id":"mail","clients":{"web":"web.json"},"tokenHosts":[host]});
            let settings = json!({"apps":[app],"connections":[]});
            let settings: Settings = serde_json::from_value(settings).unwrap();
            settings.validate().is_ok()
        };
        for host in ["oauth2.example.com", "OAuth2.example.com", "127.0.0.1:8443"] {
            assert!(accepts(host), "{host}");
        }
        for host in [
            "",
            "*",
            "https://a.example",
            "a.example/token",
            "me@a.example",
        ] {
            assert!(!accepts(host), "{host}");
        }
    }

    #[tokio::test]
    async fn a_kept_client_works_without_its_file() -> Result<()> {
        let folder = tempfile::tempdir()?;
        let file = folder.path().join("web.json");
        let store: Arc<dyn Store> = Arc::new(ph_store::MemoryStore::default());
        let vault = Vault::open(store.clone(), ph_secrets::MasterKey::generate()).await?;
        let load = async |keep: bool| {
            let app = json!({"id":"mail","clients":{"web":file},"tokenHosts":[]});
            let kept = keep.then_some(store.as_ref());
            Publisher::load(serde_json::from_value(app)?, None, &vault, kept).await
        };
        let callback = Url::parse("https://app.example/callback")?;
        let without = async |keep: bool, reason: &str| {
            let publisher = load(keep).await?;
            let address = "https://mail.example/token";
            assert!(publisher.registration(&callback, address).is_none());
            let problem = publisher.problem(&callback).context("no reason")?;
            assert!(problem.contains(reason), "{problem}");
            anyhow::Ok(())
        };
        without(true, "has no client of an earlier start").await?;
        let client = json!({"web":{"client_id":"one","client_secret":"hidden-value"}});
        std::fs::write(&file, client.to_string())?;
        load(true).await?;
        std::fs::remove_file(&file)?;
        // Without an identity in the store, the file is still needed.
        without(false, "it does not exist").await?;
        let publisher = load(true).await?;
        let found = publisher.registration(&callback, "https://mail.example/token");
        let found = found.context("no client")?;
        assert_eq!(found.client_id, "one");
        let label = found.secret_label.context("no secret")?;
        let (_, secret) = vault.setting(&label).await?.context("no secret")?;
        assert_eq!(secret.expose(), "hidden-value");
        let kept = store.get(KEPT, "mail:web").await?.value;
        assert!(!kept.context("no record")?.to_string().contains("hidden"));
        // A store that moved takes no other client, and the server starts.
        let client = json!({"web":{"client_id":"two","client_secret":"another-value"}});
        std::fs::write(&file, client.to_string())?;
        let mut close = Commit::default();
        close.close(&ph_store::Moved {
            to: "https://new.example".into(),
            id: "one".into(),
            at: 1,
            target: None,
        });
        store.commit(close).await?;
        let publisher = load(true).await?;
        let found = publisher.registration(&callback, "https://mail.example/token");
        assert!(found.is_none());
        Ok(())
    }
}
