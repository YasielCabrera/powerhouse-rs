//! Host-owned OAuth2 connections. The caller sees status and the browser
//! authorization URL. Only the registered action for the owning workflow
//! receives the access token. Refresh tokens never leave the encrypted host.
mod apps;
mod callback;
mod documents;
mod session;
mod token;
use crate::{Result, Secret, Secrets, Value, async_trait, digest, json};
use anyhow::{Context, ensure};
pub use apps::{App, Clients, Connection, Relay, Settings};
use apps::{Publisher, Registration, endpoint, loopback};
pub use callback::router;
use oauth2::url::Url;
use ph_secrets::Vault;
use ph_store::{Commit, Store};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{collections::BTreeMap, sync::Arc};

pub const CALLBACK: &str = "/api/@powerhousedao/switchboard/oauth/callback";
// A rotation of the master key encrypts the records of both again.
use ph_secrets::{OAUTH_ATTEMPTS as ATTEMPTS, OAUTH_GRANTS as TOKENS};
const ATTEMPT_LIFETIME: u64 = 600_000;
const EXCHANGE_GRACE: u64 = 120_000;

#[derive(Clone)]
pub struct Manager(Arc<Host>);
struct Host {
    store: Arc<dyn Store>,
    vault: Vault,
    callback: String,
    issuers: BTreeMap<String, Publisher>,
    connections: BTreeMap<String, Connection>,
    http: reqwest::Client,
}
impl Manager {
    pub async fn open(
        settings: Settings,
        store: Arc<dyn Store>,
        vault: Vault,
        public_url: Option<&str>,
        prefix: &str,
    ) -> Result<Self> {
        settings.validate()?;
        let mut issuers = BTreeMap::new();
        let strict = !settings.apps.is_empty();
        for app in settings.apps {
            issuers.insert(app.id.clone(), Publisher::load(app, &vault).await?);
        }
        let path = format!("{prefix}{CALLBACK}");
        let callback = match public_url {
            // Without an app, the start must not depend on this. A sign-in
            // checks the address.
            Some(origin) => {
                let base = match strict {
                    true => endpoint(origin)?,
                    false => Url::parse(origin)?,
                };
                ensure!(
                    base.path() == "/" && base.query().is_none(),
                    "expected public origin"
                );
                base.join(&path)?.to_string()
            }
            None => path,
        };
        let connections = settings
            .connections
            .into_iter()
            .map(|c| (c.id.clone(), c))
            .collect();
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(15))
            .build()?;
        Ok(Self(Arc::new(Host {
            store,
            vault,
            callback,
            issuers,
            connections,
            http,
        })))
    }
    pub fn callback_url(&self) -> &str {
        &self.0.callback
    }
    pub fn connection(&self, id: &str) -> Option<&Connection> {
        self.0.connections.get(id)
    }
    fn redirect(&self, requested: Option<&str>) -> Result<Url> {
        if !self.0.callback.starts_with('/') {
            return endpoint(&self.0.callback);
        }
        let url = endpoint(
            requested.context("provide the local redirectUri or configure a public URL")?,
        )?;
        ensure!(
            loopback(&url) && url.path() == self.0.callback && url.query().is_none(),
            "redirectUri must name this host's local callback"
        );
        Ok(url)
    }
    pub fn mode(&self, id: &str, requested: Option<&str>) -> &'static str {
        let Some(app) = self.0.issuers.get(id) else {
            return "NONE";
        };
        let Ok(url) = self.redirect(requested) else {
            return "NONE";
        };
        app.registration(&url, "").map_or("NONE", |c| c.mode)
    }
    fn registration(&self, connection: &Connection, callback: &Url) -> Result<Registration> {
        self.0
            .issuers
            .get(&connection.app_id)
            .and_then(|app| app.registration(callback, &connection.token_url))
            .context("no matching OAuth client for this host")
    }
    fn open_record<T: DeserializeOwned>(
        &self,
        collection: &str,
        key: &str,
        value: &Value,
    ) -> Result<T> {
        let text = self.0.vault.open_record(
            collection,
            key,
            value["sealed"]
                .as_str()
                .context("invalid encrypted OAuth record")?,
        )?;
        serde_json::from_str(text.expose()).map_err(|_| anyhow::anyhow!("invalid OAuth record"))
    }
    fn sealed(&self, collection: &str, key: &str, row: &impl Serialize) -> Result<Value> {
        let text = zeroize::Zeroizing::new(serde_json::to_string(row)?);
        Ok(json!({"sealed":self.0.vault.seal_record(collection,key,&text)?}))
    }
    pub(crate) fn validate(&self, flows: &BTreeMap<String, Arc<crate::Workflow>>) -> Result<()> {
        for c in self.0.connections.values() {
            let flow = flows
                .get(&c.workflow_id)
                .context("missing owning workflow for OAuth connection")?;
            ensure!(
                flow.definition
                    .steps
                    .iter()
                    .any(|s| s.piece_name == c.connector_id
                        && s.connection_id.as_ref() == Some(&c.id))
                    || flow
                        .definition
                        .trigger
                        .as_ref()
                        .is_some_and(|s| s.piece_name == c.connector_id
                            && s.connection_id.as_ref() == Some(&c.id)),
                "OAuth connection is not bound to its configured piece"
            );
        }
        for f in flows.values() {
            let check = |piece: &str, id: &Option<String>| -> Result<()> {
                if let Some(c) = id.as_ref().and_then(|k| self.connection(k)) {
                    ensure!(
                        f.id == c.workflow_id && piece == c.connector_id,
                        "OAuth connection owner mismatch"
                    );
                }
                Ok(())
            };
            for s in &f.definition.steps {
                check(&s.piece_name, &s.connection_id)?;
            }
            if let Some(t) = &f.definition.trigger {
                check(&t.piece_name, &t.connection_id)?;
            }
        }
        Ok(())
    }
}

/// Compose OAuth connections with an existing scoped credential provider.
pub(crate) struct Provider(pub Manager, pub Arc<dyn Secrets>);
#[async_trait]
impl Secrets for Provider {
    async fn resolve(&self, workflow: &str, piece: &str, id: &str) -> Result<Secret> {
        let Some(c) = self.0.connection(id) else {
            return self.1.resolve(workflow, piece, id).await;
        };
        ensure!(
            c.workflow_id == workflow && c.connector_id == piece,
            "connection unavailable"
        );
        self.0.credential(c).await
    }
    fn vault(&self) -> Option<&ph_secrets::Vault> {
        self.1.vault()
    }
}
