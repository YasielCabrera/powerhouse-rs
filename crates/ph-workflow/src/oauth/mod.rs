//! Host-owned OAuth2 connections. The caller sees status and the browser
//! authorization URL. Only the registered action for a workflow of the
//! connection receives the access token. The refresh token that the host uses never leaves
//! the encrypted store, except in a connection document.
mod apps;
mod callback;
mod documents;
mod session;
mod token;
use crate::{Result, Secret, Secrets, Value, async_trait, digest, json};
use anyhow::{Context, bail, ensure};
pub use apps::{App, ClientSource, Clients, Connection, Relay, Settings};
use apps::{Publisher, Registration, endpoint, loopback};
pub use callback::router;
use oauth2::url::Url;
use ph_secrets::Vault;
use ph_store::{Commit, Store, StoreError};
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
        let kept = settings.keep_clients.then_some(store.as_ref());
        for app in settings.apps {
            issuers.insert(
                app.id.clone(),
                Publisher::load(app, settings.clients.as_ref(), &vault, kept).await?,
            );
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
        Ok(Self(Arc::new(Host {
            store,
            vault,
            callback,
            issuers,
            connections,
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
        let token_url = connection.token_address()?;
        self.registration_of(&connection.app_id, callback, &token_url)
    }
    /// The client of an app for this callback. The error says why there is none.
    fn registration_of(&self, id: &str, callback: &Url, token_url: &str) -> Result<Registration> {
        let app = self.0.issuers.get(id);
        if let Some(found) = app.and_then(|app| app.registration(callback, token_url)) {
            return Ok(found);
        }
        let kind = if loopback(callback) { "desktop" } else { "web" };
        match self.left_out(id, callback) {
            Some(reason) => bail!(reason),
            None => bail!("The app \"{id}\" has no {kind} client on this host"),
        }
    }
    /// What to do about a client of an app that the settings have, but that is
    /// not usable.
    fn left_out(&self, id: &str, callback: &Url) -> Option<String> {
        let kind = if loopback(callback) { "desktop" } else { "web" };
        let problem = self.0.issuers.get(id)?.problem(callback)?;
        Some(format!(
            "The app \"{id}\" has no {kind} client on this host, because {problem}. An administrator can correct it and start the server again"
        ))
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
            for id in c.workflows() {
                let flow = flows.get(id).with_context(|| {
                    format!("the OAuth connection \"{}\" names the workflow \"{id}\", which the settings do not have", c.id)
                })?;
                let uses = |piece: &str, connection: &Option<String>| {
                    piece == c.connector_id && connection.as_ref() == Some(&c.id)
                };
                let definition = &flow.definition;
                let mut steps = definition.steps.iter();
                let trigger = definition.trigger.as_ref();
                ensure!(
                    steps.any(|s| uses(&s.piece_name, &s.connection_id))
                        || trigger.is_some_and(|t| uses(&t.piece_name, &t.connection_id)),
                    "the workflow \"{id}\" does not use the OAuth connection \"{}\" with the piece \"{}\"",
                    c.id,
                    c.connector_id
                );
            }
        }
        for f in flows.values() {
            let check = |piece: &str, id: &Option<String>| -> Result<()> {
                if let Some(c) = id.as_ref().and_then(|k| self.connection(k)) {
                    ensure!(
                        c.workflows().any(|id| id == f.id) && piece == c.connector_id,
                        "the workflow \"{}\" may not use the OAuth connection \"{}\" with the piece \"{piece}\"",
                        f.id,
                        c.id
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
            c.workflows().any(|id| id == workflow) && c.connector_id == piece,
            "connection unavailable"
        );
        self.0.credential(c).await
    }
    fn vault(&self) -> Option<&ph_secrets::Vault> {
        self.1.vault()
    }
}
