//! An optional in-process Switchboard. The desktop runtime keeps exclusive
//! responsibility for the database, account, peer sessions and cache.
use crate::{Workspace, runtime::Runtime};
use anyhow::{Context, Result, ensure};
use futures::{future::BoxFuture, stream::BoxStream};
use ph_switchboard::{Builder, Embedded, api};
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::RwLock;

pub(crate) type Configure = Arc<dyn Fn(&Runtime) -> Result<Builder> + Send + Sync>;

struct Active {
    api: api::Api,
    bearer: Box<dyn Fn() -> Result<String> + Send + Sync>,
    timeout: Duration,
}

/// An application can hand this to background work without handing out
/// the database, a signing key or a TCP address. A call queued before logout
/// can never run as the next account.
#[derive(Clone, Default)]
pub struct GraphClient {
    epoch: Arc<AtomicU64>,
    active: Arc<RwLock<Option<Active>>>,
}
impl GraphClient {
    pub async fn routes(&self) -> Vec<String> {
        self.active
            .read()
            .await
            .as_ref()
            .map(|a| a.api.routes())
            .unwrap_or_default()
    }
    /// Execute as an anonymous caller under the configured access policy.
    pub fn execute<R: Into<String>, Q: Into<api::Request>>(
        &self,
        route: R,
        request: Q,
    ) -> impl Future<Output = Result<api::Response>> + Send + use<R, Q> {
        self.run(route.into(), request.into(), false)
    }
    /// Use a fresh bearer from the active profile. Verification is exactly
    /// the same as for the network host, including configured authorities.
    pub fn authenticated<R: Into<String>, Q: Into<api::Request>>(
        &self,
        route: R,
        request: Q,
    ) -> impl Future<Output = Result<api::Response>> + Send + use<R, Q> {
        self.run(route.into(), request.into(), true)
    }
    pub fn subscribe(
        &self,
        route: impl Into<String>,
        request: impl Into<api::Request>,
    ) -> BoxFuture<'static, Result<BoxStream<'static, api::Response>>> {
        self.stream(route.into(), request.into(), false)
    }
    pub fn subscribe_authenticated(
        &self,
        route: impl Into<String>,
        request: impl Into<api::Request>,
    ) -> BoxFuture<'static, Result<BoxStream<'static, api::Response>>> {
        self.stream(route.into(), request.into(), true)
    }
    fn stream(
        &self,
        route: String,
        request: api::Request,
        sign: bool,
    ) -> BoxFuture<'static, Result<BoxStream<'static, api::Response>>> {
        self.with_session(sign, move |api, identity| async move {
            api.subscribe(&route, identity, request).await
        })
    }
    fn run(
        &self,
        route: String,
        request: api::Request,
        sign: bool,
    ) -> impl Future<Output = Result<api::Response>> + Send + use<> {
        self.with_session(sign, move |api, identity| async move {
            api.execute(&route, identity, request).await
        })
    }
    fn with_session<T: Send + 'static, F: Future<Output = Result<T>> + Send + 'static>(
        &self,
        sign: bool,
        run: impl FnOnce(api::Api, api::Identity) -> F + Send + 'static,
    ) -> BoxFuture<'static, Result<T>> {
        let client = self.clone();
        let generation = self.epoch.load(Ordering::SeqCst);
        Box::pin(async move {
            let guard = client.active.read().await;
            ensure!(
                generation == client.epoch.load(Ordering::SeqCst),
                "DesktopSessionChanged"
            );
            let service = guard.as_ref().context("EmbeddedSwitchboardUnavailable")?;
            let api = &service.api;
            api.host.reactor.check_author()?;
            tokio::time::timeout(service.timeout, async {
                let identity = if sign {
                    let header = (service.bearer)()?;
                    api.host.authenticate_request(Some(&header)).await?
                } else {
                    api::Identity::default()
                };
                run(api.clone(), identity).await
            })
            .await
            .context("embedded GraphQL deadline exceeded")?
        })
    }
}

#[derive(Default)]
pub(crate) struct LocalHost {
    pub configure: Option<Configure>,
    pub client: GraphClient,
    pub active: Option<Embedded>,
}
impl LocalHost {
    pub async fn stop(&mut self) -> Result<()> {
        self.client.epoch.fetch_add(1, Ordering::SeqCst);
        // Drain requests before retiring their schemas and package workers.
        self.client.active.write().await.take();
        if let Some(host) = self.active.take() {
            host.close().await?;
        }
        Ok(())
    }
}

impl Workspace {
    /// Start services once for this profile and recreate them on account
    /// changes. The callback may register graphs, processors and tasks.
    pub async fn embed(
        &mut self,
        configure: impl Fn(&Runtime) -> Result<Builder> + Send + Sync + 'static,
    ) -> Result<()> {
        ensure!(
            self.host.active.is_none(),
            "a desktop Switchboard is already active"
        );
        self.host.configure = Some(Arc::new(configure));
        self.mount_services().await
    }
    pub(crate) async fn mount_services(&mut self) -> Result<()> {
        let Some(configure) = &self.host.configure else {
            return Ok(());
        };
        let host = configure(&self.runtime)?
            .mount(&self.runtime, &self.attachments)
            .await?;
        let bearer = self
            .runtime
            .token_provider(60, host.api.host.tokens.audience.clone());
        let timeout = host.request_timeout();
        self.sync = host.api.host.sync.clone();
        let api = host.api.clone();
        self.host.active = Some(host);
        let mut guard = self.host.client.active.write().await;
        self.host.client.epoch.fetch_add(1, Ordering::SeqCst);
        *guard = Some(Active {
            api,
            bearer: Box::new(bearer),
            timeout,
        });
        Ok(())
    }
    pub fn graphql(&self) -> GraphClient {
        self.host.client.clone()
    }
}
