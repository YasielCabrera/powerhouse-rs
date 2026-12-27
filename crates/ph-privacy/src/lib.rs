//! Administrative disclosure and staged erasure on the host's durable store.

mod erasure;
mod index;
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
pub use erasure::{ErasureItem, ErasurePlan, ErasureRequest, ItemStatus, PlanItem, RequestStatus};
pub use index::{Secret, header_did};
use ph_api::{FieldRequest, Host, RequestContext, Subgraph};
use ph_extensions::{Runner, Task};
use ph_rt::duty::Duty;
use ph_sdk::{CancellationToken, Reactor};
use ph_store::Entry;
use ph_wire::Fault;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio::sync::{Mutex, Notify};
pub const SCHEMA: &str = include_str!("../schema/privacy.graphql");

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Options {
    /// The most operations that one purge removes without `allowLarge`.
    pub max_purge_operations: u64,
    /// The time between two steps of an open request.
    pub interval_ms: u64,
    /// How long an erasure waits for peers that did not confirm it.
    pub marker_grace_ms: u64,
    /// The time for a request, if the request names none.
    pub deadline_ms: u64,
    /// The time for the purge of one document.
    pub purge_timeout_ms: u64,
}
const DAY: u64 = 86_400_000;
impl Default for Options {
    fn default() -> Self {
        Self {
            max_purge_operations: 200_000,
            interval_ms: 60_000,
            marker_grace_ms: 7 * DAY,
            deadline_ms: 30 * DAY,
            purge_timeout_ms: 15 * 60_000,
        }
    }
}
#[derive(Clone)]
pub struct Privacy {
    host: Host,
    secret: Secret,
    index: Runner,
    lock: Arc<Mutex<()>>,
    /// A new request is there.
    wake: Arc<Notify>,
    options: Options,
    lease_ms: u64,
    recovery: Option<Duration>,
}

async fn scan(reactor: &Reactor, ns: &str, prefix: &str) -> Result<Vec<Entry>> {
    let mut out = Vec::<Entry>::new();
    loop {
        let page = reactor
            .store()
            .scan(ns, prefix, out.last().map(|e| e.key.as_str()), 512)
            .await?;
        let done = page.len() < 512;
        out.extend(page);
        if done {
            return Ok(out);
        }
    }
}
impl Privacy {
    pub fn new(host: Host, secret: Secret, options: Options) -> Result<Self> {
        ensure!(
            !host.read_settings(|auth| auth.is_supreme_admin(None))?,
            "PrivacySubgraphOpenPolicyError"
        );
        ensure!(
            options.interval_ms > 0
                && options.max_purge_operations > 0
                && options.purge_timeout_ms > 0,
            "invalid erasure options"
        );
        let reactor = host.reactor.clone();
        let index = Runner::new(
            reactor.clone(),
            index::Subjects::new(reactor, secret.clone()),
        )?;
        Ok(Self {
            host,
            secret,
            options,
            index,
            lock: Arc::default(),
            wake: Arc::default(),
            lease_ms: 60_000,
            recovery: None,
        })
    }
    /// The platform can take the database back to any moment of this period,
    /// and nobody can remove one document from that. The answer about an
    /// erasure then names the time after which no copy is left there.
    pub fn with_recovery(mut self, period: Option<Duration>) -> Self {
        self.recovery = period;
        self
    }
    /// How long another host waits after this one stops without a release.
    /// The lease is renewed three times in that period.
    pub fn with_lease(mut self, period: Duration) -> Self {
        self.lease_ms = period.as_millis().max(3) as u64;
        self
    }
}

#[async_trait]
impl Subgraph for Privacy {
    fn name(&self) -> &str {
        "privacy"
    }
    fn sdl(&self) -> &str {
        SCHEMA
    }
    async fn resolve(&self, ctx: &RequestContext, field: FieldRequest) -> Result<Value> {
        let user = ctx
            .user()
            .context(Fault::FORBIDDEN.because("Admin access required"))?;
        ensure!(
            ctx.is_admin()?
                && self.host.read_settings(|auth| {
                    !auth.is_supreme_admin(None) && auth.is_supreme_admin(Some(&user.address))
                })?,
            Fault::FORBIDDEN.because("Admin access required")
        );
        let args = &field.arguments;
        let ids = || serde_json::from_value::<Vec<String>>(args["ids"].clone());
        match field.field.as_str() {
            "disclose" => {
                self.disclose(args["identifier"].as_str().context("identifier")?)
                    .await
            }
            "erasurePlan" => Ok(serde_json::to_value(self.plan(ids()?).await?)?),
            "erasureRequest" => Ok(serde_json::to_value(
                self.status(args["requestId"].as_str().context("requestId")?)
                    .await?,
            )?),
            "requestErasure" => {
                let large =
                    serde_json::from_value::<Option<Vec<String>>>(args["allowLarge"].clone())?
                        .unwrap_or_default();
                let deadline = args["deadline"]
                    .as_str()
                    .map(ph_wire::parse_millis)
                    .transpose()?;
                Ok(serde_json::to_value(
                    self.request(ids()?, &user.address, deadline, large).await?,
                )?)
            }
            _ => bail!("unknown privacy operation"),
        }
    }
}
#[ph_rt::async_trait]
impl Task for Privacy {
    fn name(&self) -> &str {
        "privacy.erasure"
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        ph_rt::duty::run_all(&self.duties(), self.host.reactor.growth(), &stop).await
    }
    fn duties(&self) -> Vec<Arc<dyn Duty>> {
        vec![Arc::new(erasure::Erasure::new(self.clone()))]
    }
}
