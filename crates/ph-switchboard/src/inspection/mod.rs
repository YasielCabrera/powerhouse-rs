//! Read-side inspection for callers and separate, opt-in controls for operators.
mod admin;
mod identity_admin;
mod keyframes;
mod memory;
mod sync_admin;
mod throttle;
use crate::{Config, maintenance};
pub(super) use admin::Admin;
use anyhow::{Context, Result, bail, ensure};
pub(super) use identity_admin::IdentityAdmin;
use ph_api::{FieldRequest, Host, RequestContext, Subgraph, Value, async_trait, json};
use ph_attachments::{Service, TransferMode};
use ph_extensions::{Monitor, Runner};
use ph_inspector as report;
use ph_rt::time::Instant;
use ph_sdk::DocumentKey;
use ph_wire::Fault;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
pub(super) use sync_admin::SyncAdmin;
use throttle::Throttle;

#[derive(Clone)]
pub(super) struct Inspector {
    host: Host,
    runners: Vec<Runner>,
    monitor: Monitor,
    managed: crate::packages::Packages,
    pub memory: memory::Memory,
    pub(super) keyframes: keyframes::Service,
    pub(super) maintenance: maintenance::Service,
    cache: Option<Service>,
    peers: Vec<String>,
    kind: &'static str,
    facts: Value,
    throttle: Arc<Throttle>,
    slots: Arc<tokio::sync::Semaphore>,
    /// A host with a small memory keeps the history of one document at a time.
    /// [`ph_reactor::Reactor::in_turn`] is not enough, because it lets others
    /// load while a model in a companion runs.
    history: Arc<tokio::sync::Semaphore>,
}

/// As in TypeScript, the same answer for a document that does not exist.
fn unreadable() -> Fault {
    Fault::FORBIDDEN.because("Forbidden: insufficient permissions to read this document")
}
fn text<'a>(args: &'a Value, key: &str) -> Result<&'a str> {
    let v = args[key]
        .as_str()
        .context(Fault::BAD_USER_INPUT.because("missing argument"))?;
    ph_wire::validate_name(v)?;
    Ok(v)
}
impl Inspector {
    pub(super) fn new(
        config: &Config,
        workflows: bool,
        host: &Host,
        runners: &[Runner],
        cache: Option<Service>,
        (monitor, maintenance): (Monitor, maintenance::Service),
        managed: crate::packages::Packages,
    ) -> Self {
        let (engine, storage) = if config.node.memory {
            ("memory", "memory")
        } else if config.node.postgres_env.is_some() {
            ("postgres", "server")
        } else if config.node.hypercore.is_some() {
            ("hypercore", "path")
        } else {
            ("sqlite", "path")
        };
        let facts = report::facts(
            engine,
            storage,
            !config.node.memory,
            workflows,
            false,
            false,
            ["graphql".to_owned()],
        );
        let kind = if config.attachments.bucket.is_some() {
            "s3"
        } else if config.node.memory && config.attachments.directory.is_none() {
            "memory"
        } else {
            "filesystem"
        };
        let peers = config
            .peers
            .iter()
            .filter(|p| p.attachments != TransferMode::Off && p.branch == "main")
            .map(|p| p.id.clone())
            .collect();
        Self {
            host: host.clone(),
            runners: runners.to_vec(),
            monitor,
            keyframes: keyframes::Service::new(host.reactor.clone(), managed.priority().clone()),
            managed,
            maintenance,
            memory: memory::Memory::new(config, host.reactor.clone()),
            facts,
            cache,
            kind,
            peers,
            throttle: Arc::new(Throttle::new(config.server.inspection_calls_per_minute)),
            slots: Arc::new(tokio::sync::Semaphore::new(4)),
            history: Arc::new(tokio::sync::Semaphore::new(1)),
        }
    }

    fn limit(&self, ctx: &RequestContext) -> Result<tokio::sync::SemaphorePermit<'_>> {
        let permit = self
            .slots
            .try_acquire()
            .context("RATE_LIMITED: busy checking integrity")?;
        if ctx.is_listed_admin()? {
            return Ok(permit);
        }
        let user = ctx
            .subject
            .address
            .as_deref()
            .unwrap_or("anonymous")
            .to_ascii_lowercase();
        self.throttle.charge(user, Instant::now())?;
        Ok(permit)
    }
    fn runners(&self) -> Vec<Runner> {
        self.runners
            .iter()
            .cloned()
            .chain(self.managed.runners())
            .collect()
    }
    async fn failed_transfers(&self) -> Result<Vec<Value>> {
        let Some(cache) = &self.cache else {
            return Ok(vec![]);
        };
        let channels = self.host.sync.states_of(&cache.failing_channels()).await?;
        cache.failed_transfers(&channels).await
    }
    async fn processors(&self, field: &str) -> Result<Value> {
        let head = self.host.reactor.store().head().await?;
        let mut status = self.monitor.status();
        status.extend(self.managed.workers());
        ph_extensions::inspect_processors(field, "host", head, &self.runners(), |name| {
            status
                .get(name)
                .is_some_and(|s| !s.running && s.failures > 0)
        })
        .await
    }
}

#[async_trait]
impl Subgraph for Inspector {
    fn name(&self) -> &str {
        "inspection"
    }
    fn sdl(&self) -> &str {
        ph_api::INSPECTION_SDL
    }
    fn custom_field(&self, ty: &str, _: &str) -> bool {
        ty == "ReactorInspection"
    }
    async fn resolve(&self, ctx: &RequestContext, request: FieldRequest) -> Result<Value> {
        ctx.valid()?;
        let field = request.field.as_str();
        let args = &request.arguments;
        let r = &self.host.reactor;
        match field {
            "inspection" => return Ok(json!({})),
            "info" => {
                let mut facts = self.facts.clone();
                if ctx.is_listed_admin()? {
                    facts["access"] = json!({"admin":true,"sql":false})
                }
                return Ok(facts);
            }
            "documentModels" => return Ok(report::models(ctx.models())),
            "loadsModelsOnDemand" => return Ok(json!(false)),
            "drives" => {
                let mut drives = vec![];
                for filter in report::drive_filters() {
                    drives.extend(ctx.find(&filter).await?);
                }
                return report::drives(drives, &args["cursor"], &args["limit"]);
            }
            "driveIntegrity" => {
                let _slot = self.limit(ctx)?;
                let key = DocumentKey::new(text(args, "driveId")?, text(args, "branch")?);
                let drive = ctx.get(&key).await?.ok_or_else(unreadable)?;
                return report::integrity(
                    &drive,
                    ctx.models(),
                    |k| async move { ctx.get(&k).await },
                )
                .await;
            }
            "validateDocument" => {
                let _slot = self.limit(ctx)?;
                let branch = args["branch"].as_str().unwrap_or("main");
                let key = DocumentKey::new(text(args, "documentId")?, branch);
                let served = ctx.get_outline(&key).await?.ok_or_else(unreadable)?;
                let scopes = served.state.as_object().into_iter().flatten();
                let scopes: BTreeSet<_> = scopes.map(|(scope, _)| scope.clone()).collect();
                let key = served.key();
                let _alone = match r.config().page_weight {
                    Some(_) => Some(self.history.acquire().await?),
                    None => None,
                };
                let found = r.in_turn(r.validate_document(&key)).await?;
                // The rights can have ended during the replay.
                ensure!(ctx.can_read(&served.header.id), unreadable());
                return Ok(json!(found.seen_with(&scopes, ctx.is_listed_admin()?)));
            }
            _ => ensure!(ctx.is_listed_admin()?, Fault::FORBIDDEN),
        }
        match field {
            "queueState" => Ok(json!(r.queue_state().await?)),
            "crashes" => Ok(json!(r.crashes())),
            "storageHealth" => Ok(report::storage_health(r).await),
            "attachmentInfo" => {
                let Some(cache) = &self.cache else {
                    return Ok(report::no_attachments());
                };
                let mut status = self.monitor.status();
                status.extend(self.managed.workers());
                let running = self
                    .peers
                    .iter()
                    .any(|id| status.get(id).is_some_and(|s| s.running));
                let failures = self.failed_transfers().await?;
                cache
                    .inspection(self.kind, !self.peers.is_empty(), running, &failures)
                    .await
            }
            "failedTransfers" => report::page(
                self.failed_transfers().await?,
                &args["cursor"],
                &args["limit"],
            ),
            "processors" | "processorTiming" | "catchUpStatus" => self.processors(field).await,
            "catchUpPriority" => Ok(self.managed.priority().status()),
            "memoryTelemetry" => self.memory.read(args),
            "remotes" | "remote" | "deadLetters" => {
                let now = r.store().now_ms().await? as i64;
                let channels = self.host.sync.states().await?;
                let describe = |channel: &ph_sync::Channel| {
                    let health = self.host.sync.health(&channel.id);
                    report::remote(channel, health.as_ref(), now)
                };
                if field == "remotes" {
                    return Ok(channels.iter().map(describe).collect());
                }
                let ch = report::select(&channels, text(args, "remoteName")?)?;
                if field == "remote" {
                    Ok(describe(ch))
                } else {
                    report::dead_letters(ch, &args["cursor"], &args["limit"])
                }
            }
            _ => bail!("UnsupportedInspectorMethod"),
        }
    }
}
