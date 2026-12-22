//! Package subgraph. Schema compilation and worker startup are staged. No
//! processor or scheduled effect runs before the catalog commit succeeds.
use super::*;
use ph_api::{FieldRequest, RequestContext, WeakApi, async_trait};
use ph_packages::VerifiedPackage;
use runtime::{PackageChange, PackageManager};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

struct Waiting {
    task: Arc<dyn Task>,
    ready: CancellationToken,
}
#[async_trait]
impl Task for Waiting {
    fn name(&self) -> &str {
        self.task.name()
    }
    async fn run(&self, stop: CancellationToken) -> Result<()> {
        tokio::select! {biased;
            _=stop.cancelled()=>return Ok(()),
            _=self.ready.cancelled()=>{}
        }
        self.task.run(stop).await
    }
}

#[derive(Default)]
struct Running {
    http: Arc<package_http::Catalog>,
    service: Supervisor,
    ready: CancellationToken,
    runners: Vec<Runner>,
    nodes: Vec<Node>,
    graphs: Vec<NodeGraph>,
    names: BTreeSet<String>,
}
impl Running {
    fn add(&mut self, task: Arc<dyn Task>) -> Result<()> {
        self.names.insert(task.name().into());
        self.service.start(Waiting {
            task,
            ready: self.ready.clone(),
        })
    }
    async fn stop(mut self, timeout: Duration) -> Result<()> {
        let mut result = self.service.stop(timeout).await;
        for node in self.nodes {
            result = result.and(node.close().await);
        }
        // Old schema snapshots keep their graph workers until the final
        // in-flight resolver has returned.
        result
    }
}

struct State {
    site: Option<Arc<ph_connect::Catalog>>,
    reserved_http: OnceLock<BTreeSet<String>>,
    databases: BTreeMap<String, String>,
    host: Host,
    active: Mutex<BTreeMap<String, Running>>,
    permanent: OnceLock<BTreeSet<String>>,
    manager: PackageManager,
    process: NodeOptions,
    priority: extensions::Priority,
    api: OnceLock<WeakApi>,
    running: AtomicBool,
    models: bool,
    timeout: Duration,
    reactor: sdk::Reactor,
    changes: Arc<tokio::sync::Mutex<()>>,
}
#[derive(Clone)]
pub(crate) struct Packages(Arc<State>);

impl Packages {
    pub fn new(
        config: &Config,
        runtime: &Runtime,
        process: NodeOptions,
        priority: extensions::Priority,
        host: Host,
        site: Option<Arc<ph_connect::Catalog>>,
    ) -> Self {
        Self(Arc::new(State {
            site,
            reserved_http: Default::default(),
            databases: config.extension_databases.clone(),
            host,
            manager: runtime.manager.clone(),
            reactor: runtime.reactor().clone(),
            active: Default::default(),
            permanent: Default::default(),
            timeout: config.drain(),
            models: config.server.model_graphs,
            process,
            priority,
            api: Default::default(),
            running: AtomicBool::new(false),
            changes: Default::default(),
        }))
    }
    fn active(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Running>> {
        self.0.active.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn reserve_http(&self, owners: BTreeSet<String>) -> Result<()> {
        ensure!(
            self.0.reserved_http.set(owners).is_ok(),
            "package routes already configured"
        );
        Ok(())
    }
    pub fn http(&self, name: &str) -> Option<Arc<package_http::Catalog>> {
        self.active().get(name).map(|p| p.http.clone())
    }
    pub fn priority(&self) -> &extensions::Priority {
        &self.0.priority
    }
    pub fn runners(&self) -> Vec<Runner> {
        self.active()
            .values()
            .flat_map(|p| p.runners.iter().cloned())
            .collect()
    }
    pub fn workers(&self) -> BTreeMap<String, extensions::TaskStatus> {
        self.active()
            .values()
            .flat_map(|p| p.service.status())
            .collect()
    }
    pub fn manager(&self) -> &PackageManager {
        &self.0.manager
    }
    pub fn bind(&self, api: &Api, permanent: BTreeSet<String>) -> Result<()> {
        ensure!(
            self.active()
                .values()
                .all(|p| p.names.is_disjoint(&permanent)),
            "duplicate managed worker"
        );
        ensure!(
            self.0.api.set(api.downgrade()).is_ok() && self.0.permanent.set(permanent).is_ok(),
            "package manager already bound"
        );
        Ok(())
    }
    pub fn start(&self) {
        self.0.running.store(true, Ordering::Release);
        for p in self.active().values() {
            p.ready.cancel()
        }
    }
    pub async fn stop(&self) -> Result<()> {
        self.0.running.store(false, Ordering::Release);
        let _lock = self.0.changes.lock().await;
        let running = std::mem::take(&mut *self.active());
        let mut result = Ok(());
        for (_, p) in running {
            result = result.and(p.stop(self.0.timeout).await);
        }
        result
    }
    async fn stage(&self, package: Arc<VerifiedPackage>) -> Result<Running> {
        let mut running = Running::default();
        for index in 0..package.extensions.len() {
            let entry = PackageEntry::approved(package.clone(), index)?;
            let options = extension_options(&self.0.process, &self.0.databases, &package.name)?;
            match entry.kind() {
                "subgraph" => running
                    .graphs
                    .push(NodeGraph::open_with(entry, options, Some(self.0.host.clone())).await?),
                "processor" => {
                    let processor =
                        NodeProcessor::open_with(entry, options, Some(self.0.host.clone()))
                            .await?
                            .with_host(self.0.host.clone(), Default::default())
                            .await?;
                    running.nodes.push(processor.node());
                    let runner = Runner::new(self.0.reactor.clone(), processor)?
                        .controlled_by(self.0.priority.clone());
                    runner.checkpoint().await?;
                    running.add(Arc::new(runner.clone()))?;
                    running.runners.push(runner);
                }
                "job" => running.add(Arc::new(NodeTask::open(entry, options).await?))?,
                "editor" | "app" | "function" => {}
                _ => anyhow::bail!("unsupported extension"),
            }
        }
        ensure!(
            self.active()
                .values()
                .all(|p| p.names.is_disjoint(&running.names))
                && self
                    .0
                    .permanent
                    .get()
                    .is_none_or(|p| p.is_disjoint(&running.names)),
            "duplicate package worker"
        );
        running.http = Arc::new(package_http::Catalog::from_nodes(
            &running.nodes,
            &running.graphs,
            self.0.host.limits.max_body_bytes,
        )?);
        ensure!(
            self.0
                .reserved_http
                .get()
                .is_none_or(|reserved| reserved.is_disjoint(&running.http.owners(&[]))),
            "package HTTP scope already reserved"
        );
        Ok(running)
    }
    pub async fn restore(&self, builder: &mut api::ApiBuilder) -> Result<()> {
        for p in self.manager().packages() {
            if !self.manager().get(&p.name).is_some_and(|v| v.managed) {
                continue;
            }
            let running = self.stage(p.clone()).await?;
            for graph in &running.graphs {
                builder.mount(Arc::new(graph.clone()))?;
            }
            self.active().insert(p.name.clone(), running);
        }
        Ok(())
    }
    fn routes(
        &self,
        change: &PackageChange,
        running: Option<&Running>,
    ) -> Result<api::GraphChange> {
        let api = self
            .0
            .api
            .get()
            .and_then(WeakApi::upgrade)
            .context("server closing")?;
        let mut remove = vec![];
        let mut insert: Vec<Arc<dyn Subgraph>> = vec![];
        if self.0.models {
            for ty in &change.info.document_types {
                let before = change.previous().latest(ty);
                let after = change.registry.latest(ty);
                if before.map(|m| m.version()) == after.map(|m| m.version()) {
                    continue;
                }
                if let Some(m) = before {
                    remove.push(ModelGraph::new(m)?.name().to_owned())
                }
                if let Some(m) = after {
                    insert.push(Arc::new(ModelGraph::new(m)?))
                }
            }
        }
        if let Some(next) = running {
            for graph in &next.graphs {
                insert.push(Arc::new(graph.clone()))
            }
        } else {
            let active = self.active();
            let current = active.get(&change.info.name).context("inactive package")?;
            remove.extend(current.graphs.iter().map(|g| g.name().to_owned()));
        }
        api.stage_with_models(&remove, insert, &change.registry)
    }
    async fn change(
        &self,
        ctx: &RequestContext,
        name: &str,
        url: Option<&str>,
        install: bool,
    ) -> Result<Value> {
        ensure!(ctx.is_operator()?, "FORBIDDEN");
        let serial = self.0.changes.clone().lock_owned().await;
        let (packages, ctx, name, url) = (
            self.clone(),
            ctx.clone(),
            name.to_owned(),
            url.map(str::to_owned),
        );
        // Wait for our turn in the request. Once admitted, retain ownership
        // through schema publication and worker shutdown even on HTTP timeout.
        tokio::spawn(async move {
            let _serial = serial;
            packages
                .change_locked(&ctx, &name, url.as_deref(), install)
                .await
        })
        .await
        .context("package activation stopped")?
    }
    async fn change_locked(
        &self,
        ctx: &RequestContext,
        name: &str,
        url: Option<&str>,
        install: bool,
    ) -> Result<Value> {
        let authorize = || -> Result<()> {
            ensure!(self.0.running.load(Ordering::Acquire), "server closing");
            ensure!(ctx.is_operator()?, "FORBIDDEN");
            Ok(())
        };
        authorize()?;
        let r = &self.0.reactor;
        let change = if install {
            self.manager().install(r, name, url).await?
        } else {
            self.manager().uninstall(r, name).await?
        };
        if let Some(site) = &self.0.site {
            site.check(&change.registry)?;
        }
        let next = if install {
            Some(self.stage(change.package.clone()).await?)
        } else {
            None
        };
        let schema = self.routes(&change, next.as_ref())?;
        let count = change.package.models().count();
        let mut stopped = None;
        let info = change
            .commit(r, authorize, || {
                let mut active = self.active();
                schema.publish();
                if let Some(running) = next {
                    running.ready.cancel();
                    active.insert(name.to_string(), running);
                } else {
                    stopped = active.remove(name);
                }
            })
            .await?;
        if let Some(old) = stopped {
            if let Err(e) = old.stop(self.0.timeout).await {
                tracing::warn!(package=name,%e,"removed package required forced stop");
            }
            return Ok(json!(true));
        }
        Ok(json!({"package":info,"documentModelsLoaded":count}))
    }
}
#[async_trait]
impl Subgraph for Packages {
    fn name(&self) -> &str {
        "packages"
    }
    fn sdl(&self) -> &str {
        api::PACKAGES_SDL
    }
    fn custom_field(&self, parent: &str, _: &str) -> bool {
        matches!(parent, "PackagesQueries" | "PackagesMutations")
    }
    async fn resolve(&self, ctx: &RequestContext, req: FieldRequest) -> Result<Value> {
        ctx.valid()?;
        let args = &req.arguments;
        let name = || args["name"].as_str().context("BAD_USER_INPUT");
        match req.field.as_str() {
            "Packages" => Ok(json!({})),
            "installedPackages" => Ok(json!(self.manager().installed())),
            "installedPackage" => Ok(json!(self.manager().get(name()?))),
            "installPackage" | "uninstallPackage" => {
                self.change(
                    ctx,
                    name()?,
                    args["registryUrl"].as_str(),
                    req.field == "installPackage",
                )
                .await
            }
            _ => anyhow::bail!("unknown package operation"),
        }
    }
}
