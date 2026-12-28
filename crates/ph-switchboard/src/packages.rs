//! Package subgraph. Schema compilation and worker startup are staged. No
//! processor or scheduled effect runs before the catalog commit succeeds.
use crate::{
    Approvals, Config,
    exports::{self, Export, Started},
    failures::Failures,
    late::Late,
    package_http,
    provision::{Provision, TABLES_LIBRARY},
    stopping::Deadline,
};
use anyhow::{Context, Result, anyhow, ensure};
use ph_api::{self as api, Api, Host, ModelGraph, Subgraph};
use ph_api::{FieldRequest, RequestContext, WeakApi, async_trait};
use ph_extensions::{
    self as extensions, Background, Commit, Handover, Installation, Node, NodeGraph, Runner,
    Supervisor, Task, isolate::TriesLater,
};
use ph_packages::{NotYet, VerifiedPackage};
use ph_runtime::{self as runtime, Runtime};
use ph_sdk as sdk;
use ph_wire::Fault;
use ph_workflow::Piece;
use runtime::{Approval, Approved, PackageChange, PackageManager};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

/// The files of a package, for the runners of its processors.
pub(crate) struct Build {
    manager: PackageManager,
    package: String,
    digest: String,
    /// The store names the files that every server has to run. Without it, the
    /// server that gets the work uses the files that it has.
    named: bool,
}
impl Build {
    pub fn of(package: &VerifiedPackage, manager: &PackageManager, shared: bool) -> Result<Self> {
        Ok(Self {
            manager: manager.clone(),
            package: package.name.clone(),
            digest: package.digest()?,
            named: shared
                && (manager.get(&package.name).is_none() || manager.replaceable(&package.name)),
        })
    }
}
#[ph_rt::async_trait]
impl Installation for Build {
    fn build(&self) -> &str {
        &self.digest
    }
    async fn is_current(&self, batch: &mut Commit) -> Result<bool> {
        if !self.named {
            return Ok(true);
        }
        let (package, digest) = (&self.package, &self.digest);
        self.manager.is_current(package, digest, batch).await
    }
}

struct Running {
    http: Arc<package_http::Catalog>,
    service: Supervisor,
    runners: Vec<Runner>,
    /// Its code can use tables.
    has_tables: bool,
    nodes: Vec<Node>,
    graphs: Vec<NodeGraph>,
    /// Those that do not fit to the subgraphs of the other packages.
    refused: Vec<NodeGraph>,
    names: BTreeSet<String>,
    /// The workflows get them when the package runs.
    pieces: Vec<Piece>,
}
impl Running {
    /// The work waits until the package is ready.
    fn new(background: Background) -> Self {
        Self {
            http: Default::default(),
            service: Supervisor::on(background).held(),
            runners: vec![],
            has_tables: false,
            nodes: vec![],
            graphs: vec![],
            refused: vec![],
            names: Default::default(),
            pieces: vec![],
        }
    }
    fn add(&mut self, task: Arc<dyn Task>) -> Result<()> {
        self.names.insert(task.name().into());
        self.service.mount(task)
    }
    async fn stop(mut self, timeout: Duration) -> Result<()> {
        let mut result = self.service.stop(timeout).await;
        let nodes: Vec<_> = self.nodes.iter().map(|node| node.close()).collect();
        for closed in futures::future::join_all(nodes).await {
            result = result.and(closed);
        }
        // Old schema snapshots keep their graph workers until the final
        // in-flight resolver has returned.
        result
    }
}

/// A change that an administrator asked for.
#[derive(Clone)]
struct Wanted {
    info: runtime::Installed,
    /// The number of its document models. None for a removal.
    models: Option<usize>,
}
impl Wanted {
    fn is_done(&self, manager: &PackageManager) -> bool {
        manager.get(&self.info.name).as_ref() == self.models.map(|_| &self.info)
    }
}

/// What became of a subgraph the last time.
#[derive(Clone, Copy, PartialEq)]
enum Before {
    New,
    Served,
    Refused,
}

struct State {
    site: Option<Arc<ph_connect::Catalog>>,
    reserved_http: OnceLock<BTreeSet<String>>,
    host: Host,
    active: Mutex<BTreeMap<String, Running>>,
    /// The packages whose code starts after the server.
    waiting: Mutex<Vec<Arc<VerifiedPackage>>>,
    /// Those whose code did not start, and the host tries it again.
    retried: Mutex<BTreeSet<String>>,
    permanent: OnceLock<BTreeSet<String>>,
    manager: PackageManager,
    approvals: Approvals,
    /// What the settings approved at the start, for a server without files.
    approved: Vec<Approved>,
    provision: Provision,
    priority: extensions::Priority,
    api: OnceLock<WeakApi>,
    running: AtomicBool,
    models: bool,
    failures: Failures,
    timeout: Duration,
    reactor: sdk::Reactor,
    changes: Arc<tokio::sync::Mutex<()>>,
    /// The last change without an answer of the store.
    unanswered: Mutex<Option<Wanted>>,
}
#[derive(Clone)]
pub(crate) struct Packages(Arc<State>);

impl Packages {
    pub fn new(
        config: &Config,
        runtime: &Runtime,
        provision: Provision,
        priority: extensions::Priority,
        host: Host,
        site: Option<Arc<ph_connect::Catalog>>,
        failures: Failures,
    ) -> Self {
        Self(Arc::new(State {
            site,
            reserved_http: Default::default(),
            host,
            manager: runtime.manager.clone(),
            approvals: config.approvals.clone(),
            approved: config.node.catalog.clone(),
            reactor: runtime.reactor().clone(),
            active: Default::default(),
            waiting: Default::default(),
            retried: Default::default(),
            permanent: Default::default(),
            timeout: config.drain(),
            models: config.server.model_graphs,
            failures,
            provision,
            priority,
            api: Default::default(),
            running: AtomicBool::new(false),
            changes: Default::default(),
            unanswered: Default::default(),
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
    /// Finds the runners of the packages at each call, but keeps no package.
    pub fn watch_runners(&self) -> impl Fn() -> Vec<Runner> + Send + Sync + 'static {
        let inner = Arc::downgrade(&self.0);
        move || {
            inner
                .upgrade()
                .map(Self)
                .map_or_else(Vec::new, |p| p.runners())
        }
    }
    /// A package whose processors keep tables about this drive.
    pub async fn tables_of_drive(&self, drive: &str) -> Result<Option<String>> {
        let runners: Vec<_> = {
            let active = self.active();
            let active = active.iter().filter(|(_, running)| running.has_tables);
            let active = active.map(|(name, running)| (name.clone(), running.runners.clone()));
            active.collect()
        };
        for (name, runners) in runners {
            for runner in runners {
                if runner.serves_drive(drive).await? {
                    return Ok(Some(name));
                }
            }
        }
        Ok(None)
    }
    /// A package that does not run, so nobody can ask it for its tables. True if
    /// it can start without an operator.
    pub fn unknown_tables(&self) -> Option<(String, bool)> {
        let omitted = &self.0.host.omitted;
        // These come first. A package that leaves the lists after this is in the
        // middle of a change, or it runs already.
        let mut later = self.retried().clone();
        later.extend(omitted.waiting());
        let changes = self.0.changes.try_lock().is_err();
        // Their files cannot be read, so they can have everything.
        let unread = omitted.list().into_iter();
        let unread = unread.filter(|omission| omission.part == "package");
        let unread = unread.map(|omission| omission.package);
        let packages = self.manager().packages();
        let active = self.active();
        let stopped = packages.iter().filter(|package| {
            let mut parts = package.extensions.iter();
            self.0.provision.hosted()
                && package.has(TABLES_LIBRARY)
                && parts.any(|part| part.kind == "processor")
                && !active.get(&package.name).is_some_and(|p| p.has_tables)
        });
        let stopped = stopped.map(|package| package.name.clone());
        let name = unread.chain(stopped).next()?;
        let starts = changes || later.contains(&name);
        Some((name, starts))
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
        for (name, running) in self.active().iter_mut() {
            if running.names.is_disjoint(&permanent) {
                continue;
            }
            let error = anyhow!("duplicate managed worker");
            ensure!(self.0.provision.hosted(), error);
            self.0.failures.set_aside(name, error)?;
            *running = Running {
                http: running.http.clone(),
                graphs: std::mem::take(&mut running.graphs),
                refused: std::mem::take(&mut running.refused),
                ..Running::new(self.0.provision.background.clone())
            };
        }
        ensure!(
            self.0.api.set(api.downgrade()).is_ok() && self.0.permanent.set(permanent).is_ok(),
            "package manager already bound"
        );
        Ok(())
    }
    pub fn start(&self) {
        self.0.running.store(true, Ordering::Release);
        for p in self.active().values() {
            p.service.release()
        }
    }
    pub async fn stop(&self, deadline: &Deadline) -> Result<()> {
        self.0.running.store(false, Ordering::Release);
        // A change that hangs does not keep the packages from their end.
        let _lock = ph_rt::time::timeout(deadline.work(), self.0.changes.lock()).await;
        let running = std::mem::take(&mut *self.active());
        let packages = running.into_values().map(|p| p.stop(deadline.work()));
        let packages: Vec<_> = packages.collect();
        deadline.all("a package", packages).await
    }
    async fn stage(&self, package: Arc<VerifiedPackage>, failures: &Failures) -> Result<Running> {
        let state = &self.0;
        if !state.provision.hosted() {
            supports_live(&package)?;
        }
        let started = exports::start(&state.provision, &state.host, &package).await?;
        self.mount(package, started, failures).await
    }
    /// Prepare what the started exports of a package do in the server.
    async fn mount(
        &self,
        package: Arc<VerifiedPackage>,
        started: Vec<Export>,
        failures: &Failures,
    ) -> Result<Running> {
        let host = &self.0.host;
        let shared = self.0.reactor.store().shared().is_some();
        let mut running = Running::new(self.0.provision.background.clone());
        running.has_tables = package.has(TABLES_LIBRARY);
        for export in started {
            match export {
                Export::Graph(_, Ok(graph)) => running.graphs.push(graph),
                Export::Graph(part, Err(e)) => {
                    failures.leave_out(&package.name, (&part.kind, &part.export), e)?;
                }
                Export::Processor(processor, timeout) => {
                    running.nodes.push(processor.node());
                    let mut runner = Runner::new(self.0.reactor.clone(), *processor)?
                        .controlled_by(self.0.priority.clone());
                    runner.timeout = timeout;
                    let build = Build::of(&package, self.manager(), shared)?;
                    let runner = runner.installed_by(Arc::new(build));
                    running.add(Arc::new(runner.clone()))?;
                    running.runners.push(runner);
                }
                Export::Job(task) => running.add(Arc::new(task))?,
                Export::Piece(piece) => running.pieces.push(*piece),
                Export::Unsupported(kind, export) => {
                    failures.unsupported(&package.name, &kind, &export)?;
                }
            }
        }
        ensure!(
            self.active()
                .iter()
                .filter(|(name, _)| **name != package.name)
                .all(|(_, p)| p.names.is_disjoint(&running.names))
                && self
                    .0
                    .permanent
                    .get()
                    .is_none_or(|p| p.is_disjoint(&running.names)),
            "duplicate package worker"
        );
        if let Some(pieces) = &self.0.provision.pieces {
            pieces.check(&package.name, &running.pieces)?;
        }
        let graphs = std::mem::take(&mut running.graphs);
        let max_body = host.limits.max_body_bytes;
        let (graphs, http) = failures
            .routes(&running.nodes, graphs, &[], max_body)
            .await?;
        running.graphs = graphs;
        running.http = Arc::new(http);
        ensure!(
            self.0
                .reserved_http
                .get()
                .is_none_or(|reserved| reserved.is_disjoint(&running.http.owners(&[]))),
            "package HTTP scope already reserved"
        );
        Ok(running)
    }
    /// Start the packages that an operator installed, and on a host without
    /// processes all others. The caller decides which of the returned graphs
    /// fit into the schema.
    pub async fn restore(&self) -> Result<Vec<NodeGraph>> {
        let mut graphs = vec![];
        let mut packages = self.manager().packages();
        let hosted = self.0.provision.hosted();
        if !hosted {
            packages.retain(|p| self.manager().replaceable(&p.name));
            for p in &packages {
                supports_live(p)?;
            }
        }
        let failures = &self.0.failures;
        let pieces = self.0.provision.pieces.as_ref();
        let started = exports::start_all(&self.0.provision, &self.0.host, packages);
        for (p, started) in Box::pin(started).await? {
            let mounted = match started {
                Started::Runs(started) => self.mount(p.clone(), started, failures).await,
                Started::Fails(error) => {
                    if error.is::<TriesLater>() {
                        self.waiting().push(p.clone());
                        self.retried().insert(p.name.clone());
                    }
                    Err(error)
                }
                Started::Later => {
                    self.0.host.omitted.wait(&p.name);
                    if let Some(pieces) = pieces {
                        pieces.wait(&p);
                    }
                    self.waiting().push(p);
                    continue;
                }
            };
            let mut running = match mounted {
                Ok(running) => running,
                Err(error) if hosted => {
                    failures.set_aside(&p.name, error)?;
                    if let Some(pieces) = pieces {
                        pieces.set_aside(&p);
                    }
                    continue;
                }
                Err(error) => return Err(error),
            };
            self.publish_pieces(&p.name, &mut running);
            graphs.append(&mut running.graphs);
            self.active().insert(p.name.clone(), running);
        }
        if let Some(pieces) = pieces {
            for aside in self.manager().aside() {
                pieces.unknown(&aside);
            }
            pieces.report();
        }
        Ok(graphs)
    }
    /// The workflows use the pieces of this package, and no older ones of it.
    fn publish_pieces(&self, package: &str, running: &mut Running) {
        let next = std::mem::take(&mut running.pieces);
        if let Some(pieces) = &self.0.provision.pieces
            && let Err(error) = pieces.replace(package, next)
        {
            // They fitted a moment ago.
            tracing::error!("the pieces of {package} do not run: {error:#}");
        }
    }
    fn waiting(&self) -> std::sync::MutexGuard<'_, Vec<Arc<VerifiedPackage>>> {
        self.0.waiting.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn retried(&self) -> std::sync::MutexGuard<'_, BTreeSet<String>> {
        self.0.retried.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// The work that starts the packages of [`Packages::restore`] which wait.
    pub fn late(&self) -> Result<Vec<Arc<dyn Task>>> {
        let mut waiting = std::mem::take(&mut *self.waiting());
        // Other packages can name the scalars of these.
        let has = |package: &VerifiedPackage| {
            let mut parts = package.extensions.iter();
            parts.any(|part| part.kind == "scalars")
        };
        waiting.sort_by_key(|package| !has(package));
        let late = waiting.into_iter().map(|package| {
            let late = Late::new(self.clone(), package)?;
            Ok(Arc::new(late) as Arc<dyn Task>)
        });
        late.collect()
    }
    /// Whether the code of another package starts later. The plugins of a
    /// companion wait in the same list, but they never choose the subgraphs.
    fn starts_more(&self) -> bool {
        let waiting = self.0.host.omitted.waiting();
        let packages = self.manager().packages();
        packages.iter().any(|p| waiting.contains(&p.name))
    }
    /// Whether this server still has the package, and nothing has started it.
    fn waits(&self, package: &Arc<VerifiedPackage>) -> bool {
        let current = self.manager().packages();
        current.iter().any(|p| Arc::ptr_eq(p, package))
            && !self.active().contains_key(&package.name)
    }
    /// Start the code of a package that this server had already when it
    /// started, or set the package aside. Nothing happens if somebody has
    /// replaced it since then.
    pub async fn start_late(&self, package: &Arc<VerifiedPackage>) -> Result<()> {
        self.open()?;
        if !self.waits(package) {
            return Ok(());
        }
        let state = &self.0;
        // Code that hangs must not hold up the other packages.
        let started = exports::start(&state.provision, &state.host, package).await;
        let _serial = state.changes.lock().await;
        self.open()?;
        if !self.waits(package) {
            return Ok(());
        }
        let joined = match started {
            Ok(started) => Box::pin(self.join(package, started)).await,
            Err(error) => Err(error),
        };
        if let Err(error) = joined {
            self.set_aside(package, error);
            // The others may have waited for this one.
            self.settle_refused().await;
            anyhow::bail!("the package {} did not start", package.name);
        }
        Ok(())
    }
    async fn join(&self, package: &Arc<VerifiedPackage>, started: Vec<Export>) -> Result<()> {
        let state = &self.0;
        // This server has the package, so what fails now has a new reason.
        state.host.omitted.forget(&package.name);
        let failures = state.failures.running();
        let mut running = self.mount(package.clone(), started, &failures).await?;
        self.settle(Some((&package.name, &mut running))).await?;
        running.service.release();
        self.publish_pieces(&package.name, &mut running);
        self.active().insert(package.name.clone(), running);
        if let Some(pieces) = &state.provision.pieces {
            pieces.report();
        }
        Ok(())
    }
    /// Choose the subgraphs that this server serves, now that a package has
    /// started as `next` or that the others have changed. The choice is the one
    /// of a start that finds all of them, so it does not matter which package
    /// started first.
    async fn settle(&self, mut next: Option<(&str, &mut Running)>) -> Result<()> {
        let api = self.api()?;
        let new = next
            .as_mut()
            .map(|(_, next)| std::mem::take(&mut next.graphs));
        let new = new.into_iter().flatten();
        let mut all: Vec<_> = new.map(|graph| (graph, Before::New)).collect();
        for running in self.active().values() {
            let served = running.graphs.iter().map(|graph| (graph, Before::Served));
            let refused = running.refused.iter().map(|graph| (graph, Before::Refused));
            all.extend(
                served
                    .chain(refused)
                    .map(|(graph, was)| (graph.clone(), was)),
            );
        }
        let packages = self.manager().packages();
        all.sort_by_cached_key(|(graph, _)| {
            let node = graph.node();
            let place = packages
                .iter()
                .position(|package| Some(package.name.as_str()) == node.package());
            let part = place.and_then(|place| {
                let mut parts = packages[place].extensions.iter();
                parts.position(|part| part.kind == node.kind() && part.export == node.export())
            });
            // The others can name the scalars of these.
            (graph.scalars().is_none(), place, part)
        });
        let shared = all.iter();
        let shared = shared.map(|(graph, _)| Arc::new(graph.clone()) as Arc<dyn Subgraph>);
        let shared: Vec<_> = shared.collect();
        let those = |wanted: &[Before]| -> Vec<_> {
            let found = all.iter().zip(&shared);
            let found = found.filter(|((_, was), _)| wanted.contains(was));
            found.map(|(_, graph)| graph.clone()).collect()
        };
        let (new, others) = (
            those(&[Before::New]),
            those(&[Before::New, Before::Refused]),
        );
        let served = those(&[Before::Served]);
        let served: Vec<_> = served.iter().map(|graph| graph.name().to_owned()).collect();
        // The reason is missing for those that nobody tried again.
        let mut misfits = BTreeMap::new();
        if others.is_empty() {
            // Only the routes of the package are new.
        } else if let Ok(change) = api.stage(&[], others) {
            change.publish();
        } else if self.starts_more()
            && let Ok(change) = api.stage(&[], new)
        {
            // The last package that starts late tries the refused ones again.
            change.publish();
            let refused = all.iter().enumerate();
            let refused = refused.filter(|(_, (_, was))| *was == Before::Refused);
            misfits.extend(refused.map(|(index, _)| (index, None)));
        } else {
            let mut fits: Vec<Arc<dyn Subgraph>> = vec![];
            let mut start = 0;
            while start < all.len() {
                // Halve the distance between a number of the next subgraphs
                // that fits and one that does not.
                let (mut good, mut bad) = (0, None);
                let mut count = all.len() - start;
                loop {
                    ph_rt::yield_now().await;
                    let part = &shared[start..start + count];
                    match api.stage(&served, [&fits[..], part].concat()) {
                        Ok(_) => good = count,
                        Err(error) => bad = Some((count, error)),
                    }
                    match &bad {
                        Some((least, _)) if least - good > 1 => count = (good + least) / 2,
                        _ => break,
                    }
                }
                fits.extend_from_slice(&shared[start..start + good]);
                start += good;
                if let Some((_, error)) = bad {
                    misfits.insert(start, Some(error));
                    start += 1;
                }
            }
            let (mut remove, mut insert) = (vec![], vec![]);
            for (index, (graph, was)) in all.iter().enumerate() {
                match (*was == Before::Served, misfits.contains_key(&index)) {
                    (true, true) => remove.push(graph.name().to_owned()),
                    (false, false) => insert.push(shared[index].clone()),
                    _ => {}
                }
            }
            if !remove.is_empty() || !insert.is_empty() {
                api.stage(&remove, insert)?.publish();
            }
        }
        let failures = self.0.failures.running();
        let mut active = self.active();
        for running in active.values_mut() {
            running.graphs.clear();
            running.refused.clear();
        }
        for (index, (graph, was)) in all.into_iter().enumerate() {
            let node = graph.node();
            let name = node.package().unwrap_or_default();
            let running = match &mut next {
                Some((package, next)) if *package == name => Some(&mut **next),
                _ => active.get_mut(name),
            };
            let running = running.context("inactive package")?;
            if let Some(error) = misfits.remove(&index) {
                if was != Before::Refused
                    && let Some(error) = error
                {
                    failures.refuse(&graph, error)?;
                }
                running.refused.push(graph);
                continue;
            }
            if was == Before::Refused {
                let (kind, export) = (node.kind(), node.export());
                self.0.host.omitted.restore(name, kind, export);
                tracing::info!("the {kind} {export} of {name} fits now");
            }
            running.graphs.push(graph);
        }
        let next = next.map(|(_, next)| next);
        for running in active.values_mut().chain(next) {
            running.http = Arc::new(package_http::Catalog::with_plugins(
                &running.nodes,
                &running.graphs,
                &[],
                self.0.host.limits.max_body_bytes,
            )?);
        }
        Ok(())
    }
    /// The other packages have changed, so a refused subgraph can fit now.
    async fn settle_refused(&self) {
        let refused = |running: &Running| !running.refused.is_empty();
        if !self.active().values().any(refused) {
            return;
        }
        if let Err(error) = self.settle(None).await {
            tracing::warn!("the subgraphs that are left out were not tried again: {error:#}");
        }
    }
    /// A restored subgraph does not fit to the others. On a host that starts
    /// code later, it can fit when another package has started.
    pub async fn refuse(&self, graph: NodeGraph, error: anyhow::Error) -> Result<()> {
        let state = &self.0;
        if !state.provision.hosted() {
            return state.failures.close(&graph, error).await;
        }
        // Until then, this is no reason to stop the start.
        let failures = match state.host.omitted.waiting().is_empty() {
            true => state.failures.clone(),
            false => state.failures.running(),
        };
        failures.refuse(&graph, error)?;
        let mut active = self.active();
        let package = graph.package().and_then(|name| active.get_mut(name));
        package.context("inactive package")?.refused.push(graph);
        Ok(())
    }
    /// The code of this package did not start.
    fn set_aside(&self, package: &VerifiedPackage, error: anyhow::Error) {
        self.0.host.omitted.forget(&package.name);
        if error.is::<TriesLater>() {
            self.retried().insert(package.name.clone());
        } else {
            self.retried().remove(&package.name);
        }
        // It cannot fail, because the server runs.
        let _ = self.0.failures.running().set_aside(&package.name, error);
        if let Some(pieces) = &self.0.provision.pieces {
            pieces.set_aside(package);
        }
    }
    fn api(&self) -> Result<Api> {
        let api = self.0.api.get().and_then(WeakApi::upgrade);
        api.context("server closing")
    }
    /// Serve these of the restored graphs and their routes, and no others.
    pub fn serve(&self, graphs: Vec<NodeGraph>) -> Result<()> {
        let mut active = self.active();
        for graph in graphs {
            let package = graph.package().and_then(|name| active.get_mut(name));
            package.context("inactive package")?.graphs.push(graph);
        }
        for running in active.values_mut() {
            running.http = Arc::new(package_http::Catalog::with_plugins(
                &running.nodes,
                &running.graphs,
                &[],
                self.0.host.limits.max_body_bytes,
            )?);
        }
        Ok(())
    }
    fn routes(
        &self,
        change: &PackageChange,
        running: Option<&Running>,
    ) -> Result<api::GraphChange> {
        let api = self.api()?;
        let mut remove = vec![];
        let mut insert: Vec<Arc<dyn Subgraph>> = vec![];
        if self.0.models {
            let packages = change.old.iter().chain(&change.new);
            let types: BTreeSet<_> = packages
                .flat_map(|p| p.models().map(|m| m.id.as_str()))
                .collect();
            for ty in types {
                let before = change.previous().latest(ty);
                let after = change.registry.latest(ty);
                // A new build can keep the version and change the model.
                let replaced = change.old.is_some() && change.new.is_some();
                if !replaced && before.map(|m| m.version()) == after.map(|m| m.version()) {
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
        }
        if change.old.is_some() {
            // The code of a package that waits or is set aside does not run.
            let active = self.active();
            let current = active.get(&change.info.name).into_iter();
            remove.extend(current.flat_map(|p| p.graphs.iter().map(|g| g.name().to_owned())));
        }
        api.stage_with_models(&remove, insert, &change.registry)
    }
    /// Wait for our turn in the request. Once admitted, retain ownership
    /// through schema publication and worker shutdown even on HTTP timeout.
    async fn exclusive<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let serial = self.0.changes.clone().lock_owned().await;
        ph_rt::spawn(async move {
            let _serial = serial;
            work.await
        })
        .await
        .context("package activation stopped")?
    }
    async fn change(
        &self,
        ctx: &RequestContext,
        name: &str,
        url: Option<&str>,
        install: bool,
    ) -> Result<Value> {
        ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
        let (packages, ctx, name, url) = (
            self.clone(),
            ctx.clone(),
            name.to_owned(),
            url.map(str::to_owned),
        );
        self.exclusive(async move {
            packages
                .change_locked(&ctx, &name, url.as_deref(), install)
                .await
        })
        .await
        .map_err(explained)
    }
    async fn change_locked(
        &self,
        ctx: &RequestContext,
        name: &str,
        url: Option<&str>,
        install: bool,
    ) -> Result<Value> {
        let authorize = || -> Result<()> {
            self.open()?;
            ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
            Ok(())
        };
        authorize()?;
        self.follow_locked().await?;
        let r = &self.0.reactor;
        let change = if install {
            let accepts = |package: &_| self.0.provision.check_tables(package);
            self.manager().install(r, name, url, accepts).await
        } else {
            self.manager().uninstall(r, name).await
        };
        let done = match change {
            Ok(change) => self.finish(change, authorize).await?,
            // The caller repeats a change that is done, but nobody could say so.
            // Any other error is about a new change, such as an update.
            Err(error) => {
                let nothing_to_do = match install {
                    true => "PackageAlreadyInstalledError",
                    false => "PackageNotInstalledError",
                };
                let repeated = error.to_string().contains(nothing_to_do);
                let done = self.done_later().filter(|done| {
                    repeated && done.info.name == name && done.models.is_some() == install
                });
                done.ok_or(error)?
            }
        };
        if let Err(error) = crate::objects::tell(&self.0.host).await {
            tracing::warn!("the change of the package {name} is not in each object: {error:#}");
            let message = format!(
                "The change of {name} is done, but another object of this server did not take it yet. It tries again by itself. Until then it has the packages from before."
            );
            return Err(Fault::TRUST_UNAVAILABLE.because(message).into());
        }
        Ok(match done.models {
            Some(count) => json!({"package":done.info,"documentModelsLoaded":count}),
            None => json!(true),
        })
    }
    /// Apply a change. If the store gives no answer, look whether it has it.
    async fn finish(
        &self,
        change: PackageChange,
        authorize: impl FnOnce() -> Result<()>,
    ) -> Result<Wanted> {
        let wanted = Wanted {
            info: change.info.clone(),
            models: change.new.as_ref().map(|p| p.models().count()),
        };
        let Err(error) = self.apply(change, authorize).await else {
            return Ok(wanted);
        };
        if api::store_unavailable(&error).is_some() {
            *self.unanswered() = Some(wanted.clone());
            if self.follow_locked().await.is_ok() && wanted.is_done(self.manager()) {
                return Ok(wanted);
            }
        }
        Err(error)
    }
    fn unanswered(&self) -> std::sync::MutexGuard<'_, Option<Wanted>> {
        self.0.unanswered.lock().unwrap_or_else(|e| e.into_inner())
    }
    /// The change without an answer, if this server has it now.
    fn done_later(&self) -> Option<Wanted> {
        let wanted = self.unanswered().clone();
        wanted.filter(|wanted| wanted.is_done(self.manager()))
    }
    /// Install and remove packages until this server has the ones of the first
    /// object, which `records` lists.
    pub async fn follow_home(&self, records: Value) -> Result<()> {
        let packages = self.clone();
        self.exclusive(async move {
            packages.follow_locked().await?;
            loop {
                packages.open()?;
                let reactor = &packages.0.reactor;
                let change = packages.manager().take(reactor, &records).await?;
                let Some(change) = change else {
                    return Ok(());
                };
                let package = change.info.name.clone();
                let installed = change.new.is_some();
                packages.apply(change, || packages.open()).await?;
                tracing::info!(package, installed, "followed the first object");
            }
        })
        .await
    }
    /// Serve the packages that other servers with this store installed, and end
    /// those that they removed. The same for a change of this server that the
    /// store did not answer.
    pub async fn follow(&self) -> Result<()> {
        let packages = self.clone();
        self.exclusive(async move {
            packages.follow_locked().await?;
            match packages.done_later() {
                // The other objects know nothing of it.
                Some(_) => crate::objects::tell(&packages.0.host).await,
                None => Ok(()),
            }
        })
        .await
    }
    async fn follow_locked(&self) -> Result<()> {
        let reactor = &self.0.reactor;
        // The operator can have approved a package for the other server later.
        let mut read = false;
        loop {
            self.open()?;
            let change = match self.manager().follow(reactor).await {
                Err(_) if !read => {
                    read = true;
                    self.approve_again().await?;
                    continue;
                }
                change => change?,
            };
            let Some(change) = change else {
                return Ok(());
            };
            let package = change.info.name.clone();
            let installed = change.new.is_some();
            self.apply(change, || self.open()).await?;
            tracing::info!(package, installed, "followed the store");
        }
    }
    /// Serve the installed packages that this start runs without. As at the
    /// start, models do not need the code beside them, and a package that
    /// fails does not stop the others.
    pub async fn repair(&self) -> Result<()> {
        let mut failed = Ok(());
        // Their models run, and their code did not start the last time.
        let again = std::mem::take(&mut *self.waiting());
        for package in again {
            failed = failed.and(self.start_again(package).await);
        }
        for name in self.manager().aside() {
            let packages = self.clone();
            let wanted = name.clone();
            let models = self.exclusive(async move { packages.repair_models(&wanted).await });
            match models.await {
                Ok(Some(package)) => {
                    failed = failed.and(self.start_again(package).await);
                }
                Ok(None) => {}
                // It can also need the models of another one, which comes later.
                Err(error) => failed = Err(error.context(format!("the package {name}"))),
            }
        }
        failed
    }
    /// How many installed packages do not run.
    pub fn aside(&self) -> usize {
        self.manager().aside().len()
    }
    /// Whether accepted writes wait for a model.
    pub fn holds_writes(&self) -> bool {
        self.0.reactor.held_writes() > 0
    }
    async fn start_again(&self, package: Arc<VerifiedPackage>) -> Result<()> {
        let started = Box::pin(self.start_late(&package)).await;
        match &started {
            Ok(()) => tracing::info!("the package {} runs again", package.name),
            Err(_) => self.waiting().push(package),
        }
        started
    }
    async fn repair_models(&self, name: &str) -> Result<Option<Arc<VerifiedPackage>>> {
        self.open()?;
        let reactor = &self.0.reactor;
        let Some(change) = self.manager().repair(reactor, name).await? else {
            return Ok(None);
        };
        if let Some(site) = &self.0.site {
            site.check(&change.registry)?;
        }
        let package = change.new.clone();
        let schema = self.routes(&change, None)?;
        let publish = || {
            schema.publish();
        };
        change.commit(reactor, || self.open(), publish).await?;
        self.0.host.omitted.forget(name);
        Ok(package)
    }
    fn open(&self) -> Result<()> {
        ensure!(self.0.running.load(Ordering::Acquire), "server closing");
        Ok(())
    }
    async fn approve_again(&self) -> Result<Vec<runtime::Available>> {
        let state = &self.0;
        let approved = state.approvals.read()?;
        let approved = approved.unwrap_or_else(|| Approval {
            catalog: state.approved.clone(),
            packages: vec![],
        });
        state.manager.reload(approved).await
    }
    /// Read the approvals of the operator again. No package starts by this.
    async fn reload(&self, ctx: &RequestContext) -> Result<Value> {
        ensure!(ctx.is_operator()?, Fault::FORBIDDEN);
        let packages = self.clone();
        let approved = self.exclusive(async move {
            packages.open()?;
            packages.approve_again().await
        });
        Ok(json!(approved.await.map_err(explained)?))
    }
    /// Serve a new build of the package under development. False if it is the
    /// one that runs. After an error the previous build still runs.
    pub async fn develop(&self, manifest: &Path) -> Result<bool> {
        let (packages, manifest) = (self.clone(), manifest.to_owned());
        let changed = self.exclusive(async move {
            packages.open()?;
            packages.follow_locked().await?;
            let reactor = &packages.0.reactor;
            let Some(change) = packages.manager().develop(reactor, &manifest).await? else {
                return Ok(false);
            };
            packages.apply(change, || packages.open()).await?;
            Ok(true)
        });
        changed.await
    }
    /// Start the new package, publish its routes with the commit, and stop the
    /// old one after that. An error leaves everything as it was.
    async fn apply(
        &self,
        change: PackageChange,
        authorize: impl FnOnce() -> Result<()>,
    ) -> Result<runtime::Installed> {
        let old = change.old.clone();
        let applied = self.apply_new(change, authorize).await;
        if applied.is_err()
            && let Some(old) = &old
        {
            self.0.provision.keep(old);
        }
        applied
    }
    async fn apply_new(
        &self,
        change: PackageChange,
        authorize: impl FnOnce() -> Result<()>,
    ) -> Result<runtime::Installed> {
        if let Some(site) = &self.0.site {
            site.check(&change.registry)?;
        }
        let name = change.info.name.clone();
        let next = match &change.new {
            Some(package) => {
                let failures = self.0.failures.strict();
                Some(self.stage(package.clone(), &failures).await?)
            }
            None => None,
        };
        let schema = self.routes(&change, next.as_ref())?;
        let mut stopped = None;
        let mut gone = Running::new(self.0.provision.background.clone());
        // The server that made the change has moved the processors too.
        let mut handover = match &next {
            Some(next) if !change.is_stored() => {
                let old = self.active().get(&name).map(|old| old.runners.clone());
                Handover::begin(&old.unwrap_or_default(), &next.runners, self.0.timeout).await?
            }
            _ => Handover::default(),
        };
        let info = change
            .commit_with(&self.0.reactor, handover.changes(), authorize, || {
                let mut active = self.active();
                schema.publish();
                stopped = active.remove(&name);
                let mut next = next;
                match &mut next {
                    Some(next) => self.publish_pieces(&name, next),
                    None => self.publish_pieces(&name, &mut gone),
                }
                if let Some(running) = next {
                    active.insert(name.clone(), running);
                }
            })
            .await;
        handover.end(info.is_ok()).await;
        let info = info?;
        self.0.host.omitted.forget(&name);
        if let Some(pieces) = &self.0.provision.pieces {
            pieces.report();
        }
        if let Some(old) = stopped
            && let Err(e) = old.stop(self.0.timeout).await
        {
            tracing::warn!(package=name,%e,"removed package required forced stop");
        }
        // The workers of both builds have the same names and positions, so the
        // new ones wait until the old ones have stopped.
        if let Some(running) = self.active().get(&name) {
            running.service.release();
        }
        self.settle_refused().await;
        Ok(info)
    }
}
/// The operator needs the reason and not only the last step.
fn explained(error: anyhow::Error) -> anyhow::Error {
    if error.is::<NotYet>() {
        let text = format!("{error:#}. Install the package again later");
        Fault::SERVER_BUSY.because(text).into()
    } else if Fault::of(&error).is_some() || ph_api::store_unavailable(&error).is_some() {
        error
    } else {
        anyhow::anyhow!("{error:#}")
    }
}
fn supports_live(package: &VerifiedPackage) -> Result<()> {
    ensure!(
        starts_live(package),
        Fault::BAD_USER_INPUT.because(format!(
            "PackageNeedsRestartError: {0} has a workflow piece or a lifecycle plugin, and these start only with the server. Run `ph-rs package add {0} --at-start` on the machine of the server, or list its manifest in node.packages. Then restart the server",
            package.name
        ))
    );
    Ok(())
}
/// On a computer, the pieces of the workflow engine and the plugin hooks exist
/// only from the start on.
pub fn starts_live(package: &VerifiedPackage) -> bool {
    let mut kinds = package.extensions.iter().map(|e| e.kind.as_str());
    !kinds.any(|kind| matches!(kind, "piece" | "plugin"))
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
        let name = || args["name"].as_str().context(Fault::BAD_USER_INPUT);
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
            "reloadPackages" => self.reload(ctx).await,
            _ => anyhow::bail!("unknown package operation"),
        }
    }
}
