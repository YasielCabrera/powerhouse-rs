//! The plugins of a server whose platform has no processes. They run in a
//! companion, which sleeps between two calls. So the server asks them once for
//! each version of its settings and of their code, and stores what they
//! answered. Its next starts need no plugin, and each process that a call needs
//! first runs the hooks of a start.
use super::*;
use ph_rt::{
    duty::{Budget, Duty, Next},
    time::Duration,
};
use ph_store::{Commit, Store};
use sha2::{Digest, Sha256};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicU32},
};

/// Where the store has the answers.
const NAMESPACE: &str = "extensions.plugins";
const KEY: &str = "answers";
/// What `/ready` calls the plugins until the server has their answers.
const NAME: &str = "the host plugins";
/// The platform can end a companion that should always run.
const LOOK: Duration = Duration::from_secs(30);
/// The pause after a failure, which doubles with each one. The container of the
/// companion should sleep in between.
const PAUSE: Duration = Duration::from_secs(60);
const LONGEST_PAUSE: Duration = Duration::from_secs(6 * 60 * 60);

/// What one plugin answered at the start of the server.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Answers {
    /// What it got from the settings and the plugins before it.
    pub given: Options,
    pub options: Options,
    /// Its routes and graphs.
    pub inventory: Value,
}
impl Answers {
    pub fn new(given: Options, options: Options) -> Self {
        Self {
            given,
            options,
            inventory: Value::Null,
        }
    }
}
#[derive(Serialize, Deserialize)]
struct Record {
    /// Names the settings and the code.
    version: String,
    answers: BTreeMap<String, Answers>,
    /// The tries without an answer, and the time of the next one in the clock of
    /// the store. The host does not count a try that takes too long.
    #[serde(default)]
    failures: u32,
    #[serde(default)]
    until: u64,
}

pub(super) struct Remote {
    modules: Vec<Module>,
    /// The settings without the plugins.
    config: Config,
    digests: BTreeMap<String, String>,
    version: String,
    variables: crate::place::Variables,
    store: Arc<dyn Store>,
    /// This server runs with the answers.
    known: AtomicBool,
    /// The store has the answers, and the server has to start again.
    asked: AtomicBool,
    /// The failures before this start.
    failures: AtomicU32,
}
impl Remote {
    pub fn new(
        modules: Vec<Module>,
        config: &Config,
        digests: &BTreeMap<String, String>,
        base: Options,
        place: &Place,
        store: Arc<dyn Store>,
    ) -> Result<Self> {
        let mut hash = Sha256::new();
        // The hooks see a part of the settings, and the server needs a part of
        // the answers.
        let own = json!([env!("CARGO_PKG_VERSION"), base, config, digests]);
        let plugins = modules.iter().map(|module| {
            // The values can be secret, so only their hash is stored.
            let variables: BTreeMap<_, _> = (module.options.environment.iter())
                .map(|(name, value)| (name.to_string_lossy(), value.to_string_lossy()))
                .collect();
            json!([module.name, module.entry.options(), variables])
        });
        for part in std::iter::once(own).chain(plugins) {
            let part = part.to_string();
            hash.update(part.len().to_le_bytes());
            hash.update(part);
        }
        Ok(Self {
            version: hex::encode(hash.finalize()),
            modules,
            config: config.clone(),
            digests: digests.clone(),
            variables: place.variables.clone(),
            store,
            known: AtomicBool::new(false),
            asked: AtomicBool::new(false),
            failures: AtomicU32::new(0),
        })
    }
    /// Start with the stored answers, or without the plugins for now.
    pub async fn start(
        self,
        config: &mut Config,
        start: super::Start<'_>,
    ) -> Result<Arc<Pipeline>> {
        let known = match self.known().await? {
            Some(plugins) => {
                let assembled = Pipeline::assemble(config, start, plugins).await;
                let error = assembled.as_ref().err();
                if let Some(error) = error {
                    // The server needs its settings more than its plugins.
                    tracing::error!("the host plugins do not fit to this server: {error:#}");
                    *config = self.config.clone();
                }
                self.known.store(error.is_none(), Ordering::Release);
                assembled.ok()
            }
            None => None,
        };
        let mut pipeline = match known {
            Some(pipeline) => pipeline,
            None => Pipeline::assemble(config, start, vec![]).await?,
        };
        pipeline.remote = Some(Arc::new(self));
        Ok(Arc::new(pipeline))
    }
    /// What the store has for these settings and this code.
    async fn record(&self) -> Result<Record> {
        let value = self.store.get(NAMESPACE, KEY).await?.value;
        // Another version of the server can have another form.
        let record = value.and_then(|value| serde_json::from_value(value).ok());
        let record = record.filter(|record: &Record| record.version == self.version);
        Ok(record.unwrap_or_else(|| Record {
            version: self.version.clone(),
            answers: BTreeMap::new(),
            failures: 0,
            until: 0,
        }))
    }
    async fn write(&self, record: &Record) -> Result<()> {
        let mut batch = Commit::default();
        batch.put(NAMESPACE, KEY, json!(record));
        self.store.commit(batch).await?;
        Ok(())
    }
    /// The plugins with their stored answers, if these fit to the settings.
    async fn known(&self) -> Result<Option<Vec<(String, Implementation)>>> {
        let mut record = self.record().await?;
        self.failures.store(record.failures, Ordering::Release);
        let mut plugins = vec![];
        for module in &self.modules {
            // The store also has how it described itself. Without that, the
            // plugin has to start.
            let opened = NodePlugin::open(module.entry.clone(), module.options.clone()).await;
            let (Ok(plugin), Some(answers)) = (opened, record.answers.remove(&module.name)) else {
                return Ok(None);
            };
            let code = Implementation::Remote(plugin, Box::new(answers));
            plugins.push((module.name.clone(), code));
        }
        Ok(Some(plugins))
    }
    /// Start each plugin, run all hooks as a start of the server does, and
    /// store the answers.
    async fn ask(&self, host: &Host) -> Result<()> {
        let mut opened = vec![];
        let asked = async {
            let mut plugins = vec![];
            for module in &self.modules {
                let plugin = NodePlugin::open(module.entry.clone(), module.options.clone());
                let plugin = plugin.await;
                let plugin = plugin.with_context(|| format!("loading plugin {}", module.name))?;
                opened.push(plugin.clone());
                plugins.push((module.name.clone(), Implementation::Node(plugin)));
            }
            let mut config = self.config.clone();
            let start = super::Start {
                plugins: &[],
                digests: &self.digests,
                owned: true,
                variables: &self.variables,
            };
            let pipeline = Pipeline::assemble(&mut config, start, plugins).await?;
            let ready = async {
                pipeline.ready(host).await?;
                pipeline.observe(Hook::OnDrivesReady).await
            };
            let ready = ready.await;
            ready.and(pipeline.close().await)?;
            Ok(std::mem::take(&mut *pipeline.answers()))
        };
        let asked: Result<_> = asked.await;
        for plugin in &opened {
            // Most have ended already.
            let _ = plugin.close().await;
        }
        self.write(&Record {
            version: self.version.clone(),
            answers: asked?,
            failures: 0,
            until: 0,
        })
        .await
    }
    /// The time of the next try after this failure.
    async fn fails(&self) -> Result<Duration> {
        let mut record = self.record().await?;
        let pause = PAUSE.saturating_mul(1 << record.failures.min(16));
        let pause = pause.min(LONGEST_PAUSE);
        record.answers.clear();
        record.failures = record.failures.saturating_add(1);
        record.until = self.store.now_ms().await? + pause.as_millis() as u64;
        self.write(&record).await?;
        Ok(pause)
    }
}

impl Pipeline {
    /// What the server publishes for a plugin that does not run now.
    pub(super) fn replay(
        &self,
        plugin: &NodePlugin,
        answers: &Answers,
        host: &Host,
    ) -> Result<PluginServices> {
        let early = Hook::OnReadModelsRegistering;
        let mut hooks = vec![
            (self.question(&answers.given), false),
            (self.call(early, None), false),
        ];
        for hook in [
            Hook::OnHttpMounting,
            Hook::OnReactorReady,
            Hook::OnSubgraphsRegistering,
            Hook::OnDrivesReady,
        ] {
            hooks.push((self.call(hook, Some(host)), true));
        }
        let shutdown = self.call(Hook::OnShutdown, Some(host));
        let stays = self.always();
        plugin.replays(
            host.clone(),
            hooks,
            shutdown,
            answers.inventory.clone(),
            stays,
        )?;
        plugin.offer(&answers.inventory)
    }
    fn always(&self) -> bool {
        let companion = |remote: &Arc<Remote>| remote.config.extensions.companion;
        self.remote.as_ref().map(companion) == Some(crate::provision::Companion::Always)
    }
    /// The work for the plugins of a companion. `renew` starts the server again.
    pub fn duties(
        self: &Arc<Self>,
        host: &Host,
        renew: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Option<Care> {
        let remote = self.remote.clone()?;
        let known = remote.known.load(Ordering::Acquire);
        if known && !self.always() {
            return None;
        }
        match remote.failures.load(Ordering::Acquire) {
            _ if known => {}
            0 => host.omitted.wait(NAME),
            // The next try can be hours away.
            failures => omit(host, &anyhow::anyhow!("they failed {failures} times")),
        }
        let version = remote.version.get(..16).unwrap_or_default();
        Some(Care {
            // The host keeps the time of the next try, and it is not the one of
            // other plugins.
            name: match known {
                true => "powerhouse/plugins/run".into(),
                false => format!("powerhouse/plugins/{version}"),
            },
            pipeline: self.clone(),
            remote,
            host: host.clone(),
            renew,
            failed: Default::default(),
        })
    }
}

/// Gets the answers of the plugins, or keeps the plugins running.
pub(crate) struct Care {
    name: String,
    pipeline: Arc<Pipeline>,
    remote: Arc<Remote>,
    host: Host,
    renew: Option<Arc<dyn Fn() + Send + Sync>>,
    /// The plugins that should always run and do not, with the reason that the
    /// log has.
    failed: Mutex<BTreeMap<String, String>>,
}
impl Care {
    /// Start the plugins that do not run. One that fails does not stop the
    /// others.
    async fn run(&self) {
        for entry in self.pipeline.ordered() {
            let Implementation::Remote(plugin, _) = &entry.code else {
                continue;
            };
            let error = plugin.start().await.err();
            let mut failed = self.failed.lock().unwrap_or_else(|e| e.into_inner());
            let Some(error) = error else {
                if failed.remove(&entry.name).is_some() {
                    self.host.omitted.forget(&entry.name);
                }
                continue;
            };
            let reason = format!("{error:#}");
            if failed.get(&entry.name) != Some(&reason) {
                let omission = ph_api::Omission::code(&entry.name, &error);
                tracing::warn!("a plugin that should always run does not start: {omission}");
                self.host.omitted.forget(&entry.name);
                self.host.omitted.add(omission);
                failed.insert(entry.name.clone(), reason);
            }
        }
    }
}
/// The plugins have failed, and `/ready` says so.
fn omit(host: &Host, error: &anyhow::Error) {
    host.omitted.forget(NAME);
    host.omitted.add(ph_api::Omission::code(NAME, error));
}
#[ph_rt::async_trait]
impl Duty for Care {
    fn name(&self) -> &str {
        &self.name
    }
    async fn pass(&self, budget: &Budget) -> Result<Next> {
        budget.item();
        let remote = &self.remote;
        if remote.known.load(Ordering::Acquire) {
            Box::pin(self.run()).await;
            return Ok(Next::after(LOOK));
        }
        // The answers are there, and only the start with them is missing.
        if remote.asked.load(Ordering::Acquire) {
            return Ok(Next::Change(None));
        }
        let record = remote.record().await?;
        let left = record.until.saturating_sub(remote.store.now_ms().await?);
        if left > 0 {
            return Ok(Next::after(Duration::from_millis(left)));
        }
        if let Err(error) = Box::pin(remote.ask(&self.host)).await {
            let pause = remote.fails().await?;
            omit(&self.host, &error);
            tracing::warn!("the host plugins did not start: {error:#}");
            return Ok(Next::after(pause));
        }
        remote.asked.store(true, Ordering::Release);
        match &self.renew {
            Some(renew) => {
                tracing::info!("the server starts again with its host plugins");
                renew();
            }
            None => tracing::info!("the host plugins work after the next start of the server"),
        }
        Ok(Next::Change(None))
    }
}
