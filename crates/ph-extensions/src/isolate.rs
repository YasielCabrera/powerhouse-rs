//! Run the code of packages in isolates that a platform loads while the server
//! runs, such as the Dynamic Workers of Cloudflare. The messages are the same
//! as for a process of Node, and only their way differs: each request is one
//! call of the isolate, and each call of the code goes back through an object
//! that belongs to its request.
//!
//! A platform implements [`Isolates`]. `isolate-host.mjs` does that for a
//! Worker, and `isolate-session.mjs` is the program inside the isolate.
//!
//! Code that needs Node itself cannot run there. It runs in a companion, which
//! is another implementation of the same trait: `companion-host.mjs` starts a
//! process of Node for each session, through the program of `companion.rs`.
mod code;
mod models;
mod pieces;
mod places;
use crate::{
    ByteStream, CallScope, Code, HttpReply, NodeOptions, PackageEntry, PackageHost, Replay, Result,
    Value, json,
    link::{self, Connection, Export, Frame, Kind, Place, Scope, Watched, Wire, number},
};
use anyhow::{Context, bail, ensure};
use async_trait::async_trait;
pub use code::{IsolateCode, Module, ModuleKind, needs_node};
pub use models::CompanionModels;
#[cfg(feature = "native")]
pub(crate) use models::KIND as MODELS;
use ph_api::{Events, RequestContext, SubscriptionPlace};
use ph_model_js::{LOG_TARGET, Output, Secrets};
use ph_rt::time::{SystemTime, UNIX_EPOCH};
use ph_sdk::CancellationToken;
use ph_store::{Commit, Store};
use places::{Places, Stay, Usage};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::{
        Arc, OnceLock, PoisonError, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex, mpsc};

/// One part is alone in its isolate.
const PART: u32 = 0;
/// The most bytes of one message. An isolate has 128 MB for everything.
const MESSAGE: usize = 8 * 1024 * 1024;
/// The companion has no way to the database.
const COMPANION_TABLES: &str = "The companion runs code that needs Node, and has no database for the tables of packages. Use them in another export of the package, without a module that needs Node.";
/// How the packages described themselves, so that a start needs no isolate.
const NAMESPACE: &str = "extensions.descriptions";

/// Loads isolates.
pub trait Isolates: Send + Sync + 'static {
    /// Prepare the isolate of an export. Its code need not run before the
    /// first request.
    fn open(&self, code: Arc<IsolateCode>, events: IsolateEvents) -> Result<Arc<dyn IsolatePort>>;
}
/// The way to one isolate. None of these waits.
pub trait IsolatePort: Send + Sync {
    fn request(&self, id: u64, text: &str);
    /// The answer to the call of the code with this number.
    fn answer(&self, call: u64, text: &str);
    /// Nobody waits for the request any more.
    fn cancel(&self, id: u64);
    /// Take everything that the code can reach away from it.
    fn close(&self);
}

/// The most time for the start of an export. It is less than a round of
/// background work has, so a failure counts there.
const START: Duration = Duration::from_secs(20);
/// An export that did not start gets its next try after this time. Each further
/// failure doubles it.
const PAUSE: Duration = Duration::from_secs(5);
const LONGEST_PAUSE: Duration = Duration::from_secs(30 * 60);
/// The next try if the companion could not be reached.
const AWAY_PAUSE: Duration = Duration::from_secs(30);
/// Reasons of the platform, which have nothing of the code.
const PLATFORM: [&str; 3] = ["exceeded CPU", "exceeded memory", "did not stop a call"];
/// The most characters of one message that needs no answer.
const NOTE: usize = 16 * 1024;
/// The most paths of analytics that one isolate can listen to.
const PATHS: usize = 10_000;

/// The code runs only later, so this start has no description of the export.
#[derive(Debug)]
pub struct StartsLater(pub String);
impl std::fmt::Display for StartsLater {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} starts after the server", self.0)
    }
}
impl std::error::Error for StartsLater {}

/// The export did not start a moment ago, and gets its next try later.
#[derive(Debug)]
pub struct TriesLater(pub String);
impl std::fmt::Display for TriesLater {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}. The server tries it again later", self.0)
    }
}
impl std::error::Error for TriesLater {}

/// What runs the code that needs Node.
#[derive(Clone)]
pub enum Companion {
    /// The operator did not ask for one.
    Off,
    /// The operator asked for one, and the deployment does not have it.
    Missing,
    On(Arc<dyn Isolates>),
}
impl Companion {
    /// What a person can do about code that needs Node.
    fn refusal(&self) -> Option<&'static str> {
        match self {
            Self::Off => {
                Some("Set extensions.companion to true, and it runs in a companion with Node")
            }
            Self::Missing => Some(
                "The setting extensions.companion is true, but the deployment has no companion. See the companion in docs/worker.md",
            ),
            Self::On(_) => None,
        }
    }
}

/// A [`PackageHost`] on [`Isolates`]. All exports of a server share it.
pub struct IsolateHost {
    isolates: Arc<dyn Isolates>,
    companion: Companion,
    places: Arc<Places>,
    store: Arc<dyn Store>,
    ready: AtomicBool,
    /// How often this host has started each piece. A step can still run in an
    /// isolate of an earlier start, so the next start must not take that one.
    pieces: std::sync::Mutex<HashMap<String, u64>>,
}
impl IsolateHost {
    /// `store` keeps the description of each export.
    pub fn new(
        isolates: Arc<dyn Isolates>,
        companion: Companion,
        store: Arc<dyn Store>,
    ) -> Arc<Self> {
        Arc::new(Self {
            isolates,
            companion,
            store,
            places: Places::new(),
            ready: AtomicBool::new(false),
            pieces: Default::default(),
        })
    }
    /// Isolates can run from now on. Before that, an export starts only with
    /// the description that the store has, and otherwise fails with
    /// [`StartsLater`].
    pub fn begin(&self) {
        self.ready.store(true, Ordering::Release);
    }
    /// The first generation of the isolates of an export.
    fn generation(&self, kind: &str, code: &IsolateCode) -> u64 {
        if kind != "piece" {
            return 0;
        }
        let mut pieces = self.pieces.lock().unwrap_or_else(PoisonError::into_inner);
        let starts = pieces.entry(code.identity().to_owned()).or_default();
        *starts += 1;
        (*starts - 1) << 32
    }
}
#[async_trait]
impl PackageHost for IsolateHost {
    async fn start(
        &self,
        entry: &PackageEntry,
        options: &NodeOptions,
        server: Option<&ph_api::Host>,
    ) -> Result<Arc<dyn Code>> {
        let mut options = options.clone();
        options.max_frame_bytes = options.max_frame_bytes.min(MESSAGE);
        options.startup_timeout = options.startup_timeout.min(START);
        let code = IsolateCode::new(entry, &options, server, self.companion.refusal())?;
        let companion = match &self.companion {
            Companion::On(companion) if code.companion() => Some(companion),
            _ => None,
        };
        let store = &self.store;
        let known = Known::read(store, &code).await?;
        let failures = match known {
            Known::Failed { failures, .. } => failures,
            _ => 0,
        };
        let finish = |running: Running| -> Arc<dyn Code> {
            match running.entry.kind() {
                "piece" => Arc::new(pieces::Piece::new(running)),
                _ => Arc::new(Local(Arc::new(running))),
            }
        };
        let mut own = entry.clone();
        if companion.is_none() {
            // The platform has it, and not the code.
            own.network = None;
            if own.kind() == "piece" {
                // The platform also refuses the private addresses. There are no
                // sockets that a guard inside of the isolate could look at.
                own = own.option("guardNetwork", json!(false));
            }
        }
        let mut running = Running {
            slot: 0,
            generation: Arc::new(AtomicU64::new(self.generation(own.kind(), &code))),
            code: Arc::new(code),
            isolates: companion.unwrap_or(&self.isolates).clone(),
            store: store.clone(),
            usage: Arc::new(Usage::new(self.places.clone())),
            entry: own,
            options,
            server: server.cloned(),
            description: Value::Null,
            live: Default::default(),
            replay: Default::default(),
            begun: Default::default(),
            away: Default::default(),
            closing: Default::default(),
        };
        match known {
            Known::Works { description } => {
                running.description = description;
                return Ok(finish(running));
            }
            // Without this, a package that cannot start would wait for its next
            // try after each sleep of the server, and hold up its other parts.
            Known::Failed { error, until, .. } if millis(SystemTime::now()) < until => {
                return Err(TriesLater(error).into());
            }
            Known::Failed { .. } | Known::Nothing => {}
        }
        if !self.ready.load(Ordering::Acquire) {
            let name = format!("{} {} of {}", entry.kind(), entry.export(), entry.owner());
            return Err(StartsLater(name).into());
        }
        let _stay = running.usage.enter(false).await?;
        let (connection, description) = match Box::pin(running.connect()).await {
            Ok(opened) => opened,
            Err(error) => {
                // Nothing is known about the code then, and an operator can
                // repair the connection at any time.
                let away = running.away.load(Ordering::Relaxed);
                let pause = match away {
                    true => AWAY_PAUSE,
                    false => PAUSE.saturating_mul(1 << failures.min(16)),
                };
                let failed = Known::Failed {
                    error: format!("{error:#}"),
                    until: millis(SystemTime::now() + pause.min(LONGEST_PAUSE)),
                    failures: failures.saturating_add(u32::from(!away)),
                };
                failed.write(store, &running.code).await?;
                return Err(error);
            }
        };
        let known = Known::Works { description };
        known.write(store, &running.code).await?;
        if let Known::Works { description } = known {
            running.description = description;
        }
        running.live = Arc::new(Mutex::new(Some(connection)));
        running.begun = AtomicBool::new(true);
        Ok(finish(running))
    }
}

/// What the store knows about an export. It belongs to the code, so another
/// build of the package starts anew.
#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
enum Known {
    #[default]
    Nothing,
    Works {
        description: Value,
    },
    Failed {
        error: String,
        /// The next try, in milliseconds since 1970.
        until: u64,
        failures: u32,
    },
}
#[derive(Serialize, Deserialize)]
struct Record<T> {
    code: String,
    known: T,
}
impl Known {
    async fn read(store: &Arc<dyn Store>, code: &IsolateCode) -> Result<Self> {
        let Some(value) = store.get(NAMESPACE, code.key()).await?.value else {
            return Ok(Self::Nothing);
        };
        let record: Record<Self> = serde_json::from_value(value)?;
        Ok(match record.code == code.identity() {
            true => record.known,
            false => Self::Nothing,
        })
    }
    async fn write(&self, store: &Arc<dyn Store>, code: &IsolateCode) -> Result<()> {
        let mut batch = Commit::default();
        let record = Record {
            code: code.identity().to_owned(),
            known: self,
        };
        batch.put(NAMESPACE, code.key(), json!(record));
        store.commit(batch).await?;
        Ok(())
    }
}
fn millis(at: SystemTime) -> u64 {
    let since = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    since.as_millis() as u64
}

type Live = Mutex<Option<Arc<Connection>>>;
struct Running {
    /// A piece has several isolates.
    slot: usize,
    code: Arc<IsolateCode>,
    /// Grows when an isolate must not get another request.
    generation: Arc<AtomicU64>,
    isolates: Arc<dyn Isolates>,
    store: Arc<dyn Store>,
    usage: Arc<Usage>,
    entry: PackageEntry,
    options: NodeOptions,
    server: Option<ph_api::Host>,
    description: Value,
    live: Arc<Live>,
    /// Only a plugin has it.
    replay: Arc<OnceLock<Arc<Replay>>>,
    /// A session has begun. A plugin without a replay has only one, because the
    /// next one would miss the hooks before it.
    begun: AtomicBool,
    /// The last session ended because the companion could not be reached.
    away: Arc<AtomicBool>,
    closing: CancellationToken,
}
impl Running {
    /// The same export in another isolate.
    fn beside(&self, slot: usize) -> Self {
        Self {
            slot,
            code: self.code.clone(),
            generation: Arc::new(AtomicU64::new(self.generation.load(Ordering::Relaxed))),
            isolates: self.isolates.clone(),
            store: self.store.clone(),
            usage: Arc::new(self.usage.beside()),
            entry: self.entry.clone(),
            options: self.options.clone(),
            server: self.server.clone(),
            description: Value::Null,
            live: Default::default(),
            replay: self.replay.clone(),
            begun: Default::default(),
            away: Default::default(),
            closing: self.closing.clone(),
        }
    }
    /// The next start of the server asks the code again.
    async fn forget(&self) -> Result<()> {
        Known::Nothing.write(&self.store, &self.code).await
    }
    /// The next session gets another isolate, because this one can still work.
    fn renew(&self) {
        self.generation.fetch_add(1, Ordering::Relaxed);
    }
    /// The open session, or a new one if `accepts` its description.
    async fn connection(
        &self,
        accepts: impl AsyncFnOnce(Value) -> Result<()>,
    ) -> Result<Arc<Connection>> {
        let mut live = self.live.lock().await;
        ensure!(!self.closing.is_cancelled(), "extension has retired");
        if let Some(connection) = live.as_ref().filter(|live| live.alive()) {
            return Ok(connection.clone());
        }
        let again = self.begun.swap(true, Ordering::Relaxed);
        ensure!(
            !(again && self.entry.kind() == "plugin" && self.replay.get().is_none()),
            "the process of the plugin ended during the start of the server"
        );
        let (connection, description) = self.connect().await?;
        accepts(description).await?;
        *live = Some(connection.clone());
        Ok(connection)
    }
    /// Open the export in its isolate, and wait for its description.
    async fn connect(&self) -> Result<(Arc<Connection>, Value)> {
        let limit = self.options.startup_timeout;
        let generation = self.generation.load(Ordering::Relaxed);
        let code = Arc::new(self.code.session(self.slot, generation));
        let isolate = Isolate::start(self, code)?;
        let connection = Connection::new(
            isolate.clone(),
            PART,
            &self.entry,
            &self.options,
            isolate.watched.clone(),
        );
        let _ = isolate.connection.set(Arc::downgrade(&connection));
        link::attach(
            &connection,
            &self.entry,
            &self.options,
            self.server.as_ref(),
        );
        let opened = ph_rt::time::timeout(limit, isolate.open()).await;
        let opened = opened.map_err(|_| self.entry.overdue("start", limit))?;
        let description = opened?;
        if let Some(replay) = self.replay.get() {
            let begun = replay.begin(&connection, self.options.timeout).await;
            if !matches!(begun, Ok(true)) {
                // Some of its hooks have run.
                let _ = replay.end(&connection).await;
            }
            if !begun? {
                self.forget().await?;
                bail!(
                    "the plugin registered other routes or graphs than before, and works again after the next start of the server"
                );
            }
        }
        Ok((connection, description))
    }
}

/// An export in an isolate.
#[derive(Clone)]
struct Local(Arc<Running>);
struct Lease(Arc<Connection>, #[allow(dead_code)] Stay);
impl std::ops::Deref for Lease {
    type Target = Arc<Connection>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
#[async_trait]
impl Export for Local {
    type Held = Lease;
    fn entry(&self) -> &PackageEntry {
        &self.0.entry
    }
    fn options(&self) -> &NodeOptions {
        &self.0.options
    }
    fn closing(&self) -> &CancellationToken {
        &self.0.closing
    }
    async fn connection(&self, stream: bool) -> Result<Lease> {
        tokio::select! {
            result = Box::pin(self.connect(stream)) => result,
            () = self.0.closing.cancelled() => bail!("extension has retired"),
        }
    }
}
impl Local {
    async fn connect(&self, stream: bool) -> Result<Lease> {
        let running = &self.0;
        let stay = running.usage.enter(stream).await?;
        let same = async |description| {
            if description != running.description {
                running.forget().await?;
                bail!(
                    "the package describes itself in another way than before, and works again after the next start of the server"
                );
            }
            Ok(())
        };
        Ok(Lease(running.connection(same).await?, stay))
    }
}
#[async_trait]
impl Code for Local {
    fn description(&self) -> &Value {
        &self.0.description
    }
    async fn call(&self, request: Value, scope: CallScope<'_>, limit: Duration) -> Result<Value> {
        let connection = self.connection(false).await?;
        let scope = Scope {
            context: scope.context,
            write: scope.write,
            piece: scope.piece,
            ..Default::default()
        };
        self.exchange_with(&connection, request, scope, limit).await
    }
    async fn http(
        &self,
        request: Value,
        ctx: RequestContext,
        write: bool,
        body: Option<ByteStream>,
    ) -> Result<HttpReply> {
        link::send(self, request, ctx, write, body).await
    }
    async fn subscribe(
        &self,
        request: Value,
        ctx: RequestContext,
        place: SubscriptionPlace,
    ) -> Result<Events> {
        link::subscribe(self, request, ctx, place).await
    }
    fn on_demand(&self) -> Option<String> {
        let code = &self.0.code;
        code.companion().then(|| code.identity().to_owned())
    }
    fn has_tables(&self) -> bool {
        self.0.code.tables().is_some()
    }
    fn replays(&self, replay: Arc<Replay>) -> bool {
        self.0.code.companion() && self.0.replay.set(replay).is_ok()
    }
    async fn ready(&self) -> Result<()> {
        self.connection(false).await?;
        Ok(())
    }
    async fn ended(&self) -> Option<crate::Ended> {
        let live = self.0.live.lock().await;
        // Without a reason, its process only rests until the next call.
        let ended = live.as_ref().is_some_and(|live| live.failed());
        let reason = match self.0.away.load(Ordering::Relaxed) {
            true => crate::Ended::ByAnother,
            false => crate::Ended::ByItself,
        };
        (ended && !self.0.closing.is_cancelled()).then_some(reason)
    }
    async fn answers(&self) -> bool {
        link::answers(self).await
    }
    async fn close(&self) -> Result<()> {
        self.0.closing.cancel();
        let live = self.0.live.lock().await.take();
        let Some(live) = live.filter(|live| live.alive()) else {
            return Ok(());
        };
        let limit = self.0.options.timeout.min(Duration::from_secs(5));
        // Without a turn, its code cannot clean up any more.
        let _stay = ph_rt::time::timeout(limit, self.0.usage.enter(false)).await;
        match self.0.replay.get() {
            Some(replay) => replay.end(&live).await,
            None => live.close(limit).await,
        }
    }
}

/// One session in an isolate. The platform can replace the isolate meanwhile.
struct Isolate {
    wire: Wire,
    watched: Arc<Watched>,
    connection: OnceLock<Weak<Connection>>,
    entry: PackageEntry,
    options: NodeOptions,
    server: Option<ph_api::Host>,
    secrets: Secrets,
    usage: Arc<Usage>,
    /// Shared by all sessions of the export.
    generation: Arc<AtomicU64>,
    away: Arc<AtomicBool>,
    code: Arc<IsolateCode>,
    replay: Arc<OnceLock<Arc<Replay>>>,
    /// The session that new calls of the export get.
    live: Weak<Live>,
}
impl Drop for Isolate {
    fn drop(&mut self) {
        self.wire.stop.cancel();
    }
}
impl Isolate {
    fn start(running: &Running, code: Arc<IsolateCode>) -> Result<Arc<Self>> {
        let limit = running.options.max_frame_bytes;
        let (wire, frames) = Wire::new(limit, Default::default());
        let (stop, ended, routes) = (wire.stop.clone(), wire.ended.clone(), wire.routes.clone());
        let isolate = Arc::new(Self {
            wire,
            watched: Default::default(),
            connection: OnceLock::new(),
            entry: running.entry.clone(),
            options: running.options.clone(),
            server: running.server.clone(),
            secrets: Secrets::new(&running.options.environment),
            usage: running.usage.clone(),
            generation: running.generation.clone(),
            away: running.away.clone(),
            code: code.clone(),
            replay: running.replay.clone(),
            live: Arc::downgrade(&running.live),
        });
        isolate.away.store(false, Ordering::Relaxed);
        let events = IsolateEvents(Target::Export(Arc::downgrade(&isolate)));
        let port = running.isolates.open(code, events)?;
        ph_rt::spawn(async move {
            tokio::select! {
                () = stop.cancelled() => {}
                () = write(port.as_ref(), frames) => stop.cancel(),
            }
            port.close();
            routes.lock().clear();
            ended.cancel();
        });
        Ok(isolate)
    }
    /// Open the export in this isolate, or in the one that replaced it.
    async fn open(&self) -> Result<Value> {
        let connection = self.connection.get().and_then(Weak::upgrade);
        let path = &self.entry.specifier;
        let (specifier, approved) = match self.code.companion() {
            true => (&format!("./{path}"), self.code.paths()),
            false => (path, Value::Null),
        };
        link::open(
            &*connection.context("the export has closed")?,
            &self.entry,
            self.server.as_ref(),
            specifier,
            approved,
            match (self.code.tables(), self.code.companion()) {
                (Some(tables), _) => json!({"schema":tables.schema}),
                (None, true) => json!({"missing":COMPANION_TABLES}),
                (None, false) => json!({"missing":self.entry.tables.as_ref().err()}),
            },
        )
        .await
    }
    /// The code sends a call during the request `own`. It may also name the
    /// other requests of the same subscription, and the listeners that belong
    /// to no request.
    fn call(&self, own: u64, text: &str) -> Result<u64> {
        ensure!(text.len() < self.wire.limit, "the call is too large");
        let packet: Value = serde_json::from_str(text).context("invalid call")?;
        let id = number(&packet)?;
        let call = packet["call"].as_u64().context("missing call number")?;
        let background = self.connection.get().and_then(Weak::upgrade);
        let background = background.map(|connection| connection.background());
        {
            let routes = self.wire.routes.lock();
            let subscription = |id: u64| routes.get(&id).and_then(|route| route.subscription);
            let same = id == own
                || Some(id) == background
                || subscription(own).is_some() && subscription(own) == subscription(id);
            ensure!(
                same && routes.contains_key(&id),
                "the request of this call has ended"
            );
        }
        self.wire.routes.give(id, packet, text.len())?;
        Ok(call)
    }
    fn receive(&self, own: u64, text: &str) -> Result<()> {
        ensure!(
            text.len() < self.wire.limit,
            "extension exceeded response limit"
        );
        let packet: Value = serde_json::from_str(text).context("invalid extension response")?;
        ensure!(
            number(&packet)? == own && packet["call"].is_null(),
            "invalid extension response"
        );
        self.wire.routes.give(own, packet, text.len())
    }
    /// A line of a process. It belongs to the request that it names, because
    /// the process has all of them.
    fn message(&self, text: &str) -> Result<()> {
        ensure!(
            text.len() < self.wire.limit,
            "extension exceeded response limit"
        );
        let packet: Value = serde_json::from_str(text).context("invalid extension response")?;
        match number(&packet)? {
            0 => self.note(&packet, text.len()),
            id => self.wire.routes.give(id, packet, text.len()),
        }
    }
    fn note(&self, packet: &Value, length: usize) -> Result<()> {
        ensure!(length <= NOTE, "the message is too large");
        // The others are about a process.
        if packet["method"] == "watch" {
            ensure!(self.watched.paths() < PATHS, "too many listeners");
            self.watched.update(packet)?;
        }
        Ok(())
    }
    /// End the process of a plugin after `onShutdown`. Without `now`, this
    /// ends only one without a call.
    async fn leave(&self, replay: &Replay, now: bool) {
        let Some(live) = self.live.upgrade() else {
            return;
        };
        // A new call waits here, and then starts another process.
        let mut live = live.lock().await;
        let own = self.connection.get().and_then(Weak::upgrade);
        let same = |live: &Arc<Connection>| own.is_some_and(|own| Arc::ptr_eq(&own, live));
        if !live.as_ref().is_some_and(same) || !(now || self.usage.unused(|| {})) {
            return;
        }
        let Some(connection) = live.take().filter(|live| live.alive()) else {
            return;
        };
        if let Err(error) = replay.end(&connection).await {
            let (package, extension) = (self.entry.owner(), self.entry.export());
            let reason = self.secrets.redact(&format!("{error:#}"));
            tracing::warn!(target: LOG_TARGET, package, extension,
                "the plugin did not stop cleanly: {reason}");
        }
    }
    fn lost(&self, reason: &str) {
        let platform = |text| reason.contains(text);
        // An error of a piece can have the credentials of a connection. The
        // companion sends no text of the code.
        let shown = self.code.companion() || self.options.output != Output::Discard;
        let reason = match shown || PLATFORM.into_iter().any(platform) {
            true => reason,
            false => "its code or the platform ended it",
        };
        let reason: String = self.secrets.redact(reason).chars().take(2048).collect();
        if self.wire.reason.set(reason.clone()).is_ok() && !self.wire.stop.is_cancelled() {
            let (package, extension) = (self.entry.owner(), self.entry.export());
            let noun = self.noun();
            tracing::error!(target: LOG_TARGET, package, extension,
                "the {noun} of the package ended: {reason}");
        }
        self.wire.stop.cancel();
    }
}
async fn write(port: &dyn IsolatePort, mut frames: mpsc::Receiver<Frame>) {
    while let Some(frame) = frames.recv().await {
        // It comes from the JSON of this program.
        let text = String::from_utf8_lossy(&frame.text);
        match frame.kind {
            Kind::Request => port.request(frame.request, &text),
            Kind::Answer(call) => port.answer(call, &text),
            Kind::Cancel => port.cancel(frame.request),
        }
    }
}
#[async_trait]
impl Place for Isolate {
    fn wire(&self) -> &Wire {
        &self.wire
    }
    fn noun(&self) -> &'static str {
        match self.code.companion() {
            true => "process",
            false => "isolate",
        }
    }
    fn retire(&self, _: u64) {
        // It can work for longer, so the next session gets another one.
        self.generation.fetch_add(1, Ordering::Relaxed);
        self.lost("it did not stop a call that the host ended");
    }
    fn leaves(&self, _: u32) -> bool {
        self.wire.alive()
    }
    fn left(&self, _: u32) -> bool {
        self.wire.stop.cancel();
        true
    }
    async fn turn(&self) -> Result<Box<dyn std::any::Any + Send>> {
        Ok(Box::new(self.usage.enter(false).await?))
    }
    #[cfg(feature = "native")]
    async fn ended_by_another(&self, _: u32) -> bool {
        false
    }
}

/// What the isolate of an export sends to the server.
pub struct IsolateEvents(Target);
enum Target {
    Export(Weak<Isolate>),
    /// The models of a package only run in the companion.
    Models(Weak<models::Process>),
}
impl IsolateEvents {
    fn isolate(&self) -> Result<Arc<Isolate>> {
        match &self.0 {
            Target::Export(isolate) => isolate.upgrade(),
            Target::Models(_) => None,
        }
        .context("the export has closed")
    }
    fn models(&self) -> Option<Arc<models::Process>> {
        match &self.0 {
            Target::Export(_) => None,
            Target::Models(process) => process.upgrade(),
        }
    }
    /// The answer to a request.
    pub fn receive(&self, request: u64, text: &str) {
        if let Ok(isolate) = self.isolate()
            && let Err(error) = isolate.receive(request, text)
        {
            isolate.lost(&error.to_string());
        }
    }
    /// The code calls the server during this request. The answer is the number
    /// of the call, and [`IsolatePort::answer`] has it too.
    pub fn call(&self, request: u64, text: &str) -> Result<u64> {
        self.isolate()?.call(request, text)
    }
    /// A message without an answer.
    pub fn note(&self, text: &str) -> Result<()> {
        let packet: Value = serde_json::from_str(text).context("invalid message")?;
        self.isolate()?.note(&packet, text.len())
    }
    /// Text that the code wrote with `console`.
    pub fn log(&self, level: &str, text: &str) {
        if let Some(models) = self.models() {
            return models.log(level, text);
        }
        let Ok(isolate) = self.isolate() else { return };
        if matches!(isolate.options.output, Output::Reasons | Output::Discard) {
            return;
        }
        let (package, extension) = (isolate.entry.owner(), isolate.entry.export());
        let text = isolate.secrets.redact(text);
        print(package, extension, level, &text);
    }
    /// A request failed in a way that the code did not choose. The isolate can
    /// be gone, or it needed too much time or memory.
    pub fn lost(&self, reason: &str) {
        if let Some(models) = self.models() {
            return models.end(models::End::Lost(reason.into()));
        }
        if let Ok(isolate) = self.isolate() {
            isolate.lost(reason);
        }
    }
    /// The connection to the companion ended or did not open, which is not the
    /// fault of the code.
    pub fn away(&self, reason: &str) {
        if let Some(models) = self.models() {
            return models.end(models::End::Away(reason.into()));
        }
        if let Ok(isolate) = self.isolate() {
            isolate.away.store(true, Ordering::Relaxed);
            isolate.lost(reason);
        }
    }
    /// A line of the process in the companion: an answer, a call of the code or
    /// a message without an answer.
    pub fn message(&self, text: &str) {
        if let Some(models) = self.models() {
            return models.message(text);
        }
        if let Ok(isolate) = self.isolate()
            && let Err(error) = isolate.message(text)
        {
            isolate.lost(&error.to_string());
        }
    }
    /// End the process in the companion if no call needs it. The next call
    /// starts another one. Returns whether it ends.
    pub fn rest(&self) -> bool {
        if let Some(models) = self.models() {
            return models.rest();
        }
        let Ok(isolate) = self.isolate() else {
            return true;
        };
        match isolate.replay.get().cloned() {
            // The server starts, and calls the next hook later.
            None if isolate.entry.kind() == "plugin" => false,
            None => isolate.usage.unused(|| isolate.wire.stop.cancel()),
            Some(replay) if !replay.stays && isolate.usage.unused(|| {}) => {
                ph_rt::spawn(async move { isolate.leave(&replay, false).await });
                true
            }
            Some(_) => false,
        }
    }
    /// The program of the companion is about to end, and waits a few seconds
    /// for its processes. The next call starts another one.
    pub fn leave(&self) {
        if let Some(models) = self.models() {
            models.rest();
        }
        let Ok(isolate) = self.isolate() else { return };
        match isolate.replay.get().cloned() {
            None => drop(isolate.usage.unused(|| isolate.wire.stop.cancel())),
            Some(replay) => {
                ph_rt::spawn(async move { isolate.leave(&replay, true).await });
            }
        }
    }
    /// The platform began a new isolate, which did not open the export yet.
    pub async fn reopen(&self) -> Result<()> {
        let isolate = self.isolate()?;
        let limit = isolate.options.startup_timeout;
        let opened = ph_rt::time::timeout(limit, isolate.open()).await;
        opened.map_err(|_| isolate.entry.overdue("start", limit))??;
        Ok(())
    }
}

/// Write what code printed into the log.
fn print(package: &str, extension: &str, level: &str, text: &str) {
    for line in text.lines() {
        match level {
            "error" => tracing::error!(target: LOG_TARGET, package, extension, "{line}"),
            "warn" => tracing::warn!(target: LOG_TARGET, package, extension, "{line}"),
            "debug" => tracing::debug!(target: LOG_TARGET, package, extension, "{line}"),
            _ => tracing::info!(target: LOG_TARGET, package, extension, "{line}"),
        }
    }
}
