//! The models of packages that need Node, in processes of the companion. A
//! server keeps how the models described themselves, so a start needs no
//! process. `chain.mjs` of ph-model-js runs in the process.
use super::{
    AWAY_PAUSE, IsolateCode, IsolateEvents, IsolatePort, Isolates, Known, LONGEST_PAUSE, MESSAGE,
    PAUSE, START, Target, millis, print,
};
use crate::{NodeOptions, Output, Result, Value, json};
use anyhow::anyhow;
use async_trait::async_trait;
use ph_model::{Model, ModelError, limit};
use ph_model_js::{Remote, RemoteChain, Replies, bind_remote, check_initial, decode_reply};
use ph_packages::{ModelExport, NotYet, RemoteModels, VerifiedPackage};
use ph_rt::time::{Instant, SystemTime};
use ph_store::Store;
use serde::Deserialize;
use std::{
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::sync::{Semaphore, mpsc};

/// The kind of a process that has models.
pub(crate) const KIND: &str = "models";
/// The time of one message in its process. The models of other documents get
/// their turn after it.
const CHAIN: Duration = Duration::from_secs(20);
/// The most bytes of the answers to one message.
const ANSWERS: usize = 16 * 1024 * 1024;
/// The longest pause between two tries to reach the companion.
const LONGEST_AWAY: Duration = Duration::from_secs(60);
/// How many processes work at once. The code of packages has places of its own,
/// because it can wait for a document that needs one of these.
const RUNNING: usize = 8;
/// The pause of a job that came before the server started.
const BEFORE: Duration = Duration::from_secs(1);

/// Runs the models of all packages of a server.
pub struct CompanionModels {
    companion: Arc<dyn Isolates>,
    store: Arc<dyn Store>,
    places: Arc<Semaphore>,
    contact: Arc<Contact>,
    ready: Arc<AtomicBool>,
    output: Output,
}
impl CompanionModels {
    /// `store` keeps the descriptions.
    pub fn new(companion: Arc<dyn Isolates>, store: Arc<dyn Store>, output: Output) -> Arc<Self> {
        Arc::new(Self {
            companion,
            store,
            places: Arc::new(Semaphore::new(RUNNING)),
            contact: Default::default(),
            ready: Default::default(),
            output,
        })
    }
    /// The server has started. Before that, it uses only the models that it
    /// knows, so that no start waits for a container.
    pub fn begin(&self) {
        self.ready.store(true, Relaxed);
    }
    /// Ask the models how they describe themselves.
    async fn learn(&self, host: Arc<Host>) -> Result<(Value, Vec<Model>)> {
        let failed = |error: ModelError| match error {
            ModelError::Away { cause, .. } => anyhow!(NotYet(cause)),
            error => error.into(),
        };
        let description = host.describe().await.map_err(failed)?;
        let models = bind_remote(description.clone(), host)?;
        check_initial(&models).await.map_err(failed)?;
        Ok((description, models))
    }
}
#[async_trait]
impl RemoteModels for CompanionModels {
    async fn models(
        &self,
        package: &Arc<VerifiedPackage>,
        export: ModelExport,
        mut options: NodeOptions,
    ) -> Result<Vec<Model>> {
        options.max_frame_bytes = options.max_frame_bytes.min(MESSAGE);
        options.startup_timeout = options.startup_timeout.min(START);
        options.output = self.output;
        let code = IsolateCode::models(package.clone(), &export, &options)?;
        let known = Known::read(&self.store, &code).await?;
        let host = Arc::new(Host {
            code: Arc::new(code),
            open: json!({
                "method": "open",
                "specifier": format!("./{}", export.path),
                "export": export.export,
                "args": export.args,
            }),
            options,
            companion: self.companion.clone(),
            contact: self.contact.clone(),
            slow: Default::default(),
            ready: self.ready.clone(),
            places: self.places.clone(),
            idle: Default::default(),
        });
        let failures = match known {
            Known::Works { description } => return Ok(bind_remote(description, host)?),
            Known::Failed { error, until, .. } if millis(SystemTime::now()) < until => {
                return Err(NotYet(error).into());
            }
            Known::Failed { failures, .. } => failures,
            Known::Nothing => 0,
        };
        if !self.ready.load(Relaxed) {
            return Err(NotYet(format!(
                "the server did not ask the companion for the models of {} yet",
                package.name
            ))
            .into());
        }
        match Box::pin(self.learn(host.clone())).await {
            Ok((description, models)) => {
                let known = Known::Works { description };
                known.write(&self.store, &host.code).await?;
                Ok(models)
            }
            Err(error) => {
                let away = error.is::<NotYet>();
                let pause = match away {
                    true => AWAY_PAUSE,
                    false => PAUSE.saturating_mul(1 << failures.min(16)),
                };
                let failed = Known::Failed {
                    error: format!("{error:#}"),
                    until: millis(SystemTime::now() + pause.min(LONGEST_PAUSE)),
                    failures: failures.saturating_add(u32::from(!away)),
                };
                failed.write(&self.store, &host.code).await?;
                Err(error)
            }
        }
    }
}

/// Whether the companion answers. All models of a server share this, so only
/// one of them wakes a container that does not start.
#[derive(Default)]
struct Contact(Mutex<Lost>);
#[derive(Default)]
struct Lost {
    failures: u32,
    until: Option<Instant>,
}
impl Contact {
    fn lost(&self) -> MutexGuard<'_, Lost> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn found(&self) {
        *self.lost() = Lost::default();
    }
    fn failed(&self, cause: String) -> ModelError {
        let mut lost = self.lost();
        // Calls that began together count as one.
        if let Some(until) = lost.until.filter(|until| *until > Instant::now()) {
            let pause = until.saturating_duration_since(Instant::now());
            return ModelError::Away { cause, pause };
        }
        let pause = Duration::from_secs(1 << lost.failures.min(6)).min(LONGEST_AWAY);
        lost.failures += 1;
        lost.until = Some(Instant::now() + pause);
        ModelError::Away { cause, pause }
    }
    /// An error as long as nobody should try it.
    fn check(&self) -> Result<(), ModelError> {
        let until = self.lost().until;
        let pause = until.map(|until| until.saturating_duration_since(Instant::now()));
        match pause.filter(|pause| !pause.is_zero()) {
            None => Ok(()),
            Some(pause) => Err(ModelError::Away {
                cause: "the companion of the models did not answer a moment ago".into(),
                pause,
            }),
        }
    }
}

/// The models of one export. A process works on one message at a time, so each
/// document that is edited at the same time has its own.
struct Host {
    code: Arc<IsolateCode>,
    /// The first message of a process.
    open: Value,
    options: NodeOptions,
    companion: Arc<dyn Isolates>,
    contact: Arc<Contact>,
    /// The same for a package that starts too slowly. The others go on.
    slow: Contact,
    ready: Arc<AtomicBool>,
    places: Arc<Semaphore>,
    /// The processes without work. The last one worked last.
    idle: Mutex<Vec<Arc<Process>>>,
}
/// How a message ended, after the answers that arrived.
struct Answered(Vec<String>, Option<End>);

impl Host {
    async fn describe(&self) -> Result<Value, ModelError> {
        let _place = self.places.acquire().await;
        let (process, description) = self.start().await?;
        self.idle().push(process);
        Ok(description)
    }
    fn idle(&self) -> MutexGuard<'_, Vec<Arc<Process>>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Start a process, and get the description of its models.
    async fn start(&self) -> Result<(Arc<Process>, Value), ModelError> {
        if !self.ready.load(Relaxed) {
            return Err(ModelError::Away {
                cause: "the server has not started yet".into(),
                pause: BEFORE,
            });
        }
        self.contact.check()?;
        self.slow.check()?;
        let failed = |reason: String| {
            let package = self.code.package();
            tracing::error!(target: super::LOG_TARGET, package, "the models did not start: {reason}");
            ModelError::Stopped(reason)
        };
        let process = Process::start(self).map_err(|error| failed(format!("{error:#}")))?;
        let mut open = self.open.clone();
        open["approvedSources"] = self.code.paths();
        let id = process.next();
        open["id"] = json!(id);
        let limit = self.options.startup_timeout;
        let Answered(lines, end) = process.exchange(id, &open.to_string(), limit).await;
        match (lines.into_iter().next(), end) {
            (Some(line), _) => {
                self.contact.found();
                self.slow.found();
                let line = serde_json::from_str(&line);
                let description = line.map_err(|error| failed(error.to_string()))?;
                Ok((process, decode_reply(description)?))
            }
            (None, Some(End::Away(cause))) => Err(self.contact.failed(cause)),
            // Perhaps the container starts slowly.
            (None, Some(End::Late)) => Err(self.slow.failed(format!(
                "the companion did not start the models of {} in {} seconds",
                self.code.package(),
                limit.as_secs()
            ))),
            (None, Some(End::Lost(reason))) => {
                self.contact.found();
                Err(failed(reason))
            }
            (None, None) => Err(failed("the process gave no answer".into())),
        }
    }
    async fn send(&self, chain: RemoteChain) -> Result<Vec<String>, ModelError> {
        let most = self.options.max_frame_bytes;
        let large = |what: &str| limit(what, "maxMessageBytes", most);
        let message = |id: u64| {
            let large = json!(large("the answer of the model is too large"));
            let time = CHAIN.as_millis();
            let checks = self.options.timeout.as_millis();
            format!(
                r#"{{"id":{id},"milliseconds":{time},"checks":{checks},"limit":{most},"large":{large},{}}}"#,
                chain.text
            )
        };
        if chain.text.len() + 1024 > most {
            let bytes = chain.text.len();
            return Err(ModelError::Host(large(&format!(
                "a call of {bytes} bytes is too large"
            ))));
        }
        let _place = self.places.acquire().await;
        loop {
            let running = {
                let mut idle = self.idle();
                idle.retain(|process| process.alive());
                idle.pop()
            };
            let fresh = running.is_none();
            let process = match running {
                Some(process) => process,
                None => self.start().await?.0,
            };
            let id = process.next();
            let time = self.options.timeout;
            let Answered(lines, end) = process.exchange(id, &message(id), time).await;
            if !lines.is_empty() {
                self.contact.found();
            }
            let Some(end) = end else {
                self.idle().push(process);
                return Ok(lines);
            };
            // The action after the last answer is the first one of the next
            // message, which finds out why the process ended.
            if !lines.is_empty() {
                return Ok(lines);
            }
            match end {
                End::Away(cause) => return Err(self.contact.failed(cause)),
                End::Late => {
                    let seconds = format!("{} seconds", time.as_secs_f64());
                    let text = limit("the process of the model timed out", "callSeconds", seconds);
                    return Err(ModelError::TimedOut(text));
                }
                // A process that ends right after its start ended because of
                // this action. Earlier ones can have filled the memory of one
                // that is not new.
                End::Lost(reason) if fresh => return Err(ModelError::Stopped(reason)),
                End::Lost(_) => {}
            }
        }
    }
}
impl Remote for Host {
    fn answer(&self, chain: RemoteChain) -> Replies<'_> {
        Box::pin(self.send(chain))
    }
    fn timeout(&self) -> Duration {
        self.options.timeout
    }
}

/// Why a process gives no more answers.
#[derive(Clone, Debug)]
pub(super) enum End {
    /// The process ended.
    Lost(String),
    /// The connection to the companion ended, or nobody answers there.
    Away(String),
    /// The model needs too long.
    Late,
}
#[derive(Default)]
struct State {
    /// The message that works now, and where its answers go.
    current: Option<(u64, mpsc::UnboundedSender<String>)>,
    port: Option<Arc<dyn IsolatePort>>,
    ended: Option<End>,
}
/// A process of the companion.
pub(super) struct Process {
    state: Mutex<State>,
    number: AtomicU64,
    package: String,
    quiet: bool,
}
impl Drop for Process {
    fn drop(&mut self) {
        self.close();
    }
}
/// The start of each line. The rest is for the models.
#[derive(Deserialize)]
struct Line {
    id: u64,
    #[serde(default)]
    end: bool,
    #[serde(default)]
    n: Option<u64>,
}

impl Process {
    fn start(host: &Host) -> Result<Arc<Self>> {
        let process = Arc::new(Self {
            state: Default::default(),
            number: AtomicU64::new(1),
            package: host.code.package().into(),
            quiet: !matches!(host.options.output, Output::Log | Output::Print),
        });
        let events = IsolateEvents(Target::Models(Arc::downgrade(&process) as Weak<_>));
        let code = Arc::new(host.code.session(0, 0));
        let port = host.companion.open(code, events)?;
        process.state().port = Some(port);
        Ok(process)
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
    fn next(&self) -> u64 {
        self.number.fetch_add(1, Relaxed)
    }
    fn alive(&self) -> bool {
        let state = self.state();
        state.ended.is_none() && state.port.is_some()
    }
    fn close(&self) {
        let port = self.state().port.take();
        if let Some(port) = port {
            port.close();
        }
    }
    /// Send a message, and get its answers. Each of them has this much time.
    async fn exchange(self: &Arc<Self>, id: u64, text: &str, limit: Duration) -> Answered {
        let (sender, mut answers) = mpsc::unbounded_channel();
        let port = {
            let mut state = self.state();
            state.current = Some((id, sender));
            state.port.clone()
        };
        // Without its reader, the process works for nobody.
        let working = Working(self.clone());
        let Some(port) = port else {
            let ended = self.state().ended.clone();
            return Answered(
                vec![],
                Some(ended.unwrap_or_else(|| End::Lost("the process rests".into()))),
            );
        };
        port.request(id, text);
        let mut lines = vec![];
        let mut size = 0;
        let end = loop {
            if let Some(end) = self.state().ended.clone()
                && answers.is_empty()
            {
                break end;
            }
            let line = match ph_rt::time::timeout(limit, answers.recv()).await {
                Err(_) => break End::Late,
                // Its end is known now.
                Ok(None) => continue,
                Ok(Some(line)) => line,
            };
            let Ok(head) = serde_json::from_str::<Line>(&line) else {
                break End::Lost("the companion sent an invalid answer".into());
            };
            if head.end {
                working.done();
                return Answered(lines, None);
            }
            size += line.len();
            lines.push(line);
            // Only the answers to a chain have a number, and come one by one.
            if head.n.is_none() {
                working.done();
                return Answered(lines, None);
            }
            if size > ANSWERS {
                break End::Lost("the answers are too large".into());
            }
        };
        Answered(lines, Some(end))
    }
    pub fn message(&self, text: &str) {
        let Ok(head) = serde_json::from_str::<Line>(text) else {
            return self.end(End::Lost("the companion sent an invalid answer".into()));
        };
        if let Some((id, answers)) = &self.state().current
            && *id == head.id
        {
            let _ = answers.send(text.to_owned());
        }
    }
    pub fn end(&self, end: End) {
        let mut state = self.state();
        let first = state.ended.is_none();
        if let End::Lost(reason) = &end
            && first
        {
            let package = &self.package;
            tracing::error!(target: super::LOG_TARGET, package, "the process of the models ended: {reason}");
        }
        state.ended.get_or_insert(end);
        state.current = None;
        drop(state);
        self.close();
    }
    pub fn log(&self, level: &str, text: &str) {
        if !self.quiet {
            print(&self.package, KIND, level, text);
        }
    }
    /// End the process if it has no work.
    pub fn rest(&self) -> bool {
        let mut state = self.state();
        if state.current.is_some() {
            return false;
        }
        let port = state.port.take();
        drop(state);
        if let Some(port) = port {
            port.close();
        }
        true
    }
}
/// The process works on a message.
struct Working(Arc<Process>);
impl Working {
    fn done(self) {
        self.0.state().current = None;
    }
}
impl Drop for Working {
    fn drop(&mut self) {
        if self.0.state().current.take().is_some() {
            self.0.close();
        }
    }
}
