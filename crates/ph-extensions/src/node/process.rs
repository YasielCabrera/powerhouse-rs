//! One Node process. The subgraphs, processors and jobs of a package are parts
//! of one process, so that it loads their common modules once.
use super::{source, *};
use crate::{
    database::Use,
    link::{Connection, Frame, Kind, Place, Routes, Watched, Wire, number},
};
use ph_model_js::{Forwarder, LAST_OUTPUT, LOG_TARGET, Names};
use ph_sdk::CancellationToken;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        Mutex as StdMutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};
use tokio::sync::{Semaphore, mpsc};

/// An uncaught error ends a process at once, unless the package handles it.
const RECENT: Duration = Duration::from_secs(5);
/// The cancelled requests to remember.
const MAX_KEPT: usize = 1024;
/// How long an idle process may take to say whether it can end, and to end.
const REST_TIME: Duration = Duration::from_secs(5);

/// The kinds that share the process of their package. A model has its own,
/// because the code of a subgraph waits for its answer without giving up the
/// thread. A plugin never starts again, and a piece may work for hours.
pub fn shares(kind: &str) -> bool {
    matches!(kind, "subgraph" | "scalars" | "processor" | "job")
}

/// The last process, and whether it has ended.
type Last = (Weak<Process>, CancellationToken);
/// Where the parts of one approved package find their process.
pub struct SharedProcess {
    /// How many parts the package has. Each one adds its memory limit.
    parts: u32,
    live: Mutex<Option<Last>>,
    /// The exports that ended the process. They run alone from then on, so
    /// that they cannot stop the others again.
    alone: StdMutex<BTreeSet<String>>,
}
impl SharedProcess {
    pub fn new(package: &VerifiedPackage) -> Arc<Self> {
        let parts = package.extensions.iter().filter(|e| shares(&e.kind));
        Arc::new(Self {
            parts: parts.count() as u32,
            live: Default::default(),
            alone: Default::default(),
        })
    }
    fn alone(&self) -> MutexGuard<'_, BTreeSet<String>> {
        self.alone.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One export in a process.
struct Part {
    export: String,
    /// It works without a call, or has something in memory that must stay.
    stays: bool,
    leaving: bool,
    watched: Arc<Watched>,
    database: Option<Arc<Database>>,
    connection: Weak<Connection>,
}
struct State {
    parts: BTreeMap<u32, Part>,
    next: u32,
    /// The calls and subscriptions that need the process now.
    leases: usize,
    used: Instant,
    /// It ends, and takes no more parts and calls.
    retired: bool,
    /// The part whose code had an uncaught error last.
    culprit: Option<(u32, Instant)>,
    /// The cancelled requests that their parts cannot stop.
    kept: BTreeMap<u64, u32>,
    end: Option<End>,
    database: Option<Use>,
}
/// What is known about a process that ended.
#[derive(Clone, Copy)]
struct End {
    parts: usize,
    culprit: Option<u32>,
}
#[derive(Clone)]
struct Shared(Arc<StdMutex<State>>);
impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
impl State {
    fn rests(&self) -> bool {
        self.leases == 0
            && !self
                .parts
                .values()
                .any(|part| part.stays || part.watched.any())
    }
}

pub(super) struct Process {
    wire: Wire,
    /// Its end is no fault.
    closing: Arc<AtomicBool>,
    names: Names,
    state: Shared,
}
impl Drop for Process {
    fn drop(&mut self) {
        self.wire.stop.cancel()
    }
}

/// A process with a call. It does not end as an idle one meanwhile.
pub(super) struct Lease(pub Arc<Connection>, Arc<Process>);
impl std::ops::Deref for Lease {
    type Target = Arc<Connection>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.1.state.lock();
        state.leases -= 1;
        state.used = Instant::now();
    }
}

impl Process {
    /// Find or start the process for an export, and make it a part of it.
    pub async fn join(entry: &PackageEntry, options: &NodeOptions) -> Result<Lease> {
        const ENDED: &str = "the process of the package ended at its start";
        let shared = entry.shared.as_ref();
        let shared = shared.filter(|s| shares(&entry.kind) && s.parts > 1);
        let alone = |shared: &SharedProcess| shared.alone().contains(&entry.export);
        if let Some(shared) = shared.filter(|shared| !alone(shared)) {
            let mut live = shared.live.lock().await;
            if let Some((process, ended)) = &*live {
                let part = process.upgrade().and_then(|p| p.admit(entry, options));
                if let Some(part) = part {
                    return Ok(part);
                }
                // Its code cleans up, and then it is known who ended it.
                ended.cancelled().await;
            }
            if !alone(shared) {
                let process = Self::start(entry, options, Some(shared)).await?;
                *live = Some((Arc::downgrade(&process), process.wire.ended.clone()));
                return process.admit(entry, options).context(ENDED);
            }
        }
        let process = Self::start(entry, options, None).await?;
        process.admit(entry, options).context(ENDED)
    }
    fn admit(self: Arc<Self>, entry: &PackageEntry, options: &NodeOptions) -> Option<Lease> {
        let mut state = self.state.lock();
        if state.retired || !self.wire.alive() {
            return None;
        }
        let number = state.next;
        state.next += 1;
        self.names.insert(number, &entry.export);
        let watched = Arc::new(Watched::default());
        let connection = Connection::new(self.clone(), number, entry, options, watched.clone());
        state.parts.insert(
            number,
            Part {
                export: entry.export.clone(),
                stays: !matches!(&*entry.kind, "subgraph" | "scalars")
                    || entry.options["database"] == "memory",
                leaving: false,
                watched,
                database: entry.database.clone(),
                connection: Arc::downgrade(&connection),
            },
        );
        state.leases += 1;
        Some(Lease(connection, self.clone()))
    }
    async fn start(
        entry: &PackageEntry,
        options: &NodeOptions,
        shared: Option<&Arc<SharedProcess>>,
    ) -> Result<Arc<Self>> {
        let mut cwd = options.project_root.as_path();
        if let Some(package) = &entry.package {
            check(package).await?;
            cwd = package.directory();
        }
        let parts = shared.map_or(1, |shared| shared.parts);
        let heap = options.heap_mb.saturating_mul(parts);
        let mut command = command(options, cwd, heap)?;
        let (child, stdin, stdout) = launch(&mut command, &entry.kind).await?;
        Ok(Self::spawn(entry, options, shared, child, stdin, stdout))
    }
    fn spawn(
        entry: &PackageEntry,
        options: &NodeOptions,
        shared: Option<&Arc<SharedProcess>>,
        mut child: Child,
        stdin: ChildStdin,
        stdout: ChildStdout,
    ) -> Arc<Self> {
        let limit = options.max_frame_bytes;
        let package = entry.owner().to_owned();
        let describe = Describe {
            heap: options.heap_mb,
            parts: shared.map_or(1, |shared| shared.parts),
        };
        let log = options.forwarder(&package, &entry.export);
        let names = log.names();
        let last_words = log.last_errors();
        let output = child.stderr.take().map(|e| tokio::spawn(forward(e, log)));
        let (wire, rx) = Wire::new(limit, last_words.clone());
        let crashed = options.crashed.clone();
        let shared = shared.cloned();
        let process = Arc::new(Self {
            wire,
            closing: Default::default(),
            names,
            state: Shared(Arc::new(StdMutex::new(State {
                parts: Default::default(),
                next: 0,
                leases: 0,
                used: Instant::now(),
                retired: false,
                culprit: None,
                kept: Default::default(),
                end: None,
                database: None,
            }))),
        });
        if let Some(idle) = options
            .idle
            .filter(|_| matches!(&*entry.kind, "subgraph" | "scalars") || shared.is_some())
        {
            tokio::spawn(rest(Arc::downgrade(&process), idle));
        }
        let wire = &process.wire;
        let (routes, state) = (wire.routes.clone(), process.state.clone());
        let (stop, ended) = (wire.stop.clone(), wire.ended.clone());
        let (closing, reason) = (process.closing.clone(), wire.reason.clone());
        let answers = wire.writer.clone();
        tokio::spawn(async move {
            let gone = AtomicBool::new(false);
            let reading = read(stdout, limit, &routes, &state, answers, &gone);
            tokio::pin!(reading);
            let mut unread = true;
            let failure = tokio::select! {
                _=stop.cancelled()=>None,
                status=child.wait()=>status.ok().map(|s|describe.end(s, false)),
                result=&mut reading=>{
                    unread = false;
                    result.err().map(|e|e.to_string())
                }
                result=write(stdin,rx)=>result.err().map(|e|e.to_string()),
            };
            let stopped = stop.is_cancelled();
            stop.cancel();
            // The process can end right after an answer. The host then learns
            // both at once, and the answer still waits in the pipe.
            if unread && !stopped {
                gone.store(true, Ordering::Relaxed);
                let _ = tokio::time::timeout(LAST_OUTPUT, &mut reading).await;
            }
            let failure = failure.filter(|_| !closing.load(Ordering::Relaxed));
            let mut status = None;
            if failure.is_some() {
                // The pipes of a process close a moment before it ends.
                let end = tokio::time::timeout(LAST_OUTPUT, child.wait()).await;
                status = end.ok().and_then(Result::ok);
            }
            let _ = child.kill().await;
            if (failure.is_some() || reason.get().is_some())
                && let Some(output) = output
            {
                // Its last words explain the reason.
                let _ = tokio::time::timeout(LAST_OUTPUT, output).await;
            }
            let killed = status.is_some_and(by_the_system);
            if let Some(failure) = failure {
                let memory = last_words.out_of_memory();
                let _ = reason.set(status.map_or(failure, |s| describe.end(s, memory)));
            }
            let faulty = {
                let mut state = state.lock();
                state.retired = true;
                state.database = None;
                let culprit = state.culprit.filter(|c| c.1.elapsed() < RECENT);
                let end = End {
                    parts: state.parts.len(),
                    culprit: culprit.map(|culprit| culprit.0),
                };
                state.end = Some(end);
                match end.culprit.and_then(|part| state.parts.get(&part)) {
                    Some(part) => BTreeSet::from([part.export.clone()]),
                    None => state.parts.values().map(|p| p.export.clone()).collect(),
                }
            };
            let extension = faulty.iter().cloned().collect::<Vec<_>>().join(", ");
            if let Some(shared) = shared.filter(|_| reason.get().is_some() && !killed) {
                shared.alone().extend(faulty);
            }
            routes.lock().clear();
            ended.cancel();
            if let Some(reason) = reason.get() {
                tracing::error!(target: LOG_TARGET, package, extension,
                    "the process of the package ended: {reason}");
                if let Some(crashed) = crashed {
                    crashed.report(&package, &extension);
                }
            }
        });
        process
    }
}
/// A process of Node in a folder. `heap` is in megabytes.
pub(crate) fn command(options: &NodeOptions, cwd: &Path, heap: u32) -> Result<Command> {
    ensure!(
        (1024..=256 * 1024 * 1024).contains(&options.max_frame_bytes) && options.heap_mb >= 16,
        "invalid resource limit"
    );
    let mut command = Command::from(ph_model_js::node_command(options.node.as_ref()));
    command
        .current_dir(dunce::simplified(cwd))
        .env_clear()
        .envs(ph_model_js::inherited_environment())
        .envs(&options.environment)
        .args([
            "--input-type=module",
            "--experimental-import-meta-resolve",
            "--disable-warning=ExperimentalWarning",
        ])
        .arg(format!("--max-old-space-size={heap}"))
        .arg("--eval")
        .arg(ph_model_js::NODE_BOOTSTRAP)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(options.stderr())
        .kill_on_drop(true);
    Ok(command)
}
/// Start a [`command`] with the program for this kind of export.
pub(crate) async fn launch(
    command: &mut Command,
    kind: &str,
) -> Result<(Child, ChildStdin, ChildStdout)> {
    let source = source::source(kind)?;
    let mut child = command
        .arg(source.len().to_string())
        .spawn()
        .context("could not start Node extension worker")?;
    let mut stdin = child.stdin.take().context("extension input")?;
    stdin.write_all(source.as_bytes()).await?;
    let stdout = child.stdout.take().context("extension output")?;
    Ok((child, stdin, stdout))
}
impl Lease {
    /// Keep the process for another call, if it takes more of them.
    pub fn again(live: &Live) -> Option<Self> {
        let Live(connection, process) = live;
        let mut state = process.state.lock();
        if state.retired || !process.wire.alive() {
            return None;
        }
        state.leases += 1;
        Some(Self(connection.clone(), process.clone()))
    }
    /// The same without the call.
    pub fn live(&self) -> Live {
        Live(self.0.clone(), self.1.clone())
    }
}
/// A connection that waits for the next call.
pub(super) struct Live(pub Arc<Connection>, Arc<Process>);

#[async_trait]
impl Place for Process {
    fn wire(&self) -> &Wire {
        &self.wire
    }
    fn noun(&self) -> &'static str {
        "process"
    }
    fn retire(&self, request: u64) {
        let reason = "it did not stop a call that the host ended".into();
        if self.wire.reason.set(reason).is_ok() {
            let mut state = self.state.lock();
            let part = state.kept.get(&request).copied();
            state.culprit = part.map(|part| (part, Instant::now()));
        }
        self.wire.stop.cancel();
    }
    fn leaves(&self, number: u32) -> bool {
        let mut state = self.state.lock();
        if state.retired {
            return false;
        }
        if let Some(part) = state.parts.get_mut(&number) {
            part.leaving = true;
        }
        if state.parts.values().all(|part| part.leaving) {
            state.retired = true;
            self.closing.store(true, Ordering::Relaxed);
        }
        true
    }
    fn left(&self, number: u32) -> bool {
        let mut state = self.state.lock();
        state.parts.remove(&number);
        let last = state.parts.is_empty();
        if last {
            self.wire.stop.cancel();
        }
        last
    }
    async fn ended_by_another(&self, number: u32) -> bool {
        self.wire.ended.cancelled().await;
        let end = self.state.lock().end;
        end.is_some_and(|end| end.parts > 1 && end.culprit != Some(number))
    }
}

/// End the process when nobody has used it for some time, and when its code
/// waits for nothing. The next call starts it again.
async fn rest(process: Weak<Process>, idle: Duration) {
    let mut wait = idle;
    loop {
        tokio::time::sleep(wait).await;
        let Some(process) = process.upgrade().filter(|p| p.wire.alive()) else {
            return;
        };
        wait = idle;
        let connections = {
            let state = process.state.lock();
            let left = idle.saturating_sub(state.used.elapsed());
            if !left.is_zero() {
                wait = left;
                continue;
            }
            if !state.rests() {
                continue;
            }
            let parts = state.parts.values();
            parts
                .filter_map(|p| p.connection.upgrade())
                .collect::<Vec<_>>()
        };
        let Some(any) = connections.first() else {
            continue;
        };
        let question = any.exchange(json!({"method":"resting"}), None, false, None);
        let answer = tokio::time::timeout(REST_TIME, question).await;
        if !matches!(answer, Ok(Ok(Value::Bool(true)))) {
            continue;
        }
        {
            let mut state = process.state.lock();
            let used = state.used.elapsed() < idle || state.parts.len() != connections.len();
            if used || !state.rests() {
                continue;
            }
            state.retired = true;
            process.closing.store(true, Ordering::Relaxed);
        }
        let closing = connections.iter().map(|part| {
            let close = part.exchange(json!({"method":"close"}), None, false, None);
            tokio::time::timeout(REST_TIME, close)
        });
        for closed in futures::future::join_all(closing).await {
            let failure = match closed {
                Ok(Ok(_)) => continue,
                Ok(Err(error)) => format!("{error:#}"),
                Err(_) => "it did not answer in time".into(),
            };
            let package = any.package();
            tracing::warn!(package, "an idle package did not close: {failure}");
        }
        process.wire.stop.cancel();
        return;
    }
}

/// Take a message that belongs to a part and to no request of it.
fn notice(
    packet: &Value,
    state: &Shared,
    writer: &mpsc::Sender<Frame>,
    running: &Arc<Semaphore>,
) -> Result<()> {
    let number = packet["part"].as_u64().context("missing part")? as u32;
    let mut state = state.lock();
    // A part that has left can still work for a moment.
    let Some(part) = state.parts.get(&number) else {
        return Ok(());
    };
    match packet["method"].as_str() {
        Some("watch") => part.watched.update(packet)?,
        Some("failed") => state.culprit = Some((number, Instant::now())),
        Some("kept") => {
            let request = packet["request"].as_u64().context("missing request")?;
            state.kept.insert(request, number);
            // The numbers grow, so these are the oldest.
            while state.kept.len() > MAX_KEPT {
                state.kept.pop_first();
            }
        }
        Some("database") => {
            let call = packet["call"].as_u64().context("missing call id")?;
            let database = part.database.as_ref();
            let database = database.context("this process has no database")?.clone();
            state.database.get_or_insert_with(|| Use::new(&database));
            let permit = running.clone().try_acquire_owned();
            let permit = permit.context("too many process calls")?;
            let writer = writer.clone();
            tokio::spawn(async move {
                let answer = match database.address().await {
                    Ok(value) => json!({"id":0,"call":call,"value":value}),
                    Err(error) => json!({"id":0,"call":call,"error":error.to_string()}),
                };
                drop(permit);
                // The process may have ended in the meantime.
                let sent = writer.send(Frame {
                    request: 0,
                    kind: Kind::Answer(call),
                    text: answer.to_string().into_bytes(),
                });
                let _ = sent.await;
            });
        }
        _ => bail!("unknown message of an extension"),
    }
    Ok(())
}

/// One reader per process routes replies by request id. A cancelled resolver
/// cannot leave a partial line on the pipe or consume somebody else's reply.
async fn read(
    stdout: ChildStdout,
    limit: usize,
    routes: &Routes,
    state: &Shared,
    writer: mpsc::Sender<Frame>,
    gone: &AtomicBool,
) -> Result<()> {
    // One question of each part that starts.
    let running = Arc::new(Semaphore::new(64));
    let mut reader = BufReader::new(stdout);
    loop {
        let mut frame = Vec::with_capacity(4096);
        let length = (&mut reader)
            .take(limit as u64)
            .read_until(b'\n', &mut frame)
            .await?;
        ensure!(
            length > 0 && frame.last() == Some(&b'\n'),
            "extension closed or exceeded response limit"
        );
        let packet: Value = serde_json::from_slice(&frame).context("invalid extension response")?;
        let id = number(&packet)?;
        let failed = packet["method"] == "failed";
        // Nobody waits for what a process asked before its end, and the next
        // try asks for it again.
        if gone.load(Ordering::Relaxed) && !failed && (id == 0 || !packet["call"].is_null()) {
            continue;
        }
        if id == 0 {
            notice(&packet, state, &writer, &running)?;
            continue;
        }
        routes.give(id, packet, length)?;
    }
}

async fn write(mut stdin: ChildStdin, mut queue: mpsc::Receiver<Frame>) -> Result<()> {
    while let Some(mut frame) = queue.recv().await {
        frame.text.push(b'\n');
        stdin.write_all(&frame.text).await?;
        stdin.flush().await?;
    }
    stdin.shutdown().await?;
    Ok(())
}
/// Read all output, so that a full pipe never stops the package.
pub(crate) async fn forward(mut stderr: ChildStderr, mut log: Forwarder) {
    let mut bytes = vec![0; 16 * 1024];
    while let Ok(length @ 1..) = stderr.read(&mut bytes).await {
        log.push(&bytes[..length]);
    }
    log.finish();
}

/// The exit code of `transport.mjs`, and of Node itself on some systems.
const OUT_OF_MEMORY: i32 = 134;
pub(crate) struct Describe {
    pub heap: u32,
    pub parts: u32,
}
impl Describe {
    /// `memory` is whether Node wrote that its memory is full. It then ends with
    /// a signal, which it also uses for an internal error.
    pub fn end(&self, status: std::process::ExitStatus, memory: bool) -> String {
        match status.code() {
            Some(OUT_OF_MEMORY) => {}
            Some(code) => return format!("exit code {code}"),
            None if memory => {}
            None => return status.to_string(),
        }
        let mut text = format!(
            "it used more memory than its workerMemoryMb of {}",
            self.heap
        );
        if self.parts > 1 {
            text += &format!(" for each of {} exports", self.parts);
        }
        text
    }
}
/// A system without free memory, or a person, ends a process this way. No
/// code of the package did it.
fn by_the_system(status: std::process::ExitStatus) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        const SIGKILL: i32 = 9;
        const SIGTERM: i32 = 15;
        matches!(status.signal(), Some(SIGKILL | SIGTERM))
    }
    #[cfg(not(unix))]
    {
        let _ = status;
        false
    }
}
