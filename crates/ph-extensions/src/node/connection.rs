//! One reader and one writer per process. Route replies by request id.
//! A cancelled resolver cannot leave a partial line on the pipe or consume
//! somebody else's service response. The worker owns no Rust service handles.
use super::{changes::Watched, *};
use ph_model_js::{Forwarder, LAST_OUTPUT, LOG_TARGET, LastErrors, Secrets};
use ph_processors::HandlerFailed;
use ph_sdk::CancellationToken;
use std::{
    collections::HashMap,
    sync::{
        Mutex as StdMutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

/// The requests that run for the caller in their context.
const CALLER_METHODS: [&str; 8] = [
    "resolve",
    "subscribe",
    "live",
    "next",
    "notify",
    "http",
    "webhook",
    "webhookPolicy",
];

/// The requests of open subscriptions. The server limits the subscriptions,
/// and they must not take the places of other calls while they wait.
const STREAM_METHODS: [&str; 7] = [
    "subscribe",
    "live",
    "next",
    "notify",
    "unsubscribe",
    "ping",
    // One at a time, and nobody would send it again.
    "changed",
];
/// Other calls that one process runs at once.
const MAX_CALLS: usize = 128;
/// The least memory that a waiting service call counts for.
const CALL_BYTES: usize = 2048;

enum Packet {
    Call(Value, OwnedSemaphorePermit),
    /// The number of a service call that found no memory to wait in.
    Overflow(u64),
    Answer(Value),
}
/// What answers the service calls of one request.
#[derive(Clone, Copy, Default)]
struct Services<'a> {
    context: Option<&'a RequestContext>,
    caller: Option<&'a RequestContext>,
    write: bool,
    listeners: Option<&'a super::streams::Listeners>,
    piece: Option<&'a dyn PieceHost>,
}
struct Route {
    packets: mpsc::UnboundedSender<Packet>,
    stream: bool,
}
type Table = HashMap<u64, Route>;
type Routes = Arc<StdMutex<Table>>;

pub(super) struct Connection {
    owner: Option<String>,
    limit: usize,
    secrets: Secrets,
    sequence: AtomicU64,
    routes: Routes,
    writer: mpsc::Sender<Vec<u8>>,
    stop: CancellationToken,
    ended: CancellationToken,
    watched: Arc<Watched>,
    closing: AtomicBool,
    /// How long a cancelled request may take to stop.
    grace: Duration,
    /// When the process last gave a sign of life to a subscription.
    checked: Mutex<Option<tokio::time::Instant>>,
    /// Why the process ended, unless the host closed it.
    reason: Arc<OnceLock<String>>,
    last_errors: LastErrors,
}
struct Reply<'a> {
    transport: &'a Connection,
    id: u64,
    rx: mpsc::UnboundedReceiver<Packet>,
}

fn lock(routes: &Routes) -> std::sync::MutexGuard<'_, Table> {
    routes.lock().unwrap_or_else(|e| e.into_inner())
}

impl Drop for Reply<'_> {
    fn drop(&mut self) {
        let connection = self.transport;
        if !lock(&connection.routes).contains_key(&self.id) {
            return;
        }
        // A normal terminal reply already removed this slot. Otherwise tell
        // the package to abort its request. Retire unresponsive JS on timeout.
        let id = self.id;
        let message = format!("{{\"id\":{id},\"cancel\":true}}\n").into_bytes();
        let reason = connection.reason.clone();
        let stop = connection.stop.clone();
        let retire = move || {
            let _ = reason.set("it did not stop a call that the host ended".into());
            stop.cancel();
        };
        // Many streams can end at once and fill the queue.
        let waiting = match connection.writer.try_send(message) {
            Ok(()) => None,
            Err(mpsc::error::TrySendError::Full(message)) => Some(message),
            Err(mpsc::error::TrySendError::Closed(_)) => return retire(),
        };
        let writer = connection.writer.clone();
        let grace = connection.grace;
        let routes = connection.routes.clone();
        let stop = connection.stop.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let send = async {
                    if let Some(message) = waiting {
                        let _ = writer.send(message).await;
                    }
                    std::future::pending::<()>().await
                };
                tokio::select! {
                    _=stop.cancelled()=>{},
                    _=send=>{},
                    _=tokio::time::sleep(grace)=>{
                        if lock(&routes).contains_key(&id){retire()}
                    }
                }
            });
        } else {
            retire()
        }
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        self.stop.cancel()
    }
}

/// The process that should answer is gone. Its end is reported on its own.
fn lost(message: &str) -> anyhow::Error {
    ph_api::Consequence(message.to_owned()).into()
}

/// Answer a call that belongs to the process and to no request of it.
fn answer_process(
    packet: &Value,
    database: Option<&Arc<Database>>,
    writer: &mpsc::Sender<Vec<u8>>,
    running: &Arc<Semaphore>,
) -> Result<()> {
    let call = packet["call"].as_u64().context("missing call id")?;
    let database = database.context("this process has no database")?.clone();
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
        let _ = writer.send(format!("{answer}\n").into_bytes()).await;
    });
    Ok(())
}

async fn read(
    stdout: ChildStdout,
    limit: usize,
    routes: Routes,
    database: Option<Arc<Database>>,
    watched: Arc<Watched>,
    writer: mpsc::Sender<Vec<u8>>,
    gone: &AtomicBool,
) -> Result<()> {
    let running = Arc::new(Semaphore::new(4));
    let mut reader = BufReader::new(stdout);
    let queued = Arc::new(Semaphore::new((64 * 1024 * 1024).max(limit)));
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
        let id = packet["id"].as_u64().context("missing response id")?;
        // Nobody waits for what a process asked before its end, and the next
        // try asks for it again.
        if gone.load(Ordering::Relaxed) && (id == 0 || !packet["call"].is_null()) {
            continue;
        }
        if id == 0 && packet["method"] == "watch" {
            watched.update(&packet)?;
            continue;
        }
        if id == 0 && packet["method"] == "database" {
            answer_process(&packet, database.as_ref(), &writer, &running)?;
            continue;
        }
        let call = packet["call"].as_u64();
        let tx = {
            let mut table = lock(&routes);
            if call.is_some() {
                table.get(&id).map(|route| route.packets.clone())
            } else {
                table.remove(&id).map(|route| route.packets)
            }
        }
        .context("unexpected extension response id")?;
        // A request has one answer. It may have any number of calls at once,
        // so only these share a limit, and only the request over it fails.
        let packet = if let Some(call) = call {
            let size = length.max(CALL_BYTES) as u32;
            match queued.clone().try_acquire_many_owned(size) {
                Ok(permit) => Packet::Call(packet, permit),
                Err(_) => Packet::Overflow(call),
            }
        } else {
            Packet::Answer(packet)
        };
        // The host may have dropped the request.
        let _ = tx.send(packet);
    }
}

async fn write(mut stdin: ChildStdin, mut queue: mpsc::Receiver<Vec<u8>>) -> Result<()> {
    while let Some(frame) = queue.recv().await {
        stdin.write_all(&frame).await?;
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

fn describe(status: std::process::ExitStatus, heap: u32) -> String {
    match status.code() {
        Some(OUT_OF_MEMORY) => format!("it used more memory than its workerMemoryMb of {heap}"),
        Some(code) => format!("exit code {code}"),
        // For example a signal, which Node also uses for an internal error.
        None => status.to_string(),
    }
}

impl Connection {
    pub(super) fn spawn(
        entry: &PackageEntry,
        options: &NodeOptions,
        mut child: Child,
        stdin: ChildStdin,
        stdout: ChildStdout,
    ) -> Arc<Self> {
        let owner = entry.package.as_ref().map(|p| p.name.clone());
        let limit = options.max_frame_bytes;
        let package = entry.owner().to_owned();
        let heap = options.heap_mb;
        let extension = entry.export.clone();
        let log = options.forwarder(&package, &extension);
        let last_errors = log.last_errors();
        let output = child.stderr.take().map(|e| tokio::spawn(forward(e, log)));
        let (writer, rx) = mpsc::channel(32);
        let process_writer = writer.clone();
        let database = entry.database.clone();
        let crashed = options.crashed.clone();
        let routes = Routes::default();
        let stop = CancellationToken::new();
        let ended = CancellationToken::new();
        let watched = Arc::new(Watched::default());
        let reason = Arc::new(OnceLock::new());
        let data = Arc::new(Self {
            owner,
            limit,
            secrets: Secrets::new(&options.environment),
            sequence: AtomicU64::new(0),
            routes: routes.clone(),
            writer,
            stop: stop.clone(),
            ended: ended.clone(),
            watched: watched.clone(),
            closing: AtomicBool::new(false),
            // These kinds answer a cancelled request themselves, unless their
            // code blocks. The end of the process would end all their streams.
            // For the others the host ends the process, because the old call
            // could still work while its next try runs.
            grace: match entry.kind() {
                "subgraph" | "plugin" => Duration::from_secs(3),
                _ => Duration::from_millis(750),
            },
            checked: Mutex::new(None),
            reason: reason.clone(),
            last_errors,
        });
        let session = Arc::downgrade(&data);
        tokio::spawn(async move {
            let gone = AtomicBool::new(false);
            let reading = read(
                stdout,
                limit,
                routes.clone(),
                database,
                watched,
                process_writer,
                &gone,
            );
            tokio::pin!(reading);
            let mut unread = true;
            let failure = tokio::select! {
                _=stop.cancelled()=>None,
                status=child.wait()=>status.ok().map(|s|describe(s,heap)),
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
            let closing = session
                .upgrade()
                .is_none_or(|s| s.closing.load(Ordering::Relaxed));
            if let Some(failure) = failure.filter(|_| !closing) {
                // The pipes of a process close a moment before it ends.
                let status = tokio::time::timeout(LAST_OUTPUT, child.wait()).await;
                let _ = reason.set(match status {
                    Ok(Ok(status)) => describe(status, heap),
                    _ => failure,
                });
            }
            let _ = child.kill().await;
            if reason.get().is_some()
                && let Some(output) = output
            {
                // Its last words explain the reason.
                let _ = tokio::time::timeout(LAST_OUTPUT, output).await;
            }
            lock(&routes).clear();
            ended.cancel();
            if let Some(reason) = reason.get() {
                tracing::error!(target: LOG_TARGET, package, extension,
                    "the process of the package ended: {reason}");
                if let Some(crashed) = crashed {
                    crashed.report(&package, &extension);
                }
            }
        });
        data
    }

    pub(super) fn alive(&self) -> bool {
        !self.stop.is_cancelled() && !self.writer.is_closed()
    }
    pub(super) fn ended(&self) -> CancellationToken {
        self.ended.clone()
    }
    pub(super) fn watched(&self) -> Arc<Watched> {
        self.watched.clone()
    }
    pub(super) fn package(&self) -> Option<&str> {
        self.owner.as_deref()
    }
    /// Whether it runs and works on nothing.
    pub(super) fn idle(&self) -> bool {
        self.alive() && lock(&self.routes).is_empty()
    }
    /// End the process now. The token says when it has ended.
    pub(super) fn end(&self) -> CancellationToken {
        self.stop.cancel();
        self.ended.clone()
    }
    /// The end of the process is no fault from now on.
    pub(super) fn closing(&self) {
        self.closing.store(true, Ordering::Relaxed);
    }
    pub(super) async fn finish(&self) {
        self.stop.cancel();
        self.ended.cancelled().await;
    }
    /// Answer a service call. An answer that does not fit becomes the error
    /// of that call. Returns whether it did fit.
    async fn answer(&self, id: u64, call: u64, value: Value) -> Result<bool> {
        let mut packet = json!({"id":id,"call":call});
        // `json!` would copy the value, which can be a large document.
        packet["value"] = value;
        let mut frame = serde_json::to_vec(&packet)?;
        let fits = frame.len() < self.limit;
        if !fits {
            let error = "service answer too large, read fewer documents or operations";
            frame = serde_json::to_vec(&json!({"id":id,"call":call,"error":error}))?;
        }
        self.write(frame).await?;
        Ok(fits)
    }
    async fn send(&self, packet: Value) -> Result<()> {
        let frame = serde_json::to_vec(&packet)?;
        ensure!(frame.len() < self.limit, "extension request too large");
        self.write(frame).await
    }
    async fn write(&self, mut frame: Vec<u8>) -> Result<()> {
        frame.push(b'\n');
        self.writer
            .send(frame)
            .await
            .map_err(|_| self.ended_before_the_answer())
    }

    /// Ask the process for a sign of life. Its streams share one question.
    pub(super) async fn check(&self, every: Duration) -> Result<()> {
        let mut checked = self.checked.lock().await;
        if checked.is_some_and(|at| at.elapsed() < every) {
            return Ok(());
        }
        let pong = self
            .exchange(json!({"method":"ping"}), None, false, None)
            .await?;
        ensure!(pong == true, "invalid subscription heartbeat");
        *checked = Some(tokio::time::Instant::now());
        Ok(())
    }
    pub(super) async fn exchange(
        &self,
        request: Value,
        context: Option<&RequestContext>,
        write: bool,
        transfer: Option<&mut super::http::Transfer>,
    ) -> Result<Value> {
        let scope = Scope {
            context,
            write,
            transfer,
            ..Default::default()
        };
        self.exchange_in(request, scope).await
    }

    /// The fields that a client receives next to the message of an error.
    fn extensions(&self, answer: &Value) -> serde_json::Map<String, Value> {
        let fields = answer["fields"].as_str().unwrap_or_default();
        let fields: serde_json::Map<_, _> = match serde_json::from_str(fields) {
            Ok(fields) => fields,
            Err(_) if fields.is_empty() => Default::default(),
            Err(error) => {
                let package = self.owner.as_deref().unwrap_or_default();
                tracing::warn!(
                    package,
                    "the extensions of an error are left out, only the code is sent: {error}"
                );
                Default::default()
            }
        };
        let mut clean = serde_json::Map::new();
        for (name, mut value) in fields {
            self.redact(&mut value);
            clean.insert(self.secrets.redact(&name), value);
        }
        if let Some(code) = answer["code"].as_str() {
            clean.insert("code".into(), json!(self.secrets.redact(code)));
        }
        clean
    }
    /// Replace the values of variables in all texts of a value.
    fn redact(&self, value: &mut Value) {
        match value {
            Value::String(text) => *text = self.secrets.redact(text),
            Value::Array(items) => items.iter_mut().for_each(|item| self.redact(item)),
            Value::Object(fields) => {
                for (name, mut field) in std::mem::take(fields) {
                    self.redact(&mut field);
                    fields.insert(self.secrets.redact(&name), field);
                }
            }
            _ => {}
        }
    }
    /// Processors and pieces answer with the error of their code as a value,
    /// which the server then logs and stores.
    fn redact_errors(&self, value: &mut Value) {
        match value {
            Value::Array(items) => items.iter_mut().for_each(|item| self.redact_errors(item)),
            Value::Object(fields) => {
                for (name, field) in fields {
                    match name.as_str() {
                        "error" | "detail" => self.redact(field),
                        _ => self.redact_errors(field),
                    }
                }
            }
            _ => {}
        }
    }
    /// Run a service call with the rights of the request that it belongs to.
    async fn serve(&self, method: &str, args: &mut Value, scope: Services<'_>) -> Result<Value> {
        if method == "resource" && args["name"] == "webhooks" {
            args["input"]["owner"] = json!(self.owner.as_deref().context("unbound route owner")?);
        }
        if let Some(method) = method.strip_prefix("piece.") {
            let host = scope.piece.context("no workflow step is active")?;
            return host.call(method, args.take()).await;
        }
        if let Some(method) = method.strip_prefix("access.") {
            let caller = scope.caller.context(crate::access::NO_CALLER)?;
            return crate::access::service(caller, method, args, scope.write).await;
        }
        let ctx = scope.context.context("no caller is active")?;
        if method.starts_with("events.") {
            let feeds = scope
                .listeners
                .context("a live document listener needs a subscription resolver")?;
            return feeds.update(ctx, method, args);
        }
        let value = crate::clients::service(ctx, &json!(method), args, scope.write).await;
        let Some(host) = scope.piece else {
            return value;
        };
        // An error can quote the document too.
        let found = value.as_ref().unwrap_or(&Value::Null);
        let documents = crate::clients::documents(ctx, args, found).await?;
        host.handed(documents).await?;
        value
    }
    /// Send the result of a service call. Returns whether it did fit.
    async fn respond(
        &self,
        id: u64,
        call: u64,
        method: &str,
        value: Result<Value>,
    ) -> Result<bool> {
        let error = match value {
            Ok(value) => return self.answer(id, call, value).await,
            Err(error) => error,
        };
        let mut answer = json!({"id":id,"call":call});
        if method.starts_with("piece.") {
            // For the author of the workflow. No client reads it.
            answer["error"] = json!(error.to_string());
        } else {
            let refusal = ph_api::Refusal::of(&error);
            answer["error"] = json!(refusal.to_string());
            answer["code"] = json!(refusal.code());
        }
        self.send(answer).await?;
        Ok(true)
    }
    /// Answer the calls of listeners, which belong to no request, one after
    /// another until the process ends. Their id is 0.
    pub(super) fn serve_background(self: &Arc<Self>, context: RequestContext, write: bool) {
        let (packets, mut calls) = mpsc::unbounded_channel();
        // A process that has listeners is not busy.
        let route = Route {
            packets,
            stream: true,
        };
        lock(&self.routes).insert(0, route);
        let connection = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(packet) = calls.recv().await {
                let Some(connection) = connection.upgrade() else {
                    return;
                };
                let (mut packet, _budget) = match packet {
                    Packet::Call(packet, budget) => (packet, budget),
                    Packet::Overflow(call) => {
                        let error = anyhow::anyhow!("too many service calls wait at once");
                        let _ = connection.respond(0, call, "", Err(error)).await;
                        continue;
                    }
                    Packet::Answer(_) => return,
                };
                let call = packet["call"].as_u64().unwrap_or_default();
                let method = packet["method"].as_str().unwrap_or_default().to_owned();
                let services = Services {
                    context: Some(&context),
                    write,
                    ..Default::default()
                };
                let value = connection.serve(&method, &mut packet["args"], services);
                let value = value.await;
                // The process may have ended in the meantime.
                let _ = connection.respond(0, call, &method, value).await;
            }
        });
    }
    pub(super) async fn exchange_in(&self, request: Value, scope: Scope<'_>) -> Result<Value> {
        // The other answers are data that the package returns on purpose.
        let method = request["method"].as_str().unwrap_or_default();
        let reports = !matches!(method, "resolve" | "next" | "invoke");
        let Scope {
            context,
            write,
            mut transfer,
            listeners,
            piece,
        } = scope;
        let subject = context.and_then(RequestContext::user);
        if let Some(ctx) = context {
            ctx.valid()?
        }
        let id = self.sequence.fetch_add(1, Ordering::Relaxed) + 1;
        let (tx, rx) = mpsc::unbounded_channel();
        let stream = STREAM_METHODS.contains(&method);
        // It serves its stream for as long as the client listens.
        let endless = method == "live";
        let permit = self
            .writer
            .reserve()
            .await
            .map_err(|_| self.ended_before_the_answer())?;
        // The HTTP route has already limited its own body. A webhook sends it
        // twice, as base64 and parsed, where an escape takes up to six bytes.
        let text = |value: &Value| value.as_str().map_or(0, str::len);
        let limit = self.limit + text(&request["body"]) + 6 * text(&request["input"]["raw"]);
        // Setup, lifecycle hooks and processors run for nobody. They learn the
        // settings of the host, but they get no answer about a caller.
        let caller = context.filter(|_| {
            let method = request["method"].as_str().unwrap_or_default();
            CALLER_METHODS.contains(&method)
        });
        let services = Services {
            context,
            caller,
            write,
            listeners,
            piece,
        };
        let access = match context {
            Some(ctx) => json!({"settings":ctx.access_settings()?,
                "caller":caller.map(RequestContext::caller_access).transpose()?}),
            None => Value::Null,
        };
        let mut frame = serde_json::to_vec(
            &json!({"id":id,"request":request,"user":subject,"write":write,"access":access}),
        )?;
        if frame.len() >= limit {
            return Err(HandlerFailed("extension request too large".into()).into());
        }
        frame.push(b'\n');
        // A processor batch has the allowance of its operations.
        let rows = request["rows"].as_array().map_or(1, |r| r.len().max(1));
        {
            let mut routes = lock(&self.routes);
            if !self.alive() {
                return Err(self.ended_before_the_answer());
            }
            ensure!(
                stream || routes.values().filter(|route| !route.stream).count() < MAX_CALLS,
                "extension concurrency limit reached"
            );
            let packets = tx;
            routes.insert(id, Route { packets, stream });
        }
        permit.send(frame);
        let mut reply = Reply {
            transport: self,
            id,
            rx,
        };
        let mut calls = 0;
        let mut oversized = false;
        let mut upload = transfer.as_deref_mut().and_then(|t| t.upload.take());
        let mut read_call: Option<u64> = None;
        loop {
            let packet = tokio::select! {
                packet=reply.rx.recv()=>packet,
                value=async{upload.as_mut().expect("checked upload").next().await},if read_call.is_some()=>{
                    if let Some(ctx)=context{ctx.valid()?}
                    self.send(json!({"id":id,"call":read_call.take(),"value":value?})).await?;
                    continue
                }
            };
            let (mut result, _budget) = match packet {
                Some(Packet::Call(call, budget)) => (call, Some(budget)),
                Some(Packet::Answer(answer)) => (answer, None),
                Some(Packet::Overflow(_)) => {
                    let message = "too many service calls of this package wait at once";
                    return Err(HandlerFailed(message.into()).into());
                }
                None => break,
            };
            if let Some(ctx) = context {
                ctx.valid()?
            }
            if let Some(call) = result["call"].as_u64() {
                let method = result["method"]
                    .as_str()
                    .context("invalid service call")?
                    .to_owned();
                if method == "http.read" {
                    ensure!(upload.is_some() && read_call.is_none(), "invalid HTTP read");
                    read_call = Some(call);
                    continue;
                }
                let value = if method.starts_with("http.") {
                    let stream = transfer.as_deref_mut().context("no HTTP body is active")?;
                    stream.handle(&method, result["args"].take()).await?
                } else {
                    // TypeScript has no limit for checks, and a list asks
                    // once for each row. The deadline of the call applies.
                    if method != "access.decide" && !endless {
                        calls += 1;
                    }
                    if calls > 4096 * rows {
                        let message = "too many service calls from one resolver";
                        return Err(HandlerFailed(message.into()).into());
                    }
                    let value = self.serve(&method, &mut result["args"], services).await;
                    oversized |= !self.respond(id, call, &method, value).await?;
                    continue;
                };
                oversized |= !self.answer(id, call, value).await?;
            } else {
                if let Some(e) = result["error"].as_str() {
                    let e: String = self.secrets.redact(e).chars().take(2048).collect();
                    if oversized {
                        // Trying again would ask for the same answer.
                        return Err(HandlerFailed(e).into());
                    }
                    if result["server"] == true {
                        return Err(anyhow::anyhow!(e));
                    }
                    if let Some(code) = result["server"].as_str() {
                        return Err(ph_api::Refusal::returned(e, code).into());
                    }
                    if !CALLER_METHODS.contains(&method) {
                        let name = self
                            .secrets
                            .redact(result["name"].as_str().unwrap_or("Error"));
                        return Err(anyhow::anyhow!("{name}: {e}"));
                    }
                    return Err(ph_api::Refusal::thrown(e, self.extensions(&result)).into());
                }
                let value = result.get_mut("value").map(Value::take);
                let mut value = value.context("extension did not reply")?;
                if reports {
                    self.redact_errors(&mut value);
                }
                return Ok(value);
            }
        }
        Err(self.ended_before_the_answer())
    }
    /// A client reads the first text. The output of the package is only for
    /// the operator, because it can name files and values.
    fn ended_before_the_answer(&self) -> anyhow::Error {
        let Some(reason) = self.reason.get() else {
            return lost("the server closed the process of the package before it answered");
        };
        let message = format!("the process of the package ended: {reason}");
        match self.last_errors.text() {
            output if output.is_empty() => lost(&message),
            output => anyhow::anyhow!("its last output was: {output}")
                .context(ph_api::Consequence(message)),
        }
    }
}
