//! The requests of one part of a package, and what its code asks the server.
//! The worker owns no Rust service handles.
use super::{
    changes::Watched,
    wire::{Frame, Kind, Packet, Place, Route, Wire},
    *,
};
use crate::{
    Boxed,
    calls::{Services, has_caller},
    clients::pieces::ReactorError,
};
use futures::stream::{FuturesUnordered, StreamExt};
use ph_model_js::Secrets;
use ph_processors::HandlerFailed;
use ph_rt::time::Instant;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use tokio::sync::{Mutex, Semaphore, mpsc};

/// A request as the package gets it.
#[derive(serde::Serialize)]
struct Message<'a> {
    id: u64,
    part: u32,
    request: &'a Value,
    user: Option<&'a ph_identity::Claims>,
    write: bool,
    access: Value,
}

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
/// Whether this call can wait for another upload. The calls of a request run
/// one after another, and what the other one needs can be behind this one.
fn waits_for_others(method: &str, args: &Value) -> bool {
    let waits = ["begin", "chunk", "finish"];
    method == "resource"
        && args["name"] == "attachments"
        && args["method"].as_str().is_some_and(|m| waits.contains(&m))
}
/// Do `work` while the calls that wait go on. One that stands still can keep a
/// connection to the store, and the work can wait for that.
async fn beside<T>(
    waiting: &mut FuturesUnordered<impl Future<Output = Result<bool>>>,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    let mut work = std::pin::pin!(work);
    let mut failed = Ok(());
    loop {
        tokio::select! {
            biased;
            done = &mut work => return failed.and(done),
            Some(sent) = waiting.next() => failed = failed.and(sent.map(drop)),
        }
    }
}
/// Other calls that one part of a package runs at once.
const MAX_CALLS: usize = 128;
/// The ended operations that one request names. The next one names the others,
/// so that a long list cannot make a request too large.
const MAX_ENDED: usize = 1024;

/// One part of a package in its place.
pub(crate) struct Connection {
    place: Arc<dyn Place>,
    part: u32,
    /// The id of what its listeners ask, which belongs to no request.
    background: u64,
    owner: Option<String>,
    secrets: Secrets,
    queued: Arc<Semaphore>,
    watched: Arc<Watched>,
    /// How long a cancelled request may take to stop.
    grace: Duration,
    /// When the process last gave a sign of life to a subscription.
    checked: Mutex<Option<Instant>>,
    /// The process ended, or this part of it.
    ended: CancellationToken,
    /// The operations of clients whose context its code can forget. Another
    /// process has none of them.
    operations: ph_api::Ended,
    /// The bytes that its code used after its last answer, if the place knows.
    heap: AtomicU64,
    /// How often it was given back to the pool of its piece.
    served: AtomicU32,
}
struct Reply<'a> {
    transport: &'a Connection,
    id: u64,
    rx: mpsc::UnboundedReceiver<Packet>,
}

impl Drop for Reply<'_> {
    fn drop(&mut self) {
        let place = &self.transport.place;
        let wire = place.wire();
        if !wire.routes.lock().contains_key(&self.id) {
            return;
        }
        // A normal terminal reply already removed this slot. Otherwise tell
        // the package to abort its request. Retire unresponsive JS on timeout.
        let id = self.id;
        let message = Frame {
            request: id,
            kind: Kind::Cancel,
            text: format!("{{\"id\":{id},\"cancel\":true}}").into_bytes(),
        };
        // Many streams can end at once and fill the queue.
        let waiting = match wire.writer.try_send(message) {
            Ok(()) => None,
            Err(mpsc::error::TrySendError::Full(message)) => Some(message),
            Err(mpsc::error::TrySendError::Closed(_)) => return place.retire(id),
        };
        if !ph_rt::in_runtime() {
            return place.retire(id);
        }
        let writer = wire.writer.clone();
        let grace = self.transport.grace;
        let stop = wire.stop.clone();
        let place = Arc::downgrade(place);
        ph_rt::spawn(async move {
            let send = async {
                if let Some(message) = waiting {
                    let _ = writer.send(message).await;
                }
                std::future::pending::<()>().await
            };
            tokio::select! {
                _=stop.cancelled()=>{},
                _=send=>{},
                _=ph_rt::time::sleep(grace)=>{
                    if let Some(place) = place.upgrade()
                        && place.wire().routes.lock().contains_key(&id) {
                        place.retire(id)
                    }
                }
            }
        });
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        self.wire().routes.lock().remove(&self.background);
        self.place.left(self.part);
        self.ended.cancel();
    }
}

/// The process that should answer is gone. Its end is reported on its own.
fn lost(message: &str) -> anyhow::Error {
    ph_api::Consequence(message.to_owned()).into()
}

impl Connection {
    pub(crate) fn new(
        place: Arc<dyn Place>,
        part: u32,
        entry: &PackageEntry,
        options: &NodeOptions,
        watched: Arc<Watched>,
    ) -> Arc<Self> {
        let wire = place.wire();
        let limit = wire.limit;
        Arc::new(Self {
            part,
            background: wire.number(),
            owner: entry.package.as_ref().map(|p| p.name.clone()),
            secrets: Secrets::new(&options.environment),
            queued: Arc::new(Semaphore::new((64 * 1024 * 1024).max(limit))),
            watched,
            // These kinds answer a cancelled request themselves, unless their
            // code blocks. The end of the process would end all their streams.
            // For the others the host ends the process, because the old call
            // could still work while its next try runs.
            grace: match entry.kind() {
                "subgraph" | "scalars" | "plugin" => Duration::from_secs(3),
                _ => Duration::from_millis(750),
            },
            checked: Mutex::new(None),
            ended: wire.ended.child_token(),
            operations: ph_api::Ended::default(),
            heap: AtomicU64::new(0),
            served: AtomicU32::new(0),
            place,
        })
    }

    pub(super) fn wire(&self) -> &Wire {
        self.place.wire()
    }
    pub(crate) fn alive(&self) -> bool {
        self.wire().alive()
    }
    /// Its place ended, and the host did not want that.
    pub(crate) fn failed(&self) -> bool {
        !self.alive() && self.wire().reason.get().is_some()
    }
    /// Its place has ended.
    #[cfg(feature = "native")]
    pub(crate) async fn place_ended(&self) {
        self.wire().ended.cancelled().await;
    }
    pub(super) fn ended(&self) -> CancellationToken {
        self.ended.clone()
    }
    pub(super) fn watched(&self) -> Arc<Watched> {
        self.watched.clone()
    }
    pub(crate) fn package(&self) -> Option<&str> {
        self.owner.as_deref()
    }
    /// See [`Place::turn`].
    pub(super) async fn turn(&self) -> Result<Box<dyn std::any::Any + Send>> {
        self.place.turn().await
    }
    pub(crate) fn background(&self) -> u64 {
        self.background
    }
    /// Whether the process ended, and maybe not because of this part.
    #[cfg(feature = "native")]
    pub(crate) async fn lost_to_another(&self) -> bool {
        !self.alive() && self.place.ended_by_another(self.part).await
    }
    /// Whether it runs and works on nothing.
    pub(crate) fn idle(&self) -> bool {
        self.alive() && self.wire().routes.lock().is_empty()
    }
    /// Count a call of a piece. Returns whether another process should get the
    /// next one, as in TypeScript: this one can keep something of each call,
    /// and would end in the middle of one when its heap is full.
    pub(crate) fn worn(&self, options: &NodeOptions) -> bool {
        let served = self.served.fetch_add(1, Ordering::Relaxed) + 1;
        let heap = u64::from(options.heap_mb) << 20;
        served >= options.max_requests || self.heap.load(Ordering::Relaxed) > heap / 5 * 4
    }
    /// End the process now. The token says when it has ended.
    pub(crate) fn end(&self) -> CancellationToken {
        self.wire().stop.cancel();
        self.wire().ended.clone()
    }
    /// Let the code of this part clean up. The last part ends the process.
    pub(crate) async fn close(&self, limit: Duration) -> Result<()> {
        if !self.place.leaves(self.part) {
            self.wire().ended.cancelled().await;
            return Ok(());
        }
        let work = self.exchange(json!({"method":"close"}), None, false, None);
        let result = ph_rt::time::timeout(limit, work).await;
        if self.place.left(self.part) {
            self.wire().ended.cancelled().await;
        }
        result.context("extension did not drain")??;
        Ok(())
    }
    /// Answer a service call. An answer that does not fit becomes the error
    /// of that call, by default one about a read. Returns whether it did fit.
    async fn answer(
        &self,
        id: u64,
        call: u64,
        value: Value,
        oversized: Option<ReactorError>,
    ) -> Result<bool> {
        let mut packet = json!({"id":id,"call":call});
        // `json!` would copy the value, which can be a large document.
        packet["value"] = value;
        let mut frame = serde_json::to_vec(&packet)?;
        let fits = frame.len() < self.wire().limit;
        if !fits {
            let error = "service answer too large, read fewer documents or operations";
            let mut packet = json!({"id":id,"call":call,"error":error});
            if let Some(error) = oversized {
                packet["error"] = json!(error.to_string());
                packet["code"] = json!(error.name);
            }
            frame = serde_json::to_vec(&packet)?;
        }
        self.write(id, call, frame).await?;
        Ok(fits)
    }
    async fn send(&self, id: u64, call: u64, packet: Value) -> Result<()> {
        let frame = serde_json::to_vec(&packet)?;
        ensure!(
            frame.len() < self.wire().limit,
            "extension request too large"
        );
        self.write(id, call, frame).await
    }
    async fn write(&self, request: u64, call: u64, text: Vec<u8>) -> Result<()> {
        let kind = Kind::Answer(call);
        let frame = Frame {
            request,
            kind,
            text,
        };
        if self.wire().writer.send(frame).await.is_err() {
            return Err(self.ended_before_the_answer().await);
        }
        Ok(())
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
        *checked = Some(Instant::now());
        Ok(())
    }
    pub(crate) async fn exchange(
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
    /// Send the result of a service call. Returns whether it did fit.
    async fn respond(
        &self,
        id: u64,
        call: u64,
        method: &str,
        value: Result<Value>,
        oversized: Option<ReactorError>,
    ) -> Result<bool> {
        let error = match value {
            Ok(value) => return self.answer(id, call, value, oversized).await,
            Err(error) => error,
        };
        let mut answer = json!({"id":id,"call":call});
        if method.starts_with("piece.") {
            // For the author of the workflow. No client reads it.
            answer["error"] = json!(error.to_string());
        } else if let Some(error) = error.downcast_ref::<ReactorError>() {
            answer["error"] = json!(error.to_string());
            answer["code"] = json!(error.name);
        } else {
            let refusal = ph_api::Refusal::of(&error);
            answer["error"] = json!(refusal.to_string());
            answer["code"] = json!(refusal.code());
            if let Some(known) = ph_api::unconfirmed(&error) {
                for (name, value) in known.fields() {
                    answer[name] = value;
                }
            }
        }
        self.send(id, call, answer).await?;
        Ok(true)
    }
    /// Answer the calls of listeners, which belong to no request, one after
    /// another until the process ends. Those that wait do not hold up the others.
    pub(super) fn serve_background(self: &Arc<Self>, context: RequestContext, write: bool) {
        let (packets, mut calls) = mpsc::unbounded_channel();
        // A process that has listeners is not busy.
        let route = self.route(packets, true, None);
        let id = self.background;
        self.wire().routes.lock().insert(id, route);
        let connection = Arc::downgrade(self);
        ph_rt::spawn(async move {
            while let Some(packet) = calls.recv().await {
                let Some(connection) = connection.upgrade() else {
                    return;
                };
                let (mut packet, budget) = match packet {
                    Packet::Call(packet, budget) => (packet, budget),
                    Packet::Overflow(call) => {
                        let error = anyhow::anyhow!("too many service calls wait at once");
                        let _ = connection.respond(id, call, "", Err(error), None).await;
                        continue;
                    }
                    Packet::Answer(_) => return,
                };
                let call = packet["call"].as_u64().unwrap_or_default();
                let method = packet["method"].as_str().unwrap_or_default().to_owned();
                if waits_for_others(&method, &packet["args"]) {
                    let context = context.clone();
                    ph_rt::spawn(async move {
                        let _budget = budget;
                        let services = Services::new(&Value::Null, Some(&context), write);
                        let args = &mut packet["args"];
                        let value = services.serve(connection.package(), &method, args).await;
                        let _ = connection.respond(id, call, &method, value, None).await;
                    });
                    continue;
                }
                // It names no request, so it has no caller.
                let services = Services::new(&Value::Null, Some(&context), write);
                let value = services.serve(connection.package(), &method, &mut packet["args"]);
                let value = value.await;
                // The process may have ended in the meantime.
                let _ = connection.respond(id, call, &method, value, None).await;
            }
        });
    }
    fn route(
        &self,
        packets: mpsc::UnboundedSender<Packet>,
        stream: bool,
        subscription: Option<u64>,
    ) -> Route {
        Route {
            packets,
            stream,
            subscription,
            part: self.part,
            queued: self.queued.clone(),
        }
    }
    pub(crate) fn exchange_in<'a>(&'a self, request: Value, scope: Scope<'a>) -> Boxed<'a, Value> {
        Box::pin(self.talk(request, scope))
    }
    async fn talk(&self, mut request: Value, scope: Scope<'_>) -> Result<Value> {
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
        let id = self.wire().number();
        let (tx, rx) = mpsc::unbounded_channel();
        let stream = STREAM_METHODS.contains(&method);
        // It serves its stream for as long as the client listens.
        let endless = method == "live";
        let Ok(permit) = self.wire().writer.reserve().await else {
            return Err(self.ended_before_the_answer().await);
        };
        // The HTTP route has already limited its own body. A webhook sends it
        // twice, as base64 and parsed, where an escape takes up to six bytes.
        let text = |value: &Value| value.as_str().map_or(0, str::len);
        let limit = self.wire().limit + text(&request["body"]) + 6 * text(&request["input"]["raw"]);
        let services = Services::new(&request, context, write)
            .step(piece)
            .listeners(listeners);
        let access = services.access()?;
        let mut told = Vec::new();
        if let (Some(ctx), "resolve" | "subscribe") = (context, method) {
            told = self.operations.take(MAX_ENDED);
            request["operation"] = json!(ctx.operation().follow(&self.operations));
            request["ended"] = json!(told);
        }
        // The request can have a large document, so there is no copy of it but
        // the text.
        let text = serde_json::to_vec(&Message {
            id,
            part: self.part,
            request: &request,
            user: subject,
            write,
            access,
        })?;
        if text.len() >= limit {
            self.operations.extend(told);
            return Err(HandlerFailed("extension request too large".into()).into());
        }
        // A processor batch has the allowance of its operations.
        let rows = request["rows"].as_array().map_or(1, |r| r.len().max(1));
        let (events, for_caller) = (request["stream"].as_u64(), has_caller(&request));
        drop(request);
        let alive = {
            let mut routes = self.wire().routes.lock();
            let own = |route: &&Route| !route.stream && route.part == self.part;
            if !stream && routes.values().filter(own).count() >= MAX_CALLS {
                self.operations.extend(told);
                bail!("extension concurrency limit reached");
            }
            let alive = self.alive();
            if alive {
                routes.insert(id, self.route(tx, stream, events));
            }
            alive
        };
        if !alive {
            return Err(self.ended_before_the_answer().await);
        }
        permit.send(Frame {
            request: id,
            kind: Kind::Request,
            text,
        });
        let mut reply = Reply {
            transport: self,
            id,
            rx,
        };
        let mut calls = 0;
        let mut oversized = false;
        let mut upload = transfer.as_deref_mut().and_then(|t| t.upload.take());
        let mut read_call: Option<u64> = None;
        let mut waiting = FuturesUnordered::new();
        loop {
            let packet = tokio::select! {
                packet=reply.rx.recv()=>packet,
                Some(sent)=waiting.next()=>{
                    let _: bool = sent?;
                    continue
                }
                value=async{upload.as_mut().expect("checked upload").next().await},if read_call.is_some()=>{
                    if let Some(ctx)=context{ctx.valid()?}
                    let call = read_call.take().context("no HTTP read is active")?;
                    let sent = self.send(id, call, json!({"id":id,"call":call,"value":value?}));
                    beside(&mut waiting, sent).await?;
                    continue
                }
            };
            let (mut result, budget) = match packet {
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
                    let work = stream.handle(&method, result["args"].take());
                    beside(&mut waiting, work).await?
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
                    if waits_for_others(&method, &result["args"]) {
                        let services = &services;
                        waiting.push(async move {
                            let _budget = budget;
                            let args = &mut result["args"];
                            let value = services.serve(self.package(), &method, args).await;
                            self.respond(id, call, &method, value, None).await
                        });
                        continue;
                    }
                    let work = async {
                        let args = &mut result["args"];
                        let value = services.serve(self.package(), &method, args).await;
                        let error = services.oversized(&method, args, &value);
                        self.respond(id, call, &method, value, error).await
                    };
                    oversized |= !beside(&mut waiting, work).await?;
                    continue;
                };
                let answer = self.answer(id, call, value, None);
                oversized |= !beside(&mut waiting, answer).await?;
            } else {
                if let Some(heap) = result["heap"].as_u64() {
                    self.heap.store(heap, Ordering::Relaxed);
                }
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
                        let known = ph_api::Unconfirmed::read(&result);
                        return Err(ph_api::Refusal::returned(e, code, known).into());
                    }
                    if !for_caller {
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
        Err(self.ended_before_the_answer().await)
    }
    /// A client reads the first text. The output of the package is only for
    /// the operator, because it can name files and values.
    async fn ended_before_the_answer(&self) -> anyhow::Error {
        // Its reason is known then.
        self.wire().ended.cancelled().await;
        let place = self.place.noun();
        let Some(reason) = self.wire().reason.get() else {
            return lost(&format!(
                "the server closed the {place} of the package before it answered"
            ));
        };
        let message = format!("the {place} of the package ended: {reason}");
        match self.wire().last_errors.text() {
            output if output.is_empty() => lost(&message),
            output => anyhow::anyhow!("its last output was: {output}")
                .context(ph_api::Consequence(message)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_call_that_waits_goes_on_during_the_next_one() -> Result<()> {
        let connections = Semaphore::new(1);
        let call = async |ok: bool| {
            let _connection = connections.acquire().await?;
            tokio::task::yield_now().await;
            ensure!(ok, "it failed");
            Ok(true)
        };
        for ok in [true, false] {
            let mut waiting = FuturesUnordered::from_iter([call(ok)]);
            assert!(futures::poll!(waiting.next()).is_pending());
            let work =
                tokio::time::timeout(Duration::from_secs(10), beside(&mut waiting, call(true)));
            assert_eq!(work.await?.is_ok(), ok);
        }
        Ok(())
    }
}
