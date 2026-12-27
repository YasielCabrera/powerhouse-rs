//! The WebSockets and the event streams of the object.
//!
//! The platform holds the sockets while the object sleeps, and starts the
//! program again for the next message, request or alarm. [`Kept`] has what the
//! program needs then: who the client is, and the messages of its
//! subscriptions. A query or a mutation is never kept, because it must not run
//! twice. A subscription of a package has a state in the code of the package,
//! so it cannot begin again either. The object stays awake until the end of
//! both instead.
//!
//! An event stream ends in the Worker in front, which has one socket to the
//! object for it. The object checks the request first and gives a ticket for
//! this socket. So a refusal has its usual status.
//!
//! No timer checks the credentials, because it would keep the object awake.
//! Each connection checks before each event, when the object woke up, and when
//! the [`Duty`] here tells it: after a change of a credential, and at the end
//! of a token.
use crate::{
    alarm::Armed,
    kept::{CLIENT, Kept, MOST, Socket, Table},
    server::Host,
};
use anyhow::{Context, Result};
use futures::{
    FutureExt, StreamExt,
    future::{OptionFuture, join_all},
    stream::BoxStream,
};
use js_sys::{Array, JsString, Uint8Array};
use ph_api::{
    Api, Full, Identity, Place, Response as Answer, Room, Ticket as Held,
    socket::{Close, Connection, Events, INIT_TIME, Output, Running, Session},
};
use ph_rt::{
    duty::{Budget, Duty, Next},
    time::{Duration, SystemTime, UNIX_EPOCH, sleep, timeout},
};
use ph_store::embedded::EmbeddedStore;
use send_wrapper::SendWrapper;
use std::{
    collections::{BTreeSet, HashMap},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use wasm_bindgen::prelude::*;

/// The name of the duty, and of the work of a start that runs the kept
/// messages again.
pub const NAME: &str = "worker/sockets";
/// How long the Worker in front may take to use a ticket.
const TICKET: Duration = Duration::from_secs(10);
/// How long a kept connection may take to listen again.
const LISTEN: Duration = Duration::from_secs(5);
/// As much may wait for a client before its next event has to wait too. Events
/// that it misses meanwhile end the subscription, as on a native server.
const FULL: f64 = 1024.0 * 1024.0;
/// A client that takes nothing for this time has to connect again.
const SEND: Duration = Duration::from_secs(10);
/// An event stream whose client is slow for this time has to begin again.
const SLOW: Duration = Duration::from_secs(60);
const LOOK: Duration = Duration::from_millis(50);

/// The client connects again after this one.
fn restart(reason: &'static str) -> Close {
    Close::new(1012, reason)
}
fn seconds() -> i64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.unwrap_or_default().as_secs() as i64
}
fn finished() -> Close {
    Close::new(1000, "")
}
fn locked<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What a client sent, and its place in the memory.
type Message = (Vec<u8>, Place);
/// A connection, for the calls of the platform.
struct Line {
    input: mpsc::UnboundedSender<Message>,
    /// The bytes of the messages that wait.
    waiting: Arc<AtomicUsize>,
    /// Whether work runs that must not be cut off.
    busy: watch::Sender<bool>,
    /// The connection ends, with this frame if the client is still there.
    end: Option<oneshot::Sender<Option<Close>>>,
    /// The end of its token, in seconds since 1970.
    expires: Option<i64>,
}
/// The same connection, for its task.
struct Ear {
    input: mpsc::UnboundedReceiver<Message>,
    waiting: Arc<AtomicUsize>,
    busy: watch::Sender<bool>,
    end: oneshot::Receiver<Option<Close>>,
    _place: OwnedSemaphorePermit,
}
enum Heard {
    Message(Message),
    End(Option<Close>),
}
impl Ear {
    /// The end of the connection, or its next message unless it has to wait.
    async fn hear(&mut self, messages: bool) -> Heard {
        tokio::select! {
            biased;
            end = &mut self.end => Heard::End(end.ok().flatten()),
            Some(message) = self.input.recv(), if messages => {
                self.waiting.fetch_sub(message.0.len(), Relaxed);
                Heard::Message(message)
            }
        }
    }
    fn is_busy(&self, busy: bool) {
        self.busy.send_replace(busy || !self.input.is_empty());
    }
    /// Send this, and wait while too much waits already. False if the client
    /// is gone or takes nothing.
    async fn send(&self, socket: &Socket, text: &str) -> bool {
        if socket.send(text).is_err() {
            return false;
        }
        let mut before = f64::INFINITY;
        let mut looks = 0;
        loop {
            let left = socket.buffered().unwrap_or_default();
            if left <= FULL {
                return true;
            }
            looks = if left < before { 0 } else { looks + 1 };
            before = left;
            if self.input.is_closed() || LOOK * looks >= SEND {
                return false;
            }
            self.busy.send_replace(true);
            sleep(LOOK).await;
        }
    }
}

/// What the duty saw last: the version of the credentials and permissions, and
/// the next end of a token.
type Seen = ((u64, u64), Option<i64>);

/// An event stream that waits for its socket.
struct Ticket {
    events: Events,
    place: OwnedSemaphorePermit,
    /// Its drop ends the wait.
    _used: oneshot::Sender<()>,
}

pub struct Sockets {
    pub api: Api,
    host: Arc<SendWrapper<Host>>,
    table: Arc<Table>,
    /// The memory for the messages of all connections and for the requests.
    room: Room,
    /// One for each connection.
    places: Arc<Semaphore>,
    lines: Mutex<HashMap<String, Line>>,
    tickets: Mutex<HashMap<String, Ticket>>,
    /// None until the first work after a start.
    seen: Mutex<Option<Seen>>,
}
impl Sockets {
    /// `given` has the open sockets with their names. They go on if the program
    /// slept. After any other end, nobody knows what their clients missed.
    pub async fn open(
        api: Api,
        host: Arc<SendWrapper<Host>>,
        store: Arc<EmbeddedStore<Armed>>,
        slept: bool,
    ) -> Result<Arc<Self>> {
        let given = host.sockets();
        let given = given.iter().filter_map(|pair| {
            let pair = Array::from(&pair);
            Some((pair.get(0).as_string()?, pair.get(1).unchecked_into()))
        });
        let given: Vec<(String, Socket)> = given.collect();
        let names: Vec<_> = given.iter().map(|(name, _)| name.as_str()).collect();
        let places = api.host.limits.max_streams();
        let large = api.host.large.as_ref();
        let sockets = Arc::new(Self {
            room: large.map(|large| large.room.clone()).unwrap_or_default(),
            table: Arc::new(Table::open(store, &names)?),
            places: Arc::new(Semaphore::new(places)),
            lines: Mutex::default(),
            tickets: Mutex::default(),
            seen: Mutex::default(),
            api,
            host,
        });
        if given.is_empty() {
            return Ok(sockets);
        }
        let reactor = sockets.api.host.reactor.clone();
        let again = given.into_iter().map(|(name, socket)| {
            let kept = Kept::new(name, socket.clone(), sockets.table.clone());
            let sockets = sockets.clone();
            async move {
                let resumed = async {
                    anyhow::ensure!(slept, "the program ended during its work");
                    timeout(LISTEN, sockets.resume(kept)).await?
                };
                if let Err(error) = resumed.await {
                    tracing::warn!("a client has to connect again: {error:#}");
                    let close = restart("restarted");
                    let _ = socket.close(close.code, &close.reason);
                }
            }
        });
        reactor.watch_duty(NAME, Box::pin(join_all(again))).await?;
        Ok(sockets)
    }
    /// Listen for one kept connection again. The start waits for this, so it must
    /// not send a request to another server. No event before this is missing,
    /// because nothing changes while the object sleeps.
    async fn resume(self: &Arc<Self>, mut kept: Kept) -> Result<()> {
        let mut parts = kept.read()?;
        let client = parts.remove(&CLIENT);
        // A client that has not signed in keeps the object awake.
        let client = serde_json::from_str(&client.context("no client")?)?;
        let place = self.place().context("no place is left")?;
        if let Some(request) = parts.remove(&STREAM) {
            let events = Events::restore(&self.api, client, request)?;
            let parts = events.listen().await?;
            let ear = self.line(&kept.id, place, events.identity());
            ph_rt::spawn(self.clone().stream(kept, parts, ear, false));
            return Ok(());
        }
        let (connection, identity) = Connection::restore(&self.api, client)?;
        let messages = parts.iter().map(|(key, text)| (*key as u64, text));
        let (mut session, outputs) = connection.resume(messages);
        let mut running = Running::default();
        for output in outputs {
            if let Output::Open { key, request } = output {
                parts.remove(&(key as i64));
                // The platform has this one already.
                session.take_message(key);
                running.begin(key, connection.listen(&identity, *request).await);
            }
        }
        // The program of today refuses these. It never kept such a message.
        anyhow::ensure!(parts.is_empty(), "a kept message does not run any more");
        let ear = self.line(&kept.id, place, &identity);
        let talk = Talk {
            session,
            running,
            identity: Some(identity),
            unkept: BTreeSet::new(),
            kept,
            connection,
        };
        ph_rt::spawn(self.clone().talk(talk, ear));
        Ok(())
    }

    /// A place for one more connection.
    pub fn place(&self) -> Option<OwnedSemaphorePermit> {
        self.places.clone().try_acquire_owned().ok()
    }
    /// Whether the Worker in front still has to open an event stream.
    pub fn waits(&self) -> bool {
        !locked(&self.tickets).is_empty()
    }
    pub fn count(&self) -> usize {
        locked(&self.lines).len()
    }
    fn line(&self, name: &str, place: OwnedSemaphorePermit, client: &Identity) -> Ear {
        let (input, hears) = mpsc::unbounded_channel();
        let (end, ends) = oneshot::channel();
        let (waiting, busy) = (Arc::<AtomicUsize>::default(), watch::Sender::new(false));
        let line = Line {
            input,
            waiting: waiting.clone(),
            busy: busy.clone(),
            end: Some(end),
            expires: client.claims().and_then(|claims| claims.expires_at),
        };
        locked(&self.lines).insert(name.into(), line);
        Ear {
            input: hears,
            waiting,
            busy,
            end: ends,
            _place: place,
        }
    }
    /// Make a socket that the platform holds. The answer is the end for the
    /// client.
    fn accept(&self) -> (JsValue, Kept) {
        let name = uuid::Uuid::new_v4().simple().to_string();
        let pair = self.host.accept(&name);
        let kept = Kept::new(name, pair.get(1).unchecked_into(), self.table.clone());
        (pair.get(0), kept)
    }
    /// Open a WebSocket for a request that the router accepted.
    pub fn connect(
        self: &Arc<Self>,
        connection: Connection,
        place: OwnedSemaphorePermit,
    ) -> JsValue {
        let (client, kept) = self.accept();
        let ear = self.line(&kept.id, place, &Identity::default());
        let talk = Talk {
            session: connection.session().keep_messages(),
            running: Running::default(),
            identity: None,
            unkept: BTreeSet::new(),
            kept,
            connection,
        };
        ph_rt::spawn(self.clone().talk(talk, ear));
        client
    }
    /// The name under which the Worker in front can open this event stream.
    /// None if the request is too large to be kept.
    pub fn ticket(self: &Arc<Self>, events: Events, place: OwnedSemaphorePermit) -> Option<String> {
        if events.save().1.len() > MOST / 2 {
            return None;
        }
        let name = uuid::Uuid::new_v4().simple().to_string();
        let (used, mut waits) = oneshot::channel();
        let ticket = Ticket {
            events,
            place,
            _used: used,
        };
        locked(&self.tickets).insert(name.clone(), ticket);
        let (sockets, ticket) = (self.clone(), name.clone());
        ph_rt::spawn(async move {
            if timeout(TICKET, &mut waits).await.is_err() {
                locked(&sockets.tickets).remove(&ticket);
            }
        });
        Some(name)
    }
    /// Open the socket for an event stream. None if nobody knows the ticket.
    /// The second value tells that the Worker in front has to send a message,
    /// whose call then keeps the object awake.
    pub fn begin(self: &Arc<Self>, ticket: &str) -> Result<Option<(JsValue, bool)>> {
        let Some(ticket) = locked(&self.tickets).remove(ticket) else {
            return Ok(None);
        };
        let Ticket { events, place, .. } = ticket;
        let parts = events.open()?;
        let (client, mut kept) = self.accept();
        let holds = events.holds_state();
        if !holds {
            let (saved, request) = events.save();
            let fits = kept.put(CLIENT, serde_json::to_string(&saved)?)?
                && kept.put(STREAM, request.to_owned())?;
            anyhow::ensure!(fits, "the event stream is too large");
        }
        let ear = self.line(&kept.id, place, events.identity());
        ph_rt::spawn(self.clone().stream(kept, parts, ear, holds));
        Ok(Some((client, holds)))
    }

    /// The client sent this. The end of the wait tells that the object can
    /// sleep: what still runs then can begin again.
    pub async fn receive(&self, name: &str, message: JsValue) {
        let largest = self.api.host.limits.max_message_bytes;
        let length = match message.dyn_ref::<JsString>() {
            Some(text) => text.length(),
            None => Uint8Array::new(&message).length(),
        };
        let mut busy = {
            let mut lines = locked(&self.lines);
            let Some(line) = lines.get_mut(name) else {
                return;
            };
            let waiting = line.waiting.load(Relaxed);
            let refuse = |line: &mut Line, close| {
                if let Some(end) = line.end.take() {
                    let _ = end.send(Some(close));
                }
            };
            // The first check does not copy a message that is far too long.
            let message = (length as usize <= largest).then(|| match message.as_string() {
                Some(text) => text.into_bytes(),
                None => Uint8Array::new(&message).to_vec(),
            });
            let Some(message) = message.filter(|m| m.len() <= largest) else {
                return refuse(line, Close::new(1009, "the message is too large"));
            };
            // Nobody can ask the platform to hold messages back.
            if message.len() + waiting > largest {
                return refuse(line, Close::new(1013, "too many messages wait"));
            }
            let place = match self.room.place(&message) {
                Ok(place) => place,
                Err(full) => {
                    let code = if full == Full::Busy { 1013 } else { 1009 };
                    return refuse(line, Close::new(code, full.to_string()));
                }
            };
            line.waiting.fetch_add(message.len(), Relaxed);
            line.busy.send_replace(true);
            let _ = line.input.send((message, place));
            line.busy.subscribe()
        };
        // An error means that the connection ended.
        let _ = busy.wait_for(|busy| !busy).await;
    }
    /// The client left.
    pub fn closed(&self, name: &str) {
        locked(&self.lines).remove(name);
    }
    fn end(&self, mut kept: Kept, close: Option<Close>) {
        self.closed(&kept.id);
        if let Err(error) = kept.clear() {
            tracing::warn!("the parts of a closed socket stay for a while: {error:#}");
        }
        if let Some(close) = close {
            let _ = kept.socket.close(close.code, &close.reason);
        }
    }

    /// One event stream. The Worker in front can say that its client is slow.
    /// The object then stays awake, because the events that wait are only in
    /// memory. It also does so if the subscription `holds` a state.
    async fn stream(
        self: Arc<Self>,
        kept: Kept,
        mut parts: BoxStream<'static, axum::body::Bytes>,
        mut ear: Ear,
        holds: bool,
    ) {
        let (mut slow, mut late) = (false, OptionFuture::default());
        let close = loop {
            ear.is_busy(slow || holds);
            tokio::select! {
                biased;
                heard = ear.hear(true) => match heard {
                    Heard::Message((message, _)) => {
                        slow = message == b"slow";
                        late = OptionFuture::from(slow.then(|| Box::pin(sleep(SLOW))));
                    }
                    Heard::End(close) => break close,
                },
                Some(()) = &mut late, if slow => break Some(restart("too slow")),
                part = parts.next(), if !slow => {
                    let Some(part) = part else { break Some(finished()) };
                    let part = String::from_utf8_lossy(&part);
                    if !ear.send(&kept.socket, &part).await {
                        break Some(restart("too slow"));
                    }
                }
            }
        };
        self.end(kept, close);
    }
    /// One WebSocket, as the native server serves it.
    async fn talk(self: Arc<Self>, mut talk: Talk, mut ear: Ear) {
        let mut recheck = talk.connection.host().recheck.listen();
        let mut check = OptionFuture::default();
        let waits = !talk.session.is_ready();
        let mut init = OptionFuture::from(waits.then(|| sleep(INIT_TIME)));
        let close = loop {
            ear.is_busy(talk.session.is_checking() || !talk.unkept.is_empty());
            let mut place = Place::default();
            let outputs = tokio::select! {
                biased;
                heard = ear.hear(!talk.session.is_checking()) => match heard {
                    Heard::Message((message, its)) => {
                        place = its;
                        talk.session.receive(&message)
                    }
                    Heard::End(close) => break close,
                },
                Some(()) = &mut init, if !talk.session.is_ready() => {
                    Vec::from_iter(talk.session.waited(INIT_TIME))
                }
                Some(result) = &mut check, if talk.session.is_checking() => {
                    check = OptionFuture::default();
                    let result: Result<Identity, Close> = result;
                    init = OptionFuture::default();
                    vec![self.signed_in(&mut talk, result)]
                }
                Ok(()) = recheck.changed() => vec![],
                (key, answer) = talk.running.next() => talk.answered(key, answer),
            };
            let mut close = None;
            let (mut frames, mut started) = (vec![], false);
            for output in outputs {
                match output {
                    Output::Text(text) => frames.push(text),
                    Output::Verify(params) => {
                        let connection = talk.connection.clone();
                        let verify = async move { connection.verify(params).await };
                        check = OptionFuture::from(Some(verify.boxed()));
                        started = true;
                    }
                    Output::Open { key, request } => {
                        let held = Held::holding(self.room.clone(), std::mem::take(&mut place));
                        for refused in talk.begin(key, *request, held) {
                            if let Output::Text(text) = refused {
                                frames.push(text);
                            }
                        }
                        started = true;
                    }
                    Output::End { key } => talk.finish(key),
                    Output::Close(frame) => close = Some(frame.unwrap_or_else(finished)),
                }
            }
            // Nobody gets a message after the credential ended. An operation
            // that starts checks it by itself.
            if !(started && frames.is_empty())
                && let Some(identity) = &talk.identity
                && let Err(revoked) = talk.connection.admit(identity).await
            {
                break Some(revoked);
            }
            let mut sent = true;
            for frame in frames {
                sent = sent && ear.send(&talk.kept.socket, &frame).await;
            }
            if !sent {
                break Some(restart("too slow"));
            }
            if close.is_some() {
                break close;
            }
        };
        let Talk { kept, .. } = talk;
        self.end(kept, close);
    }
    /// The check of the first message has this result.
    fn signed_in(&self, talk: &mut Talk, result: Result<Identity, Close>) -> Output {
        let result = result.and_then(|identity| {
            let saved = serde_json::to_string(&talk.connection.save(&identity));
            let kept = saved.map_err(Into::into);
            let kept = kept.and_then(|saved| talk.kept.put(CLIENT, saved));
            if !kept.as_ref().is_ok_and(|fits| *fits) {
                tracing::warn!("a client cannot be kept: {kept:?}");
                return Err(Close::new(1011, "Internal server error"));
            }
            if let Some(line) = locked(&self.lines).get_mut(&talk.kept.id) {
                line.expires = identity.claims().and_then(|claims| claims.expires_at);
            }
            talk.identity = Some(identity);
            Ok(())
        });
        talk.session.verified(result)
    }

    fn see(&self) -> Seen {
        let now = seconds();
        let lines = locked(&self.lines);
        let ends = lines.values().filter_map(|line| line.expires);
        let next = ends.filter(|end| *end > now).min();
        (self.api.host.access_version(), next)
    }
}
/// The key of the request of an event stream. A socket with a session never has
/// it, because its keys count up from 0.
const STREAM: i64 = i64::MAX;

/// Tells the connections when a credential can have ended.
#[ph_rt::async_trait]
impl Duty for Sockets {
    fn name(&self) -> &str {
        NAME
    }
    fn only_reads(&self) -> bool {
        true
    }
    async fn pass(&self, _: &Budget) -> Result<Next> {
        let now = self.see();
        let before = locked(&self.seen).replace(now);
        // This is also the check after a sleep. The start itself cannot do it,
        // because a request that begins there never gets its answer.
        if before.is_none_or(|(version, end)| {
            version != now.0 || end.is_some_and(|end| end <= seconds())
        }) {
            self.api.host.recheck.tell();
        }
        Ok(match now.1 {
            Some(end) => Next::At(UNIX_EPOCH + Duration::from_secs(end as u64)),
            None => Next::Change(None),
        })
    }
    async fn woken(&self) {
        if *locked(&self.seen) == Some(self.see()) {
            std::future::pending().await
        }
    }
}

/// The state of one WebSocket.
struct Talk {
    kept: Kept,
    connection: Connection,
    session: Session,
    identity: Option<Identity>,
    running: Running,
    /// The operations that cannot begin again.
    unkept: BTreeSet<u64>,
}
impl Talk {
    /// Run an operation. The answer is there only if the server refuses it.
    fn begin(&mut self, key: u64, mut request: ph_api::Request, held: Held) -> Vec<Output> {
        let holds = self.connection.holds_state(&mut request);
        let message = self.session.take_message(key);
        if message.is_none() {
            // It is no subscription, so it ends soon and then gives this back.
            request = request.data(held);
        }
        let kept = match message.filter(|_| !holds) {
            Some(message) => self.kept.put(key as i64, message),
            None => {
                self.unkept.insert(key);
                Ok(true)
            }
        };
        match kept {
            Ok(true) => {
                if let Some(identity) = &self.identity {
                    self.running
                        .begin(key, self.connection.run(identity, request));
                }
                vec![]
            }
            Ok(false) => {
                let most = format!("The subscriptions of one connection can have {MOST} bytes.");
                self.session.refuse(key, most, "PAYLOAD_TOO_LARGE")
            }
            Err(error) => {
                tracing::error!("a subscription cannot be kept: {error:#}");
                let message = "The server cannot keep this subscription.";
                self.session
                    .refuse(key, message.into(), "INTERNAL_SERVER_ERROR")
            }
        }
    }
    fn answered(&mut self, key: u64, answer: Option<Answer>) -> Vec<Output> {
        if answer.is_none() {
            self.finish(key);
        }
        Vec::from_iter(self.session.event(key, answer))
    }
    fn finish(&mut self, key: u64) {
        self.running.end(key);
        self.unkept.remove(&key);
        if let Err(error) = self.kept.remove(key as i64) {
            // It would run again after the next sleep.
            tracing::warn!("a subscription that ended is still kept: {error:#}");
        }
    }
}
