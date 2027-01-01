//! The WebSockets of the native server: the socket, its timers and its pings
//! around a [`Session`].
use super::{
    room::{Full, Place, Ticket},
    session::PONG,
    socket::{Close, Connection, INIT_TIME, Output, Running, TRY_AGAIN},
    stream::subscribes,
};
use crate::{Identity, engine::Listening};
use axum::{
    body::Bytes,
    extract::{
        WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket},
    },
    response::Response,
};
use futures::{
    FutureExt, SinkExt, StreamExt,
    future::{BoxFuture, OptionFuture},
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::poll_fn,
    pin::pin,
    task::Poll,
    time::Duration,
};

/// Ask a silent client for an answer after this time, as in TypeScript. A
/// client that disconnects without closing would keep its subscriptions.
const KEEP_ALIVE: Duration = Duration::from_secs(12);
/// A server that comes this late to its question did too much or stood still.
/// The silence says nothing about the client then.
const LATE: Duration = Duration::from_secs(1);
/// How long a client may take for one message.
const SEND: Duration = Duration::from_secs(10);
/// How long queries and mutations can go on after the time of the connection.
/// A client sends an operation without an answer again, also a mutation.
const FINISH: Duration = Duration::from_secs(20);
/// The most answers to pings that wait. The last one also answers the pings
/// after it.
const PONGS: usize = 100;

/// The operations of a connection that somebody waits for.
#[derive(Default)]
struct Awaited {
    /// Queries and mutations without a result.
    once: HashSet<u64>,
    /// Subscriptions that do not listen yet.
    starting: HashMap<u64, Listening>,
    /// The number of answers to pings. A client learns from the answer that the
    /// subscriptions before its ping listen, so that a read after it misses
    /// nothing.
    pongs: usize,
}
impl Awaited {
    fn end(&mut self, key: u64) {
        self.once.remove(&key);
        self.starting.remove(&key);
    }
    /// The answers to pings, as soon as all subscriptions listen.
    async fn pongs(&mut self) -> Vec<Message> {
        poll_fn(|_| {
            self.starting.retain(|_, listening| !listening.all());
            match self.starting.is_empty() && self.pongs > 0 {
                true => {
                    let pongs = std::mem::take(&mut self.pongs);
                    Poll::Ready(vec![Message::text(PONG); pongs])
                }
                // The operations run in the same task, so each step of a
                // subscription leads here again.
                false => Poll::Pending,
            }
        })
        .await
    }
}

/// What each connection reserves to read. Most messages are smaller, and a
/// larger one is read in several parts.
const READ_BUFFER: usize = 8 * 1024;

/// `name` is the selected protocol as the client wrote it.
pub(super) fn open(socket: WebSocketUpgrade, name: String, connection: Connection) -> Response {
    let largest = connection.host().limits.max_message_bytes;
    socket
        .protocols([name])
        .read_buffer_size(READ_BUFFER)
        .max_message_size(largest)
        .max_frame_size(largest)
        .on_upgrade(move |socket| serve(socket, connection))
}

async fn serve(socket: WebSocket, connection: Connection) {
    let (mut output, mut input) = socket.split();
    let mut session = connection.session();
    // Its own token, because all that wait for one token share its lock.
    let shutdown = connection.host().shutdown.child_token();
    let mut running = Running::default();
    let mut identity: Option<Identity> = None;
    let mut check = OptionFuture::default();
    // A message that waits for a place. The next ones wait behind it.
    let mut entering: OptionFuture<BoxFuture<'_, (Bytes, Result<Place, Full>)>> =
        OptionFuture::default();
    let mut enters = false;
    let mut heard = true;
    let mut awaited = Awaited::default();
    let mut end = pin!(connection.host().limits.connection_end());
    let mut finish = pin!(OptionFuture::default());
    let mut ends = false;

    let opened = ph_rt::time::Instant::now();
    let mut init = pin!(ph_rt::time::sleep(INIT_TIME));
    let mut sweep = ph_rt::time::interval(Duration::from_secs(1));
    sweep.set_missed_tick_behavior(ph_rt::time::MissedTickBehavior::Skip);
    let mut keep_alive = ph_rt::time::interval_at(opened + KEEP_ALIVE, KEEP_ALIVE);
    // Two questions directly after each other leave no time for an answer.
    keep_alive.set_missed_tick_behavior(ph_rt::time::MissedTickBehavior::Delay);
    let close = loop {
        if ends && awaited.once.is_empty() {
            break Close::new(TRY_AGAIN, "connection-limit");
        }
        let mut frames = vec![];
        let mut answered = None;
        // Of the values in the message that came now.
        let mut place = Place::default();
        let outputs = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break Close::new(1001, "shutdown"),
            _ = &mut init, if !session.is_ready() => Vec::from_iter(session.waited(INIT_TIME)),
            _ = &mut end, if !ends => {
                ends = true;
                finish.set(OptionFuture::from(Some(ph_rt::time::sleep(FINISH))));
                vec![]
            }
            Some(()) = &mut finish, if ends => {
                awaited.once.clear();
                vec![]
            }
            _ = sweep.tick() => vec![],
            due = keep_alive.tick() => {
                // Nobody reads the answers of the client after the end, or while
                // a message or its credential waits.
                let reads = !ends && !enters && !session.is_checking();
                if !std::mem::take(&mut heard) && reads && due.elapsed() < LATE {
                    return lost(opened, "the client did not answer a ping");
                }
                frames.push(Message::Ping(Default::default()));
                vec![]
            }
            Some(result) = &mut check, if session.is_checking() => {
                check = OptionFuture::default();
                let result: Result<Identity, Close> = result;
                vec![session.verified(result.map(|client| identity = Some(client)))]
            }
            Some((text, found)) = &mut entering, if enters => {
                entering = OptionFuture::default();
                enters = false;
                match found {
                    Ok(found) => {
                        place = found;
                        session.receive(&text)
                    }
                    Err(full) => session.decline(&text, full),
                }
            }
            // The client repeats what nobody read before the end.
            message = input.next(), if !session.is_checking() && !ends && !enters => {
                heard = true;
                let text = match message {
                    Some(Ok(Message::Text(text))) => text.into(),
                    Some(Ok(Message::Binary(bytes))) => bytes,
                    // After a close message, the next read answers it.
                    Some(Ok(_)) => continue,
                    Some(Err(_)) | None => return,
                };
                let caller = identity.clone();
                let connection = &connection;
                let work = async move {
                    let place = connection.place(caller.as_ref(), &text).await;
                    (text, place)
                };
                entering = OptionFuture::from(Some(work.boxed()));
                enters = true;
                continue;
            }
            (key, answer) = running.next() => {
                answered = Some(key);
                match &answer {
                    Some(_) => drop(awaited.starting.remove(&key)),
                    None => awaited.end(key),
                }
                Vec::from_iter(session.event(key, answer))
            }
            pongs = awaited.pongs() => {
                frames = pongs;
                vec![]
            }
        };
        let mut close = None;
        let mut started = false;
        let mut outputs = VecDeque::from(outputs);
        while let Some(item) = outputs.pop_front() {
            match item {
                Output::Text(text) if text == PONG && !awaited.starting.is_empty() => {
                    awaited.pongs = PONGS.min(awaited.pongs + 1);
                }
                Output::Text(text) => frames.push(Message::text(text)),
                Output::Verify(params) => {
                    check = OptionFuture::from(Some(connection.verify(params).boxed()));
                    started = true;
                }
                Output::Open { key, mut request } => {
                    if let Some(identity) = &identity {
                        let mut place = std::mem::take(&mut place);
                        let mut fits = connection.widen(identity, &mut place, &request.query);
                        let lasts = fits.is_ok() && subscribes(&mut request);
                        if lasts {
                            fits = connection.keep(identity, &mut place);
                        }
                        if let Err(full) = fits {
                            outputs.extend(session.refuse(key, full.to_string(), full.code()));
                            continue;
                        }
                        if let Some(room) = connection.host().room() {
                            *request = request.data(Ticket::holding(room.clone(), place));
                        }
                        if lasts {
                            let listening = Listening::default();
                            *request = request.data(listening.clone());
                            awaited.starting.insert(key, listening);
                        } else {
                            awaited.once.insert(key);
                        }
                        running.begin(key, connection.run_unchecked(identity, *request));
                    }
                    started = true;
                }
                Output::End { key } => {
                    awaited.end(key);
                    running.end(key);
                }
                Output::Close(frame) => close = Some(frame),
            }
        }
        // Nobody gets a message after the credential ended. An operation that
        // starts checks it by itself.
        if !(started && frames.is_empty())
            && let Some(identity) = &identity
            && let Err(revoked) = running.during(answered, connection.admit(identity)).await
        {
            break revoked;
        }
        for frame in frames {
            let sent = ph_rt::time::timeout(SEND, output.send(frame));
            match running.during(answered, sent).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return,
                Err(_) => return lost(opened, "the client did not take a message"),
            }
        }
        match close {
            Some(Some(close)) => break close,
            Some(None) => break Close::new(1000, ""),
            None => {}
        }
    };
    let frame = Message::Close(Some(CloseFrame {
        code: close.code,
        reason: close.reason.as_ref().into(),
    }));
    // A connection that ends with unread messages is reset, and the client can
    // lose the reason. So this reads until the client has answered.
    let end = async {
        if output.send(frame).await.is_ok() {
            while let Some(Ok(_)) = input.next().await {}
        }
    };
    let _ = ph_rt::time::timeout(Duration::from_secs(2), end).await;
}

/// The client gets no close message, so the log is the only place that names
/// the reason.
fn lost(opened: ph_rt::time::Instant, reason: &str) {
    let seconds = opened.elapsed().as_secs();
    tracing::info!(target: "ph_api::http", seconds, reason, "ended a WebSocket");
}
