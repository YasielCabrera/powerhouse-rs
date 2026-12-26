//! The WebSockets of the native server: the socket, its timers and its pings
//! around a [`Session`].
use super::socket::{Close, Connection, INIT_TIME, Output};
use crate::{Identity, Response as Payload};
use axum::{
    extract::{
        WebSocketUpgrade,
        ws::{CloseFrame, Message, WebSocket},
    },
    response::Response,
};
use futures::{FutureExt, SinkExt, StreamExt, future::OptionFuture, stream::BoxStream};
use std::{collections::HashMap, future::poll_fn, pin::pin, task::Poll, time::Duration};

/// Ask a silent client for an answer after this time, as in TypeScript. A
/// client that disconnects without closing would keep its subscriptions.
const KEEP_ALIVE: Duration = Duration::from_secs(12);
/// How long a client may take for one message.
const SEND: Duration = Duration::from_secs(10);

/// `name` is the selected protocol as the client wrote it.
pub(super) fn open(socket: WebSocketUpgrade, name: String, connection: Connection) -> Response {
    let largest = connection.host().limits.max_message_bytes;
    socket
        .protocols([name])
        .max_message_size(largest)
        .max_frame_size(largest)
        .on_upgrade(move |socket| serve(socket, connection))
}

type Running = HashMap<u64, BoxStream<'static, Payload>>;
/// The next answer of any operation. None at the end of the operation.
async fn next(running: &mut Running) -> (u64, Option<Payload>) {
    poll_fn(|cx| {
        for (key, answers) in running.iter_mut() {
            if let Poll::Ready(answer) = answers.poll_next_unpin(cx) {
                return Poll::Ready((*key, answer));
            }
        }
        Poll::Pending
    })
    .await
}

async fn serve(socket: WebSocket, connection: Connection) {
    let (mut output, mut input) = socket.split();
    let mut session = connection.session();
    let mut running = Running::new();
    let mut identity: Option<Identity> = None;
    let mut check = OptionFuture::default();
    let mut heard = true;

    let started = ph_rt::time::Instant::now();
    let mut init = pin!(ph_rt::time::sleep(INIT_TIME));
    let mut sweep = ph_rt::time::interval(Duration::from_secs(1));
    sweep.set_missed_tick_behavior(ph_rt::time::MissedTickBehavior::Skip);
    let mut keep_alive = ph_rt::time::interval_at(started + KEEP_ALIVE, KEEP_ALIVE);
    let close = loop {
        let mut frames = vec![];
        let outputs = tokio::select! {
            biased;
            _ = connection.host().shutdown.cancelled() => break Close::new(1001, "shutdown"),
            _ = &mut init, if !session.is_ready() => Vec::from_iter(session.waited(INIT_TIME)),
            _ = sweep.tick() => vec![],
            _ = keep_alive.tick() => {
                if !std::mem::take(&mut heard) {
                    return;
                }
                frames.push(Message::Ping(Default::default()));
                vec![]
            }
            Some(result) = &mut check, if session.is_checking() => {
                check = OptionFuture::default();
                let result: Result<Identity, Close> = result;
                vec![session.verified(result.map(|client| identity = Some(client)))]
            }
            message = input.next(), if !session.is_checking() => {
                heard = true;
                match message {
                    Some(Ok(Message::Text(text))) => session.receive(text.as_bytes()),
                    Some(Ok(Message::Binary(bytes))) => session.receive(&bytes),
                    // After a close message, the next read answers it.
                    Some(Ok(_)) => continue,
                    Some(Err(_)) | None => return,
                }
            }
            (key, answer) = next(&mut running) => {
                if answer.is_none() {
                    running.remove(&key);
                }
                Vec::from_iter(session.event(key, answer))
            }
        };
        let mut close = None;
        let mut started = false;
        for item in outputs {
            match item {
                Output::Text(text) => frames.push(Message::text(text)),
                Output::Verify(params) => {
                    check = OptionFuture::from(Some(connection.verify(params).boxed()));
                    started = true;
                }
                Output::Open { key, request } => {
                    if let Some(identity) = &identity {
                        running.insert(key, connection.run(identity, *request));
                    }
                    started = true;
                }
                Output::End { key } => drop(running.remove(&key)),
                Output::Close(frame) => close = Some(frame),
            }
        }
        // Nobody gets a message after the credential ended. An operation that
        // starts checks it by itself.
        if !(started && frames.is_empty())
            && let Some(identity) = &identity
            && let Err(revoked) = connection.admit(identity).await
        {
            break revoked;
        }
        for frame in frames {
            if !matches!(
                ph_rt::time::timeout(SEND, output.send(frame)).await,
                Ok(Ok(()))
            ) {
                return;
            }
        }
        match close {
            Some(Some(close)) => break close,
            Some(None) => return,
            None => {}
        }
    };
    let frame = Message::Close(Some(CloseFrame {
        code: close.code,
        reason: close.reason.as_ref().into(),
    }));
    let _ = ph_rt::time::timeout(Duration::from_secs(2), output.send(frame)).await;
}
