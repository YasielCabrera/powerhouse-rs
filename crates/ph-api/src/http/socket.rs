//! Keep GraphQL framing in async-graphql. Powerhouse clients use close
//! code 4403 and the reason to distinguish authentication from transport loss.
use super::*;
use crate::{Host, Identity};
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures::{SinkExt, StreamExt, channel::mpsc};
use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

const REQUIRED: &str = "authentication-required";
const REJECTED: &str = "bearer-rejected";
const REVOKED: &str = "credential-revoked";
/// Nobody can check the credential now, so the client must keep it and connect
/// again. Clients take the code 4403 as the end of a session.
const UNCHECKED: &str = "store-unavailable";
const TRY_AGAIN: u16 = 1013;
/// The reason of a refusal, unless the store is away.
fn reason(error: &anyhow::Error, refused: &'static str) -> &'static str {
    match crate::store_unavailable(error) {
        Some(_) => UNCHECKED,
        None => refused,
    }
}
fn ending(reason: &'static str) -> (u16, &'static str) {
    let code = if reason == UNCHECKED { TRY_AGAIN } else { 4403 };
    (code, reason)
}
/// Ask a silent client for an answer after this time, as in TypeScript. A
/// client that disconnects without closing would keep its subscriptions.
const KEEP_ALIVE: Duration = Duration::from_secs(12);

async fn verify(host: &Host, header: Identity, params: Value) -> Result<Identity, &'static str> {
    let params = host
        .authenticate_request(ph_identity::websocket_authorization(&params).map_err(|_| REJECTED)?)
        .await
        .map_err(|error| reason(&error, REJECTED))?;
    if header.claims().is_some()
        && params.claims().is_some()
        && header.subject() != params.subject()
    {
        return Err(REJECTED);
    }
    let actor = if params.claims().is_some() {
        params
    } else {
        header
    };
    if actor.claims().is_none() && host.requires_identity() {
        return Err(REQUIRED);
    }
    let admitted = host.admit(&actor).await;
    admitted.map_err(|error| reason(&error, REJECTED))?;
    Ok(actor)
}

pub(super) async fn serve(
    ws: WebSocket,
    schema: stream::Live,
    protocol: GraphQLProtocol,
    header: Identity,
) {
    let (mut output, input) = ws.split();
    let heard = Arc::new(AtomicBool::new(true));
    let hears = heard.clone();
    let input = input.inspect(move |_| hears.store(true, Ordering::Relaxed));
    let (sink, mut frames) = mpsc::channel(1);
    let host = schema.api.host.clone();
    let verifier = host.clone();
    let actor = Arc::new(OnceLock::new());
    let session = actor.clone();
    let driver = GraphQLWebSocket::new_with_pair(sink, input, schema, protocol)
        .on_connection_init(move |params: Value| async move {
            let result = verify(&verifier, header, params).await;
            let _ = session.set(result.clone());
            let mut data = Data::default();
            data.insert(result.map_err(async_graphql::Error::new)?);
            Ok(data)
        })
        .serve();
    tokio::pin!(driver);
    let mut finished = false;
    let mut sweep = ph_rt::time::interval(Duration::from_secs(1));
    sweep.set_missed_tick_behavior(ph_rt::time::MissedTickBehavior::Skip);
    let started = ph_rt::time::Instant::now();
    let mut keep_alive = ph_rt::time::interval_at(started + KEEP_ALIVE, KEEP_ALIVE);
    let init = ph_rt::time::sleep(Duration::from_secs(10));
    tokio::pin!(init);
    let close = loop {
        let frame = tokio::select! {
            biased;
            _=host.shutdown.cancelled()=>break (1001,"shutdown"),
            _=&mut init,if actor.get().is_none()=>break (4408,"Connection initialisation timeout"),
            _=sweep.tick()=>None,
            _=keep_alive.tick()=>{
                if !heard.swap(false,Ordering::Relaxed){return}
                Some(Message::Ping(Default::default()))
            }
            next=frames.next()=>match next{Some(v)=>Some(v),None=>return},
            _=&mut driver,if !finished=>{finished=true;continue}
        };
        match actor.get() {
            Some(Err(reason)) => break ending(reason),
            Some(Ok(identity))
                if identity.claims().is_some()
                    && let Err(error) = host.admit(identity).await =>
            {
                break ending(reason(&error, REVOKED));
            }
            _ => {}
        }
        if let Some(frame) = frame {
            let closing = matches!(frame, Message::Close(_));
            if !matches!(
                ph_rt::time::timeout(Duration::from_secs(10), output.send(frame)).await,
                Ok(Ok(()))
            ) || closing
            {
                return;
            }
        }
    };
    let frame = Message::Close(Some(CloseFrame {
        code: close.0,
        reason: close.1.into(),
    }));
    let _ = ph_rt::time::timeout(Duration::from_secs(2), output.send(frame)).await;
}
