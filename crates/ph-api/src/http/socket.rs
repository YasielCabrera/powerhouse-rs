//! GraphQL over WebSocket on every host. The router checks the request, a
//! [`Session`] speaks the protocol, and a [`Connection`] knows the client and
//! runs its operations. Only the socket itself belongs to the host.
pub use super::session::{Close, INIT_TIME, Operation, Output, Protocol, Session};
pub use super::stream::Events;
use super::{Client, denial, resolve, stream, stream::Guard, unauthenticated};
use crate::{Api, Host, Identity, Request};
use anyhow::Context as _;
#[cfg(feature = "native")]
use axum::extract::WebSocketUpgrade;
use axum::{
    extract::FromRequestParts,
    http::{HeaderMap, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
};
use futures::{StreamExt, stream::BoxStream};
use ph_identity::Claims;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, VecDeque},
    future::poll_fn,
    pin::pin,
    sync::Arc,
    task::{Context, Poll},
};

const REQUIRED: &str = "authentication-required";
const REJECTED: &str = "bearer-rejected";
const REVOKED: &str = "credential-revoked";
/// Powerhouse clients use this code and the reason to distinguish
/// authentication from transport loss.
const UNAUTHENTICATED: u16 = 4403;
/// The client must keep its credential and connect again. Nobody can check it
/// now, because something that it needs is away, or the connection was open long enough.
pub(super) const TRY_AGAIN: u16 = 1013;

fn refuse(reason: &'static str) -> Close {
    Close::new(UNAUTHENTICATED, reason)
}
/// The refusal after a check that failed.
fn failed(error: &anyhow::Error, reason: &'static str) -> Close {
    match crate::undecided(error) {
        Some((crate::STORE_UNAVAILABLE, _)) => Close::new(TRY_AGAIN, "store-unavailable"),
        Some(_) => Close::new(TRY_AGAIN, "trust-unavailable"),
        None => refuse(reason),
    }
}

/// Put this into the extensions of an upgrade request to open the WebSocket
/// yourself. The router makes the same checks as for its own sockets. Then its
/// answer has the status 101, the selected protocol, and a [`Connection`] in
/// its extensions.
///
/// In a request for an event stream it changes the answer to a subscription,
/// after the same checks. The answer then has its status and its headers, an
/// empty body, and the [`Events`] for the body in its extensions. Other
/// operations are answered as usual.
///
/// Nothing here then checks a credential from time to time. Call
/// [`Connection::admit`] before each message, and tell [`Host::recheck`] when a
/// credential can have ended.
#[derive(Clone, Copy, Debug)]
pub struct ByHost;

/// Who opens the socket of a request that wants one.
pub(super) struct Upgrade {
    protocol: Protocol,
    /// The protocol as the client wrote it.
    name: String,
    by_host: bool,
    /// None if the host does it.
    #[cfg(feature = "native")]
    socket: Option<WebSocketUpgrade>,
}
impl<S: Send + Sync> FromRequestParts<S> for Upgrade {
    type Rejection = Response;
    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Response> {
        // A client can offer them in several header lines.
        let offered = parts.headers.get_all(header::SEC_WEBSOCKET_PROTOCOL);
        let offered: Vec<_> = offered
            .iter()
            .filter_map(|line| line.to_str().ok())
            .collect();
        let offered = offered.join(",");
        let (protocol, name) = Protocol::select(&offered)
            .map(|(protocol, name)| (protocol, name.to_owned()))
            .ok_or_else(|| StatusCode::BAD_REQUEST.into_response())?;
        let by_host = parts.extensions.get::<ByHost>().is_some();
        #[cfg(feature = "native")]
        return Ok(Self {
            protocol,
            name,
            by_host,
            socket: match by_host {
                true => None,
                false => Some(
                    WebSocketUpgrade::from_request_parts(parts, _state)
                        .await
                        .map_err(IntoResponse::into_response)?,
                ),
            },
        });
        #[cfg(not(feature = "native"))]
        by_host
            .then_some(Self {
                protocol,
                name,
                by_host,
            })
            .ok_or_else(|| StatusCode::UPGRADE_REQUIRED.into_response())
    }
}
impl Upgrade {
    pub async fn answer(
        self,
        api: Api,
        route: &str,
        client: Client,
        headers: HeaderMap,
    ) -> Response {
        if !api.host.trust.allows_page(&headers) {
            return denial(StatusCode::FORBIDDEN, "FORBIDDEN");
        }
        if !api.has_route(route) {
            return denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND");
        };
        let header = match resolve(&api, &headers).await {
            Ok(header) => header,
            Err(error) => return unauthenticated(&error),
        };
        let connection = Connection {
            api,
            route: route.to_owned(),
            protocol: self.protocol,
            client: Arc::new(client),
            headers: crate::Headers::new(&headers),
            header,
            by_host: self.by_host,
        };
        #[cfg(feature = "native")]
        if let Some(socket) = self.socket {
            return super::websocket::open(socket, self.name, connection);
        }
        let name = [(header::SEC_WEBSOCKET_PROTOCOL, self.name)];
        let mut response = (StatusCode::SWITCHING_PROTOCOLS, name).into_response();
        response.extensions_mut().insert(connection);
        response
    }
}

/// What a host keeps of a connection while it sleeps. It has no token, but it
/// names the client and has some of its headers, so treat it as private.
#[derive(Serialize, Deserialize)]
pub struct Saved {
    route: String,
    /// The name of the protocol.
    protocol: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    address: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    claims: Option<Claims>,
}

/// The operations of a connection that run, by their keys in the [`Session`].
#[derive(Default)]
pub struct Running {
    /// The one that answered last is at the end, so a busy one does not hold
    /// up the others.
    operations: VecDeque<(u64, BoxStream<'static, crate::Response>)>,
    /// The answers that came during other work, at most one of each operation.
    ready: VecDeque<(u64, Option<crate::Response>)>,
}
impl Running {
    pub fn begin(&mut self, key: u64, answers: BoxStream<'static, crate::Response>) {
        self.operations.push_back((key, answers));
    }
    pub fn end(&mut self, key: u64) {
        self.operations.retain(|(running, _)| *running != key);
        self.ready.retain(|(ready, _)| *ready != key);
    }
    /// The next answer of any operation. None at the end of the operation.
    pub async fn next(&mut self) -> (u64, Option<crate::Response>) {
        let (key, answer) = match self.ready.pop_front() {
            Some(ready) => ready,
            None => poll_fn(|cx| self.poll(cx, None)).await,
        };
        if answer.is_none() {
            self.end(key);
        }
        (key, answer)
    }
    /// Do other `work` while the operations go on. One that stands still in the
    /// middle of a read keeps a connection to the store, and the work can wait
    /// for that. An operation with an answer that nobody took has none. This is
    /// also true for `answered`, whose answer is what the work is about.
    pub async fn during<T>(&mut self, answered: Option<u64>, work: impl Future<Output = T>) -> T {
        let mut work = pin!(work);
        poll_fn(|cx| {
            if let Poll::Ready(done) = work.as_mut().poll(cx) {
                return Poll::Ready(done);
            }
            while let Poll::Ready(ready) = self.poll(cx, answered) {
                self.ready.push_back(ready);
            }
            Poll::Pending
        })
        .await
    }
    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        answered: Option<u64>,
    ) -> Poll<(u64, Option<crate::Response>)> {
        for (place, (key, answers)) in self.operations.iter_mut().enumerate() {
            let key = *key;
            let waits = Some(key) == answered || self.ready.iter().any(|(ready, _)| *ready == key);
            if !waits && let Poll::Ready(answer) = answers.poll_next_unpin(cx) {
                self.operations.rotate_left(place + 1);
                return Poll::Ready((key, answer));
            }
        }
        Poll::Pending
    }
}

/// The client of an accepted WebSocket.
#[derive(Clone)]
pub struct Connection {
    pub(super) api: Api,
    pub(super) route: String,
    pub(super) protocol: Protocol,
    pub(super) client: Arc<Client>,
    /// Of the request that opened the connection.
    pub(super) headers: crate::Headers,
    /// Who that request came from.
    pub(super) header: Identity,
    pub(super) by_host: bool,
}
impl Connection {
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }
    pub fn host(&self) -> &Host {
        &self.api.host
    }
    /// Whether the host has to stay awake until the end of this subscription,
    /// because it could not begin again.
    pub fn holds_state(&self, request: &mut Request) -> bool {
        self.api.holds_state(request)
    }
    /// The state of a new connection.
    pub fn session(&self) -> Session {
        Session::new(self.protocol, self.limit())
    }
    /// The state of a connection whose subscriptions the host saved. See
    /// [`Session::resume`].
    pub fn resume<T: AsRef<str>>(
        &self,
        messages: impl IntoIterator<Item = (u64, T)>,
    ) -> (Session, Vec<Output>) {
        Session::resume(self.protocol, self.limit(), messages)
    }
    /// What to keep of this connection after [`Connection::verify`] gave this
    /// identity.
    pub fn save(&self, identity: &Identity) -> Saved {
        Saved {
            route: self.route.clone(),
            protocol: self.protocol.name().into(),
            address: self.client.0.clone(),
            headers: (*self.headers).clone(),
            claims: identity.claims().cloned(),
        }
    }
    /// The connection again, after the host lost its memory. The credentials
    /// can have ended meanwhile, so tell [`Host::recheck`] when the host can send
    /// requests again. An event is never sent without a check.
    pub fn restore(api: &Api, saved: Saved) -> anyhow::Result<(Self, Identity)> {
        let identity = api.host.resumed(saved.claims)?;
        let connection = Self {
            api: api.clone(),
            route: saved.route,
            protocol: Protocol::select(&saved.protocol)
                .context("an unknown protocol")?
                .0,
            client: Arc::new(Client(saved.address)),
            headers: crate::Headers::selected(saved.headers),
            header: identity.clone(),
            by_host: true,
        };
        Ok((connection, identity))
    }
    fn limit(&self) -> usize {
        self.host().limits.max_subscriptions
    }
    /// The place for the values of a message. The first message is small.
    #[cfg(feature = "native")]
    pub(super) async fn place(
        &self,
        identity: Option<&Identity>,
        message: &[u8],
    ) -> Result<super::room::Place, super::room::Full> {
        match identity {
            Some(_) => self.client.place(self.host(), identity, message).await,
            None => Ok(Default::default()),
        }
    }
    /// Add the syntax tree of a long query to the place of its message.
    #[cfg(feature = "native")]
    pub(super) fn widen(
        &self,
        identity: &Identity,
        place: &mut super::room::Place,
        query: &str,
    ) -> Result<(), super::room::Full> {
        let weight = crate::text::weight(query);
        let caller = self.client.caller(Some(identity));
        let room = self.host().room();
        room.map_or(Ok(()), |room| room.add(&caller, place, weight))
    }
    /// A subscription gives its place back, and its variables count for the
    /// caller.
    #[cfg(feature = "native")]
    pub(super) fn keep(
        &self,
        identity: &Identity,
        place: &mut super::room::Place,
    ) -> Result<(), super::room::Full> {
        let caller = self.client.caller(Some(identity));
        let room = self.host().room();
        room.map_or(Ok(()), |room| room.keep(&caller, place))
    }

    /// Who the client is, for [`Output::Verify`].
    pub async fn verify(&self, params: Value) -> Result<Identity, Close> {
        let bearer = ph_identity::websocket_authorization(&params).map_err(|_| refuse(REJECTED))?;
        let params = self.host().authenticate_request(bearer).await;
        let params = params.map_err(|error| failed(&error, REJECTED))?;
        let header = &self.header;
        if header.claims().is_some()
            && params.claims().is_some()
            && header.subject() != params.subject()
        {
            return Err(refuse(REJECTED));
        }
        let actor = if params.claims().is_some() {
            params
        } else {
            header.clone()
        };
        if actor.claims().is_none() && self.host().requires_identity() {
            return Err(refuse(REQUIRED));
        }
        let admitted = self.host().admit(&actor).await;
        admitted.map_err(|error| failed(&error, REJECTED))?;
        Ok(actor)
    }
    /// Whether the client may still use the connection. Ask before each message
    /// to a client that signed in, and from time to time without one.
    pub async fn admit(&self, identity: &Identity) -> Result<(), Close> {
        if self.host().left(&self.headers) {
            // The next connection reaches the new object of the drive.
            return Err(Close::new(TRY_AGAIN, "drive-moved"));
        }
        if identity.claims().is_none() {
            return Ok(());
        }
        let admitted = self.host().admit(identity).await;
        admitted.map_err(|error| failed(&error, REVOKED))
    }
    /// The answers to one operation, for [`Output::Open`]. A connection may
    /// survive a package change, so each operation takes its own schema and
    /// model snapshot.
    pub fn run(
        &self,
        identity: &Identity,
        request: Request,
    ) -> BoxStream<'static, crate::Response> {
        stream::operation(self, identity.clone(), request, Guard::Operation, None)
    }
    /// The same for a host that asks [`Connection::admit`] before each message,
    /// so that nobody has to ask twice.
    #[cfg(feature = "native")]
    pub(super) fn run_unchecked(
        &self,
        identity: &Identity,
        request: Request,
    ) -> BoxStream<'static, crate::Response> {
        stream::operation(self, identity.clone(), request, Guard::Socket, None)
    }
    /// Run a saved subscription again. This returns as soon as it listens, so
    /// the host can then take the request that woke it. The check of the
    /// credentials can take longer, but no answer comes before its end.
    pub async fn listen(
        &self,
        identity: &Identity,
        request: Request,
    ) -> BoxStream<'static, crate::Response> {
        stream::again(self, identity.clone(), request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::stream;

    #[tokio::test]
    async fn a_busy_operation_does_not_hold_up_the_others() {
        let mut running = Running::default();
        let busy = || stream::repeat_with(crate::Response::default).boxed();
        for key in 0..3 {
            running.begin(key, busy());
        }
        running.begin(3, stream::pending().boxed());
        let mut served = vec![];
        for _ in 0..6 {
            served.push(running.next().await.0);
        }
        assert_eq!(served, [0, 1, 2, 0, 1, 2]);
        // Each one has at most one answer from the time of other work.
        running.during(Some(0), tokio::task::yield_now()).await;
        running.end(1);
        served.clear();
        for _ in 0..4 {
            served.push(running.next().await.0);
        }
        assert_eq!(served, [2, 0, 2, 0]);
    }
}
