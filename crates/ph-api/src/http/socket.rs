//! GraphQL over WebSocket on every host. The router checks the request, a
//! [`Session`] speaks the protocol, and a [`Connection`] knows the client and
//! runs its operations. Only the socket itself belongs to the host.
pub use super::session::{Close, INIT_TIME, Operation, Output, Protocol, Session};
use super::{Client, denial, resolve, stream, unauthenticated};
use crate::{Api, Host, Identity, Request};
use axum::{
    extract::{FromRequestParts, WebSocketUpgrade},
    http::{HeaderMap, StatusCode, header, request::Parts},
    response::Response,
};
use futures::stream::BoxStream;
use serde_json::Value;
use std::sync::Arc;

const REQUIRED: &str = "authentication-required";
const REJECTED: &str = "bearer-rejected";
const REVOKED: &str = "credential-revoked";
/// Powerhouse clients use this code and the reason to distinguish
/// authentication from transport loss.
const UNAUTHENTICATED: u16 = 4403;
/// Nobody can check the credential now, because the store is away. So the
/// client must keep it and connect again.
const TRY_AGAIN: u16 = 1013;

fn refuse(reason: &'static str) -> Close {
    Close::new(UNAUTHENTICATED, reason)
}
/// The refusal after a check that failed.
fn failed(error: &anyhow::Error, reason: &'static str) -> Close {
    match crate::store_unavailable(error) {
        Some(_) => Close::new(TRY_AGAIN, "store-unavailable"),
        None => refuse(reason),
    }
}

pub(super) async fn open(
    api: Api,
    route: &str,
    client: Client,
    headers: HeaderMap,
    Offer { protocol, name }: Offer,
    socket: WebSocketUpgrade,
) -> Response {
    if !api.host.trust.allows_page(&headers) {
        return denial(StatusCode::FORBIDDEN, "FORBIDDEN");
    }
    if api.schema(route).is_err() {
        return denial(StatusCode::NOT_FOUND, "SUBGRAPH_NOT_FOUND");
    };
    let header = match resolve(&api, &headers).await {
        Ok(header) => header,
        Err(error) => return unauthenticated(&error),
    };
    let connection = Connection {
        api,
        route: route.to_owned(),
        protocol,
        client: Arc::new(client),
        headers: crate::Headers::new(&headers),
        header,
    };
    super::websocket::open(socket, name, connection)
}
/// The selected protocol, and its name as the client wrote it.
pub(super) struct Offer {
    protocol: Protocol,
    name: String,
}
impl<S: Send + Sync> FromRequestParts<S> for Offer {
    type Rejection = StatusCode;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, StatusCode> {
        // A client can offer them in several header lines.
        let offered = parts.headers.get_all(header::SEC_WEBSOCKET_PROTOCOL);
        let offered: Vec<_> = offered
            .iter()
            .filter_map(|line| line.to_str().ok())
            .collect();
        Protocol::select(&offered.join(","))
            .map(|(protocol, name)| Self {
                protocol,
                name: name.to_owned(),
            })
            .ok_or(StatusCode::BAD_REQUEST)
    }
}

/// The client of an accepted WebSocket.
#[derive(Clone)]
pub struct Connection {
    api: Api,
    route: String,
    protocol: Protocol,
    client: Arc<Client>,
    /// Of the request that opened the connection.
    headers: crate::Headers,
    /// Who that request came from.
    header: Identity,
}
impl Connection {
    pub fn protocol(&self) -> Protocol {
        self.protocol
    }
    pub fn host(&self) -> &Host {
        &self.api.host
    }
    /// The state of a new connection.
    pub fn session(&self) -> Session {
        Session::new(self.protocol, self.limit())
    }
    /// The state of a connection whose subscriptions the host saved. See
    /// [`Session::resume`].
    pub fn resume<T: AsRef<str>>(
        &self,
        messages: impl IntoIterator<Item = T>,
    ) -> (Session, Vec<Output>) {
        Session::resume(self.protocol, self.limit(), messages)
    }
    fn limit(&self) -> usize {
        self.host().limits.max_subscriptions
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
        let request = request.data(self.headers.clone());
        let client = self.client.clone();
        stream::operation(&self.api, &self.route, client, identity.clone(), request)
    }
}
