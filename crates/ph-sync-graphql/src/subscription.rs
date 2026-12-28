use super::{Graphql, MAX_BODY, Refused};
use anyhow::{Context, Result, bail, ensure};
use futures::{SinkExt, Stream, StreamExt};
use serde_json::{Value, json};
use std::{pin::Pin, time::Duration};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{
        Error,
        client::IntoClientRequest,
        protocol::{CloseFrame, Message, WebSocketConfig},
    },
};

/// Why there is no connection. The server can refuse the token at once.
fn unopened(error: Error) -> anyhow::Error {
    let Error::Http(response) = error else {
        return error.into();
    };
    let status = response.status();
    let body = response.body().as_deref().unwrap_or_default();
    let body: Value = serde_json::from_slice(body).unwrap_or_default();
    let refused = Refused::first(status, &body["errors"]);
    let plain = || Refused {
        status: status.as_u16(),
        close: None,
        code: None,
        text: format!("GraphQL HTTP {status}"),
    };
    refused.unwrap_or_else(plain).into()
}
/// Why the server closed the connection.
fn closed(frame: Option<CloseFrame>) -> anyhow::Error {
    let Some(frame) = frame else {
        return anyhow::anyhow!("connection lost, refresh subscription state");
    };
    let (number, reason) = (u16::from(frame.code), frame.reason.as_str());
    Refused {
        status: 200,
        close: Some(number),
        code: (!reason.is_empty()).then(|| reason.to_owned()),
        text: format!("the server closed the subscription: {number} {reason}"),
    }
    .into()
}
/// The error that the server sent for the subscription.
fn failed(errors: &Value) -> anyhow::Error {
    match Refused::first(http::StatusCode::OK, errors) {
        Some(refused) => refused.into(),
        None => anyhow::anyhow!("GraphQL subscription refused"),
    }
}

pub type Changes = Pin<Box<dyn Stream<Item = Result<Value>> + Send>>;

/// What [`Graphql::follow`] tells.
#[derive(Clone, Debug, PartialEq)]
pub enum Followed {
    /// The subscription listens, for the first time or again. Read the current
    /// state now, because changes before this can be missing. A Worker and a
    /// TypeScript server do not tell when they listen, so wait for a second
    /// there before you read.
    Listens,
    Change(Value),
}
/// So often in a row a connection can fail, as in the package `graphql-ws`.
const ATTEMPTS: u32 = 5;
/// A connection that was open for this long did not fail.
const STEADY: Duration = Duration::from_secs(30);
/// The reason of a server that ends a connection after its time. See
/// `server.limits.connectionSeconds`.
const LIMIT: &str = "connection-limit";

/// Whether another attempt can help after a subscription that did not open. The
/// numbers of a closed connection are those of the package `graphql-ws`.
fn can_open(error: &anyhow::Error) -> bool {
    let Some(refused) = error.downcast_ref::<Refused>() else {
        return true;
    };
    let closed = matches!(refused.close, Some(1001 | 1005 | 1006 | 1012..=1014));
    closed || refused.status == 429 || refused.status >= 500
}
/// The same after a subscription that was open. It gets a new token, if there
/// is one.
fn can_return(error: &anyhow::Error) -> bool {
    const PASSING: [&str; 6] = [
        "SUBSCRIPTION_LAGGED",
        "SERVER_SHUTDOWN",
        "STORE_UNAVAILABLE",
        "TRUST_UNAVAILABLE",
        "credential-revoked",
        "UNAUTHENTICATED",
    ];
    let refused = error.downcast_ref::<Refused>();
    let code = refused.and_then(|refused| refused.code.as_deref());
    can_open(error) || code.is_some_and(|code| PASSING.contains(&code))
}
/// Twice as long after each failure. The clients of one server do not come
/// back at the same moment.
fn pause(failures: u32) -> Duration {
    let base = 1000 * 2_u64.pow(failures.saturating_sub(1));
    Duration::from_millis(base + uuid::Uuid::new_v4().as_u128() as u64 % base)
}
impl Graphql {
    /// Opens one authenticated graphql-transport-ws stream. A lost connection
    /// is reported to the caller so it can resnapshot before resubscribing.
    /// An error of the server, or the reason why it closed the connection, is
    /// a [`Refused`] with its code.
    ///
    /// When this returns, a Rust server listens for the subscription. So a read
    /// after it has all that the subscription does not tell. See also
    /// [`Graphql::follow`], which subscribes again by itself.
    pub async fn subscribe(&self, query: &str, variables: Value, field: &str) -> Result<Changes> {
        let mut url = self.url.clone();
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        url.set_scheme(scheme)
            .map_err(|_| anyhow::anyhow!("invalid subscription URL"))?;
        let path = format!("{}/subscriptions", url.path().trim_end_matches('/'));
        url.set_path(&path);
        let mut request = url.as_str().into_client_request()?;
        request
            .headers_mut()
            .insert("Sec-WebSocket-Protocol", "graphql-transport-ws".parse()?);
        let auth = self.authorization.as_ref().map(|f| f()).transpose()?;
        if let Some(token) = &auth {
            let mut value = tokio_tungstenite::tungstenite::http::HeaderValue::from_str(token)?;
            value.set_sensitive(true);
            request.headers_mut().insert("authorization", value);
        }
        if let Some(drive) = &self.drive_id {
            request.headers_mut().insert("drive-id", drive.parse()?);
        }
        let config = WebSocketConfig::default()
            .max_message_size(Some(MAX_BODY))
            .max_frame_size(Some(MAX_BODY));
        ph_http::use_ring();
        let (mut socket,mut first)=ph_rt::time::timeout(Duration::from_secs(15), async {
            let (mut socket,headers)=connect_async_with_config(request,Some(config),false).await.map_err(unopened)?;
            ensure!(headers.headers().get("sec-websocket-protocol").is_some_and(|h|h=="graphql-transport-ws"),"unsupported GraphQL subscription protocol");
            let init=json!({"type":"connection_init","payload":auth.map_or(json!({}),|v|json!({"authorization":v}))});
            socket.send(Message::text(init.to_string())).await?;
            loop {
                match socket.next().await.context("subscription closed during initialization")?? {
                    Message::Text(text)=>{
                        let response:Value=serde_json::from_str(&text)?;
                        match response["type"].as_str() {
                            Some("connection_ack")=>break,
                            Some("ping")=>socket.send(Message::text(json!({"type":"pong","payload":response["payload"]}).to_string())).await?,
                            _=>bail!("subscription initialization rejected"),
                        }
                    }
                    Message::Ping(_)|Message::Pong(_)=>socket.flush().await?,
                    Message::Close(frame)=>return Err(closed(frame)),
                    _=>bail!("subscription initialization failed")
                }
            }
            let subscribe=json!({"id":"1","type":"subscribe","payload":{"query":query,"variables":variables}});
            socket.send(Message::text(subscribe.to_string())).await?;
            // A Rust server answers this after the subscription listens. Any
            // other message about it can come before, and shows the same.
            socket.send(Message::text(json!({"type":"ping"}).to_string())).await?;
            let first=loop {
                match socket.next().await {
                    Some(Ok(Message::Text(text)))=>{
                        let response:Value=serde_json::from_str(&text)?;
                        match response["type"].as_str() {
                            Some("pong")=>break None,
                            Some("ping")=>socket.send(Message::text(json!({"type":"pong","payload":response["payload"]}).to_string())).await?,
                            _=>break Some(Ok(Message::Text(text))),
                        }
                    }
                    Some(Ok(Message::Ping(_)|Message::Pong(_)))=>socket.flush().await?,
                    end=>break end,
                }
            };
            Ok::<_,anyhow::Error>((socket,first))
        }).await.context("subscription initialization timeout")??;
        let field = field.to_string();
        Ok(Box::pin(async_stream::try_stream! {
            loop {
                let message = match first.take() {
                    Some(message) => Some(message),
                    None => socket.next().await,
                };
                match message.context("subscription closed before completion")?? {
                    Message::Text(text)=>{
                        let response:Value=serde_json::from_str(&text)?;
                        if response["type"]=="ping" {
                            socket.send(Message::text(json!({"type":"pong","payload":response["payload"]}).to_string())).await?;
                            continue
                        }
                        if response["type"]=="pong"{continue}
                        if response["id"]!="1"{Err(anyhow::anyhow!("mismatched subscription id"))?}
                        match response["type"].as_str(){
                            Some("complete")=>break,
                            Some("next")=>{
                                if response["payload"]["errors"].as_array().is_some_and(|a|!a.is_empty()){
                                    Err(failed(&response["payload"]["errors"]))?
                                }
                                yield response["payload"]["data"].get(&field).context("missing subscription field")?.clone();
                            }
                            Some("error")=>Err(failed(&response["payload"]))?,
                            _=>Err(anyhow::anyhow!("unknown subscription message"))?,
                        }
                    }
                    Message::Ping(_)|Message::Pong(_)=>socket.flush().await?,
                    Message::Close(frame)=>Err(closed(frame))?,
                    _=>Err(anyhow::anyhow!("connection lost, refresh subscription state"))?,
                }
            }
        }))
    }
    /// The same stream, which subscribes again after a connection that ended.
    /// It waits before that, but not if the connection was only open for as
    /// long as the server allows. It ends with an error if the server refuses
    /// the subscription, or after five attempts in a row that failed.
    pub fn follow(
        &self,
        query: impl Into<String>,
        variables: Value,
        field: impl Into<String>,
    ) -> Pin<Box<dyn Stream<Item = Result<Followed>> + Send>> {
        let (peer, query, field) = (self.clone(), query.into(), field.into());
        Box::pin(async_stream::try_stream! {
            let mut failures = 0;
            loop {
                let opened = ph_rt::time::Instant::now();
                let (error, again) = match peer.subscribe(&query, variables.clone(), &field).await {
                    Err(error) => {
                        let again = can_open(&error);
                        (error, again)
                    }
                    Ok(mut changes) => {
                        yield Followed::Listens;
                        let error = loop {
                            match changes.next().await {
                                Some(Ok(change)) => {
                                    failures = 0;
                                    yield Followed::Change(change);
                                }
                                Some(Err(error)) => break error,
                                // The server has nothing more to tell.
                                None => return,
                            }
                        };
                        let again = can_return(&error);
                        (error, again)
                    }
                };
                if !again {
                    Err(error)?;
                } else if error.downcast_ref::<Refused>().is_some_and(|end| end.code.as_deref() == Some(LIMIT)) {
                    continue;
                } else {
                    if opened.elapsed() >= STEADY {
                        failures = 0;
                    }
                    failures += 1;
                    if failures > ATTEMPTS {
                        Err(error)?;
                    }
                    ph_rt::time::sleep(pause(failures)).await;
                }
            }
        })
    }
}
