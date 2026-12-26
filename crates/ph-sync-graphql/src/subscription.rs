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
impl Graphql {
    /// Opens one authenticated graphql-transport-ws stream. A lost connection
    /// is reported to the caller so it can resnapshot before resubscribing.
    /// An error of the server, or the reason why it closed the connection, is
    /// a [`Refused`] with its code.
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
        let mut socket=ph_rt::time::timeout(Duration::from_secs(15), async {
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
            Ok::<_,anyhow::Error>(socket)
        }).await.context("subscription initialization timeout")??;
        let field = field.to_string();
        Ok(Box::pin(async_stream::try_stream! {
            loop {
                match socket.next().await.context("subscription closed before completion")?? {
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
}
