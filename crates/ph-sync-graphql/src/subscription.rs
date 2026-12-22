use super::{Graphql, MAX_BODY};
use anyhow::{Context, Result, bail, ensure};
use futures::{SinkExt, Stream, StreamExt};
use serde_json::{Value, json};
use std::{pin::Pin, time::Duration};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{
        client::IntoClientRequest,
        protocol::{Message, WebSocketConfig},
    },
};

pub type Changes = Pin<Box<dyn Stream<Item = Result<Value>> + Send>>;
impl Graphql {
    /// Opens one authenticated graphql-transport-ws stream. A lost connection
    /// is reported to the caller so it can resnapshot before resubscribing.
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
        let mut socket=tokio::time::timeout(Duration::from_secs(15), async {
            let (mut socket,headers)=connect_async_with_config(request,Some(config),false).await?;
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
                                    Err(anyhow::anyhow!("GraphQL subscription field failed"))?
                                }
                                yield response["payload"]["data"].get(&field).context("missing subscription field")?.clone();
                            }
                            _=>Err(anyhow::anyhow!("GraphQL subscription refused"))?,
                        }
                    }
                    Message::Ping(_)|Message::Pong(_)=>socket.flush().await?,
                    _=>Err(anyhow::anyhow!("connection lost, refresh subscription state"))?,
                }
            }
        }))
    }
}
