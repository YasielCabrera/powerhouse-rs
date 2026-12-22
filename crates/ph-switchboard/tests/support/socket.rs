//! A GraphQL WebSocket with several operations at once.
use anyhow::{Context, Result, bail};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{collections::HashMap, time::Duration};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest, http::HeaderName},
};

/// All answers to one operation over server-sent events.
#[allow(dead_code)]
pub async fn events(url: &str, headers: &[(&str, &str)], query: &str) -> Result<Vec<Value>> {
    let mut request = reqwest::Client::new()
        .post(format!("{url}/graphql/stream"))
        .header("accept", "text/event-stream")
        .json(&json!({ "query": query }));
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let text = request.send().await?.text().await?;
    let data = text.lines().filter_map(|line| line.strip_prefix("data:"));
    let answers = data.filter_map(|line| serde_json::from_str::<Value>(line).ok());
    Ok(answers.filter(Value::is_object).collect())
}

pub struct Socket {
    ws: WebSocketStream<MaybeTlsStream<TcpStream>>,
    early: HashMap<String, Vec<Value>>,
}
impl Socket {
    pub async fn open(url: &str, headers: &[(&str, &str)]) -> Result<Self> {
        let url = url.replacen("http", "ws", 1) + "/graphql/subscriptions";
        let mut request = url.into_client_request()?;
        let protocol = ("sec-websocket-protocol", "graphql-transport-ws");
        for (name, value) in headers.iter().chain([&protocol]) {
            let name: HeaderName = name.parse()?;
            request.headers_mut().insert(name, value.parse()?);
        }
        let (ws, _) = connect_async(request).await?;
        let early = HashMap::new();
        let mut socket = Self { ws, early };
        socket.send(json!({"type":"connection_init"})).await?;
        Ok(socket)
    }
    async fn send(&mut self, frame: Value) -> Result<()> {
        Ok(self.ws.send(Message::text(frame.to_string())).await?)
    }
    pub async fn start(&mut self, id: &str, query: &str) -> Result<()> {
        self.send(json!({"id":id,"type":"subscribe","payload":{"query":query}}))
            .await
    }
    #[allow(dead_code)]
    pub async fn complete(&mut self, id: &str) -> Result<()> {
        self.send(json!({"id":id,"type":"complete"})).await
    }
    /// The next frame of one operation.
    #[allow(dead_code)]
    pub async fn next(&mut self, id: &str) -> Result<Value> {
        if let Some(frames) = self.early.get_mut(id)
            && !frames.is_empty()
        {
            return Ok(frames.remove(0));
        }
        let wait = async {
            while let Some(frame) = self.ws.next().await {
                let Message::Text(text) = frame? else {
                    continue;
                };
                let frame: Value = serde_json::from_str(&text)?;
                match frame["id"].as_str() {
                    Some(other) if other == id => return Ok(frame),
                    Some(other) => self.early.entry(other.into()).or_default().push(frame),
                    None => {}
                }
            }
            bail!("the socket closed")
        };
        tokio::time::timeout(Duration::from_secs(20), wait)
            .await
            .with_context(|| format!("operation {id} got nothing"))?
    }
}
