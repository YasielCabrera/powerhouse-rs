//! Connects a stdio MCP client to `/mcp` of a running server. Each line of
//! the client is one request to the server, which keeps no session.
use crate::online::Server;
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{Client, StatusCode, header, redirect::Policy};
use serde_json::{Value, json};
use std::{
    io::Write,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    sync::Semaphore,
    task::JoinSet,
};

const VERSION: &str = "mcp-protocol-version";
const METHOD: &str = "mcp-method";
const NAME: &str = "mcp-name";
const SESSION: &str = "mcp-session-id";
/// More requests wait on standard input.
const PARALLEL: usize = 16;
const MAX_BODY: usize = 128 * 1024 * 1024;
/// The JSON-RPC code for a failure of the server.
const FAILED: i64 = -32000;

struct Bridge {
    client: Client,
    server: Server,
    url: reqwest::Url,
    authorization: Option<header::HeaderValue>,
    /// What the answer to `initialize` sets for the later requests.
    version: OnceLock<String>,
    session: OnceLock<header::HeaderValue>,
}

pub async fn run(server: Server) -> Result<()> {
    let bridge = Arc::new(Bridge::new(server)?);
    let slots = Arc::new(Semaphore::new(PARALLEL));
    let mut requests = JoinSet::new();
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let message = match serde_json::from_str::<Value>(&line) {
            Ok(message) => message,
            Err(error) => {
                print(&failure(
                    &Value::Null,
                    -32700,
                    &format!("Parse error: {error}"),
                ))?;
                continue;
            }
        };
        // The answer names the protocol version of the requests after it.
        if message["method"] == "initialize" {
            bridge.forward(message).await?;
            continue;
        }
        let slot = slots.clone().acquire_owned().await?;
        let bridge = bridge.clone();
        requests.spawn(async move {
            let _slot = slot;
            bridge.forward(message).await
        });
        while let Some(done) = requests.try_join_next() {
            done??;
        }
    }
    while let Some(done) = requests.join_next().await {
        done??;
    }
    Ok(())
}

/// One line for each message, and nothing else on standard output.
fn print(message: &Value) -> Result<()> {
    let mut out = std::io::stdout().lock();
    writeln!(out, "{message}")?;
    Ok(out.flush()?)
}

fn failure(id: &Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

/// The ids that wait for an answer. A notification and an answer have none.
fn waiting(message: &Value) -> Vec<Value> {
    let one = |message: &Value| {
        let id = message.get("id").filter(|id| !id.is_null());
        id.filter(|_| message.get("method").is_some()).cloned()
    };
    match message {
        Value::Array(batch) => batch.iter().filter_map(one).collect(),
        message => one(message).into_iter().collect(),
    }
}

/// The value of `Mcp-Name`. Text that a header cannot carry is in Base64.
fn target(message: &Value) -> Option<String> {
    let field = match message["method"].as_str()? {
        "tools/call" | "prompts/get" => "name",
        "resources/read" | "resources/subscribe" | "resources/unsubscribe" => "uri",
        "tasks/get" | "tasks/update" | "tasks/cancel" => "taskId",
        _ => return None,
    };
    let name = message["params"][field].as_str()?;
    let plain = name.bytes().all(|c| (b' '..=b'~').contains(&c))
        && name.trim() == name
        && !name.starts_with("=?base64?");
    Some(if plain {
        name.to_owned()
    } else {
        format!("=?base64?{}?=", STANDARD.encode(name))
    })
}

/// The messages in an event stream. The fields other than `data` have no use.
fn events(body: &str) -> Result<Vec<Value>> {
    let body = body.replace("\r\n", "\n");
    let data = body.split("\n\n").map(|event| {
        let lines = event.lines().filter_map(|line| line.strip_prefix("data:"));
        lines
            .map(|line| line.strip_prefix(' ').unwrap_or(line))
            .collect::<Vec<_>>()
            .join("\n")
    });
    let data = data.filter(|data| !data.trim().is_empty());
    data.map(|data| Ok(serde_json::from_str(&data)?)).collect()
}

struct Refusal {
    code: i64,
    message: String,
    data: Option<Value>,
}
impl From<anyhow::Error> for Refusal {
    fn from(error: anyhow::Error) -> Self {
        Self {
            code: FAILED,
            message: format!("{error:#}"),
            data: None,
        }
    }
}

impl Bridge {
    fn new(server: Server) -> Result<Self> {
        ph_http::use_ring();
        let mut client = Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(300))
            .redirect(Policy::none());
        // A proxy from the environment would get the token in plain text.
        if ph_sync_graphql::is_loopback(&server.mcp()) {
            client = client.no_proxy();
        }
        let authorization = server.authorization().map(|value| {
            let mut value = header::HeaderValue::from_str(value)?;
            value.set_sensitive(true);
            Ok::<_, header::InvalidHeaderValue>(value)
        });
        Ok(Self {
            client: client.build()?,
            url: server.mcp(),
            authorization: authorization.transpose()?,
            server,
            version: OnceLock::new(),
            session: OnceLock::new(),
        })
    }

    /// Fails only if the client does not read the answers any more.
    async fn forward(&self, message: Value) -> Result<()> {
        let ids = waiting(&message);
        let initialize = message["method"] == "initialize";
        match self.send(&message).await {
            Ok(answers) => {
                for answer in &answers {
                    if let Some(version) = answer["result"]["protocolVersion"].as_str()
                        && initialize
                    {
                        let _ = self.version.set(version.to_owned());
                    }
                    print(answer)?;
                }
                let answered = |id: &&Value| {
                    let mut all = answers.iter().flat_map(|answer| match answer {
                        Value::Array(batch) => batch.as_slice(),
                        one => std::slice::from_ref(one),
                    });
                    !all.any(|answer| answer["id"] == **id)
                };
                for id in ids.iter().filter(answered) {
                    print(&failure(
                        id,
                        FAILED,
                        "the server sent no answer to this request",
                    ))?;
                }
            }
            Err(refusal) => {
                if ids.is_empty() {
                    eprintln!("the server did not take a message: {}", refusal.message);
                }
                for id in &ids {
                    let mut answer = failure(id, refusal.code, &refusal.message);
                    if let Some(data) = &refusal.data {
                        answer["error"]["data"] = data.clone();
                    }
                    print(&answer)?;
                }
            }
        }
        Ok(())
    }

    async fn send(&self, message: &Value) -> Result<Vec<Value>, Refusal> {
        let mut request = self
            .client
            .post(self.url.clone())
            .header(header::ACCEPT, "application/json, text/event-stream")
            .json(message);
        if let Some(value) = &self.authorization {
            request = request.header(header::AUTHORIZATION, value);
        }
        // A client without `initialize` names its version in each request.
        // HTTP repeats that, the method and the target in headers.
        let own = message["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"].as_str();
        if let Some(version) = own.or(self.version.get().map(String::as_str)) {
            request = request.header(VERSION, version);
        }
        if let Some(method) = message["method"].as_str() {
            request = request.header(METHOD, method);
        }
        if let Some(name) = target(message) {
            request = request.header(NAME, name);
        }
        if let Some(session) = self.session.get() {
            request = request.header(SESSION, session);
        }
        let response = request.send().await.map_err(|error| {
            let connect = error.is_connect();
            let error = anyhow::Error::from(error);
            if connect {
                error.context(format!("no server answers at {}", self.url))
            } else {
                error
            }
        })?;
        let status = response.status();
        if let Some(session) = response.headers().get(SESSION) {
            let _ = self.session.set(session.clone());
        }
        let kind = response.headers().get(header::CONTENT_TYPE);
        let kind = kind.and_then(|kind| kind.to_str().ok()).unwrap_or_default();
        let stream = kind.starts_with("text/event-stream");
        let body = self.body(response).await?;
        if !status.is_success() {
            return Err(self.refusal(status, &body));
        }
        if status == StatusCode::ACCEPTED || body.trim().is_empty() {
            return Ok(vec![]);
        }
        let answers = if stream {
            events(&body)
        } else {
            serde_json::from_str(&body)
                .map(|answer| vec![answer])
                .map_err(Into::into)
        };
        Ok(answers.context("the server sent no valid MCP answer")?)
    }

    async fn body(&self, mut response: reqwest::Response) -> Result<String> {
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(
                bytes.len() + chunk.len() <= MAX_BODY,
                "oversized MCP answer"
            );
            bytes.extend_from_slice(&chunk);
        }
        Ok(String::from_utf8(bytes)?)
    }

    /// The error of the server without its `null` id, and what helps here.
    fn refusal(&self, status: StatusCode, body: &str) -> Refusal {
        let body = serde_json::from_str::<Value>(body).unwrap_or_default();
        let error = &body["error"];
        let mut message = match error["message"].as_str() {
            Some(message) => message.to_owned(),
            None => format!("the server answered with HTTP {status}"),
        };
        if let Some(advice) = self.server.advice(status.as_u16()) {
            message = format!("{}: {advice}", message.trim_end_matches('.'));
        }
        Refusal {
            code: error["code"].as_i64().unwrap_or(FAILED),
            message,
            data: error.get("data").cloned(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_event_stream_becomes_its_messages() {
        let body = ": hello\r\n\r\nevent: message\r\nid: 1\r\ndata: {\"id\":1}\r\n\r\ndata: {\ndata: \"id\":2}\n\n";
        assert_eq!(events(body).unwrap(), [json!({"id":1}), json!({"id":2})]);
        assert!(events("data: {").is_err());
    }

    #[test]
    fn the_target_of_a_request_fits_in_a_header() {
        let call = |name: &str| json!({"method":"tools/call","params":{"name":name}});
        assert_eq!(target(&call("getDrives")).unwrap(), "getDrives");
        assert_eq!(target(&call("é\n")).unwrap(), "=?base64?w6kK?=");
        assert_eq!(target(&json!({"method":"tools/list"})), None);
    }

    #[test]
    fn only_requests_wait_for_an_answer() {
        let request = json!({"id":7,"method":"ping"});
        let notice = json!({"method":"notifications/initialized"});
        let answer = json!({"id":3,"result":{}});
        assert_eq!(waiting(&request), [json!(7)]);
        assert!(waiting(&notice).is_empty() && waiting(&answer).is_empty());
        assert_eq!(waiting(&json!([notice, request, answer])), [json!(7)]);
    }
}
