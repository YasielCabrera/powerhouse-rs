//! The answer to one message of a client. A server keeps no session and sends
//! nothing on its own, so a message needs only its caller. That is one path for
//! each host: HTTP has one request with one JSON answer, and standard input one
//! line with one line back.
use crate::Tools;
use ph_api::{Identity, Value, json};
use ph_store::Share;
use rmcp::{ErrorData, model::*};
use std::sync::Arc;

/// What the tools are for and how to combine them.
pub const INSTRUCTIONS: &str = include_str!("instructions.md");
const INSTRUCTIONS_URI: &str = "reactor://instructions";
const DISCOVER: &str = "server/discover";
/// The answers that a client of the newest version may keep. It must not keep
/// one of these for long, because an administrator can install a model.
const KEPT: [&str; 4] = [
    "tools/list",
    "resources/list",
    "resources/templates/list",
    "resources/read",
];

pub(crate) struct Message {
    /// Absent if the client expects no answer.
    pub id: Option<RequestId>,
    pub method: String,
    pub params: Value,
}
impl Message {
    pub fn read(bytes: &[u8]) -> Result<Self, JsonRpcError> {
        let mut value: Value = serde_json::from_slice(bytes).map_err(|error| {
            JsonRpcError::new(
                None,
                ErrorData::parse_error(format!("Parse error: {error}"), None),
            )
        })?;
        let id = serde_json::from_value::<RequestId>(value["id"].clone()).ok();
        let wrong = |why: &str| {
            let error = ErrorData::invalid_request(format!("Invalid request: {why}"), None);
            Err(JsonRpcError::new(id.clone(), error))
        };
        if value["jsonrpc"] != "2.0" {
            return wrong("expected one JSON-RPC 2.0 message");
        }
        let Some(method) = value["method"].as_str().map(str::to_owned) else {
            return wrong("this server asks nothing, so it takes no answer");
        };
        if id.is_none() && value.get("id").is_some() {
            return wrong("the id must be a text or a whole number");
        }
        let params = value.get_mut("params").map(Value::take).unwrap_or_default();
        if !params.is_object() && !params.is_null() {
            return wrong("params must be an object");
        }
        Ok(Self { id, method, params })
    }
    pub fn meta(&self) -> RequestMetaObject {
        serde_json::from_value(self.params["_meta"].clone()).unwrap_or_default()
    }
    /// Whether the request stands for itself, as all do since the version
    /// without `initialize`. It then repeats what older clients say only once.
    pub fn is_complete(&self, meta: &RequestMetaObject) -> bool {
        self.method == DISCOVER
            || self.method != "initialize"
                && meta.protocol_version().is_some_and(|v| !v.has_initialize())
    }
    fn text(&self, name: &str) -> Result<&str, ErrorData> {
        self.params[name]
            .as_str()
            .ok_or_else(|| ErrorData::invalid_params(format!("missing field `{name}`"), None))
    }
}

/// The required fields that `_meta` does not have.
pub(crate) fn missing(meta: &RequestMetaObject) -> Vec<&'static str> {
    meta.missing_required_keys(&ProtocolVersion::NO_INITIALIZE)
}
pub(crate) fn is_known(version: &str) -> bool {
    let mut known = ProtocolVersion::KNOWN_VERSIONS.iter();
    known.any(|v| v.as_str() == version)
}

fn about() -> ServerConfig {
    let mut capabilities = ServerCapabilities::default();
    capabilities.tools = Some(ToolsCapability::default());
    capabilities.resources = Some(ResourcesCapability::default());
    // The name is that of TypeScript, which clients show and match.
    let server = Implementation::new("reactor-mcp-server", env!("CARGO_PKG_VERSION"))
        .with_description(INSTRUCTIONS);
    ServerConfig::new(capabilities)
        .with_server_info(server)
        .with_instructions(INSTRUCTIONS)
}

impl Tools {
    /// The result of a request with this caller. A call ends also when the
    /// client is gone, because it can have several steps that belong together.
    /// It holds `turn` until then.
    pub(crate) async fn answer(
        &self,
        identity: Identity,
        message: &Arc<Message>,
        turn: impl Send + 'static,
    ) -> Result<Value, ErrorData> {
        let (tools, message) = (self.clone(), message.clone());
        let work = async move {
            let _turn = turn;
            tools.now(identity, &message).await
        };
        ph_rt::spawn(Share::now().hold(work))
            .await
            .unwrap_or_else(|_| {
                let text =
                    "The call ended without an answer. The log of the server has the reason.";
                Err(ErrorData::internal_error(text, None))
            })
    }
    async fn now(&self, identity: Identity, message: &Message) -> Result<Value, ErrorData> {
        let meta = message.meta();
        let complete = message.is_complete(&meta);
        if message.method != "initialize" {
            if let Some(version) = meta.protocol_version().filter(|v| !is_known(v.as_str())) {
                let known = ProtocolVersion::KNOWN_VERSIONS;
                return Err(ErrorData::unsupported_protocol_version(version, known));
            }
            let missing = missing(&meta);
            if complete && !missing.is_empty() {
                let message = format!(
                    "request _meta is missing or has malformed required fields: {}",
                    missing.join(", ")
                );
                return Err(ErrorData::invalid_params(message, None));
            }
        }
        let mut result = Box::pin(self.result(identity, message, complete)).await?;
        if let Some(fields) = result.as_object_mut() {
            let kept = KEPT.contains(&message.method.as_str());
            for (name, value, needed) in [
                ("resultType", "complete".into(), true),
                ("ttlMs", 0.into(), kept),
                ("cacheScope", "private".into(), kept),
            ] {
                if !complete {
                    fields.remove(name);
                } else if needed {
                    fields.entry(name).or_insert(value);
                }
            }
        }
        Ok(result)
    }
    async fn result(
        &self,
        identity: Identity,
        message: &Message,
        complete: bool,
    ) -> Result<Value, ErrorData> {
        let answer = match message.method.as_str() {
            "initialize" => {
                let asked = message.text("protocolVersion")?;
                let mut known = ProtocolVersion::KNOWN_VERSIONS.iter();
                let mut about = about();
                about.protocol_version = known
                    .find(|v| v.as_str() == asked && v.has_initialize())
                    .cloned()
                    .unwrap_or(ProtocolVersion::LATEST_WITH_INITIALIZE);
                serde_json::to_value(about)
            }
            DISCOVER => {
                let known = ProtocolVersion::KNOWN_VERSIONS.to_vec();
                serde_json::to_value(DiscoverResult::from_server_info(known, about()))
            }
            "ping" if !complete => Ok(json!({})),
            "tools/list" => {
                self.check(identity)?;
                serde_json::to_value(ListToolsResult::with_all_items(self.tools().to_vec()))
            }
            "tools/call" => {
                let name = message.text("name")?;
                let args = match &message.params["arguments"] {
                    Value::Null => json!({}),
                    args @ Value::Object(_) => args.clone(),
                    _ => {
                        let error = "the field `arguments` must be an object";
                        return Err(ErrorData::invalid_params(error, None));
                    }
                };
                serde_json::to_value(match self.call(identity, name, args).await {
                    Ok(value) => CallToolResult::structured(value),
                    Err(error) => error.result(),
                })
            }
            "resources/list" => {
                let resource = Resource::new(INSTRUCTIONS_URI, "instructions")
                    .with_title("Instructions")
                    .with_description("General instructions on how to use the tools of this MCP")
                    .with_mime_type("text/plain");
                serde_json::to_value(ListResourcesResult::with_all_items(vec![resource]))
            }
            "resources/templates/list" => Ok(json!({"resourceTemplates":[]})),
            "resources/read" => {
                let uri = message.text("uri")?;
                if uri != INSTRUCTIONS_URI {
                    let code = match complete {
                        true => ErrorCode::INVALID_PARAMS,
                        false => ErrorCode::RESOURCE_NOT_FOUND,
                    };
                    let message = format!("Resource {uri} not found");
                    return Err(ErrorData::new(code, message, None));
                }
                let text = ResourceContents::text(INSTRUCTIONS, INSTRUCTIONS_URI);
                serde_json::to_value(ReadResourceResult::new(vec![text]))
            }
            unknown => {
                let code = ErrorCode::METHOD_NOT_FOUND;
                return Err(ErrorData::new(code, unknown.to_owned(), None));
            }
        };
        answer.map_err(|error| ErrorData::internal_error(error.to_string(), None))
    }
}
/// The JSON-RPC message with this result.
pub(crate) fn envelope(id: Option<RequestId>, result: Result<Value, ErrorData>) -> Value {
    match result {
        Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
        Err(error) => json!(JsonRpcError::new(id, error)),
    }
}
