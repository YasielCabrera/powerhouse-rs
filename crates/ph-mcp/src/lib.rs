//! The Rust MCP server is a transport over the authorized Reactor API.
//! Stdio has a fixed local identity. HTTP admits the callers that GraphQL
//! admits and binds each one to just that request.
mod actions;
mod schema;
mod views;
use anyhow::{Context, Result, bail, ensure};
use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::{
        StatusCode,
        header::{ALLOW, AUTHORIZATION, CONTENT_TYPE},
        request::Parts,
    },
    middleware::{self, Next},
    response::Response,
};
use ph_api::{Host, Identity, authorization, rpc_failure};
use ph_sdk::{DocumentKey, Filter, system_models::DRIVE};
pub use rmcp;
use rmcp::{ErrorData, RoleServer, ServerHandler, model::*, service::RequestContext};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Options {
    /// Offer the tools that change documents. A server that leaves this out
    /// offers them only on a loopback address, and [`router`] alone never does.
    pub allow_writes: Option<bool>,
    /// `false` leaves out the tools that delete. Otherwise they follow
    /// `allow_writes`.
    pub allow_delete: Option<bool>,
    pub allowed_action_types: Option<BTreeSet<String>>,
    pub allowed_hosts: Vec<String>,
}
impl Options {
    pub fn writes(&self) -> bool {
        self.allow_writes == Some(true)
    }
    pub fn deletes(&self) -> bool {
        self.writes() && self.allow_delete != Some(false)
    }
}

#[derive(Clone)]
pub struct Tools {
    host: Host,
    options: Options,
    local: Option<Identity>,
    catalog: Arc<Vec<Tool>>,
}

fn tool(
    name: &'static str,
    description: &'static str,
    properties: Value,
    required: &[&str],
    mutates: bool,
) -> Tool {
    let schema = json!({"type":"object","properties":properties,"required":required,"additionalProperties":false});
    Tool::new(name, description, schema.as_object().unwrap().clone()).with_annotations(
        ToolAnnotations::new()
            .read_only(!mutates)
            .destructive(matches!(name, "deleteDocument" | "addActions"))
            .open_world(false),
    )
}

fn catalog(options: &Options) -> Vec<Tool> {
    let s = json!({"type":"string","minLength":1});
    let b = json!({"type":"boolean"});
    let mut list = vec![
        tool(
            "getDocumentModels",
            "List available code-first document models.",
            json!({}),
            &[],
            false,
        ),
        tool(
            "getDocumentModelSchema",
            "Inspect modules, an operation or a state scope. Use compact for action input SDL or definition for the complete code-first definition.",
            json!({"type":s,"operation":s,"state":{"enum":["local","global"]},"filter":s,"compact":b,"definition":b}),
            &["type"],
            false,
        ),
        tool(
            "getDocument",
            "Read a document by documentId or id. Optionally select state using JSONPath.",
            json!({"documentId":s,"id":s,"filter":s}),
            &[],
            false,
        ),
        tool(
            "getDocuments",
            "List documents under a parent by documentId, driveId or parentId.",
            json!({"documentId":s,"driveId":s,"parentId":s}),
            &[],
            false,
        ),
        tool("getDrives", "List readable drives.", json!({}), &[], false),
        tool(
            "getDrive",
            "Read a drive by documentId, driveId or id.",
            json!({"documentId":s,"driveId":s,"id":s,"filter":s}),
            &[],
            false,
        ),
    ];
    if options.writes() {
        list.push(tool(
            "createDocument",
            "Create a document and optionally add it to a drive folder.",
            json!({"documentType":s,"name":{"type":"string"},"driveId":s,"parentFolder":s}),
            &["documentType"],
            true,
        ));
        list.push(tool("addActions","Validate all actions first, then submit one batch. Inspect per-action results for reducer errors.",json!({"documentId":s,"id":s,"actions":{"type":"array","minItems":1,"maxItems":256,"items":{"type":"object","properties":{"type":s,"scope":s,"input":{}},"required":["type"],"additionalProperties":false}}}),&["actions"],true));
        if options.deletes() {
            list.push(tool(
                "deleteDocument",
                "Delete a document and unlink its parents. Descendants are retained.",
                json!({"documentId":s,"id":s}),
                &[],
                true,
            ))
        }
    }
    list
}

fn target(args: &Value) -> Result<DocumentKey> {
    let mut names = ["documentId", "driveId", "parentId", "id"]
        .into_iter()
        .filter_map(|k| args[k].as_str());
    let id = names.next().context("missing documentId")?;
    ensure!(names.all(|other| other == id), "conflicting target ids");
    Ok(DocumentKey::main(id))
}
fn validate(tool: &Tool, args: &Value) -> Result<()> {
    let schema = &tool.input_schema;
    let props = &schema["properties"];
    for (key, value) in args.as_object().context("expected arguments")? {
        let expected = props.get(key).context("unexpected argument")?;
        ensure!(
            match expected["type"].as_str() {
                Some("string") => value.as_str().is_some_and(
                    |s| s.len() <= 4096 && (expected["minLength"] != 1 || !s.is_empty())
                ),
                Some("boolean") => value.is_boolean(),
                Some("array") => value.is_array(),
                _ => expected["enum"]
                    .as_array()
                    .is_some_and(|v| v.contains(value)),
            },
            "invalid argument {key}"
        );
    }
    for key in schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        ensure!(args.get(key).is_some(), "missing argument {key}");
    }
    Ok(())
}

impl Tools {
    /// A stdio service uses a single explicitly selected caller.
    pub fn local(host: Host, identity: Identity, options: Options) -> Self {
        let catalog = Arc::new(catalog(&options));
        Self {
            host,
            local: Some(identity),
            options,
            catalog,
        }
    }
    pub fn tools(&self) -> &[Tool] {
        &self.catalog
    }
    fn identity(&self, ctx: &RequestContext<RoleServer>) -> Result<Identity, ErrorData> {
        self.local
            .clone()
            .or_else(|| {
                ctx.extensions
                    .get::<Parts>()?
                    .extensions
                    .get::<Identity>()
                    .cloned()
            })
            .ok_or_else(|| ErrorData::invalid_request("missing request identity", None))
    }
    pub async fn call(&self, identity: Identity, name: &str, args: Value) -> Result<Value> {
        let tool = self
            .catalog
            .iter()
            .find(|t| t.name == name)
            .context("unknown or disabled tool")?;
        validate(tool, &args)?;
        let ctx = self.host.request(identity);
        ctx.valid()?;
        let result = match name {
            "getDocumentModels" => schema::list(ctx.models()),
            "getDocumentModelSchema" => schema::describe(ctx.models(), &args)?,
            "getDrives" | "getDocuments" => {
                let drives = name == "getDrives";
                let parent = if drives {
                    None
                } else {
                    Some(ctx.require_bare(&target(&args)?).await?.header.id)
                };
                let docs = ctx
                    .find(&Filter {
                        document_type: drives.then(|| DRIVE.to_owned()),
                        branch: Some("main".into()),
                        parent_id: parent,
                        ..Default::default()
                    })
                    .await?;
                let items = docs.iter().map(views::summary).collect::<Vec<_>>();
                if drives {
                    json!({"drives":items})
                } else {
                    json!({"documents":items})
                }
            }
            "getDocument" | "getDrive" => {
                let doc = ctx.require(&target(&args)?).await?;
                let value = views::document(&doc, &args)?;
                if name == "getDrive" {
                    ensure!(doc.header.document_type == DRIVE, "expected a drive");
                    json!({"drive":value})
                } else {
                    json!({"document":value})
                }
            }
            "createDocument" => actions::create(&ctx, &args).await?,
            "deleteDocument" => {
                let id = ctx.require_bare(&target(&args)?).await?.header.id;
                ctx.delete(vec![id.clone()], false).await?;
                json!({"documentId":id})
            }
            "addActions" => actions::add(&ctx, &target(&args)?, &args, &self.options).await?,
            _ => bail!("unknown tool"),
        };
        ctx.valid()?;
        Ok(result)
    }
}

impl ServerHandler for Tools {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }
    fn get_tool(&self, name: &str) -> Option<Tool> {
        self.catalog.iter().find(|t| t.name == name).cloned()
    }
    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        ctx: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let id = self.identity(&ctx)?;
        self.host
            .request(id)
            .valid()
            .map_err(|_| ErrorData::invalid_request("unauthenticated", None))?;
        Ok(ListToolsResult::with_all_items(self.tools().to_vec()))
    }
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        ctx: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let id = self.identity(&ctx)?;
        let args = Value::Object(request.arguments.unwrap_or_default());
        let result = match self.call(id, &request.name, args).await {
            Ok(value) => CallToolResult::structured(value),
            Err(error) => {
                let message = ph_api::Refusal::of(&error).to_string();
                CallToolResult::structured_error(json!({"error":{"message":message}}))
            }
        };
        Ok(result.into())
    }
}

/// Admit the callers that GraphQL admits, also without a token when the
/// server takes one from nobody. The tools then apply the permissions.
async fn authenticate(State(host): State<Host>, mut request: Request, next: Next) -> Response {
    let headers = request.headers().clone();
    if !host.trust.allows_page(&headers) {
        return rpc_failure(
            StatusCode::FORBIDDEN,
            "ORIGIN_NOT_ALLOWED",
            "This server does not accept requests of this web page. Add its origin to server.origins or PH_SWITCHBOARD_ORIGINS, if you trust it.",
        );
    }
    let identity = async {
        let identity = host.authenticate_request(authorization(&headers)?).await?;
        host.admit(&identity).await?;
        anyhow::Ok(identity)
    };
    match identity.await {
        Ok(identity) => request.extensions_mut().insert(identity),
        Err(error) if error.to_string() == ph_api::gate::NO_LICENCE => {
            return rpc_failure(StatusCode::FORBIDDEN, "FORBIDDEN", ph_api::gate::NO_LICENCE);
        }
        Err(_) => {
            let message = if headers.contains_key(AUTHORIZATION) {
                "Authentication failed. The token is invalid, expired or for another server. `ph-rs token` prints a new one."
            } else {
                "Authentication required. Send a token in the Authorization header. `ph-rs token` prints one."
            };
            return rpc_failure(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED", message);
        }
    };
    explain(next.run(request).await).await
}

/// The transport refuses some requests with plain text. An MCP client expects
/// a JSON-RPC error, which TypeScript sends in these cases too.
async fn explain(response: Response) -> Response {
    let json = response
        .headers()
        .get(CONTENT_TYPE)
        .is_some_and(|v| v.as_bytes().starts_with(b"application/json"));
    let status = response.status();
    if json || !(status.is_client_error() || status.is_server_error()) {
        return response;
    }
    let (parts, body) = response.into_parts();
    let text = to_bytes(body, 4096).await.unwrap_or_default();
    let text = String::from_utf8_lossy(&text);
    let (code, message) = match status {
        StatusCode::METHOD_NOT_ALLOWED => ("METHOD_NOT_ALLOWED", "Method not allowed."),
        StatusCode::FORBIDDEN => (
            "HOST_NOT_ALLOWED",
            "MCP does not accept this host name. Add it to mcp.allowedHosts, if you trust it.",
        ),
        _ => ("INVALID_REQUEST", text.trim()),
    };
    let message = match message {
        "" => status.canonical_reason().unwrap_or("request refused"),
        text => text,
    };
    let mut answer = rpc_failure(status, code, message);
    if let Some(allow) = parts.headers.get(ALLOW) {
        answer.headers_mut().insert(ALLOW, allow.clone());
    }
    answer
}

/// Mount a stateless MCP endpoint for the callers of GraphQL. The origin check
/// of the server applies in addition to its per-document policy. Serve this
/// behind `Trust::protect`, which checks the host name.
pub fn router(host: Host, options: Options) -> Router {
    use rmcp::transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    };
    let mut config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(false)
        .with_json_response(true)
        .with_max_request_body_bytes(host.limits.max_body_bytes)
        // The server has checked the host name, and `authenticate` checks the page.
        .disable_allowed_hosts()
        .with_cancellation_token(host.shutdown.child_token());
    if !options.allowed_hosts.is_empty() {
        config = config.with_allowed_hosts(options.allowed_hosts.clone())
    }
    let mut handler = Tools::local(host.clone(), Identity::default(), options);
    handler.local = None;
    let service = StreamableHttpService::new(
        move || Ok(handler.clone()),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    Router::new()
        .route_service("/mcp", service)
        .layer(middleware::from_fn_with_state(host, authenticate))
}
