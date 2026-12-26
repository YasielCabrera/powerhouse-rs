//! The Rust MCP server is a transport over the authorized Reactor API.
//! Stdio has a fixed local identity. HTTP admits the callers that GraphQL
//! admits and binds each one to just that request.
mod actions;
mod drives;
mod error;
mod schema;
mod views;
mod workflows;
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
pub use drives::{RemoteDrives, Remotes};
pub use error::{Code, ToolError};
use ph_api::{Host, Identity, authorization, rpc_failure};
use ph_sdk::{
    Document, DocumentKey, Fault, Filter,
    system_models::{DRIVE, document_drive},
};
pub use rmcp;
use rmcp::{ErrorData, RoleServer, ServerHandler, model::*, service::RequestContext};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};
pub use workflows::Workflows;

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct Options {
    /// Offer the tools that change documents. A server that leaves this out
    /// offers them only on a loopback address.
    ///
    /// [`router`] alone never does.
    pub allow_writes: Option<bool>,
    /// `false` leaves out the tools that delete. Otherwise they follow
    /// `allow_writes`.
    pub allow_delete: Option<bool>,
    /// Only these action types, if set.
    pub allowed_action_types: Option<BTreeSet<String>>,
    /// More host names for `/mcp` alone.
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
    remotes: Option<Remotes>,
    workflows: Option<Arc<dyn Workflows>>,
    catalog: Arc<Vec<Tool>>,
}

/// What the tools are for and how to combine them.
pub const INSTRUCTIONS: &str = include_str!("instructions.md");
/// The most rows of one list, as in TypeScript.
const MAX_LISTED: usize = 500;
const INSTRUCTIONS_URI: &str = "reactor://instructions";
/// The tools that change documents, and whether they delete.
const WRITES: [(&str, bool); 8] = [
    ("createDocument", false),
    ("addActions", false),
    ("addDrive", false),
    ("addRemoteDrive", false),
    ("checkConnection", false),
    ("fireWorkflow", false),
    ("deleteDocument", true),
    ("deleteDrive", true),
];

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
            .destructive(matches!(
                name,
                "deleteDocument" | "deleteDrive" | "addActions" | "fireWorkflow"
            ))
            .open_world(name == "addRemoteDrive"),
    )
}

fn catalog(options: &Options, remotes: bool, workflows: bool) -> Vec<Tool> {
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
    if workflows {
        list.extend(workflows::tools(options.writes()));
    }
    if options.writes() {
        list.push(tool(
            "createDocument",
            "Create a document and optionally add it to a drive folder.",
            json!({"documentType":s,"name":{"type":"string"},"driveId":s,"parentFolder":s}),
            &["documentType"],
            true,
        ));
        list.push(tool("addActions","Validate all actions first, then submit one batch. Inspect per-action results for reducer errors.",json!({"documentId":s,"id":s,"actions":{"type":"array","minItems":1,"maxItems":256,"items":{"type":"object","properties":{"type":s,"scope":s,"input":{}},"required":["type"],"additionalProperties":false}}}),&["actions"],true));
        let icon = json!({"type":["string","null"]});
        list.push(tool(
            "addDrive",
            "Create a drive. Pass its name and, optionally, an icon and the ID of its preferred editor. The older driveInput object is still accepted. Needs an administrator.",
            json!({"name":s,"icon":icon,"preferredEditor":s,"driveInput":{"type":"object","description":"Older form. Prefer the fields at the top level."}}),
            &[],
            true,
        ));
        if remotes {
            list.push(tool(
                "addRemoteDrive",
                "Connect a drive of another server by its link, such as https://example.org/d/team, and keep it synchronized. Needs an administrator.",
                json!({"url":s}),
                &["url"],
                true,
            ));
        }
        if options.deletes() {
            list.push(tool(
                "deleteDocument",
                "Delete a document and unlink its parents. Descendants are retained.",
                json!({"documentId":s,"id":s}),
                &[],
                true,
            ));
            list.push(tool(
                "deleteDrive",
                "Delete a drive, passed as documentId. Its documents are retained. Needs an administrator.",
                json!({"documentId":s,"driveId":s,"id":s}),
                &[],
                true,
            ));
        }
    }
    list
}

fn target(args: &Value) -> Result<DocumentKey> {
    let mut names = ["documentId", "driveId", "parentId", "id"]
        .into_iter()
        .filter_map(|k| args[k].as_str());
    let id = names
        .next()
        .ok_or_else(|| ToolError::invalid("pass the ID as documentId"))?;
    ensure!(
        names.all(|other| other == id),
        ToolError::invalid("got different IDs in documentId and its aliases; pass only documentId")
    );
    Ok(DocumentKey::main(id))
}
fn validate(tool: &Tool, args: &Value) -> Result<()> {
    let schema = &tool.input_schema;
    let props = &schema["properties"];
    for (key, value) in args.as_object().context("expected arguments")? {
        let expected = props
            .get(key)
            .ok_or_else(|| ToolError::invalid(format!("unexpected argument {key}")))?;
        let kind = &expected["type"];
        let text = |least: bool| {
            value
                .as_str()
                .is_some_and(|s| s.len() <= 4096 && !(least && s.is_empty()))
        };
        ensure!(
            match kind.as_str() {
                Some("string") => text(expected["minLength"] == 1),
                Some("boolean") => value.is_boolean(),
                Some("integer") => value.as_i64().is_some_and(|n| {
                    let bound = |name: &str| expected[name].as_i64();
                    bound("minimum").is_none_or(|least| n >= least)
                        && bound("maximum").is_none_or(|most| n <= most)
                }),
                Some("array") => value.is_array(),
                Some("object") => value.is_object(),
                _ if kind.is_array() => value.is_null() || text(false),
                _ => expected["enum"]
                    .as_array()
                    .is_some_and(|v| v.contains(value)),
            },
            ToolError::invalid(format!("invalid argument {key}"))
        );
    }
    for key in schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        ensure!(
            args.get(key).is_some(),
            ToolError::invalid(format!("missing argument {key}"))
        );
    }
    Ok(())
}

/// Like TypeScript, tell only an administrator that a document is missing.
/// Everybody else cannot tell it from one that they may not read.
pub(crate) async fn read(ctx: &ph_api::RequestContext, key: &DocumentKey) -> Result<Document> {
    let document = ctx.require(key).await;
    document.map_err(|error| refused(ctx, key, error))
}
fn refused(ctx: &ph_api::RequestContext, key: &DocumentKey, error: anyhow::Error) -> anyhow::Error {
    let hidden = [Fault::DOCUMENT_NOT_FOUND, Fault::DOCUMENT_PURGED];
    match ctx.is_admin() {
        Ok(false) if hidden.iter().any(|fault| fault.caused(&error)) => {
            let message = format!("Forbidden: you may not read {}", key.document_id);
            ToolError::forbidden(message).into()
        }
        _ => error,
    }
}
pub(crate) fn not_a_drive(doc: &Document) -> ToolError {
    let header = &doc.header;
    ToolError::invalid(format!(
        "{} is a {}, not a drive",
        header.id, header.document_type
    ))
}

impl Tools {
    /// A stdio service uses a single explicitly selected caller.
    pub fn local(host: Host, identity: Identity, options: Options) -> Self {
        Self::new(host, Some(identity), options, None, None)
    }
    fn new(
        host: Host,
        local: Option<Identity>,
        options: Options,
        remotes: Option<Remotes>,
        workflows: Option<Arc<dyn Workflows>>,
    ) -> Self {
        let catalog = catalog(&options, remotes.is_some(), workflows.is_some());
        Self {
            host,
            local,
            options,
            remotes,
            workflows,
            catalog: Arc::new(catalog),
        }
    }
    /// Why a tool is not in the list.
    fn missing(&self, name: &str) -> ToolError {
        let absent = self.workflows.is_none() && workflows::NAMES.contains(&name);
        let mut writes = WRITES.iter().filter(|_| !absent);
        let Some((_, deletes)) = writes.find(|(known, _)| *known == name) else {
            let known: Vec<_> = self.catalog.iter().map(|t| &*t.name).collect();
            return ToolError::not_found(format!(
                "Unknown tool \"{name}\". Known tools: {}",
                known.join(", ")
            ));
        };
        let hint = match (self.local.is_some(), self.options.writes(), deletes) {
            (_, true, false) => "this server cannot connect remote drives",
            (false, false, _) => {
                "set mcp.allowWrites or PH_MCP_ALLOW_WRITES of the server to offer the tools that write"
            }
            (false, true, true) => {
                "set mcp.allowDelete of the server to offer the tools that delete"
            }
            (true, false, _) => "start it with --allow-writes to offer the tools that write",
            (true, true, true) => "start it with --allow-delete to offer the tools that delete",
        };
        ToolError::forbidden(format!("{name} is turned off: {hint}"))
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
    pub async fn call(
        &self,
        identity: Identity,
        name: &str,
        args: Value,
    ) -> Result<Value, ToolError> {
        self.run(identity, name, args)
            .await
            .map_err(|error| ToolError::of(&error))
    }
    async fn run(&self, identity: Identity, name: &str, args: Value) -> Result<Value> {
        let tool = self
            .catalog
            .iter()
            .find(|t| t.name == name)
            .ok_or_else(|| self.missing(name))?;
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
                    let parent = target(&args)?;
                    let found = ctx.require_bare(&parent).await;
                    let found = found.map_err(|error| refused(&ctx, &parent, error))?;
                    Some(found.header.id)
                };
                let types = if drives {
                    vec![Some(DRIVE), Some(document_drive::ID)]
                } else {
                    vec![None]
                };
                let (mut docs, mut cut) = (vec![], false);
                for document_type in types {
                    let filter = Filter {
                        document_type: document_type.map(str::to_owned),
                        branch: Some("main".into()),
                        parent_id: parent.clone(),
                        ..Default::default()
                    };
                    let page = ctx.find_page(&filter, 0..MAX_LISTED - docs.len());
                    let (found, more) = page.await?;
                    docs.extend(found);
                    cut |= more;
                }
                let items = docs.iter().map(views::summary).collect::<Vec<_>>();
                let what = if drives { "drives" } else { "documents" };
                let mut list = json!({what:items});
                if cut {
                    let note = format!("Only the first {MAX_LISTED} {what} are listed.");
                    list["note"] = json!(note);
                }
                list
            }
            "getDocument" | "getDrive" => {
                let doc = read(&ctx, &target(&args)?).await?;
                let value = views::document(&doc, &args)?;
                if name == "getDrive" {
                    json!({"drive":value})
                } else {
                    json!({"document":value})
                }
            }
            "createDocument" => actions::create(&ctx, &args).await?,
            "deleteDocument" => {
                let id = read(&ctx, &target(&args)?).await?.header.id;
                ctx.delete(vec![id.clone()], false).await?;
                json!({"documentId":id})
            }
            "addActions" => actions::add(&ctx, &target(&args)?, &args, &self.options).await?,
            "addDrive" => drives::add(&ctx, args).await?,
            "deleteDrive" => drives::delete(&ctx, &args).await?,
            "addRemoteDrive" => {
                let remotes = self.remotes.as_ref().context("no remote drives")?;
                drives::connect(&ctx, remotes, &args).await?
            }
            name if workflows::NAMES.contains(&name) => {
                let workflows = self.workflows.as_ref().context("no workflows")?;
                workflows.call(&ctx, name, &args).await?
            }
            _ => bail!("unknown tool"),
        };
        ctx.valid()?;
        Ok(result)
    }
}

impl ServerHandler for Tools {
    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_resources()
            .build();
        // The name is that of TypeScript, which clients show and match.
        let server = Implementation::new("reactor-mcp-server", env!("CARGO_PKG_VERSION"))
            .with_description(INSTRUCTIONS);
        ServerConfig::new(capabilities)
            .with_server_info(server)
            .with_instructions(INSTRUCTIONS)
    }
    async fn list_resources(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        let resource = Resource::new(INSTRUCTIONS_URI, "instructions")
            .with_title("Instructions")
            .with_description("General instructions on how to use the tools of this MCP")
            .with_mime_type("text/plain");
        Ok(ListResourcesResult::with_all_items(vec![resource]))
    }
    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        if request.uri != INSTRUCTIONS_URI {
            let message = format!("Resource {} not found", request.uri);
            return Err(ErrorData::resource_not_found(message, None));
        }
        let text = ResourceContents::text(INSTRUCTIONS, INSTRUCTIONS_URI);
        Ok(ReadResourceResult::new(vec![text]).into())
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
            .map_err(|error| match ph_api::store_unavailable(&error) {
                Some(reason) => ErrorData::internal_error(reason, None),
                None => ErrorData::invalid_request("unauthenticated", None),
            })?;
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
            Err(error) => error.result(),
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
        Err(error) if let Some(reason) = ph_api::store_unavailable(&error) => {
            let status = StatusCode::SERVICE_UNAVAILABLE;
            return rpc_failure(status, ph_api::STORE_UNAVAILABLE, reason);
        }
        Err(_) => {
            let message = if headers.contains_key(AUTHORIZATION) {
                "Authentication failed. The token is invalid, expired or for another server. `ph-rs access-token` prints a new one."
            } else {
                "Authentication required. Send a token in the Authorization header. `ph-rs access-token` prints one."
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
/// behind `Trust::protect`, which checks the host name. Without `remotes`,
/// there is no `addRemoteDrive`, and without `workflows` no tool for them.
pub fn router(
    host: Host,
    options: Options,
    remotes: Option<Remotes>,
    workflows: Option<Arc<dyn Workflows>>,
) -> Router {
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
    let handler = Tools::new(host.clone(), None, options, remotes, workflows);
    let service = StreamableHttpService::new(
        move || Ok(handler.clone()),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    Router::new()
        .route_service("/mcp", service)
        .layer(middleware::from_fn_with_state(host, authenticate))
}
