//! `/mcp`: one message in one request, for the callers of GraphQL.
use crate::{
    Options, Remotes, Tools, Workflows,
    messages::{Message, envelope, is_known, missing},
};
use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Request, State},
    http::{
        HeaderMap, HeaderValue, Method, StatusCode, Uri,
        header::{ACCEPT, ALLOW, AUTHORIZATION, CONTENT_TYPE, HOST},
        request::Parts,
        uri::Authority,
    },
    response::{IntoResponse, Response},
    routing::any,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use ph_api::{Full, Host, Identity, authorization, rpc_failure};
use rmcp::{ErrorData, model::*};
use std::sync::Arc;

const VERSION: &str = "mcp-protocol-version";
const METHOD: &str = "mcp-method";
const NAME: &str = "mcp-name";

/// Mount an MCP endpoint without sessions for the callers of GraphQL. The
/// origin check of the server applies in addition to its per-document policy.
/// Serve this behind `Trust::protect`, which checks the host name. Without
/// `remotes`, there is no `addRemoteDrive`, and without `workflows` no tool for
/// them.
pub fn router(
    host: Host,
    options: Options,
    remotes: Option<Remotes>,
    workflows: Option<Arc<dyn Workflows>>,
) -> Router {
    let names = options.allowed_hosts.iter();
    let names = names.filter_map(|name| name.parse().ok()).collect();
    let endpoint = Endpoint {
        names,
        limited: !options.allowed_hosts.is_empty(),
        tools: Tools::new(host.clone(), None, options, remotes, workflows),
        host,
    };
    // A request can need a lot of stack, so it has a place of its own.
    let serve = |State(endpoint): State<Arc<Endpoint>>, request: Request| async move {
        Box::pin(endpoint.serve(request)).await.into_response()
    };
    Router::new()
        .route("/mcp", any(serve))
        .with_state(Arc::new(endpoint))
}

struct Endpoint {
    host: Host,
    tools: Tools,
    /// The only names of the server for these requests, if it is limited.
    names: Vec<Authority>,
    limited: bool,
}

/// A client reads the message of each refusal, so every one is JSON-RPC.
fn refuse(status: StatusCode, message: &str) -> Response {
    rpc_failure(status, "INVALID_REQUEST", message)
}

impl Endpoint {
    async fn serve(&self, request: Request) -> Result<Response, Response> {
        let (head, body) = request.into_parts();
        let identity = self.admit(&head.headers).await?;
        if !self.accepts(&head.uri, &head.headers) {
            return Err(rpc_failure(
                StatusCode::FORBIDDEN,
                "HOST_NOT_ALLOWED",
                "MCP does not accept this host name. Add it to mcp.allowedHosts, if you trust it.",
            ));
        }
        if head.method != Method::POST {
            let status = StatusCode::METHOD_NOT_ALLOWED;
            let mut answer = rpc_failure(status, "METHOD_NOT_ALLOWED", "Method not allowed.");
            let allowed = HeaderValue::from_static("POST");
            answer.headers_mut().insert(ALLOW, allowed);
            return Err(answer);
        }
        if ![b"application/json" as &[u8], b"text/event-stream"]
            .iter()
            .all(|kind| accepts(&head.headers, kind))
        {
            return Err(refuse(
                StatusCode::NOT_ACCEPTABLE,
                "Not Acceptable: Client must accept both application/json and text/event-stream",
            ));
        }
        let kind = head.headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok());
        let kind = kind.and_then(|kind| kind.split(';').next());
        if !kind.is_some_and(|kind| kind.trim().eq_ignore_ascii_case("application/json")) {
            return Err(refuse(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Unsupported Media Type: Content-Type must be application/json",
            ));
        }
        let most = self.host.limits.max_body_bytes;
        let bytes = to_bytes(body, most).await.map_err(|error| {
            use std::error::Error;
            let large = error
                .source()
                .is_some_and(|error| error.to_string().contains("length limit exceeded"));
            match large {
                true => refuse(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    &format!("Payload Too Large: request body exceeds {most} bytes"),
                ),
                false => refuse(StatusCode::BAD_REQUEST, "the request body did not arrive"),
            }
        })?;
        let place = self.host.weigh(&head, &identity, &bytes).await;
        let place = place.map_err(|full| match full {
            Full::Busy => {
                let status = StatusCode::SERVICE_UNAVAILABLE;
                ph_api::later(rpc_failure(status, "SERVER_BUSY", &full.to_string()))
            }
            Full::Never { .. } | Full::Kept { .. } | Full::Many { .. } => {
                refuse(StatusCode::PAYLOAD_TOO_LARGE, &full.to_string())
            }
        })?;
        let message = Message::read(&bytes)
            .map_err(|error| (StatusCode::BAD_REQUEST, Json(error)).into_response())?;
        agree(&head.headers, &message)?;
        let identity = identity.for_request(&head.headers);
        // The search for the right object is work for this caller too.
        let turn = self.host.turn(&head, &identity).await;
        let _visit = self.elsewhere(&head, &identity, &bytes, &message).await?;
        drop(bytes);
        if message.id.is_none() {
            return Ok(StatusCode::ACCEPTED.into_response());
        }
        let message = Arc::new(message);
        let share = turn.share(writes(&message));
        let work = self.tools.answer(identity, &message, (place, turn));
        let result = share.hold(work).await;
        let status = result.as_ref().err().map_or(StatusCode::OK, |error| {
            status(error, &message, &message.meta())
        });
        Ok((status, Json(envelope(message.id.clone(), result))).into_response())
    }
    /// The error is the answer of another object of this server, if it has the
    /// documents that a tool names.
    async fn elsewhere(
        &self,
        head: &Parts,
        identity: &Identity,
        body: &[u8],
        message: &Message,
    ) -> Result<Option<ph_api::Visit>, Response> {
        if message.method != "tools/call" {
            return Ok(None);
        }
        let (args, name) = (&message.params["arguments"], &message.params["name"]);
        let named = ["documentId", "driveId", "id", "parentId", "workflowId"];
        let named = named.iter().filter_map(|key| args[key].as_str());
        let named = named.map(str::to_owned).collect::<Vec<_>>();
        let answer = self
            .host
            .send_tool(
                head,
                identity,
                body,
                named,
                name == "addDrive",
                writes(message),
            )
            .await;
        answer.unwrap_or_else(|(status, code, message)| Err(rpc_failure(status, code, message)))
    }
    /// Admit the callers that GraphQL admits, also without a token when the
    /// server takes one from nobody. The tools then apply the permissions.
    async fn admit(&self, headers: &HeaderMap) -> Result<Identity, Response> {
        let host = &self.host;
        if !host.trust.allows_page(headers) {
            return Err(rpc_failure(
                StatusCode::FORBIDDEN,
                "ORIGIN_NOT_ALLOWED",
                "This server does not accept requests of this web page. Add its origin to server.origins or PH_SWITCHBOARD_ORIGINS, if you trust it.",
            ));
        }
        let identity = async {
            let identity = host.authenticate_request(authorization(headers)?).await?;
            host.admit(&identity).await?;
            anyhow::Ok(identity)
        };
        identity.await.map_err(|error| {
            if error.to_string() == ph_api::gate::NO_LICENCE {
                return rpc_failure(StatusCode::FORBIDDEN, "FORBIDDEN", ph_api::gate::NO_LICENCE);
            }
            if let Some((code, text)) = ph_api::undecided(&error) {
                let status = StatusCode::SERVICE_UNAVAILABLE;
                return ph_api::later(rpc_failure(status, code, text));
            }
            let message = if headers.contains_key(AUTHORIZATION) {
                "Authentication failed. The token is invalid, expired or for another server. `ph-rs access-token` prints a new one."
            } else {
                "Authentication required. Send a token in the Authorization header. `ph-rs access-token` prints one."
            };
            rpc_failure(StatusCode::UNAUTHORIZED, "UNAUTHENTICATED", message)
        })
    }
    fn accepts(&self, uri: &Uri, headers: &HeaderMap) -> bool {
        if !self.limited {
            return true;
        }
        let named = || headers.get(HOST)?.to_str().ok()?.parse().ok();
        let Some(asked) = uri.authority().cloned().or_else(named) else {
            return false;
        };
        self.names.iter().any(|name| {
            name.host().eq_ignore_ascii_case(asked.host())
                && (name.port().is_none() || name.port_u16() == asked.port_u16())
        })
    }
}

/// Whether this message calls a tool that changes something.
fn writes(message: &Message) -> bool {
    let name = &message.params["name"];
    let mut tools = crate::server::WRITES.iter();
    message.method == "tools/call" && tools.any(|(tool, _)| name == tool)
}
/// Whether the client takes this kind of answer. A weight of 0 is a no.
fn accepts(headers: &HeaderMap, kind: &[u8]) -> bool {
    let lists = headers.get_all(ACCEPT).iter();
    let mut entries = lists.flat_map(|list| list.as_bytes().split(|byte| *byte == b','));
    entries.any(|entry| {
        let mut parts = entry.split(|byte| *byte == b';').map(<[u8]>::trim_ascii);
        parts
            .next()
            .is_some_and(|own| own.eq_ignore_ascii_case(kind))
            && !parts.any(|part| {
                let weight = part.strip_prefix(b"q=").or(part.strip_prefix(b"Q="));
                weight.is_some_and(|weight| {
                    weight.starts_with(b"0") && weight.iter().all(|byte| b"0.".contains(byte))
                })
            })
    })
}

/// The value of a header that a request has at most once.
fn only(headers: &HeaderMap, name: &'static str) -> Result<Option<String>, String> {
    let mut values = headers.get_all(name).iter();
    let value = values.next();
    if values.next().is_some() {
        return Err(format!("duplicate {name} header"));
    }
    Ok(value.map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned()))
}

/// Since the newest version, the headers repeat what the message says, for a
/// proxy that does not read it. The two must agree.
fn agree(headers: &HeaderMap, message: &Message) -> Result<(), Response> {
    let wrong = |error: ErrorData| {
        let error = JsonRpcError::new(message.id.clone(), error);
        (StatusCode::BAD_REQUEST, Json(error)).into_response()
    };
    let mismatch = |what: String| wrong(ErrorData::header_mismatch(what, None));
    let differs = |what: String| Err(mismatch(what));
    let one = |name| only(headers, name).map_err(mismatch);
    let (version, method, name) = (one(VERSION)?, one(METHOD)?, one(NAME)?);
    let meta = message.meta();
    let own = meta.protocol_version();
    let initialize = message.method == "initialize";
    if let Some(version) = version.as_deref() {
        if initialize {
            let asked = message.params["protocolVersion"]
                .as_str()
                .unwrap_or_default();
            if version != asked {
                let error = format!(
                    "Invalid Request: MCP-Protocol-Version header ({version}) does not match initialize params.protocolVersion ({asked})"
                );
                return Err(wrong(ErrorData::invalid_request(error, None)));
            }
        } else if own.is_none() && !is_known(version) {
            let error = format!("Bad Request: Unsupported MCP-Protocol-Version: {version}");
            return Err(refuse(StatusCode::BAD_REQUEST, &error));
        }
    }
    let newest = ProtocolVersion::STANDARD_HEADERS;
    let repeats = version.as_deref().is_some_and(|v| v >= newest.as_str());
    if repeats {
        match method.as_deref() {
            // A client sends it only after it knows the version.
            None if initialize => {}
            None => return differs("missing required Mcp-Method header".into()),
            Some(method) if method != message.method => {
                return differs(format!(
                    "Mcp-Method header `{method}` does not match body method `{}`",
                    message.method
                ));
            }
            Some(_) => {}
        }
        let field = match message.method.as_str() {
            "tools/call" => "name",
            "resources/read" => "uri",
            _ => "",
        };
        if let Some(target) = message.params[field].as_str() {
            let Some(name) = name.as_deref() else {
                let method = &message.method;
                return differs(format!("missing required Mcp-Name header for `{method}`"));
            };
            // Text that a header cannot carry is in Base64.
            let packed = name.strip_prefix("=?base64?");
            let packed = packed.and_then(|name| name.strip_suffix("?="));
            let same = match packed {
                Some(packed) => STANDARD
                    .decode(packed)
                    .is_ok_and(|n| n == target.as_bytes()),
                None => name == target,
            };
            if !same {
                return differs(format!(
                    "Mcp-Name header `{name}` does not match body value `{target}`"
                ));
            }
        }
    }
    if initialize || message.id.is_none() {
        return Ok(());
    }
    match own {
        None if repeats || message.is_complete(&meta) => {
            let error = format!(
                "Invalid params: request _meta is missing or has malformed required fields: {}",
                missing(&meta).join(", ")
            );
            Err(wrong(ErrorData::invalid_params(error, None)))
        }
        None => Ok(()),
        Some(own) => match version.as_deref() {
            None => {
                differs("request _meta protocolVersion requires MCP-Protocol-Version header".into())
            }
            Some(version) if version != own.as_str() => differs(format!(
                "MCP-Protocol-Version header ({version}) does not match request _meta protocolVersion ({own})"
            )),
            Some(_) => Ok(()),
        },
    }
}

/// Older clients read an error only from an answer with the status 200.
fn status(error: &ErrorData, message: &Message, meta: &RequestMetaObject) -> StatusCode {
    if meta.protocol_version().is_none() && !message.is_complete(meta) {
        return StatusCode::OK;
    }
    match error.code {
        ErrorCode::UNSUPPORTED_PROTOCOL_VERSION => StatusCode::BAD_REQUEST,
        ErrorCode::INVALID_PARAMS if !missing(meta).is_empty() => StatusCode::BAD_REQUEST,
        ErrorCode::METHOD_NOT_FOUND => StatusCode::NOT_FOUND,
        _ => StatusCode::OK,
    }
}
