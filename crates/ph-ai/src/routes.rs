use super::{Gateway, KEY, MODEL, Options, Secret, Vault, turns};
use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Extension, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use ph_api::{Moves, RequestContext, Ticket};
use regex::Regex;
use serde_json::{Value, json};
use std::sync::LazyLock;

pub(crate) struct Error(StatusCode, &'static str, String);
impl Error {
    pub fn bad(code: &'static str, message: impl Into<String>) -> Self {
        Self(StatusCode::BAD_REQUEST, code, message.into())
    }
    pub fn provider(status: StatusCode, message: String) -> Self {
        Self(status, "upstream_error", message)
    }
    pub fn silent(seconds: u64) -> Self {
        Self(
            StatusCode::GATEWAY_TIMEOUT,
            "upstream_timeout",
            format!(
                "The AI provider sent nothing for {seconds} seconds. Try again, stream the answer, or raise ai.providerSeconds on the server."
            ),
        )
    }
    pub fn stopping() -> Self {
        Self(
            StatusCode::SERVICE_UNAVAILABLE,
            "stopping",
            "The server stops, so the request to the AI provider ended. Try again when it runs."
                .into(),
        )
    }
    pub fn unreachable() -> Self {
        Self(
            StatusCode::BAD_GATEWAY,
            "upstream_unreachable",
            "The AI provider could not be reached.".into(),
        )
    }
}
impl From<turns::Full> for Error {
    fn from(full: turns::Full) -> Self {
        match full {
            turns::Full::Account => Self(
                StatusCode::TOO_MANY_REQUESTS,
                "too_many_requests",
                format!(
                    "Your account has {} AI requests at a time. Wait until one of them ends.",
                    turns::OF_ACCOUNT
                ),
            ),
            turns::Full::Server => Self(
                StatusCode::SERVICE_UNAVAILABLE,
                "busy",
                format!(
                    "The server has {} AI requests at a time. Try again later.",
                    turns::OF_ALL
                ),
            ),
        }
    }
}
impl From<anyhow::Error> for Error {
    fn from(_: anyhow::Error) -> Self {
        Self(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "The credential store is unavailable.".into(),
        )
    }
}
impl IntoResponse for Error {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(json!({"error":{"message":self.2,"code":self.1}})),
        )
            .into_response()
    }
}
pub(crate) type Result<T> = std::result::Result<T, Error>;

async fn body(req: Request, max: usize) -> Result<Value> {
    let raw = to_bytes(req.into_body(), max).await.map_err(|_| {
        Error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "body_too_large",
            "Request body is too large.".into(),
        )
    })?;
    Ok(serde_json::from_slice(&raw).unwrap_or(Value::Null))
}

fn mask(key: &str) -> String {
    static PREFIX: LazyLock<Regex> =
        LazyLock::new(|| Regex::new("(?i)^sk-(?:[a-z]+-)*(?:v[0-9]+-)?").unwrap());
    let prefix = PREFIX.find(key).map(|m| m.as_str()).unwrap_or("");
    let prefix = if prefix.len() >= key.len() || prefix.len() > 24 {
        ""
    } else {
        prefix
    };
    let suffix = if key.len() - prefix.len() < 16 {
        ""
    } else {
        key.get(key.len() - 4..).unwrap_or_default()
    };
    format!("{prefix}…{suffix}")
}
#[derive(Clone, Copy)]
enum Route {
    Status,
    Key,
    Demo,
    Remove,
    Model,
    Models,
    Chat,
}

/// Mount inside a Renown-authenticated package scope. Reject unauthenticated
/// admins except for an explicitly opted-in, local development instance.
/// `demo` is the value of the variable that `demo_key_env` names.
pub fn router(options: Options, demo: Option<String>, keys: Vault) -> anyhow::Result<Router> {
    let state = Gateway::new(options, demo.map(Secret::new), keys)?;
    macro_rules! route{
        ($kind:ident)=>{ |State(g):State<Gateway>,Extension(ctx):Extension<RequestContext>,req:Request|async move{g.serve(Route::$kind,ctx,req).await} }
    }
    Ok(Router::new()
        .route("/ai/status", get(route!(Status)))
        .route("/ai/key", put(route!(Key)).delete(route!(Remove)))
        .route("/ai/key/demo", put(route!(Demo)))
        .route("/ai/model", put(route!(Model)))
        .route("/ai/v1/models", get(route!(Models)))
        .route("/ai/v1/chat/completions", post(route!(Chat)))
        .with_state(state))
}
impl Gateway {
    async fn status(&self) -> Result<Response> {
        let known = self.keys.setting(KEY).await?;
        Ok(Json(json!({
            "configured":known.is_some(),
            "keyHint":known.as_ref().map(|(_,v)|mask(v.expose())),
            "keySetBy":known.as_ref().and_then(|(stat,_)|stat.created_by.as_deref()),
            "keySetAt":known.as_ref().map(|(stat,_)|&stat.updated_at),
            "model":self.model().await?,
            "demoKeyAvailable":self.demo().await.is_some()
        }))
        .into_response())
    }
    async fn serve(&self, route: Route, ctx: RequestContext, req: Request) -> Result<Response> {
        let gate = || {
            if ctx.is_operator().unwrap_or(false)
                || self.options.allow_without_auth && ctx.is_admin().unwrap_or(false)
            {
                Ok(())
            } else {
                Err(Error(
                    StatusCode::FORBIDDEN,
                    "forbidden",
                    "The assistant is for this host's admins.".into(),
                ))
            }
        };
        gate()?;
        let actor = ctx.subject.address.as_deref();
        match route {
            Route::Status => {}
            Route::Key | Route::Demo => {
                let secret = if matches!(route, Route::Demo) {
                    self.demo().await.ok_or_else(|| {
                        Error(
                            StatusCode::NOT_FOUND,
                            "no_demo_key",
                            "This host has no demo key.".into(),
                        )
                    })?
                } else {
                    let mut body = body(req, 4096).await?;
                    let raw = body.get_mut("value").map(Value::take).unwrap_or_default();
                    Secret::new(if let Value::String(s) = raw {
                        s
                    } else {
                        String::new()
                    })
                };
                let value = secret.expose().trim();
                if value.is_empty()
                    || value.len() > 512
                    || !value.bytes().all(|b| b.is_ascii_graphic())
                {
                    return Err(Error::bad("invalid_key", "Enter an OpenRouter key."));
                }
                self.check_key(value).await?;
                gate()?;
                self.keys.set(KEY, Some(value), actor).await?;
            }
            Route::Remove => {
                self.keys.set(KEY, None, actor).await?;
            }
            Route::Model => {
                let body = body(req, 4096).await?;
                let model = body["model"].as_str().unwrap_or_default().trim();
                if model.is_empty() {
                    return Err(Error::bad("invalid_model", "Name a model."));
                }
                self.check_model(model).await?;
                gate()?;
                self.keys.set(MODEL, Some(model), actor).await?;
            }
            Route::Models | Route::Chat => {
                // Before the body, which needs the most memory.
                let turn = self.turns.take(actor.unwrap_or_default())?;
                let moves = req.extensions().get::<Moves>().cloned();
                let place = req.extensions().get::<Ticket>().cloned();
                let (_, secret) = self.keys.setting(KEY).await?.ok_or_else(|| {
                    Error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "not_configured",
                        "The assistant has no OpenRouter key yet.".into(),
                    )
                })?;
                let chat = if matches!(route, Route::Chat) {
                    let payload = body(req, 32 * 1024 * 1024).await?;
                    Some(self.prepare(payload).await?)
                } else {
                    None
                };
                gate()?;
                let answer = self.forward(secret, chat, ctx, turn, place);
                return match moves {
                    Some(moves) => moves.during(answer).await,
                    None => answer.await,
                };
            }
        }
        self.status().await
    }
}
#[cfg(test)]
mod tests {
    use super::mask;
    #[test]
    fn credentials_are_masked() {
        assert_eq!(mask("sk-or-v1-0123456789abcdef"), "sk-or-v1-…cdef");
        assert_eq!(mask("hidden"), "…");
        assert_eq!(mask("sk-or-v1-1234"), "sk-or-v1-…");
    }
}
