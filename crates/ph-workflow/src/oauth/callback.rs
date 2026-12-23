use super::*;
use crate::Engine;
use axum::{
    Router,
    extract::{Query, State},
    http::{StatusCode, header},
    response::{Html, IntoResponse, Redirect, Response},
    routing::get,
};

#[derive(Deserialize)]
pub(super) struct ResponseQuery {
    pub state: String,
    pub code: Option<String>,
    pub error: Option<String>,
    pub error_description: Option<String>,
    pub iss: Option<String>,
}

/// The route that a provider sends the browser to, if this server has one.
pub fn router(engine: Engine) -> Router {
    let route = match engine.oauth {
        Some(_) => Router::new().route(CALLBACK, get(callback)),
        None => Router::new(),
    };
    route.with_state(engine)
}

async fn callback(
    State(engine): State<Engine>,
    query: Result<Query<ResponseQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let outcome = match query {
        // The code is good for one exchange, so it goes on without the browser.
        Ok(Query(q)) => {
            let done = tokio::spawn(async move {
                let manager = engine.oauth.clone().context("no OAuth2 callback")?;
                manager.complete(&engine, q).await
            });
            done.await.ok().and_then(Result::ok)
        }
        Err(_) => None,
    };
    // Do not reflect anything from the provider, including its error text.
    let result=match outcome{
        Some(session::Outcome{back:Some(url),..})=>Redirect::to(url.as_str()).into_response(),
        Some(session::Outcome{ok:true,..})=>Html("<!doctype html><title>Connected</title><h1>Connected</h1><p>You can close this window.</p>").into_response(),
        _=>(StatusCode::BAD_REQUEST,Html("<!doctype html><title>Sign-in failed</title><h1>Sign-in failed</h1><p>Return to the editor to start again.</p>")).into_response()
    };
    (
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::REFERRER_POLICY, "no-referrer"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; frame-ancestors 'none'",
            ),
        ],
        result,
    )
        .into_response()
}
